// Copyright 2026 StateKnot contributors
// SPDX-License-Identifier: Apache-2.0

use std::{
    io::{Read as _, Seek as _},
    num::{NonZeroU32, NonZeroU64},
    panic::{AssertUnwindSafe, resume_unwind},
    process::{Child, Command, Stdio},
    time::Duration,
};

use futures_util::FutureExt;
use serde_json::json;
use stateknot_core::{
    AgentResultProvenance, BoundedJson, BudgetUsage, CapabilityIdentity, CapabilityName,
    CapabilityReference, CheckpointId, CheckpointState, CheckpointWrite, CompiledGraph, Digest,
    EventId, Failure, FailureCategory, FailureCode, FailureId, FailureMessage, FailureOrigin,
    GraphExecutionLimits, GraphNode, GraphReducerReference, GraphRoutes, InvocationId,
    JournalAppend, JournalEventIntent, JournalEventKind, JournalExpectation, JournalPayload,
    NodeId, PrincipalIdentity, ReadyNodes, RetryAdvice, RunCancellationRequest, RunId, RunStatus,
    RunTransition, SchemaReference, Superstep, TenantId, ThreadId, Version,
};
use stateknot_store_postgres::{
    JournalPageSize, PostgresStore, PostgresStoreOptions, PostgresTransportSecurity,
    RetiredRunBackupEvidence, RunProjection, StoreError,
};
use uuid::Uuid;

use super::{
    ArtifactStoreErrorKind, KEY, MINIMUM_RETENTION, OWNER, S3ArchiveVersion, VERSION_ID,
    archive_request, loopback_verifier, object_response, request_header, serve_archive_once,
};

const REQUIRE_ENV: &str = "STATEKNOT_REQUIRE_ARCHIVE_RESTORE_TESTS";
const CONTAINER_ENV: &str = "STATEKNOT_TEST_POSTGRES_CONTAINER";
const DATABASE_ENV: &str = "STATEKNOT_TEST_DATABASE_URL";
const MAXIMUM_OUTPUT_BYTES: u64 = 4 * 1024 * 1024;
const COMMAND_TIMEOUT: Duration = Duration::from_secs(45);

struct DockerPostgres {
    container: String,
    url: reqwest::Url,
}

impl DockerPostgres {
    fn from_env() -> Option<Self> {
        let container = std::env::var(CONTAINER_ENV);
        let url = std::env::var(DATABASE_ENV);
        if std::env::var_os(REQUIRE_ENV).is_none()
            && (matches!(container, Err(std::env::VarError::NotPresent))
                || matches!(url, Err(std::env::VarError::NotPresent)))
        {
            eprintln!(
                "Skipping Archive Restore fixture: {CONTAINER_ENV} and {DATABASE_ENV} are required"
            );
            return None;
        }
        let container =
            container.expect("archive restore requires the pinned PostgreSQL service container");
        assert!(
            !container.is_empty()
                && !container.starts_with('-')
                && container
                    .bytes()
                    .all(|byte| byte.is_ascii_alphanumeric() || b"-_.".contains(&byte)),
            "invalid fixture container identifier"
        );
        let url = url.expect("archive restore requires the PostgreSQL service URL");
        let url = reqwest::Url::parse(&url).expect("invalid fixture PostgreSQL URL");
        assert!(
            matches!(url.scheme(), "postgres" | "postgresql")
                && matches!(url.host_str(), Some("127.0.0.1" | "[::1]"))
                && url.query().is_none()
                && url.fragment().is_none(),
            "archive restore qualification requires an isolated loopback PostgreSQL fixture"
        );
        Some(Self { container, url })
    }

    fn database_url(&self, name: &str) -> reqwest::Url {
        let mut url = self.url.clone();
        url.set_path(name);
        url
    }

    async fn command(&self, program: &str, args: &[&str], input: Stdio) -> Result<Vec<u8>, String> {
        let mut output = tempfile::tempfile().map_err(|error| error.to_string())?;
        let mut diagnostic = tempfile::tempfile().map_err(|error| error.to_string())?;
        // Bound the in-container command independently in case the Docker client is killed.
        let mut child = RunningCommand(
            Command::new("docker")
                .args([
                    "exec",
                    "-i",
                    &self.container,
                    "timeout",
                    "--kill-after=3s",
                    "35s",
                    program,
                ])
                .args(args)
                .stdin(input)
                .stdout(output.try_clone().map_err(|error| error.to_string())?)
                .stderr(diagnostic.try_clone().map_err(|error| error.to_string())?)
                .spawn()
                .map_err(|error| format!("cannot start {program}: {error}"))?,
        );
        let status = tokio::time::timeout(COMMAND_TIMEOUT, async {
            loop {
                if let Some(status) = child.0.try_wait()? {
                    return Ok::<_, std::io::Error>(status);
                }
                tokio::time::sleep(Duration::from_millis(25)).await;
            }
        })
        .await
        .map_err(|_| format!("{program} exceeded the Docker client deadline"))?
        .map_err(|error| error.to_string())?;
        if !status.success() {
            let mut stderr = Vec::new();
            diagnostic.rewind().map_err(|error| error.to_string())?;
            diagnostic
                .take(8192)
                .read_to_end(&mut stderr)
                .map_err(|error| error.to_string())?;
            return Err(format!(
                "{program} exited with {status}: {}",
                String::from_utf8_lossy(&stderr)
            ));
        }
        output.rewind().map_err(|error| error.to_string())?;
        let mut data = Vec::new();
        output
            .take(MAXIMUM_OUTPUT_BYTES + 1)
            .read_to_end(&mut data)
            .map_err(|error| error.to_string())?;
        if u64::try_from(data.len()).unwrap() > MAXIMUM_OUTPUT_BYTES {
            return Err(format!("{program} output exceeds the fixture limit"));
        }
        Ok(data)
    }

    async fn sql(&self, database: &str, sql: &str) -> Result<String, String> {
        let bytes = self
            .command(
                "psql",
                &[
                    "--no-psqlrc",
                    "--no-password",
                    "--quiet",
                    "--no-align",
                    "--tuples-only",
                    "--set=ON_ERROR_STOP=1",
                    "--username=postgres",
                    "--dbname",
                    database,
                    "--command",
                    sql,
                ],
                Stdio::null(),
            )
            .await?;
        Ok(String::from_utf8(bytes)
            .map_err(|error| error.to_string())?
            .trim()
            .to_owned())
    }
}

struct RunningCommand(Child);

impl Drop for RunningCommand {
    fn drop(&mut self) {
        if !matches!(self.0.try_wait(), Ok(Some(_))) {
            let _ = self.0.kill();
            let _ = self.0.wait();
        }
    }
}

fn capability(name: &str) -> CapabilityIdentity {
    CapabilityIdentity::new(
        PrincipalIdentity::new(
            "https://issuer.example.test/stateknot".parse().unwrap(),
            "verified-archive-restore".parse().unwrap(),
        ),
        CapabilityReference::new(CapabilityName::new(name).unwrap(), Version::new(1, 0, 0)),
    )
}

fn fixture_schema() -> SchemaReference {
    SchemaReference::new(
        "https://example.test/stateknot/verified-archive-restore/1.0.0"
            .parse()
            .unwrap(),
        Version::new(1, 0, 0),
        Digest::sha256(b"verified archive restore fixture schema"),
    )
}

fn fixture_graph() -> CompiledGraph {
    let schema = fixture_schema();
    let node = NodeId::new("archive-restore").unwrap();
    CompiledGraph::compile(
        capability("archive-restore-graph"),
        schema.clone(),
        schema.clone(),
        schema.clone(),
        schema,
        GraphReducerReference::new(
            capability("archive-restore-reducer"),
            Digest::sha256(b"archive restore fixture reducer"),
        ),
        ReadyNodes::try_new([node.clone()]).unwrap(),
        [GraphNode::new(node, None, GraphRoutes::empty(), None, true).unwrap()],
        GraphExecutionLimits::new(Superstep::new(2).unwrap(), 1).unwrap(),
    )
    .unwrap()
}

fn append(tenant: &TenantId, run: RunId, before: JournalExpectation) -> JournalAppend {
    let payload = JournalPayload::new(
        fixture_schema(),
        JournalEventKind::new("archive-restore-fixture").unwrap(),
        BoundedJson::try_from_value(json!({"fixture":"verified-archive-restore"})).unwrap(),
    )
    .unwrap();
    JournalAppend::new(
        before,
        JournalEventIntent::control_plane(tenant.clone(), run, EventId::generate(), payload)
            .unwrap(),
    )
    .unwrap()
}

async fn complete_run(store: &PostgresStore, tenant: &TenantId, run: RunId) {
    let graph = fixture_graph();
    let reference = graph.reference();
    let checkpoint = CheckpointWrite::initial(
        tenant.clone(),
        run,
        CheckpointId::generate(),
        reference,
        CheckpointState::new(
            fixture_schema(),
            BoundedJson::try_from_value(json!({"state":"recoverable"})).unwrap(),
        )
        .unwrap(),
        ReadyNodes::try_new([NodeId::new("archive-restore").unwrap()]).unwrap(),
    )
    .unwrap();
    store
        .register_graph_definition(tenant.clone(), graph)
        .await
        .unwrap();
    let admitted = store
        .admit_run(AgentResultProvenance::new(
            tenant.clone(),
            run,
            ThreadId::generate(),
            InvocationId::generate(),
            capability("archive-restore-agent"),
        ))
        .await
        .unwrap();
    let lifecycle = admitted.lifecycle();
    let started = store
        .append_control_plane_checkpoint(
            append(tenant, run, JournalExpectation::empty()),
            RunProjection::transition(
                lifecycle.revision(),
                RunTransition::Start {
                    started_at: lifecycle.admitted_at(),
                },
            ),
            checkpoint,
        )
        .await
        .unwrap();
    let active = store.load_run(tenant, run).await.unwrap();
    let failure = Failure::new(
        FailureId::generate(),
        FailureCategory::Cancelled,
        FailureCode::new("run.cancelled").unwrap(),
        FailureOrigin::new("test.archive-restore").unwrap(),
        FailureMessage::new("The archive restore fixture was cancelled.").unwrap(),
        RetryAdvice::Never,
    )
    .unwrap();
    let requested = store
        .append_control_plane(
            append(
                tenant,
                run,
                JournalExpectation::exact(started.event().head()),
            ),
            RunProjection::transition(
                active.lifecycle().revision(),
                RunTransition::RequestCancellation {
                    request: RunCancellationRequest::new(failure, started.event().recorded_at())
                        .unwrap(),
                },
            ),
        )
        .await
        .unwrap();
    let cancelling = store.load_run(tenant, run).await.unwrap();
    store
        .append_control_plane(
            append(
                tenant,
                run,
                JournalExpectation::exact(requested.event().head()),
            ),
            RunProjection::transition(
                cancelling.lifecycle().revision(),
                RunTransition::ConfirmCancellation {
                    completed_at: requested.event().recorded_at(),
                    usage: BudgetUsage::zero(),
                },
            ),
        )
        .await
        .unwrap();
    let terminal = store.load_run(tenant, run).await.unwrap();
    assert_eq!(terminal.lifecycle().status(), RunStatus::Cancelled);
    assert!(terminal.checkpoint().is_some() && terminal.lease().is_none());
}

fn check_archive_request(request: &str) {
    let mut parts = request.lines().next().unwrap().split_whitespace();
    assert_eq!(parts.next(), Some("GET"));
    let uri = reqwest::Url::parse(&format!("http://localhost{}", parts.next().unwrap())).unwrap();
    assert_eq!(uri.path(), format!("/{}/{KEY}", super::BUCKET));
    let mut versions = uri.query_pairs().filter(|(key, _)| key == "versionId");
    assert_eq!(
        versions.next().map(|(_, value)| value).as_deref(),
        Some(VERSION_ID)
    );
    assert!(versions.next().is_none());
    assert_eq!(
        request_header(request, "x-amz-expected-bucket-owner"),
        Some(OWNER)
    );
}

struct ExportedRunArchive {
    evidence: RetiredRunBackupEvidence,
    bytes: Vec<u8>,
    postgres_major: u32,
}

fn postgres_options() -> PostgresStoreOptions {
    PostgresStoreOptions::default()
        .with_transport_security(PostgresTransportSecurity::Disabled)
        .with_pool_size(1, 4)
        .with_transaction_timeouts(Duration::from_secs(5), Duration::from_secs(60))
}

async fn export_retired_run(
    fixture: &DockerPostgres,
    source_name: &str,
    limit: NonZeroU32,
) -> ExportedRunArchive {
    let postgres_major = fixture
        .sql(
            source_name,
            "SELECT current_setting('server_version_num')::integer / 10000",
        )
        .await
        .unwrap()
        .parse::<u32>()
        .unwrap();
    assert!(matches!(postgres_major, 16 | 17));
    let options = postgres_options();
    let source_url = fixture.database_url(source_name);
    PostgresStore::migrate_database(source_url.as_str(), options.clone())
        .await
        .unwrap();
    let source = PostgresStore::connect(source_url.as_str(), options.clone())
        .await
        .unwrap();
    let tenant = TenantId::new(format!("verified-archive-{}", Uuid::now_v7())).unwrap();
    let run = RunId::generate();
    Box::pin(complete_run(&source, &tenant, run)).await;

    let policy = Uuid::now_v7();
    let operation = Uuid::now_v7();
    assert_eq!(fixture.sql(source_name, &format!(
        "SELECT (stateknot.put_run_retention_policy('{tenant}', '{policy}', 0, 0)).revision"
    )).await.unwrap(), "1");
    assert_eq!(fixture.sql(source_name, &format!(
        "SELECT (stateknot.retire_run('{tenant}', '{run}', '{operation}', 1)).operation_id"
    )).await.unwrap(), operation.to_string());

    let backup = source
        .begin_retired_run_backup(&tenant, run, limit)
        .await
        .unwrap();
    let expected = backup.evidence().clone();
    assert_eq!(expected.checkpoints(), 1);
    assert_eq!(expected.journal_entries(), 3);
    let hold = Uuid::now_v7();
    fixture
        .sql(
            source_name,
            &format!("SELECT stateknot.place_run_legal_hold('{tenant}', '{run}', '{hold}')"),
        )
        .await
        .unwrap();
    assert!(matches!(
        source.verify_retired_run_backup(&expected, limit).await,
        Err(StoreError::RetiredRunBackupMismatch)
    ));

    let archive = fixture
        .command(
            "pg_dump",
            &[
                "--format=custom",
                "--no-password",
                "--no-owner",
                "--no-acl",
                "--username=postgres",
                "--dbname",
                source_name,
                "--snapshot",
                backup.snapshot_id(),
            ],
            Stdio::null(),
        )
        .await
        .unwrap();
    backup.finish().await.unwrap();
    source.close().await;
    assert!(archive.starts_with(b"PGDMP"));
    ExportedRunArchive {
        evidence: expected,
        bytes: archive,
        postgres_major,
    }
}

async fn download_archive_for_restore(
    fixture: &DockerPostgres,
    target_name: &str,
    archive: Vec<u8>,
) -> (Stdio, Digest, NonZeroU64) {
    let size = NonZeroU64::new(u64::try_from(archive.len()).unwrap()).unwrap();
    let digest = Digest::sha256(&archive);
    let length = size.to_string();
    let response = object_response("200 OK", &archive, &[("content-length", Some(&length))]);
    drop(archive);

    let staging = tempfile::tempdir().unwrap();
    let minimum = MINIMUM_RETENTION.parse().unwrap();
    let alternate =
        S3ArchiveVersion::new(KEY, VERSION_ID, size, Digest::sha256(b"altered manifest")).unwrap();
    let (origin, server) = serve_archive_once(response.clone()).await;
    let wrong_result = loopback_verifier(&origin, size)
        .download_for_restore(&alternate, minimum, staging.path())
        .await;
    let request = archive_request(server).await;
    check_archive_request(&request);
    assert!(
        matches!(wrong_result, Err(error) if error.kind() == ArtifactStoreErrorKind::Integrity)
    );
    assert!(staging.path().read_dir().unwrap().next().is_none());
    assert_eq!(
        fixture
            .sql(
                target_name,
                "SELECT pg_catalog.to_regnamespace('stateknot') IS NULL"
            )
            .await
            .unwrap(),
        "t"
    );

    let version = S3ArchiveVersion::new(KEY, VERSION_ID, size, digest).unwrap();
    let (origin, server) = serve_archive_once(response).await;
    let verified = loopback_verifier(&origin, size)
        .download_for_restore(&version, minimum, staging.path())
        .await;
    let request = archive_request(server).await;
    check_archive_request(&request);
    let (proof, input) = verified.unwrap().into_parts();
    assert_eq!(proof.version(), &version);
    assert!(staging.path().read_dir().unwrap().next().is_none());
    staging.close().unwrap();
    (input, digest, size)
}

async fn qualify_restore(
    fixture: &DockerPostgres,
    source_name: &str,
    target_name: &str,
) -> (u32, Digest, NonZeroU64) {
    let limit = NonZeroU32::new(64).unwrap();
    let ExportedRunArchive {
        evidence: expected,
        bytes,
        postgres_major,
    } = Box::pin(export_retired_run(fixture, source_name, limit)).await;
    let (input, digest, size) = download_archive_for_restore(fixture, target_name, bytes).await;
    fixture
        .command(
            "pg_restore",
            &[
                "--no-password",
                "--no-owner",
                "--no-acl",
                "--exit-on-error",
                "--single-transaction",
                "--username=postgres",
                "--dbname",
                target_name,
            ],
            input,
        )
        .await
        .unwrap();

    let target_url = fixture.database_url(target_name);
    let restored = PostgresStore::connect(target_url.as_str(), postgres_options())
        .await
        .unwrap();
    let manifest = serde_json::to_vec(&expected).unwrap();
    let evidence = serde_json::from_slice(&manifest).unwrap();
    restored
        .verify_retired_run_backup(&evidence, limit)
        .await
        .unwrap();
    let tenant = expected.tenant_id();
    let run = expected.run_id();
    let retained = restored
        .load_journal_page(tenant, run, None, JournalPageSize::new(4).unwrap())
        .await
        .unwrap();
    assert_eq!(
        retained.events().first().unwrap().head(),
        *expected.first_head()
    );
    assert_eq!(retained.next_cursor().as_ref(), Some(expected.last_head()));
    assert_eq!(fixture.sql(target_name, &format!(
        "SELECT count(*) FROM stateknot.run_legal_holds WHERE tenant_id = '{tenant}' AND run_id = '{run}'"
    )).await.unwrap(), "0");
    restored.close().await;
    (postgres_major, digest, size)
}

#[tokio::test]
async fn postgres_retired_run_restores_from_verified_archive_input() {
    let Some(fixture) = DockerPostgres::from_env() else {
        return;
    };
    let identifier = Uuid::now_v7().simple().to_string();
    let source = format!("verified_archive_source_{identifier}");
    let target = format!("verified_archive_target_{identifier}");
    let outcome = AssertUnwindSafe(async {
        fixture
            .sql("postgres", &format!("CREATE DATABASE {source}"))
            .await
            .unwrap();
        fixture
            .sql("postgres", &format!("CREATE DATABASE {target}"))
            .await
            .unwrap();
        Box::pin(qualify_restore(&fixture, &source, &target)).await
    })
    .catch_unwind()
    .await;
    let target_cleanup = fixture
        .sql("postgres", &format!("DROP DATABASE IF EXISTS {target}"))
        .await;
    let source_cleanup = fixture
        .sql("postgres", &format!("DROP DATABASE IF EXISTS {source}"))
        .await;
    if let Err(failure) = outcome {
        if target_cleanup.is_err() || source_cleanup.is_err() {
            eprintln!(
                "Archive restore fixture cleanup failed: target={target_cleanup:?}, source={source_cleanup:?}"
            );
        }
        resume_unwind(failure);
    }
    target_cleanup.unwrap();
    source_cleanup.unwrap();
    let (postgres_major, archive_digest, archive_size) = outcome.unwrap();
    println!(
        "\nSTATEKNOT_VERIFIED_ARCHIVE_RESTORE_EVIDENCE={}",
        json!({
            "profile": "retired-run-verified-archive-restore-v1",
            "postgres_major": postgres_major,
            "archive_sha256": archive_digest,
            "archive_bytes": archive_size.get(),
            "downloaded_stdin_restored": true,
            "exact_version_requested": true,
            "retirement_and_journal_verified": true,
            "late_hold_excluded": true,
            "wrong_digest_rejected_before_restore": true,
            "private_staging_unlinked": true,
            "fixture_cleaned": true,
        })
    );
}
