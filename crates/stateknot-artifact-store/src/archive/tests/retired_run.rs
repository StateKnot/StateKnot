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
use serde_json::{Value, json};
use stateknot_core::{
    AgentResultProvenance, ArtifactId, ArtifactIdentity, ArtifactModality, ArtifactName,
    ArtifactParents, ArtifactPresentation, ArtifactProvenance, ArtifactRef, ArtifactRepresentation,
    BoundedJson, BudgetUsage, ByteCount, CapabilityIdentity, CapabilityName, CapabilityReference,
    CheckpointId, CheckpointState, CheckpointWrite, CompiledGraph, ContentMetadata, ContentSource,
    Digest, EventId, Failure, FailureCategory, FailureCode, FailureId, FailureMessage,
    FailureOrigin, GraphExecutionLimits, GraphNode, GraphReducerReference, GraphRoutes,
    InvocationId, JournalAppend, JournalEventIntent, JournalEventKind, JournalExpectation,
    JournalPayload, NodeId, PrincipalIdentity, ReadyNodes, RetentionClass, RetryAdvice,
    RunCancellationRequest, RunId, RunStatus, RunTransition, SchemaReference, SecurityLabel,
    Superstep, TenantId, ThreadId, Timestamp, Version,
};
use stateknot_store_postgres::{
    ArtifactRegistration, ArtifactStorageLocator, JournalPageSize, PostgresStore,
    PostgresStoreOptions, PostgresTransportSecurity, RetiredRunArtifactInventory,
    RetiredRunBackupEvidence, RetiredRunBackupSnapshot, RunProjection, StoreError,
};
use uuid::Uuid;

use super::{
    ArtifactStoreErrorKind, KEY, MINIMUM_RETENTION, OWNER, S3ArchiveVersion, VERSION_ID,
    VerifiedS3ArchiveVersion, archive_request, loopback_verifier, object_response, request_header,
    serve_archive_many, serve_archive_once,
};
use crate::S3ArchivedArtifactBinding;

const REQUIRE_ENV: &str = "STATEKNOT_REQUIRE_ARCHIVE_RESTORE_TESTS";
const CONTAINER_ENV: &str = "STATEKNOT_TEST_POSTGRES_CONTAINER";
const DATABASE_ENV: &str = "STATEKNOT_TEST_DATABASE_URL";
const MAXIMUM_OUTPUT_BYTES: u64 = 4 * 1024 * 1024;
const COMMAND_TIMEOUT: Duration = Duration::from_secs(45);
const ARTIFACT_LIMIT: NonZeroU32 = NonZeroU32::new(3).unwrap();
const ARTIFACT_VERSION: &str = "fixture-artifact-version";
const PARENT_ARTIFACT_CONTENT: &[u8] = b"shared parent from another Run";
const FIRST_ARTIFACT_CONTENT: &[u8] = b"first selected artifact";
const SECOND_ARTIFACT_CONTENT: &[u8] = b"second selected artifact";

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
                    "--set=VERBOSITY=verbose",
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

async fn complete_run(store: &PostgresStore, tenant: &TenantId, run: RunId) -> EventId {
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
    terminal.journal_head().unwrap().event_id()
}

async fn register_fixture_artifact(
    store: &PostgresStore,
    tenant: &TenantId,
    run: RunId,
    event: EventId,
    content: &[u8],
    parents: ArtifactParents,
) -> ArtifactId {
    let artifact_id = ArtifactId::generate();
    let artifact = ArtifactRef::new(
        ArtifactIdentity::new(tenant.clone(), artifact_id),
        ArtifactPresentation::new(ArtifactName::new("fixture.bin").unwrap(), None),
        ArtifactRepresentation::new(
            "application/octet-stream".parse().unwrap(),
            ArtifactModality::Binary,
            ByteCount::new(u64::try_from(content.len()).unwrap()),
            Digest::sha256(content),
            None,
        )
        .unwrap(),
        ContentMetadata::untrusted(
            ContentSource::Artifact,
            SecurityLabel::new("external/a2a").unwrap(),
        ),
        RetentionClass::new("standard").unwrap(),
        ArtifactProvenance::new(
            capability("archive-restore-agent").owner().clone(),
            None,
            run,
            event,
        ),
        parents,
    )
    .unwrap();
    let locator = ArtifactStorageLocator::new(
        "archive-restore-fixture",
        format!("objects/{artifact_id}"),
        Some(ARTIFACT_VERSION.to_owned()),
        None,
    )
    .unwrap();
    store
        .register_artifact(ArtifactRegistration::new(
            Digest::sha256(artifact_id.as_uuid().as_bytes()),
            artifact,
            locator,
        ))
        .await
        .unwrap();
    artifact_id
}

async fn register_snapshot_artifacts(
    store: &PostgresStore,
    tenant: &TenantId,
    run: RunId,
    event: EventId,
) -> [(ArtifactId, &'static [u8]); 3] {
    let parent_run = RunId::generate();
    let parent_event = Box::pin(complete_run(store, tenant, parent_run)).await;
    let parent = register_fixture_artifact(
        store,
        tenant,
        parent_run,
        parent_event,
        PARENT_ARTIFACT_CONTENT,
        ArtifactParents::empty(),
    )
    .await;
    let first = register_fixture_artifact(
        store,
        tenant,
        run,
        event,
        FIRST_ARTIFACT_CONTENT,
        ArtifactParents::new([parent]).unwrap(),
    )
    .await;
    let second = register_fixture_artifact(
        store,
        tenant,
        run,
        event,
        SECOND_ARTIFACT_CONTENT,
        ArtifactParents::new([parent]).unwrap(),
    )
    .await;

    let other_tenant = TenantId::new(format!("archive-other-{}", Uuid::now_v7())).unwrap();
    let other_event = Box::pin(complete_run(store, &other_tenant, run)).await;
    register_fixture_artifact(
        store,
        &other_tenant,
        run,
        other_event,
        b"same Run identifier in another tenant",
        ArtifactParents::empty(),
    )
    .await;

    [
        (parent, PARENT_ARTIFACT_CONTENT),
        (first, FIRST_ARTIFACT_CONTENT),
        (second, SECOND_ARTIFACT_CONTENT),
    ]
}

fn check_archive_request(request: &str, key: &str, version_id: &str) {
    let mut parts = request.lines().next().unwrap().split_whitespace();
    assert_eq!(parts.next(), Some("GET"));
    let uri = reqwest::Url::parse(&format!("http://localhost{}", parts.next().unwrap())).unwrap();
    assert_eq!(uri.path(), format!("/{}/{key}", super::BUCKET));
    let mut versions = uri.query_pairs().filter(|(key, _)| key == "versionId");
    assert_eq!(
        versions.next().map(|(_, value)| value).as_deref(),
        Some(version_id)
    );
    assert!(versions.next().is_none());
    assert_eq!(
        request_header(request, "x-amz-expected-bucket-owner"),
        Some(OWNER)
    );
}

struct ExportedRunArchive {
    evidence: RetiredRunBackupEvidence,
    artifact_inventory: Option<RetiredRunArtifactInventory>,
    bytes: Vec<u8>,
    postgres_major: u32,
}

#[derive(Clone, Copy)]
enum SourceAfterSnapshot {
    LegalHold,
    Stable,
}

fn postgres_options() -> PostgresStoreOptions {
    PostgresStoreOptions::default()
        .with_transport_security(PostgresTransportSecurity::Disabled)
        .with_pool_size(1, 4)
        .with_transaction_timeouts(Duration::from_secs(5), Duration::from_secs(60))
}

async fn check_snapshot_artifact_inventory(
    source: &PostgresStore,
    backup: &mut RetiredRunBackupSnapshot<'_>,
    event: EventId,
    limit: NonZeroU32,
    mut source_artifacts: [(ArtifactId, &'static [u8]); 3],
) -> RetiredRunArtifactInventory {
    Box::pin(register_fixture_artifact(
        source,
        backup.evidence().tenant_id(),
        backup.evidence().run_id(),
        event,
        b"registered after the snapshot",
        ArtifactParents::empty(),
    ))
    .await;
    assert!(matches!(
        Box::pin(backup.artifact_inventory(NonZeroU32::new(2).unwrap())).await,
        Err(StoreError::RetiredRunBackupLimit)
    ));
    let inventory = Box::pin(backup.artifact_inventory(ARTIFACT_LIMIT))
        .await
        .unwrap();
    assert_eq!(inventory.backup_evidence(), backup.evidence());
    source_artifacts.sort_unstable_by_key(|(id, _)| *id);
    let observed: Vec<_> = inventory
        .objects()
        .iter()
        .map(|object| {
            (
                object.artifact_id(),
                object.byte_length(),
                object.content_digest(),
            )
        })
        .collect();
    let expected_objects: Vec<_> = source_artifacts
        .into_iter()
        .map(|(id, content)| {
            (
                id,
                u64::try_from(content.len()).unwrap(),
                Digest::sha256(content),
            )
        })
        .collect();
    assert_eq!(observed, expected_objects);
    assert!(matches!(
        Box::pin(source.verify_retired_run_artifact_inventory(
            &inventory,
            limit,
            NonZeroU32::new(4).unwrap(),
        ))
        .await,
        Err(StoreError::RetiredRunBackupMismatch)
    ));
    inventory
}

async fn export_retired_run(
    fixture: &DockerPostgres,
    source_name: &str,
    limit: NonZeroU32,
    source_after_snapshot: SourceAfterSnapshot,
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
    let event = Box::pin(complete_run(&source, &tenant, run)).await;
    let source_artifacts = if let SourceAfterSnapshot::Stable = source_after_snapshot {
        Some(Box::pin(register_snapshot_artifacts(&source, &tenant, run, event)).await)
    } else {
        None
    };

    let policy = Uuid::now_v7();
    let operation = Uuid::now_v7();
    assert_eq!(fixture.sql(source_name, &format!(
        "SELECT (stateknot.put_run_retention_policy('{tenant}', '{policy}', 0, 0)).revision"
    )).await.unwrap(), "1");
    assert_eq!(fixture.sql(source_name, &format!(
        "SELECT (stateknot.retire_run('{tenant}', '{run}', '{operation}', 1)).operation_id"
    )).await.unwrap(), operation.to_string());

    let mut backup = source
        .begin_retired_run_backup(&tenant, run, limit)
        .await
        .unwrap();
    let expected = backup.evidence().clone();
    assert_eq!(expected.retirement_operation_id(), operation.to_string());
    assert_eq!(expected.checkpoints(), 1);
    assert_eq!(expected.journal_entries(), 3);
    if let SourceAfterSnapshot::LegalHold = source_after_snapshot {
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
    }

    let artifact_inventory = match source_artifacts {
        Some(objects) => Some(
            Box::pin(check_snapshot_artifact_inventory(
                &source,
                &mut backup,
                event,
                limit,
                objects,
            ))
            .await,
        ),
        None => None,
    };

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
        artifact_inventory,
        bytes: archive,
        postgres_major,
    }
}

async fn download_archive_for_restore(
    fixture: &DockerPostgres,
    target_name: &str,
    archive: Vec<u8>,
    version_id: &str,
) -> (VerifiedS3ArchiveVersion, Stdio) {
    let size = NonZeroU64::new(u64::try_from(archive.len()).unwrap()).unwrap();
    let digest = Digest::sha256(&archive);
    let length = size.to_string();
    let response = object_response(
        "200 OK",
        &archive,
        &[
            ("content-length", Some(&length)),
            ("x-amz-version-id", Some(version_id)),
        ],
    );
    drop(archive);

    let staging = tempfile::tempdir().unwrap();
    let minimum = MINIMUM_RETENTION.parse().unwrap();
    let alternate =
        S3ArchiveVersion::new(KEY, version_id, size, Digest::sha256(b"altered manifest")).unwrap();
    let (origin, server) = serve_archive_once(response.clone()).await;
    let wrong_result = loopback_verifier(&origin, size)
        .download_for_restore(&alternate, minimum, staging.path())
        .await;
    let request = archive_request(server).await;
    check_archive_request(&request, KEY, version_id);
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

    let version = S3ArchiveVersion::new(KEY, version_id, size, digest).unwrap();
    let (origin, server) = serve_archive_once(response).await;
    let verified = loopback_verifier(&origin, size)
        .download_for_restore(&version, minimum, staging.path())
        .await;
    let request = archive_request(server).await;
    check_archive_request(&request, KEY, version_id);
    let (proof, input) = verified.unwrap().into_parts();
    assert_eq!(proof.version(), &version);
    assert!(staging.path().read_dir().unwrap().next().is_none());
    staging.close().unwrap();
    (proof, input)
}

fn archive_receipt_proof(
    evidence: &RetiredRunBackupEvidence,
    verified: &VerifiedS3ArchiveVersion,
    restored_at: Timestamp,
) -> Value {
    let object = verified.version();
    let backup_evidence = serde_json::to_vec(evidence).unwrap();
    let minimum: Timestamp = MINIMUM_RETENTION.parse().unwrap();
    assert!(verified.verified_at() <= restored_at);
    assert!(restored_at < minimum && minimum <= verified.retain_until());
    let mut proof = json!({
        "backup_evidence_sha256": Digest::sha256(backup_evidence),
        "bucket": verified.bucket(),
        "bucket_owner": verified.expected_bucket_owner(),
        "key": object.key(),
        "version_id": object.version_id(),
        "byte_length": object.length().get(),
        "object_sha256": object.digest(),
        "kms_key_arn": verified.kms_key_arn(),
        "verified_at": verified.verified_at(),
        "retention_required_until": minimum,
        "retain_until": verified.retain_until(),
    });
    // The fixture supplies the trusted manifest from the exact source snapshot
    // and verified object. The later restore observation is recorded separately.
    let manifest = serde_json::to_vec(&json!({
        "source_backup": evidence,
        "archive": &proof,
    }))
    .unwrap();
    proof["manifest_sha256"] = json!(Digest::sha256(manifest));
    proof["restored_at"] = json!(restored_at);
    proof
}

async fn check_source_archive_receipt(
    fixture: &DockerPostgres,
    source_name: &str,
    evidence: &RetiredRunBackupEvidence,
    verified: &VerifiedS3ArchiveVersion,
    limit: NonZeroU32,
    source_after_snapshot: SourceAfterSnapshot,
) {
    let db_utc = fixture
        .sql(
            source_name,
            r#"SELECT pg_catalog.to_char(pg_catalog.clock_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD"T"HH24:MI:SS.US"Z"')"#,
        )
        .await
        .unwrap();
    let restored_at: Timestamp = db_utc.parse().unwrap();
    assert_eq!(db_utc, restored_at.to_string());
    let proof = archive_receipt_proof(evidence, verified, restored_at);
    let encoded = serde_json::to_string(&proof).unwrap();
    assert!(!encoded.contains("$archive_proof$"));

    let tenant = evidence.tenant_id();
    let run = evidence.run_id();
    let operation = Uuid::now_v7();
    let retirement = Uuid::parse_str(evidence.retirement_operation_id()).unwrap();
    let authority = evidence.authority_digest().to_string();
    let authority_hex = authority.strip_prefix("sha256:").unwrap();
    let sql = format!(
        r"SELECT pg_catalog.to_jsonb(stateknot.record_run_archive(
           '{tenant}', '{run}', '{operation}', '{retirement}',
           pg_catalog.decode('{authority_hex}', 'hex'), {limit},
           $archive_proof${encoded}$archive_proof$::jsonb))"
    );
    let getter = format!(
        "SELECT pg_catalog.to_jsonb(receipt)
         FROM stateknot.get_run_archive_receipt('{tenant}', '{operation}') receipt"
    );
    match source_after_snapshot {
        SourceAfterSnapshot::LegalHold => {
            let error = fixture
                .sql(source_name, &sql)
                .await
                .expect_err("a successful isolated restore cannot bypass a current source hold");
            assert!(
                error.contains("55000: Run archive is blocked by a hold or unresolved dependency"),
                "{error}"
            );
            assert!(fixture.sql(source_name, &getter).await.unwrap().is_empty());
        }
        SourceAfterSnapshot::Stable => {
            let recorded: Value =
                serde_json::from_str(&fixture.sql(source_name, &sql).await.unwrap()).unwrap();
            let read_back: Value =
                serde_json::from_str(&fixture.sql(source_name, &getter).await.unwrap()).unwrap();
            assert_eq!(read_back, recorded);
            assert_eq!(recorded["tenant_id"], tenant.as_str());
            assert_eq!(recorded["run_id"], run.to_string());
            assert_eq!(recorded["operation_id"], operation.to_string());
            assert_eq!(recorded["retirement_operation_id"], retirement.to_string());
            assert_eq!(
                recorded["source_authority_digest"],
                format!("\\x{authority_hex}")
            );
            assert_eq!(recorded["policy_revision"], 1);
            assert_eq!(recorded["recorded_by"], "postgres");
            assert_eq!(recorded["proof"], proof);
        }
    }
}

async fn verify_archived_artifact_versions(inventory: &RetiredRunArtifactInventory) {
    let objects: &[_; 3] = inventory.objects().try_into().unwrap();
    let keys = objects
        .each_ref()
        .map(|object| format!("artifacts/{}", object.artifact_id()));
    let versions = objects
        .each_ref()
        .map(|object| format!("{VERSION_ID}{}", object.artifact_id()));
    let bindings: [_; 3] = std::array::from_fn(|index| {
        S3ArchivedArtifactBinding::new(objects[index].artifact_id(), &keys[index], &versions[index])
            .unwrap()
    });
    let responses: [_; 3] = std::array::from_fn(|index| {
        let body = [
            PARENT_ARTIFACT_CONTENT,
            FIRST_ARTIFACT_CONTENT,
            SECOND_ARTIFACT_CONTENT,
        ]
        .into_iter()
        .find(|content| Digest::sha256(content) == objects[index].content_digest())
        .unwrap();
        object_response(
            "200 OK",
            body,
            &[
                ("content-length", Some(&body.len().to_string())),
                ("x-amz-version-id", Some(&versions[index])),
            ],
        )
    });
    let (origin, server) = serve_archive_many(responses).await;
    let verifier = loopback_verifier(&origin, NonZeroU64::new(1024).unwrap());
    let observed = Box::pin(verifier.verify_artifact_inventory(
        inventory,
        &bindings,
        MINIMUM_RETENTION.parse().unwrap(),
    ))
    .await;
    let requests = archive_request(server).await;
    let observed = observed.unwrap();
    assert_eq!(observed.bucket(), super::BUCKET);
    assert_eq!(observed.expected_bucket_owner(), OWNER);
    assert_eq!(observed.kms_key_arn(), super::KMS_KEY);
    assert_eq!(requests.len(), bindings.len());
    for (index, request) in requests.iter().enumerate() {
        check_archive_request(request, &keys[index], &versions[index]);
    }
}

async fn verify_restored_artifact_inventory(
    fixture: &DockerPostgres,
    target_name: &str,
    restored: &PostgresStore,
    inventory: &RetiredRunArtifactInventory,
    limit: NonZeroU32,
) {
    let authenticated = serde_json::to_vec(inventory).unwrap();
    let inventory: RetiredRunArtifactInventory = serde_json::from_slice(&authenticated).unwrap();
    let mut oversized: Value = serde_json::from_slice(&authenticated).unwrap();
    let record = oversized["objects"][0].clone();
    let count = usize::try_from(RetiredRunArtifactInventory::MAX_OBJECTS).unwrap() + 1;
    oversized["objects"] = Value::Array(vec![record; count]);
    assert!(serde_json::from_value::<RetiredRunArtifactInventory>(oversized).is_err());
    Box::pin(restored.verify_retired_run_artifact_inventory(&inventory, limit, ARTIFACT_LIMIT))
        .await
        .unwrap();
    Box::pin(verify_archived_artifact_versions(&inventory)).await;

    let tenant = inventory.backup_evidence().tenant_id();
    let child = inventory
        .objects()
        .iter()
        .find(|object| object.content_digest() == Digest::sha256(FIRST_ARTIFACT_CONTENT))
        .unwrap()
        .artifact_id();
    let version_update = |version: &str| {
        format!(
            "UPDATE stateknot.artifacts SET object_version = '{version}'
             WHERE tenant_id = '{tenant}' AND artifact_id = '{child}'
             RETURNING artifact_id"
        )
    };
    assert_eq!(
        fixture
            .sql(target_name, &version_update("tampered-version"))
            .await
            .unwrap(),
        child.to_string()
    );
    assert!(matches!(
        Box::pin(restored.verify_retired_run_artifact_inventory(&inventory, limit, ARTIFACT_LIMIT))
            .await,
        Err(StoreError::RetiredRunBackupMismatch)
    ));
    assert_eq!(
        fixture
            .sql(target_name, &version_update(ARTIFACT_VERSION))
            .await
            .unwrap(),
        child.to_string()
    );

    let edge = fixture
        .sql(
            target_name,
            &format!(
                "DELETE FROM stateknot.artifact_parents
                 WHERE tenant_id = '{tenant}' AND artifact_id = '{child}'
                 RETURNING parent_artifact_id"
            ),
        )
        .await
        .unwrap();
    Uuid::parse_str(&edge).unwrap();
    let error =
        Box::pin(restored.verify_retired_run_artifact_inventory(&inventory, limit, ARTIFACT_LIMIT))
            .await
            .unwrap_err();
    assert_eq!(error.corrupt_record(), Some("artifact parent projection"));

    let removed = fixture
        .sql(
            target_name,
            &format!(
                "DELETE FROM stateknot.artifacts
                 WHERE tenant_id = '{tenant}' AND artifact_id = '{child}'
                 RETURNING artifact_id"
            ),
        )
        .await
        .unwrap();
    assert_eq!(removed, child.to_string());
    assert!(matches!(
        Box::pin(restored.verify_retired_run_artifact_inventory(&inventory, limit, ARTIFACT_LIMIT))
            .await,
        Err(StoreError::RetiredRunBackupMismatch)
    ));
}

async fn qualify_restore(
    fixture: &DockerPostgres,
    source_name: &str,
    target_name: &str,
    source_after_snapshot: SourceAfterSnapshot,
) -> (u32, Digest, NonZeroU64) {
    let limit = NonZeroU32::new(64).unwrap();
    let ExportedRunArchive {
        evidence: expected,
        artifact_inventory,
        bytes,
        postgres_major,
    } = Box::pin(export_retired_run(
        fixture,
        source_name,
        limit,
        source_after_snapshot,
    ))
    .await;
    let version_id = format!("{VERSION_ID}{}", expected.retirement_operation_id());
    let (verified, input) =
        download_archive_for_restore(fixture, target_name, bytes, &version_id).await;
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
    if let SourceAfterSnapshot::Stable = source_after_snapshot {
        Box::pin(verify_restored_artifact_inventory(
            fixture,
            target_name,
            &restored,
            artifact_inventory
                .as_ref()
                .expect("stable archive must carry Artifact inventory"),
            limit,
        ))
        .await;
    }

    restored.close().await;
    check_source_archive_receipt(
        fixture,
        source_name,
        &expected,
        &verified,
        limit,
        source_after_snapshot,
    )
    .await;
    (
        postgres_major,
        verified.version().digest(),
        verified.version().length(),
    )
}

#[tokio::test]
async fn postgres_retired_run_restores_from_verified_archive_input() {
    let Some(fixture) = DockerPostgres::from_env() else {
        return;
    };
    let identifier = Uuid::now_v7().simple().to_string();
    let source = format!("verified_archive_source_{identifier}");
    let target = format!("verified_archive_target_{identifier}");
    let stable_target = format!("verified_archive_stable_{identifier}");
    let outcome = AssertUnwindSafe(async {
        fixture
            .sql("postgres", &format!("CREATE DATABASE {source}"))
            .await
            .unwrap();
        fixture
            .sql("postgres", &format!("CREATE DATABASE {target}"))
            .await
            .unwrap();
        let late_hold = Box::pin(qualify_restore(
            &fixture,
            &source,
            &target,
            SourceAfterSnapshot::LegalHold,
        ))
        .await;
        fixture
            .sql("postgres", &format!("CREATE DATABASE {stable_target}"))
            .await
            .unwrap();
        let stable = Box::pin(qualify_restore(
            &fixture,
            &source,
            &stable_target,
            SourceAfterSnapshot::Stable,
        ))
        .await;
        assert_eq!(late_hold.0, stable.0);
        assert_ne!(late_hold.1, stable.1);
        (late_hold, stable)
    })
    .catch_unwind()
    .await;
    let mut cleanup_errors = Vec::new();
    for database in [&stable_target, &target, &source] {
        if let Err(error) = fixture
            .sql("postgres", &format!("DROP DATABASE IF EXISTS {database}"))
            .await
        {
            cleanup_errors.push(error);
        }
    }
    if let Err(failure) = outcome {
        if !cleanup_errors.is_empty() {
            eprintln!("Archive restore fixture cleanup failed: {cleanup_errors:?}");
        }
        resume_unwind(failure);
    }
    assert!(cleanup_errors.is_empty(), "{cleanup_errors:?}");
    let ((postgres_major, archive_digest, archive_size), (_, receipt_digest, receipt_size)) =
        outcome.unwrap();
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
            "source_archive_receipt_committed": true,
            "artifact_registry_snapshot_and_parent_closure_verified": true,
            "artifact_archive_exact_versions_verified": true,
            "receipt_archive_sha256": receipt_digest,
            "receipt_archive_bytes": receipt_size.get(),
            "stale_source_archive_receipt_rejected": true,
            "fixture_cleaned": true,
        })
    );
}
