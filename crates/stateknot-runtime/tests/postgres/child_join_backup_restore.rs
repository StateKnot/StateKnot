// Copyright 2026 StateKnot contributors
// SPDX-License-Identifier: Apache-2.0

//! Restore a consumed child Join and one tenant's retired, waiting and active Runs.

use super::*;
use crate::{commit_proxy::loopback_target, root_driver_recovery::ApprovalRecovery};
use sqlx_core::{connection::ConnectOptions, query::query, query_scalar::query_scalar};
use sqlx_postgres::{PgConnectOptions, PgPool, PgPoolOptions};
use stateknot_core::ChildRunKey;
use stateknot_store_postgres::{JournalPage, RetiredRunBackupEvidence};
use std::{
    io::Write,
    num::NonZeroU32,
    process::{Command, Stdio},
};

const CONTAINER_ENV: &str = "STATEKNOT_TEST_POSTGRES_CONTAINER";
const REQUIRE_ENV: &str = "STATEKNOT_REQUIRE_BACKUP_RESTORE_TESTS";

#[derive(Debug, PartialEq)]
pub(super) struct Snapshot {
    parent: Value,
    child: Value,
    ownership: Value,
    account: Value,
    join: Value,
    attempt: Value,
    result: Value,
    checkpoint: Checkpoint,
    parent_journal: JournalPage,
    child_journal: JournalPage,
}

async fn journal(store: &PostgresStore, tenant: &TenantId, run: RunId) -> JournalPage {
    let page = store
        .load_journal_page(tenant, run, None, JournalPageSize::new(100).unwrap())
        .await
        .unwrap();
    assert!(!page.has_more(), "backup fixture journal must be complete");
    page
}

pub(super) async fn snapshot(
    store: &PostgresStore,
    key: &ChildRunKey,
    attempt_id: AttemptId,
) -> Snapshot {
    let owned = store.load_child_run(key).await.unwrap();
    let child_id = owned.child().admission().intent().provenance().run_id();
    let parent = store
        .load_run(key.tenant_id(), key.parent_run_id())
        .await
        .unwrap();
    let child = store.load_run(key.tenant_id(), child_id).await.unwrap();
    let join = store.load_child_join(key.parent()).await.unwrap().unwrap();
    let attempt = store
        .load_node_attempt(key.tenant_id(), &key.parent_run_id(), attempt_id)
        .await
        .unwrap();
    let result = store.load_pending_node_result(key.parent()).await.unwrap();
    let checkpoint = store
        .load_current_checkpoint(key.tenant_id(), key.parent_run_id())
        .await
        .unwrap()
        .unwrap();
    Snapshot {
        parent: json!({
            "lifecycle": parent.lifecycle(),
            "journal_head": parent.journal_head(),
            "lease": parent.lease(),
            "checkpoint": parent.checkpoint().map(|pointer| json!({
                "id": pointer.checkpoint_id(),
                "superstep": pointer.superstep().get(),
                "digest": pointer.digest()
            }))
        }),
        child: json!({
            "lifecycle": child.lifecycle(),
            "journal_head": child.journal_head(),
            "lease": child.lease()
        }),
        ownership: json!({
            "intent": owned.intent(),
            "spawn": owned.spawn().head(),
            "ancestors": owned.ancestors(),
            "settlement": owned.settlement()
        }),
        account: serde_json::to_value(
            store
                .load_child_budget_account(key.tenant_id(), key.parent_run_id())
                .await
                .unwrap(),
        )
        .unwrap(),
        join: json!({
            "request": join.request(),
            "head": join.head(),
            "consumed": join.consumed()
        }),
        attempt: json!(attempt),
        result: json!(result),
        checkpoint,
        parent_journal: journal(store, key.tenant_id(), key.parent_run_id()).await,
        child_journal: journal(store, key.tenant_id(), child_id).await,
    }
}

fn require_container() -> Option<String> {
    let container = match std::env::var(CONTAINER_ENV) {
        Ok(value) => value,
        Err(std::env::VarError::NotPresent) if std::env::var_os(REQUIRE_ENV).is_none() => {
            return None;
        }
        Err(error) => panic!("mandatory PostgreSQL container is missing: {error}"),
    };
    assert!(
        !container.is_empty()
            && container.len() <= 64
            && container
                .bytes()
                .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'_' | b'-' | b'.'))
            && container.as_bytes()[0].is_ascii_alphanumeric(),
        "qualification container identity is invalid"
    );
    Some(container)
}

fn dump(container: &str, database: &str, snapshot: &str) -> Vec<u8> {
    let output = Command::new("docker")
        .args([
            "exec",
            container,
            "pg_dump",
            "--format=custom",
            &format!("--snapshot={snapshot}"),
            "--no-owner",
            "--no-acl",
            "--username=postgres",
            "--dbname",
            database,
        ])
        .output()
        .expect("pinned PostgreSQL image must provide pg_dump");
    assert!(
        output.status.success(),
        "pg_dump failed: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    assert!(!output.stdout.is_empty() && output.stdout.len() < 100 * 1024 * 1024);
    output.stdout
}

fn restore(container: &str, database: &str, archive: &[u8]) {
    let mut process = Command::new("docker")
        .args([
            "exec",
            "-i",
            container,
            "pg_restore",
            "--no-owner",
            "--no-acl",
            "--exit-on-error",
            "--single-transaction",
            "--username=postgres",
            "--dbname",
            database,
        ])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("pinned PostgreSQL image must provide pg_restore");
    process.stdin.take().unwrap().write_all(archive).unwrap();
    let output = process.wait_with_output().unwrap();
    assert!(
        output.status.success(),
        "pg_restore failed: {}",
        String::from_utf8_lossy(&output.stderr)
    );
}

fn database_url(options: &PgConnectOptions, name: &str) -> String {
    options.clone().database(name).to_url_lossy().to_string()
}

async fn create_database(pool: &sqlx_postgres::PgPool, name: &str) {
    query(&format!("CREATE DATABASE \"{name}\""))
        .execute(pool)
        .await
        .unwrap();
}

async fn drop_database(pool: &PgPool, name: &str) {
    let open_transaction: bool = query_scalar(
        "SELECT EXISTS (
             SELECT FROM pg_stat_activity WHERE datname=$1 AND xact_start IS NOT NULL
               AND backend_type='client backend'
         )",
    )
    .bind(name)
    .fetch_one(pool)
    .await
    .unwrap();
    assert!(
        !open_transaction,
        "isolated backup fixture left a transaction open"
    );
    // The names are generated by this fixture and every owned pool has closed.
    // Terminate any remaining idle backend before removing the disposable database.
    query(&format!("DROP DATABASE \"{name}\" WITH (FORCE)"))
        .execute(pool)
        .await
        .unwrap();
}

pub(super) async fn prepare_consumed_join(
    source: &PostgresStore,
    name: &str,
) -> (ChildRunKey, AttemptId) {
    let (value, request, child_id) = setup_join(source, name).await;
    let key = value.intent.key().clone();
    let activation = request.activation();
    source
        .register_child_join(
            request.clone(),
            &value.node,
            parent_append(&value, "child-join-registered"),
        )
        .await
        .unwrap();
    settle(source, &value, child_id).await;
    let published = source
        .publish_child_join(&request, publish_append(source, &request).await)
        .await
        .unwrap();
    let fence = source
        .claim_lease(
            activation.tenant_id(),
            activation.run_id(),
            AttemptId::generate(),
        )
        .await
        .unwrap()
        .lease()
        .fence()
        .clone();
    let run = source
        .load_run(activation.tenant_id(), activation.run_id())
        .await
        .unwrap();
    let started = source
        .start_node_attempt(
            worker_append(
                activation.tenant_id().clone(),
                activation.run_id(),
                EventId::generate(),
                run.journal_head().unwrap().clone(),
                fence.clone(),
            ),
            activation.clone(),
            AttemptId::generate(),
        )
        .await
        .unwrap();
    let NodeAttemptCommitOutcome::Committed { attempt, .. } = started else {
        panic!("fresh node attempt required");
    };
    let intent = PendingNodeResultIntent::new(
        activation.clone(),
        NodeStateChange::Unchanged,
        NodeControl::Continue,
        NodeInvocationBindings::empty(),
    )
    .unwrap()
    .with_child_join(published.record().head().unwrap().clone())
    .unwrap();
    source
        .succeed_node_attempt(
            worker_append(
                activation.tenant_id().clone(),
                activation.run_id(),
                EventId::generate(),
                attempt.start().journal_head().clone(),
                fence,
            ),
            &attempt.start().head(),
            intent,
            BudgetUsage::zero(),
        )
        .await
        .unwrap();
    (key, attempt.start().attempt_id())
}

pub(super) async fn replay_consumed_join(restored: &PostgresStore, key: &ChildRunKey) {
    let owned = restored.load_child_run(key).await.unwrap();
    let rebuilt = declared_parent(&driver_fixture(), owned.intent().child().descriptor());
    let run = restored
        .load_run(key.tenant_id(), key.parent_run_id())
        .await
        .unwrap();
    let resumed = DurableGraphDriver::new(
        restored.clone(),
        rebuilt.registry.clone(),
        DurableGraphDriverOptions::default(),
    )
    .unwrap()
    .drive(
        run.lease().unwrap().fence().clone(),
        CancellationSignal::never(),
    )
    .await
    .unwrap();
    assert!(matches!(
        resumed.outcome(),
        GraphDriveOutcome::LifecycleBarrierReady(_)
    ));
    assert_eq!(rebuilt.first_calls.load(Ordering::SeqCst), 0);
    assert_eq!(rebuilt.second_calls.load(Ordering::SeqCst), 1);
    assert!(
        restored
            .load_current_checkpoint(key.tenant_id(), key.parent_run_id())
            .await
            .unwrap()
            .unwrap()
            .superstep()
            .get()
            > 0
    );
}

async fn mark_run_retired(admin: &PgPool, tenant: &TenantId, run: RunId, protected: [RunId; 2]) {
    let policy_revision: i64 = query_scalar(
        "SELECT policy.revision FROM stateknot.put_run_retention_policy($1,$2,0,0) policy",
    )
    .bind(tenant.as_str())
    .bind(uuid::Uuid::now_v7())
    .fetch_one(admin)
    .await
    .unwrap();
    assert_eq!(policy_revision, 1);
    let operation = uuid::Uuid::now_v7();
    let recorded_operation: uuid::Uuid =
        query_scalar("SELECT receipt.operation_id FROM stateknot.retire_run($1,$2,$3,$4) receipt")
            .bind(tenant.as_str())
            .bind(*run.as_uuid())
            .bind(operation)
            .bind(policy_revision)
            .fetch_one(admin)
            .await
            .unwrap();
    assert_eq!(recorded_operation, operation);
    for other in protected {
        let error = query("SELECT * FROM stateknot.retire_run($1,$2,$3,$4)")
            .bind(tenant.as_str())
            .bind(*other.as_uuid())
            .bind(uuid::Uuid::now_v7())
            .bind(policy_revision)
            .execute(admin)
            .await
            .unwrap_err();
        assert_eq!(
            error.as_database_error().unwrap().code().as_deref(),
            Some("55000")
        );
    }
}

async fn place_late_hold(admin: &PgPool, tenant: &TenantId, run: RunId) {
    let hold = uuid::Uuid::now_v7();
    let recorded_hold: uuid::Uuid = tokio::time::timeout(
        Duration::from_secs(10),
        query_scalar(
            "SELECT receipt.hold_id FROM stateknot.place_run_legal_hold($1,$2,$3) receipt",
        )
        .bind(tenant.as_str())
        .bind(*run.as_uuid())
        .bind(hold)
        .fetch_one(admin),
    )
    .await
    .expect("exported read-only snapshot must allow an independent hold commit")
    .unwrap();
    assert_eq!(recorded_hold, hold);
    assert_eq!(legal_hold_count(admin, tenant, run).await, 1);
}

async fn legal_hold_count(admin: &PgPool, tenant: &TenantId, run: RunId) -> i64 {
    query_scalar(
        "SELECT count(*) FROM stateknot.run_legal_holds WHERE tenant_id = $1 AND run_id = $2",
    )
    .bind(tenant.as_str())
    .bind(*run.as_uuid())
    .fetch_one(admin)
    .await
    .unwrap()
}

async fn verify_retired_restore(
    restored: &PostgresStore,
    expected: &RetiredRunBackupEvidence,
    original_journal: &JournalPage,
    maximum_records: NonZeroU32,
) {
    restored
        .verify_retired_run_backup(expected, maximum_records)
        .await
        .unwrap();
    assert_eq!(
        journal(restored, expected.tenant_id(), expected.run_id()).await,
        *original_journal
    );
    let mut serialized = serde_json::to_value(expected).unwrap();
    serialized["authority_digest"] = json!(Digest::sha256(b"incorrect retirement evidence"));
    let altered: RetiredRunBackupEvidence = serde_json::from_value(serialized.clone()).unwrap();
    assert!(matches!(
        restored
            .verify_retired_run_backup(&altered, maximum_records)
            .await,
        Err(StoreError::RetiredRunBackupMismatch)
    ));
    assert!(
        serialized
            .as_object_mut()
            .unwrap()
            .remove("authority_digest")
            .is_some()
    );
    assert!(serde_json::from_value::<RetiredRunBackupEvidence>(serialized).is_err());
}

#[tokio::test]
#[allow(clippy::too_many_lines)]
async fn consumed_child_join_survives_isolated_backup_restore() {
    let _guard = DATABASE_TEST_MUTEX.lock().await;
    let Some(container) = require_container() else {
        return;
    };
    let base: PgConnectOptions = std::env::var(DATABASE_URL_ENV)
        .expect("backup/restore qualification requires PostgreSQL")
        .parse()
        .unwrap();
    let _ = loopback_target(&base);
    let pool = sql_pool().await;
    let version: String = query_scalar("SHOW server_version")
        .fetch_one(&pool)
        .await
        .unwrap();
    let identity = uuid::Uuid::now_v7().simple().to_string();
    let source_name = format!("stateknot_restore_source_{identity}");
    let target_name = format!("stateknot_restore_target_{identity}");
    create_database(&pool, &source_name).await;
    create_database(&pool, &target_name).await;
    let source_url = database_url(&base, &source_name);
    let target_url = database_url(&base, &target_name);
    let options = PostgresStoreOptions::default()
        .with_transport_security(PostgresTransportSecurity::Disabled)
        .with_pool_size(1, 8)
        .with_acquire_timeout(Duration::from_secs(30))
        .with_transaction_timeouts(Duration::from_secs(5), Duration::from_secs(20))
        .with_lease_timing(Duration::from_secs(5 * 60), Duration::from_secs(5 * 60));
    PostgresStore::migrate_database(&source_url, options.clone())
        .await
        .unwrap();
    let source = PostgresStore::connect(&source_url, options.clone())
        .await
        .unwrap();
    let (key, attempt_id) =
        Box::pin(prepare_consumed_join(&source, "backup-restore-child-join")).await;
    let before = Box::pin(snapshot(&source, &key, attempt_id)).await;
    assert!(!before.join["consumed"].is_null());
    assert!(!before.result.is_null());

    let source_admin = PgPoolOptions::new()
        .max_connections(1)
        .connect(&source_url)
        .await
        .unwrap();
    let (tenant_id, run_id) = Box::pin(crate::ordinary_root::qualify_trusted_graph_with_store(
        &source,
        "backup-restore-retired-run",
    ))
    .await;
    let waiting = Box::pin(ApprovalRecovery::park(&source, &tenant_id)).await;
    assert_ne!(waiting.run_id(), run_id);
    let mut active = Box::pin(ApprovalRecovery::park(&source, &tenant_id)).await;
    assert_ne!(active.run_id(), waiting.run_id());
    assert_ne!(active.run_id(), run_id);
    Box::pin(active.approve(&source, &tenant_id)).await;
    let waiting_journal = journal(&source, &tenant_id, waiting.run_id()).await;
    let active_journal = journal(&source, &tenant_id, active.run_id()).await;
    let original_journal = journal(&source, &tenant_id, run_id).await;
    let maximum_records = NonZeroU32::new(100).unwrap();
    assert!(matches!(
        source
            .begin_retired_run_backup(&tenant_id, run_id, maximum_records)
            .await,
        Err(StoreError::RetiredRunBackupUnavailable)
    ));
    mark_run_retired(
        &source_admin,
        &tenant_id,
        run_id,
        [waiting.run_id(), active.run_id()],
    )
    .await;
    assert!(matches!(
        source
            .begin_retired_run_backup(
                &tenant("unrelated-retirement-tenant"),
                run_id,
                maximum_records
            )
            .await,
        Err(StoreError::RetiredRunBackupUnavailable)
    ));
    assert!(matches!(
        source
            .begin_retired_run_backup(&tenant_id, run_id, NonZeroU32::MIN)
            .await,
        Err(StoreError::RetiredRunBackupLimit)
    ));

    let exported = source
        .begin_retired_run_backup(&tenant_id, run_id, maximum_records)
        .await
        .unwrap();
    let retired_evidence = exported.evidence().clone();
    assert_eq!(retired_evidence.tenant_id(), &tenant_id);
    assert_eq!(retired_evidence.run_id(), run_id);
    assert_eq!(
        retired_evidence.first_head(),
        &original_journal.events().first().unwrap().head()
    );
    assert_eq!(
        retired_evidence.last_head(),
        &original_journal.next_cursor().unwrap()
    );
    // The later commit distinguishes the imported dump from a fresh live snapshot.
    place_late_hold(&source_admin, &tenant_id, run_id).await;
    assert!(matches!(
        source
            .verify_retired_run_backup(&retired_evidence, maximum_records)
            .await,
        Err(StoreError::RetiredRunBackupMismatch)
    ));
    let archive = dump(&container, &source_name, exported.snapshot_id());
    exported.finish().await.unwrap();
    source_admin.close().await;
    source.close().await;

    let archive_digest = Digest::sha256(&archive);
    restore(&container, &target_name, &archive);
    let restored = PostgresStore::connect(&target_url, options).await.unwrap();
    let after = Box::pin(snapshot(&restored, &key, attempt_id)).await;
    assert_eq!(after, before, "restored durable Join evidence changed");
    assert!(matches!(
        restored
            .load_run(&tenant("unrelated-restore-tenant"), key.parent_run_id())
            .await,
        Err(StoreError::RunNotFound)
    ));
    Box::pin(replay_consumed_join(&restored, &key)).await;
    assert_eq!(
        journal(&restored, &tenant_id, waiting.run_id()).await,
        waiting_journal
    );
    Box::pin(waiting.resume(&restored, &tenant_id)).await;
    assert_eq!(
        journal(&restored, &tenant_id, active.run_id()).await,
        active_journal
    );
    Box::pin(active.resume(&restored, &tenant_id)).await;
    Box::pin(verify_retired_restore(
        &restored,
        &retired_evidence,
        &original_journal,
        maximum_records,
    ))
    .await;
    let restored_admin = PgPoolOptions::new()
        .max_connections(1)
        .connect(&target_url)
        .await
        .unwrap();
    assert_eq!(
        legal_hold_count(&restored_admin, &tenant_id, run_id).await,
        0
    );
    restored_admin.close().await;
    restored.close().await;
    drop_database(&pool, &target_name).await;
    drop_database(&pool, &source_name).await;
    pool.close().await;
    println!(
        "\nSTATEKNOT_CHILD_JOIN_BACKUP_RESTORE_EVIDENCE={}",
        json!({
            "profile": "child-join-logical-restore-v1",
            "source_isolated": true,
            "restore_isolated": true,
            "archive_sha256": archive_digest,
            "archive_bytes": archive.len(),
            "schema_verified": true,
            "exact_durable_snapshot_verified": true,
            "cross_tenant_refusal_verified": true,
            "noninitial_replay_verified": true,
            "invariants": "passed",
            "postgres": version,
            "os": std::env::consts::OS,
            "arch": std::env::consts::ARCH
        })
    );
    println!(
        "\nSTATEKNOT_RETIRED_RUN_BACKUP_RESTORE_EVIDENCE={}",
        json!({
            "profile": "retired-run-postgresql-logical-restore-v1",
            "database_dump_sha256": archive_digest,
            "database_dump_bytes": archive.len(),
            "recorded_journal_restored": true,
            "exported_snapshot_verified": true,
            "later_legal_hold_excluded": true,
            "invalid_evidence_rejected": true,
            "same_tenant_wait_checkpoint_and_interrupt_restored": true,
            "same_tenant_wait_driver_resumed": true,
            "nonterminal_retirement_rejected": true,
            "same_tenant_active_driver_resumed": true,
            "postgres": version
        })
    );
}
