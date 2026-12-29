// Copyright 2026 StateKnot contributors
// SPDX-License-Identifier: Apache-2.0

use super::*;
use std::collections::BTreeSet;

const NAMESPACE: &str = "artifact-sweep";
const OTHER_NAMESPACE: &str = "artifact-sweep-other";
const HISTORICAL_PUBLICATION: &str =
    include_str!("../../../../stateknot-store-postgres/migrations/0043_artifact_publications.sql");

const HISTORICAL_RETENTION_OPERATION: &str =
    include_str!("../../../../stateknot-store-postgres/migrations/0042_run_archive_receipts.sql");

type Cursor = (String, uuid::Uuid, uuid::Uuid, String);
type PgError = sqlx_core::error::Error;

pub(super) async fn rewind(
    tx: &mut sqlx_core::transaction::Transaction<'_, sqlx_postgres::Postgres>,
) {
    let dispatches: i64 =
        query_scalar("SELECT count(*) FROM stateknot.artifact_publication_delete_dispatches")
            .fetch_one(&mut **tx)
            .await
            .unwrap();
    assert_eq!(
        dispatches, 0,
        "historical fixture must preserve dispatch evidence"
    );
    let (_, historical) = HISTORICAL_RETENTION_OPERATION
        .split_once("CREATE OR REPLACE FUNCTION stateknot.require_new_run_retention_operation(")
        .unwrap();
    let (definition, _) = historical
        .split_once("CREATE FUNCTION stateknot.parse_run_archive_timestamp(")
        .unwrap();
    raw_sql(&format!(
        "CREATE OR REPLACE FUNCTION stateknot.require_new_run_retention_operation({definition}"
    ))
    .execute(&mut **tx)
    .await
    .unwrap();
    raw_sql(
        "DROP FUNCTION stateknot.authorize_artifact_publication_delete(text,uuid,uuid,uuid,uuid,bigint,text,text,text,text,text,bigint,bytea);
         DROP FUNCTION stateknot.get_artifact_publication_delete(text,uuid);
         DROP FUNCTION stateknot.list_pending_artifact_publication_deletes(text,uuid,integer);
         DROP FUNCTION stateknot.record_artifact_publication_absence(text,uuid,text,text,text,text,text,text,timestamptz);
         DROP TABLE stateknot.artifact_publication_delete_dispatches;
         DROP FUNCTION stateknot.guard_artifact_publication_delete_settlement();
         DROP FUNCTION stateknot.retire_expired_artifact_publications(text,text,integer);
         DROP FUNCTION stateknot.list_retired_artifact_publications(text,text,timestamptz,uuid,uuid,integer);
         DROP FUNCTION stateknot.validate_artifact_publication_sweep_scope(text,text,integer);
         DROP INDEX stateknot.artifact_publications_expiring, stateknot.artifact_publications_retired_scan,
                    stateknot.artifact_publications_registration_history;
         DELETE FROM public._sqlx_migrations WHERE version IN (46,47);",
    )
    .execute(&mut **tx)
    .await
    .unwrap();
    for (name, following) in [
        (
            "reserve_artifact_publication",
            "guard_artifact_publication_insert",
        ),
        (
            "guard_artifact_publication_insert",
            "commit_artifact_publication_insert",
        ),
    ] {
        let start = format!("CREATE FUNCTION stateknot.{name}(");
        let end = format!("CREATE FUNCTION stateknot.{following}(");
        let definition = HISTORICAL_PUBLICATION
            .split_once(&start)
            .unwrap()
            .1
            .split_once(&end)
            .unwrap()
            .0;
        raw_sql(&format!(
            "CREATE OR REPLACE FUNCTION stateknot.{name}({definition}"
        ))
        .execute(&mut **tx)
        .await
        .unwrap();
    }
}

pub(super) async fn privileges(fixture: &Fixture) {
    for login in [
        &fixture.runtime,
        &fixture.retention,
        &fixture.operator,
        &fixture.archive_writer,
    ] {
        for sql in [
            "SELECT * FROM stateknot.retire_expired_artifact_publications('denied','denied',1)",
            "SELECT * FROM stateknot.list_retired_artifact_publications('denied','denied',NULL,NULL,NULL,1)",
        ] {
            denied(login, sql).await;
        }
    }
    for sql in [
        "SELECT * FROM stateknot.artifact_publications LIMIT 0",
        "SELECT * FROM stateknot.artifacts LIMIT 0",
        "UPDATE stateknot.artifact_publications SET retired_at=retired_at WHERE false",
        "DELETE FROM stateknot.artifacts WHERE false",
        "SELECT stateknot.validate_artifact_publication_sweep_scope('denied','denied',1)",
    ] {
        denied(&fixture.artifact_sweep, sql).await;
    }
}

struct Publication {
    artifact: ArtifactRef,
    registration: Digest,
    key: String,
    namespace: &'static str,
}

impl Publication {
    async fn reserve(
        store: &PostgresStore,
        tenant: &TenantId,
        run: RunId,
        event: EventId,
        namespace: &'static str,
    ) -> Self {
        let artifact = publication_artifact(tenant, run, event);
        let registration = Digest::sha256(artifact.identity().artifact_id().as_uuid().as_bytes());
        let ArtifactPublication::Reserved(key) =
            Box::pin(store.reserve_artifact_publication(registration, &artifact, namespace))
                .await
                .unwrap()
        else {
            panic!("new Artifact must reserve its own publication key");
        };
        Self {
            artifact,
            registration,
            key,
            namespace,
        }
    }

    async fn expire(&self, owner: &PgPool, hours: i32) {
        let elapsed = query(
            "UPDATE stateknot.artifact_publications
               SET started_at=started_at - make_interval(hours => $3),
                   expires_at=expires_at - make_interval(hours => $3)
             WHERE tenant_id=$1 AND artifact_id=$2 AND retired_at IS NULL AND committed_at IS NULL",
        )
        .bind(self.artifact.identity().tenant_id().as_str())
        .bind(*self.artifact.identity().artifact_id().as_uuid())
        .bind(hours)
        .execute(owner)
        .await
        .unwrap();
        assert_eq!(elapsed.rows_affected(), 1);
    }

    fn registration(&self, key: String) -> ArtifactRegistration {
        let locator =
            ArtifactStorageLocator::new(self.namespace, key, Some("test-version".into()), None)
                .unwrap();
        ArtifactRegistration::new(self.registration, self.artifact.clone(), locator)
    }
}

async fn retire(
    login: &PgPool,
    tenant: &str,
    namespace: &str,
    limit: i32,
) -> Result<Vec<Cursor>, PgError> {
    query_as(
        "SELECT p.retired_at::text,p.artifact_id,p.generation,p.object_key
           FROM stateknot.retire_expired_artifact_publications($1,$2,$3) p",
    )
    .bind(tenant)
    .bind(namespace)
    .bind(limit)
    .fetch_all(login)
    .await
}

async fn list(
    login: &PgPool,
    tenant: &str,
    namespace: &str,
    cursor: Option<&Cursor>,
    limit: i32,
) -> Result<Vec<Cursor>, PgError> {
    query_as(
        "SELECT p.retired_at::text,p.artifact_id,p.generation,p.object_key
           FROM stateknot.list_retired_artifact_publications($1,$2,$3::text::timestamptz,$4,$5,$6) p",
    )
    .bind(tenant)
    .bind(namespace)
    .bind(cursor.map(|row| row.0.as_str()))
    .bind(cursor.map(|row| row.1))
    .bind(cursor.map(|row| row.2))
    .bind(limit)
    .fetch_all(login)
    .await
}

async fn prior_snapshot(owner: &PgPool, tenant: &TenantId) -> Value {
    query_scalar(
        "SELECT jsonb_build_array(
          (SELECT jsonb_agg(to_jsonb(v) ORDER BY version) FROM public._sqlx_migrations v WHERE version<=45),
          (SELECT jsonb_agg(to_jsonb(p) ORDER BY artifact_id,generation)
             FROM stateknot.artifact_publications p WHERE p.tenant_id=$1),
          (SELECT jsonb_agg(to_jsonb(a) ORDER BY artifact_id)
             FROM stateknot.artifacts a WHERE a.tenant_id=$1))",
    )
    .bind(tenant.as_str())
    .fetch_one(owner)
    .await
    .unwrap()
}

pub(super) async fn qualify(
    fixture: &Fixture,
    store: &PostgresStore,
    tenant: &TenantId,
    run: RunId,
    event: EventId,
) {
    let mut tx = fixture.owner.begin().await.unwrap();
    rewind(&mut tx).await;
    tx.commit().await.unwrap();

    // These intents and the registered sibling use the restored schema 45
    // functions. Migration must preserve them before collection is invoked.
    let first = Publication::reserve(store, tenant, run, event, NAMESPACE).await;
    first.expire(&fixture.owner, 3).await;
    let second = Publication::reserve(store, tenant, run, event, NAMESPACE).await;
    second.expire(&fixture.owner, 2).await;
    let third = Publication::reserve(store, tenant, run, event, NAMESPACE).await;
    third.expire(&fixture.owner, 2).await;
    let active = Publication::reserve(store, tenant, run, event, NAMESPACE).await;
    let committed = Publication::reserve(store, tenant, run, event, NAMESPACE).await;
    let registration = committed.registration(committed.key.clone());
    Box::pin(store.register_artifact(registration.clone()))
        .await
        .unwrap();
    let other = Publication::reserve(store, tenant, run, event, OTHER_NAMESPACE).await;
    other.expire(&fixture.owner, 2).await;
    let previous = prior_snapshot(&fixture.owner, tenant).await;
    assert_eq!(previous[0].as_array().unwrap().len(), 45);
    assert!(!previous[1].as_array().unwrap().is_empty());
    assert!(!previous[2].as_array().unwrap().is_empty());

    let owner_url = fixture.owner.connect_options().to_url_lossy();
    for _ in 0..2 {
        PostgresStore::migrate_database(owner_url.as_str(), options())
            .await
            .unwrap();
    }
    fixture.profile(true).await.unwrap();
    assert_eq!(prior_snapshot(&fixture.owner, tenant).await, previous);
    Box::pin(qualify_batches(fixture, tenant, &first, [&second, &third])).await;
    Box::pin(qualify_republication(
        fixture, store, &first, &active, &committed,
    ))
    .await;
    Box::pin(qualify_locked_retry(fixture, tenant, &other)).await;
}

async fn qualify_batches(
    fixture: &Fixture,
    tenant: &TenantId,
    first: &Publication,
    remaining: [&Publication; 2],
) {
    let sweep = &fixture.artifact_sweep;
    let tenant = tenant.as_str();
    assert!(
        list(sweep, tenant, NAMESPACE, None, 1)
            .await
            .unwrap()
            .is_empty()
    );
    for bad in [0, 65] {
        assert_rejected(retire(sweep, tenant, NAMESPACE, bad).await, "22023");
        assert_rejected(list(sweep, tenant, NAMESPACE, None, bad).await, "22023");
    }

    let first_result = retire(sweep, tenant, NAMESPACE, 1).await.unwrap();
    assert_eq!(first_result.len(), 1);
    assert_eq!(first_result[0].3, first.key);
    let second_result = retire(sweep, tenant, NAMESPACE, 64).await.unwrap();
    assert_eq!(second_result.len(), 2);
    assert_eq!(second_result[0].0, second_result[1].0);
    let keys: BTreeSet<_> = second_result.iter().map(|row| row.3.as_str()).collect();
    assert_eq!(
        keys,
        BTreeSet::from(remaining.map(|publication| publication.key.as_str()))
    );
    assert!(
        retire(sweep, tenant, NAMESPACE, 64)
            .await
            .unwrap()
            .is_empty()
    );

    let mut expected = first_result.clone();
    expected.extend(second_result);
    expected.sort_unstable();
    let page = list(sweep, tenant, NAMESPACE, None, 1).await.unwrap();
    assert_eq!(page, expected[..1]);
    let rewind_page = list(sweep, tenant, NAMESPACE, None, 1).await.unwrap();
    assert_eq!(rewind_page, page);
    let next = list(sweep, tenant, NAMESPACE, page.last(), 1)
        .await
        .unwrap();
    assert_eq!(next, expected[1..2]);
    let last = list(sweep, tenant, NAMESPACE, next.last(), 1)
        .await
        .unwrap();
    assert_eq!(last, expected[2..]);
    assert!(
        list(sweep, tenant, NAMESPACE, last.last(), 1)
            .await
            .unwrap()
            .is_empty()
    );
    for (wrong_tenant, wrong_namespace) in
        [(tenant, OTHER_NAMESPACE), ("sweep-other-tenant", NAMESPACE)]
    {
        assert_rejected(
            list(sweep, wrong_tenant, wrong_namespace, page.last(), 1).await,
            "22023",
        );
    }
    let mut stale = page[0].clone();
    "2000-01-01 00:00:00+00".clone_into(&mut stale.0);
    assert_rejected(
        list(sweep, tenant, NAMESPACE, Some(&stale), 1).await,
        "22023",
    );
    assert_rejected(
        query_as::<_, Cursor>(
            "SELECT p.retired_at::text,p.artifact_id,p.generation,p.object_key
               FROM stateknot.list_retired_artifact_publications($1,$2,NULL,$3,NULL,1) p",
        )
        .bind(tenant)
        .bind(NAMESPACE)
        .bind(first_result[0].1)
        .fetch_all(sweep)
        .await,
        "22023",
    );
}

fn assert_rejected(result: Result<Vec<Cursor>, PgError>, expected: &str) {
    let error = result.unwrap_err();
    assert_eq!(
        error.as_database_error().unwrap().code().as_deref(),
        Some(expected),
        "{error}"
    );
}

async fn qualify_republication(
    fixture: &Fixture,
    store: &PostgresStore,
    retired: &Publication,
    active: &Publication,
    committed: &Publication,
) {
    let old = retired.registration(retired.key.clone());
    assert!(matches!(
        Box::pin(store.register_artifact(old)).await,
        Err(StoreError::ArtifactPublicationUnavailable)
    ));
    let legacy = retired.registration(format!(
        "stateknot/artifacts/v1/{}",
        retired.artifact.identity().artifact_id()
    ));
    assert_retention_error(
        Box::pin(insert_artifact_as_runtime(&fixture.runtime, &legacy)).await,
        "55000",
    );
    assert!(matches!(
        Box::pin(store.reserve_artifact_publication(
            Digest::sha256(b"wrong registration digest"),
            &retired.artifact,
            retired.namespace,
        ))
        .await,
        Err(StoreError::ArtifactRegistrationConflict)
    ));
    let provenance = retired.artifact.provenance();
    let different_artifact = publication_artifact(
        retired.artifact.identity().tenant_id(),
        provenance.run_id(),
        provenance.event_id(),
    );
    assert!(matches!(
        Box::pin(store.reserve_artifact_publication(
            retired.registration,
            &different_artifact,
            retired.namespace
        ))
        .await,
        Err(StoreError::ArtifactRegistrationConflict)
    ));
    let retry = || {
        store.reserve_artifact_publication(
            retired.registration,
            &retired.artifact,
            retired.namespace,
        )
    };
    let ArtifactPublication::Reserved(fresh) = Box::pin(retry()).await.unwrap() else {
        panic!("the original intent can reserve a new generation");
    };
    assert_ne!(fresh, retired.key);
    let ArtifactPublication::Reserved(repeated) = Box::pin(retry()).await.unwrap() else {
        panic!("the active generation must remain reserved");
    };
    assert_eq!(fresh, repeated);

    let ArtifactPublication::Reserved(active_key) = Box::pin(store.reserve_artifact_publication(
        active.registration,
        &active.artifact,
        active.namespace,
    ))
    .await
    .unwrap() else {
        panic!("sweeping must leave a live reservation available");
    };
    assert_eq!(active_key, active.key);
    let ArtifactPublication::Registered(current) = Box::pin(store.reserve_artifact_publication(
        committed.registration,
        &committed.artifact,
        committed.namespace,
    ))
    .await
    .unwrap() else {
        panic!("sweeping must preserve a committed registration");
    };
    assert_eq!(current.locator().object_key(), committed.key);
}

async fn qualify_locked_retry(fixture: &Fixture, tenant: &TenantId, pending: &Publication) {
    let mut writer = fixture.runtime.begin().await.unwrap();
    let reference = Digest::sha256(serde_json_canonicalizer::to_vec(&pending.artifact).unwrap());
    let replacement: String = query_scalar(
        "SELECT object_key FROM stateknot.reserve_artifact_publication($1,$2,$3,$4,$5,$6,$7,$8)",
    )
    .bind(tenant.as_str())
    .bind(*pending.artifact.identity().artifact_id().as_uuid())
    .bind(*pending.artifact.provenance().run_id().as_uuid())
    .bind(*pending.artifact.provenance().event_id().as_uuid())
    .bind(pending.registration.as_bytes())
    .bind(reference.as_bytes())
    .bind(pending.namespace)
    .bind(uuid::Uuid::now_v7())
    .fetch_one(&mut *writer)
    .await
    .unwrap();
    assert_ne!(replacement, pending.key);

    let release = async {
        tokio::time::timeout(Duration::from_secs(4), async {
            loop {
                let waiting: bool = query_scalar(
                    "SELECT EXISTS (SELECT FROM pg_locks l JOIN pg_stat_activity a USING(pid)
                      WHERE a.datname=current_database() AND a.usename::text=$1
                        AND l.locktype='advisory' AND NOT l.granted)",
                )
                .bind(&fixture.names[5])
                .fetch_one(&fixture.owner)
                .await
                .unwrap();
                if waiting {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("sweep must wait for the runtime's publication lock");
        writer.commit().await.unwrap();
    };
    let (sweep, ()) = tokio::join!(
        retire(
            &fixture.artifact_sweep,
            tenant.as_str(),
            pending.namespace,
            64
        ),
        release
    );
    assert!(sweep.unwrap().is_empty());
    let retired = list(
        &fixture.artifact_sweep,
        tenant.as_str(),
        pending.namespace,
        None,
        64,
    )
    .await
    .unwrap();
    assert_eq!(retired.len(), 1);
    assert_eq!(retired[0].3, pending.key);
}
