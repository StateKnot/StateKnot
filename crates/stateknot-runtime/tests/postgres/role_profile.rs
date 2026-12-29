// Copyright 2026 StateKnot contributors
// SPDX-License-Identifier: Apache-2.0

//! Real standalone SQL principals: no SET ROLE impersonation of the runtime.

use super::*;
use sqlx_core::{connection::ConnectOptions, query_as::query_as, raw_sql::raw_sql};
use sqlx_postgres::{PgConnectOptions, PgExecutor, PgPool, PgPoolOptions, PgSslMode};
use stateknot_core::{
    AgentAdmission, AgentAdmissionIntent, ArtifactId, ArtifactIdentity, ArtifactModality,
    ArtifactName, ArtifactParents, ArtifactPresentation, ArtifactProvenance, ArtifactRef,
    ArtifactRepresentation, GraphFrameEntryPlan, GraphSchemaValidator, JournalEvent, JournalHead,
    NodeAttemptStatus, NodeTerminalOutput, RetentionClass, SchedulerReservationId,
};
use stateknot_store_postgres::{
    AgentAdmissionCommitOutcome, ArtifactPublication, ArtifactRegistration,
    ArtifactRegistrationOutcome, ArtifactStorageLocator, GraphFrameBarrierCommitOutcome,
    GraphFrameEntryCommitOutcome, GraphFrameReturnCommitOutcome,
    SchedulerFairnessPolicyRegistration, SchedulerFairnessRetentionPolicy,
};
use std::num::NonZeroU32;

#[path = "role_profile/artifact_publication_sweep.rs"]
mod artifact_publication_sweep;

const PROFILE: &str =
    include_str!("../../../stateknot-store-postgres/ops/trusted-role-profile.sql");
const RETENTION_METADATA: [&str; 3] = [
    "run_retention_policies",
    "run_legal_holds",
    "run_retirements",
];
const REWIND_ARTIFACT_ARCHIVE: &str = "
    DROP TRIGGER artifact_archive_lineage_before_insert ON stateknot.artifact_parents;
    DROP FUNCTION stateknot.guard_artifact_archive_lineage_write();
    DROP FUNCTION stateknot.get_run_archive_artifact_receipt(text,uuid);
    DROP FUNCTION stateknot.record_run_archive_artifacts(text,uuid,uuid,jsonb);
    DROP FUNCTION stateknot.validate_run_archive_artifact_objects(text,uuid,jsonb);
    DROP FUNCTION stateknot.run_archive_artifact_registration_digest(stateknot.artifacts);
    DROP TABLE stateknot.run_archive_artifact_receipts;
    DELETE FROM public._sqlx_migrations WHERE version=45;";
const REWIND_ARTIFACT_REFERENCES: &str = "
    DROP FUNCTION stateknot.record_artifact_references(text,uuid,text,uuid,text,bytea,text[],uuid[],bytea[]);
    DROP TABLE stateknot.artifact_reference_pins, stateknot.artifact_reference_owners;
    DELETE FROM public._sqlx_migrations WHERE version=44;";
const REWIND_ARTIFACT_PUBLICATION: &str = "
    DROP TRIGGER artifact_publication_before_insert ON stateknot.artifacts;
    DROP TRIGGER artifact_publication_after_insert ON stateknot.artifacts;
    DROP FUNCTION stateknot.guard_artifact_publication_insert();
    DROP FUNCTION stateknot.commit_artifact_publication_insert();
    DROP FUNCTION stateknot.reserve_artifact_publication(text,uuid,uuid,uuid,bytea,bytea,text,uuid);
    DROP FUNCTION stateknot.lock_artifact_publication_tenant(text);
    DROP TABLE stateknot.artifact_publications;
    DELETE FROM public._sqlx_migrations WHERE version=43;";
const PUBLICATION_NAMESPACE: &str = "role-profile-artifacts";

struct Fixture {
    admin: PgPool,
    owner: PgPool,
    runtime: PgPool,
    retention: PgPool,
    operator: PgPool,
    archive_writer: PgPool,
    artifact_sweep: PgPool,
    artifact_reconcile: PgPool,
    names: [String; 8],
    database: String,
    runtime_url: String,
    retention_url: String,
}

async fn pool(options: PgConnectOptions) -> PgPool {
    PgPoolOptions::new()
        .max_connections(4)
        .acquire_timeout(Duration::from_secs(30))
        .connect_with(options)
        .await
        .unwrap()
}

fn options() -> PostgresStoreOptions {
    PostgresStoreOptions::default()
        .with_transport_security(PostgresTransportSecurity::Disabled)
        .with_pool_size(1, 8)
        .with_transaction_timeouts(Duration::from_secs(5), Duration::from_secs(20))
}

impl Fixture {
    async fn create() -> Option<Self> {
        let url = match std::env::var(DATABASE_URL_ENV) {
            Ok(url) => url,
            Err(std::env::VarError::NotPresent)
                if std::env::var_os(REQUIRE_DATABASE_ENV).is_none() =>
            {
                return None;
            }
            Err(std::env::VarError::NotPresent) => panic!("mandatory PostgreSQL URL is missing"),
            Err(std::env::VarError::NotUnicode(_)) => {
                panic!("PostgreSQL URL must be valid Unicode")
            }
        };
        let connect: PgConnectOptions = url.parse().unwrap();
        // This fixture creates roles and a fresh database, never changes the
        // supplied database's schema/ACL, and refuses non-loopback targets.
        crate::commit_proxy::loopback_target(&connect);
        let connect = connect.ssl_mode(PgSslMode::Disable);
        let admin = pool(connect.clone()).await;
        assert!(
            query_scalar::<_, bool>("SELECT rolsuper FROM pg_roles WHERE rolname=current_user")
                .fetch_one(&admin)
                .await
                .unwrap(),
            "isolated fixture bootstrap requires an administrator"
        );
        let suffix = uuid::Uuid::now_v7().simple().to_string();
        let names = [
            format!("sk_owner_{suffix}"),
            format!("sk_runtime_{suffix}"),
            format!("sk_retention_{suffix}"),
            format!("sk_operator_{suffix}"),
            format!("sk_archiver_{suffix}"),
            format!("sk_sweep_{suffix}"),
            format!("sk_backup_{suffix}"),
            format!("sk_reconcile_{suffix}"),
        ];
        let database = format!("sk_roles_{suffix}");
        for name in &names {
            query(&format!("CREATE ROLE {name} LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE NOREPLICATION NOBYPASSRLS NOINHERIT PASSWORD 'profile_test_only'"))
                .execute(&admin).await.unwrap();
        }
        query(&format!("CREATE DATABASE {database} OWNER {}", names[0]))
            .execute(&admin)
            .await
            .unwrap();
        let role_options = |name: &str| {
            connect
                .clone()
                .database(&database)
                .username(name)
                .password("profile_test_only")
        };
        let owner_options = role_options(&names[0]);
        PostgresStore::migrate_database(owner_options.to_url_lossy().as_str(), options())
            .await
            .unwrap();
        let runtime_options = role_options(&names[1]);
        let retention_options = role_options(&names[2]);
        let runtime_url = runtime_options.to_url_lossy().to_string();
        let retention_url = retention_options.to_url_lossy().to_string();
        let fixture = Self {
            admin,
            owner: pool(owner_options).await,
            runtime: pool(runtime_options).await,
            retention: pool(retention_options).await,
            operator: pool(role_options(&names[3])).await,
            archive_writer: pool(role_options(&names[4])).await,
            artifact_sweep: pool(role_options(&names[5])).await,
            artifact_reconcile: pool(role_options(&names[7])).await,
            names,
            database,
            runtime_url,
            retention_url,
        };
        fixture.profile(true).await.unwrap();
        Some(fixture)
    }

    async fn profile(&self, apply: bool) -> Result<(), sqlx_core::error::Error> {
        let (sweep_installed, reconcile_installed): (bool, bool) = query_as(
            "SELECT has_function_privilege($1::name,
                        'stateknot.retire_expired_artifact_publications(text,text,integer)', 'EXECUTE'),
                    has_function_privilege($2::name,
                        'stateknot.list_pending_artifact_publication_deletes(text,uuid,integer)', 'EXECUTE')",
        )
        .bind(&self.names[5])
        .bind(&self.names[7])
        .fetch_one(&self.owner)
        .await?;
        // Replaying an older profile can preserve the sweep grants while the
        // newly installed schema 47 routines still have owner-only privileges.
        let installed_roles = if !apply || reconcile_installed {
            4
        } else if sweep_installed {
            3
        } else {
            0
        };
        for (phase, target) in [
            "base",
            "operator",
            "archive_writer",
            "artifact_sweep",
            "artifact_reconcile",
        ]
        .into_iter()
        .enumerate()
        {
            self.profile_phase(apply, target, phase.max(installed_roles))
                .await?;
        }
        Ok(())
    }

    async fn profile_phase(
        &self,
        apply: bool,
        target: &str,
        restricted_roles: usize,
    ) -> Result<(), sqlx_core::error::Error> {
        let mut tx = self.owner.begin().await?;
        raw_sql("SET LOCAL search_path=pg_catalog; SET LOCAL lock_timeout='5s'; SET LOCAL statement_timeout='30s';")
            .execute(&mut *tx).await?;
        query(
            "SELECT set_config('stateknot.profile_runtime',$1,true),
                    set_config('stateknot.profile_retention',$2,true),
                    set_config('stateknot.profile_operator',$3,true),
                    set_config('stateknot.profile_archive_writer',$4,true),
                    set_config('stateknot.profile_artifact_sweep',$5,true),
                    set_config('stateknot.profile_artifact_reconcile',$6,true),
                    set_config('stateknot.profile_apply',$7,true),
                    set_config('stateknot.profile_target',$8,true)",
        )
        .bind(&self.names[1])
        .bind(&self.names[2])
        .bind(if restricted_roles >= 1 {
            &self.names[3]
        } else {
            ""
        })
        .bind(if restricted_roles >= 2 {
            &self.names[4]
        } else {
            ""
        })
        .bind(if restricted_roles >= 3 {
            &self.names[5]
        } else {
            ""
        })
        .bind(if restricted_roles >= 4 {
            &self.names[7]
        } else {
            ""
        })
        .bind(apply.to_string())
        .bind(target)
        .execute(&mut *tx)
        .await?;
        raw_sql(PROFILE).execute(&mut *tx).await?;
        tx.commit().await
    }

    async fn cleanup(self) {
        self.runtime.close().await;
        self.retention.close().await;
        self.operator.close().await;
        self.archive_writer.close().await;
        self.artifact_sweep.close().await;
        self.artifact_reconcile.close().await;
        self.owner.close().await;
        query(&format!("DROP DATABASE {}", self.database))
            .execute(&self.admin)
            .await
            .unwrap();
        for name in &self.names {
            query(&format!("DROP ROLE {name}"))
                .execute(&self.admin)
                .await
                .unwrap();
        }
        self.admin.close().await;
    }
}

async fn denied(pool: &PgPool, sql: &str) {
    let Err(error) = query(sql).execute(pool).await else {
        panic!("forbidden SQL succeeded for {sql}");
    };
    assert_eq!(
        error.as_database_error().unwrap().code().as_deref(),
        Some("42501"),
        "{sql}: {error}"
    );
}

async fn privilege_rejections(fixture: &Fixture) {
    for (pool, name) in [
        (&fixture.runtime, &fixture.names[1]),
        (&fixture.retention, &fixture.names[2]),
        (&fixture.operator, &fixture.names[3]),
        (&fixture.archive_writer, &fixture.names[4]),
        (&fixture.artifact_sweep, &fixture.names[5]),
        (&fixture.artifact_reconcile, &fixture.names[7]),
    ] {
        let identity = query_as::<_, (String, String, bool)>(
            "SELECT current_user::text,session_user::text,rolsuper FROM pg_roles WHERE rolname=current_user")
            .fetch_one(pool).await.unwrap();
        assert_eq!(identity, (name.clone(), name.clone(), false));
        for sql in [
            "UPDATE public._sqlx_migrations SET checksum=checksum WHERE false",
            "UPDATE stateknot.run_events SET payload_bytes=payload_bytes WHERE false",
            "UPDATE stateknot.run_checkpoints SET checkpoint_digest=checkpoint_digest WHERE false",
            "UPDATE stateknot.tool_authorization_receipts SET receipt_bytes=receipt_bytes WHERE false",
            "UPDATE stateknot.runs SET tenant_id=tenant_id WHERE false",
            "UPDATE stateknot.graph_frame_entries SET compound_digest=compound_digest WHERE false",
            "UPDATE stateknot.graph_frame_heads SET frame_identity_digest=frame_identity_digest WHERE false",
            "UPDATE stateknot.graph_frame_stacks SET admission_digest=admission_digest WHERE false",
            "DELETE FROM stateknot.graph_frame_entries WHERE false",
            "UPDATE stateknot.graph_frame_caller_bindings SET compound_digest=compound_digest WHERE false",
            "DELETE FROM stateknot.graph_frame_caller_bindings WHERE false",
            "UPDATE stateknot.graph_frame_returns SET compound_digest=compound_digest WHERE false",
            "DELETE FROM stateknot.graph_frame_returns WHERE false",
            "UPDATE stateknot.graph_wait_conditions SET condition_bytes=condition_bytes WHERE false",
            "DELETE FROM stateknot.graph_wait_conditions WHERE false",
            "UPDATE stateknot.node_attempt_completions SET tool_charges=NULL WHERE false",
            "DELETE FROM stateknot.run_events WHERE false",
            "SELECT * FROM stateknot.artifact_publication_delete_dispatches LIMIT 0",
            "UPDATE stateknot.artifact_publication_delete_dispatches SET absence_observed_at=now() WHERE false",
            "DELETE FROM stateknot.artifact_publication_delete_dispatches WHERE false",
            "SELECT stateknot.authorize_artifact_publication_delete(
                'denied',NULL::uuid,NULL::uuid,NULL::uuid,NULL::uuid,NULL::bigint,
                NULL::text,NULL::text,NULL::text,NULL::text,NULL::text,NULL::bigint,NULL::bytea)",
            "DELETE FROM stateknot.tool_authorization_receipts WHERE false",
            "TRUNCATE stateknot.run_events",
            "ALTER TABLE stateknot.runs DISABLE TRIGGER ALL",
            "CREATE TABLE stateknot.unexpected (id integer)",
            "CREATE TABLE public.unexpected (id integer)",
            "CREATE TEMP TABLE unexpected (id integer)",
            "SET session_replication_role=replica",
        ] {
            denied(pool, sql).await;
        }
        denied(pool, &format!("SET ROLE {}", fixture.names[0])).await;
    }
    artifact_reconcile_privileges(fixture).await;
    denied(
        &fixture.runtime,
        "DELETE FROM stateknot.scheduler_fairness_reservations WHERE false",
    )
    .await;
    denied(
        &fixture.retention,
        "SELECT * FROM stateknot.run_events LIMIT 1",
    )
    .await;
    denied(
        &fixture.retention,
        "SELECT * FROM stateknot.graph_wait_conditions LIMIT 1",
    )
    .await;
    denied(
        &fixture.retention,
        "INSERT INTO stateknot.graph_wait_conditions (tenant_id) SELECT 'forbidden' WHERE false",
    )
    .await;
    denied(
        &fixture.retention,
        "UPDATE stateknot.scheduler_fairness_shards SET next_slot=next_slot WHERE false",
    )
    .await;
    assert!(
        PostgresStore::migrate_database(&fixture.runtime_url, options())
            .await
            .is_err()
    );
    assert!(
        PostgresStore::migrate_database(&fixture.retention_url, options())
            .await
            .is_err()
    );
}

async fn artifact_reconcile_privileges(fixture: &Fixture) {
    for pool in [
        &fixture.runtime,
        &fixture.retention,
        &fixture.operator,
        &fixture.archive_writer,
        &fixture.artifact_sweep,
    ] {
        for sql in [
            "SELECT stateknot.get_artifact_publication_delete('denied',NULL::uuid)",
            "SELECT stateknot.list_pending_artifact_publication_deletes('denied',NULL::uuid,1)",
            "SELECT stateknot.record_artifact_publication_absence(
                'denied',NULL::uuid,NULL::text,NULL::text,NULL::text,NULL::text,
                NULL::text,NULL::text,NULL::timestamptz)",
        ] {
            denied(pool, sql).await;
        }
    }
    let pending: i64 = query_scalar(
        "SELECT count(*) FROM stateknot.list_pending_artifact_publication_deletes('empty',NULL::uuid,1)",
    )
    .fetch_one(&fixture.artifact_reconcile)
    .await
    .unwrap();
    assert_eq!(pending, 0);
}

async fn run_retention_privileges(fixture: &Fixture) {
    for sql in [
        "SELECT * FROM public._sqlx_migrations LIMIT 0",
        "SELECT * FROM stateknot.runs LIMIT 0",
        "SELECT * FROM stateknot.run_events LIMIT 0",
        "SELECT * FROM stateknot.run_checkpoints LIMIT 0",
        "SELECT * FROM stateknot.scheduler_fairness_reservations LIMIT 0",
        "SELECT stateknot.lock_run_retention_tenant(NULL::text, NULL::uuid)",
    ] {
        denied(&fixture.operator, sql).await;
    }
    for table in RETENTION_METADATA {
        let qualified = format!("stateknot.{table}");
        let inspect = format!("SELECT * FROM {qualified} LIMIT 0");
        query(&inspect).execute(&fixture.operator).await.unwrap();
        denied(&fixture.runtime, &inspect).await;
        denied(&fixture.retention, &inspect).await;
        for write in [
            format!("INSERT INTO {qualified} (tenant_id) SELECT 'forbidden' WHERE false"),
            format!("UPDATE {qualified} SET tenant_id=tenant_id WHERE false"),
            format!("DELETE FROM {qualified} WHERE false"),
            format!("TRUNCATE {qualified}"),
        ] {
            denied(&fixture.operator, &write).await;
        }
    }
    for sql in [
        "SELECT stateknot.put_run_retention_policy('denied', NULL::uuid, 0, 0)",
        "SELECT stateknot.place_run_legal_hold('denied', NULL::uuid, NULL::uuid)",
        "SELECT stateknot.release_run_legal_hold('denied', NULL::uuid, NULL::uuid, NULL::uuid)",
        "SELECT stateknot.retire_run('denied', NULL::uuid, NULL::uuid, 0)",
    ] {
        denied(&fixture.runtime, sql).await;
        denied(&fixture.retention, sql).await;
    }
    let visibility_check = "SELECT stateknot.run_is_retired('denied', NULL::uuid)";
    denied(&fixture.operator, visibility_check).await;
    denied(&fixture.retention, visibility_check).await;
}

async fn run_archive_privileges(fixture: &Fixture) {
    for pool in [&fixture.runtime, &fixture.retention, &fixture.operator] {
        denied(
            pool,
            "SELECT stateknot.get_run_archive_receipt('forbidden',NULL::uuid)",
        )
        .await;
        denied(pool, "SELECT stateknot.record_run_archive('forbidden',NULL::uuid,NULL::uuid,NULL::uuid,NULL::bytea,1,'{}'::jsonb)").await;
        denied(pool, "SELECT stateknot.record_run_archive_artifacts('forbidden',NULL::uuid,NULL::uuid,'{}'::jsonb)").await;
        denied(
            pool,
            "SELECT stateknot.get_run_archive_artifact_receipt('forbidden',NULL::uuid)",
        )
        .await;
    }
    for pool in [
        &fixture.runtime,
        &fixture.retention,
        &fixture.operator,
        &fixture.archive_writer,
    ] {
        for table in ["run_archive_receipts", "run_archive_artifact_receipts"] {
            for sql in [
                format!("SELECT * FROM stateknot.{table} LIMIT 0"),
                format!("INSERT INTO stateknot.{table} (tenant_id) SELECT 'forbidden' WHERE false"),
                format!("UPDATE stateknot.{table} SET tenant_id=tenant_id WHERE false"),
                format!("DELETE FROM stateknot.{table} WHERE false"),
                format!("TRUNCATE stateknot.{table}"),
            ] {
                denied(pool, &sql).await;
            }
        }
        for sql in [
            "SELECT stateknot.guard_artifact_archive_lineage_write()",
            "SELECT stateknot.validate_run_archive_artifact_objects('forbidden',NULL::uuid,'[]'::jsonb)",
            r#"SELECT stateknot.run_archive_artifact_registration_digest(
                jsonb_populate_record(NULL::stateknot.artifacts, '{"tenant_id":"forbidden"}'::jsonb)
            )"#,
        ] {
            denied(pool, sql).await;
        }
    }
    for sql in [
        "SELECT * FROM public._sqlx_migrations LIMIT 0",
        "SELECT * FROM stateknot.runs LIMIT 0",
        "SELECT * FROM stateknot.run_retirements LIMIT 0",
        "SELECT stateknot.run_is_retired('forbidden',NULL::uuid)",
        "SELECT stateknot.observe_run_archive_authority('forbidden',NULL::uuid,1)",
        "SELECT stateknot.put_run_retention_policy('forbidden',NULL::uuid,0,0)",
        "SELECT stateknot.place_run_legal_hold('forbidden',NULL::uuid,NULL::uuid)",
        "SELECT stateknot.retire_run('forbidden',NULL::uuid,NULL::uuid,0)",
    ] {
        denied(&fixture.archive_writer, sql).await;
    }
}

async fn artifact_publication_privileges(fixture: &Fixture) {
    for pool in [
        &fixture.runtime,
        &fixture.retention,
        &fixture.operator,
        &fixture.archive_writer,
    ] {
        for sql in [
            "SELECT * FROM stateknot.artifact_publications LIMIT 0",
            "INSERT INTO stateknot.artifact_publications (tenant_id) SELECT 'forbidden' WHERE false",
            "UPDATE stateknot.artifact_publications SET expires_at=expires_at WHERE false",
            "DELETE FROM stateknot.artifact_publications WHERE false",
            "TRUNCATE stateknot.artifact_publications",
            "SELECT stateknot.lock_artifact_publication_tenant('forbidden')",
        ] {
            denied(pool, sql).await;
        }
    }
    for pool in [
        &fixture.retention,
        &fixture.operator,
        &fixture.archive_writer,
    ] {
        denied(
            pool,
            "SELECT * FROM stateknot.reserve_artifact_publication(
                'forbidden',NULL::uuid,NULL::uuid,NULL::uuid,NULL::bytea,NULL::bytea,'denied',NULL::uuid)",
        )
        .await;
    }
}

async fn artifact_reference_privileges(fixture: &Fixture) {
    for pool in [
        &fixture.runtime,
        &fixture.retention,
        &fixture.operator,
        &fixture.archive_writer,
    ] {
        for table in ["artifact_reference_owners", "artifact_reference_pins"] {
            for sql in [
                format!("SELECT tenant_id FROM stateknot.{table} LIMIT 0"),
                format!("INSERT INTO stateknot.{table} (tenant_id) SELECT 'forbidden' WHERE false"),
                format!("UPDATE stateknot.{table} SET tenant_id=tenant_id WHERE false"),
                format!("DELETE FROM stateknot.{table} WHERE false"),
                format!("TRUNCATE stateknot.{table}"),
            ] {
                denied(pool, &sql).await;
            }
        }
    }
    for pool in [
        &fixture.retention,
        &fixture.operator,
        &fixture.archive_writer,
    ] {
        denied(
            pool,
            "SELECT stateknot.record_artifact_references(
                'forbidden',NULL::uuid,'agent_admission',NULL::uuid,'0',NULL::bytea,
                ARRAY[]::text[],ARRAY[]::uuid[],ARRAY[]::bytea[])",
        )
        .await;
    }
}

async fn qualify_artifact_reference_receipts(fixture: &Fixture, store: &PostgresStore) {
    let (tenant, run, digest): (String, uuid::Uuid, Vec<u8>) = query_as(
        "SELECT a.tenant_id, a.run_id, a.admission_digest
           FROM stateknot.agent_admissions a
           JOIN stateknot.artifact_reference_owners o USING (tenant_id,run_id)
          WHERE o.owner_kind='agent_admission' AND o.owner_id=a.run_id AND o.owner_revision=0
            AND o.owner_digest=a.admission_digest AND o.pin_count=0
          ORDER BY a.tenant_id,a.run_id LIMIT 1",
    )
    .fetch_one(&fixture.owner)
    .await
    .expect("a real runtime admission must record an exact empty typed reference receipt");

    // Simulate a source written before schema 44 while preserving the admission.
    let removed = query(
        "DELETE FROM stateknot.artifact_reference_owners
          WHERE tenant_id=$1 AND run_id=$2 AND owner_kind='agent_admission'",
    )
    .bind(&tenant)
    .bind(run)
    .execute(&fixture.owner)
    .await
    .unwrap()
    .rows_affected();
    assert_eq!(removed, 1);
    let page = Box::pin(store.backfill_artifact_reference_receipts(
        &TenantId::new(tenant.clone()).unwrap(),
        RunId::from_uuid(run).unwrap(),
        None,
        NonZeroU32::MIN,
    ))
    .await
    .unwrap();
    assert_eq!(page.processed_owners(), 1);

    for _ in 0..2 {
        query(
            "SELECT stateknot.record_artifact_references($1,$2,'agent_admission',$2,'0',$3,
                ARRAY[]::text[],ARRAY[]::uuid[],ARRAY[]::bytea[])",
        )
        .bind(&tenant)
        .bind(run)
        .bind(&digest)
        .execute(&fixture.runtime)
        .await
        .unwrap();
    }

    let conflict = query(
        "SELECT stateknot.record_artifact_references($1,$2,'agent_admission',$2,'0',$3,
            ARRAY[$1::text],ARRAY[$2::uuid],ARRAY[$3::bytea])",
    )
    .bind(&tenant)
    .bind(run)
    .bind(&digest)
    .execute(&fixture.runtime)
    .await
    .unwrap_err();
    assert_eq!(
        conflict
            .as_database_error()
            .and_then(sqlx_core::error::DatabaseError::code)
            .as_deref(),
        Some("23505"),
    );
    let counts: (i64, i64) = query_as(
        "SELECT
           (SELECT count(*) FROM stateknot.artifact_reference_owners
             WHERE tenant_id=$1 AND run_id=$2 AND owner_kind='agent_admission'
               AND owner_id=$2 AND owner_revision=0 AND owner_digest=$3 AND pin_count=0),
           (SELECT count(*) FROM stateknot.artifact_reference_pins
             WHERE tenant_id=$1 AND run_id=$2 AND owner_kind='agent_admission'
               AND owner_id=$2 AND owner_revision=0)",
    )
    .bind(&tenant)
    .bind(run)
    .bind(&digest)
    .fetch_one(&fixture.owner)
    .await
    .unwrap();
    assert_eq!(counts, (1, 0));
}

async fn backup_column_grant_is_rejected(fixture: &Fixture) {
    let backup = &fixture.names[6];
    let dispatches = "stateknot.artifact_publication_delete_dispatches";
    query(&format!("GRANT SELECT ON {dispatches} TO {backup}"))
        .execute(&fixture.owner)
        .await
        .unwrap();
    fixture.profile(false).await.unwrap();
    query(&format!(
        "GRANT UPDATE (absence_observed_at) ON {dispatches} TO {backup}"
    ))
    .execute(&fixture.owner)
    .await
    .unwrap();
    assert!(fixture.profile(false).await.is_err());
    query(&format!(
        "REVOKE UPDATE (absence_observed_at) ON {dispatches} FROM {backup}"
    ))
    .execute(&fixture.owner)
    .await
    .unwrap();
    query(&format!("REVOKE SELECT ON {dispatches} FROM {backup}"))
        .execute(&fixture.owner)
        .await
        .unwrap();
}

async fn drift_is_rejected(fixture: &Fixture) {
    backup_column_grant_is_rejected(fixture).await;
    fixture.profile(true).await.unwrap();
    for sql in [
        "GRANT UPDATE ON stateknot.run_events TO PUBLIC".to_owned(),
        format!(
            "GRANT UPDATE (condition_bytes) ON stateknot.graph_wait_conditions TO {}",
            fixture.names[1]
        ),
        format!(
            "GRANT UPDATE (payload_bytes) ON stateknot.run_events TO {}",
            fixture.names[1]
        ),
        format!(
            "GRANT SELECT ON stateknot.run_events TO {} WITH GRANT OPTION",
            fixture.names[1]
        ),
        "ALTER DEFAULT PRIVILEGES GRANT EXECUTE ON FUNCTIONS TO PUBLIC".to_owned(),
        format!(
            "ALTER DEFAULT PRIVILEGES IN SCHEMA stateknot GRANT SELECT ON TABLES TO {}",
            fixture.names[1]
        ),
    ] {
        query(&sql).execute(&fixture.owner).await.unwrap();
        assert_eq!(
            fixture
                .profile(false)
                .await
                .unwrap_err()
                .as_database_error()
                .unwrap()
                .code()
                .as_deref(),
            Some("P0001")
        );
        fixture.profile(true).await.unwrap();
    }
    // NOINHERIT is not a boundary: a SET-only membership would still permit
    // privilege escalation. Both audit and apply must refuse it, not repair it.
    query(&format!(
        "GRANT {} TO {} WITH INHERIT FALSE, SET TRUE",
        fixture.names[0], fixture.names[1]
    ))
    .execute(&fixture.admin)
    .await
    .unwrap();
    assert!(fixture.profile(false).await.is_err());
    assert!(fixture.profile(true).await.is_err());
    query(&format!(
        "REVOKE {} FROM {}",
        fixture.names[0], fixture.names[1]
    ))
    .execute(&fixture.admin)
    .await
    .unwrap();
    fixture.profile(false).await.unwrap();
    // A post-grant audit failure must roll back the entire grant application.
    raw_sql(&format!("CREATE SCHEMA profile_extra; GRANT CREATE ON SCHEMA profile_extra TO {}; GRANT UPDATE ON stateknot.run_events TO PUBLIC;",fixture.names[1]))
        .execute(&fixture.owner).await.unwrap();
    assert!(fixture.profile(true).await.is_err());
    assert!(
        query_scalar::<_, bool>(
            "SELECT has_table_privilege(current_user,'stateknot.run_events','UPDATE')"
        )
        .fetch_one(&fixture.runtime)
        .await
        .unwrap()
    );
    query("DROP SCHEMA profile_extra")
        .execute(&fixture.owner)
        .await
        .unwrap();
    fixture.profile(true).await.unwrap();
    raw_sql("CREATE TABLE stateknot.future_table (id integer); CREATE FUNCTION stateknot.future_function() RETURNS integer LANGUAGE sql AS 'SELECT 1';")
        .execute(&fixture.owner).await.unwrap();
    assert!(fixture.profile(true).await.is_err());
    denied(&fixture.runtime, "SELECT * FROM stateknot.future_table").await;
    denied(&fixture.runtime, "SELECT stateknot.future_function()").await;
    raw_sql("DROP FUNCTION stateknot.future_function(); DROP TABLE stateknot.future_table;")
        .execute(&fixture.owner)
        .await
        .unwrap();
    fixture.profile(false).await.unwrap();
}

async fn runtime_failure_close(store: &PostgresStore) {
    let mut value = started(store, "role-separated-failure-close").await;
    let key = value.intent.key().clone();
    spawn(store, &value).await.unwrap();
    finish_node(store, &mut value).await;
    let saved = request(store, &value, direct_usage()).await.unwrap();
    assert!(matches!(
        request(store, &value, BudgetUsage::zero()).await.unwrap(),
        RunFailureCloseOutcome::Existing(_)
    ));
    cancellation::reconciler(store)
        .tick(key.tenant_id().clone(), None, CancellationSignal::never())
        .await
        .unwrap();
    let child_usage = BudgetUsage::builder()
        .input_tokens(TokenCount::new(11))
        .build()
        .unwrap();
    cancellation::confirm(
        store,
        key.tenant_id(),
        value.intent.child().provenance().run_id(),
        child_usage.clone(),
    )
    .await
    .unwrap();
    cancellation::reconciler(store)
        .tick(key.tenant_id().clone(), None, CancellationSignal::never())
        .await
        .unwrap();
    tick(store, key.tenant_id()).await.items()[0]
        .result()
        .unwrap();
    let run = store
        .load_run(key.tenant_id(), key.parent_run_id())
        .await
        .unwrap();
    assert_eq!(run.lifecycle().status(), RunStatus::Failed);
    assert_eq!(
        serde_json::to_value(run.lifecycle().terminal_failure().unwrap()).unwrap(),
        serde_json::to_value(saved.record().failure()).unwrap()
    );
    assert_eq!(
        run.lifecycle().terminal_usage(),
        Some(&direct_usage().checked_accumulate(&child_usage).unwrap())
    );
    assert!(tick(store, key.tenant_id()).await.items().is_empty());
}

async fn node_completion_race(store: &PostgresStore) {
    let value = started(store, "role-node-completion-race").await;
    let append = parent_append(&value, "test-node-failed");
    let failure = test_failure("test.role.race", "One durable completion.")
        .with_caused_by_event(append.intent().event_id());
    let outcomes = futures_util::future::join_all((0..24).map(|_| {
        store.fail_node_attempt(append.clone(), &value.node, failure.clone(), direct_usage())
    }))
    .await;
    let mut committed = 0;
    for outcome in outcomes {
        match outcome.unwrap() {
            NodeAttemptCommitOutcome::Committed { .. } => committed += 1,
            NodeAttemptCommitOutcome::Idempotent { .. } => {}
            _ => panic!("unexpected node completion outcome"),
        }
    }
    assert_eq!(committed, 1);
}

async fn skill_acting_window_authorization(store: &PostgresStore) {
    let value = started(store, "role-skill-acting-window").await;
    let provenance = value.fixture.parent.admission().intent().provenance();
    let tenant_id = provenance.tenant_id().clone();
    let approval = SkillActivationApproval::new(
        SkillActivationApprovalId::generate(),
        SkillActivationScope::new(
            tenant_id.clone(),
            provenance.run_id(),
            provenance.thread_id(),
        ),
        SkillAuthorizationSubject::new(
            "mcp",
            "role-profile-test",
            "skill://role-profile/SKILL.md",
            Digest::sha256(b"role profile exact Skill manifest"),
        )
        .unwrap(),
        SkillActivationSource::Direct,
        capability("role-skill-activation-policy"),
        Digest::sha256(b"role profile activation policy artifact"),
        Digest::sha256(b"role profile activation decision evidence"),
        SkillActingWindowDuration::new(DurationMillis::new(60_000).unwrap()).unwrap(),
    )
    .unwrap();
    let request = SkillActingWindowOpenRequest::new(SkillActingWindowId::generate(), approval);
    let window = store
        .open_skill_acting_window(request.clone())
        .await
        .unwrap();
    assert_eq!(
        store.open_skill_acting_window(request).await.unwrap(),
        window
    );
    store
        .assert_skill_acting_window_active(&window)
        .await
        .unwrap();
    store
        .revoke_skill_acting_window(&window, SkillActingWindowRevocationReason::Administrative)
        .await
        .unwrap();
    assert!(matches!(
        store.assert_skill_acting_window_active(&window).await,
        Err(StoreError::SkillActingWindowInactive)
    ));
}

struct RoleFrameSchemas;
impl GraphSchemaValidator for RoleFrameSchemas {
    fn validate(
        &self,
        _: &SchemaReference,
        _: &BoundedJson,
    ) -> Result<(), GraphSchemaValidationError> {
        Ok(())
    }
}

// This qualifies the compound Store transaction under the real runtime login;
// the framework call is not dispatched through an experimental graph driver.
enum RoleFrameCase {
    Return,
    Wait,
    Close,
    PublishedJoinClose,
}
#[allow(clippy::too_many_lines)]
async fn compound_frame_entry(fixture: &Fixture, store: &PostgresStore, case: RoleFrameCase) {
    let wait_case = matches!(case, RoleFrameCase::Wait);
    let published_case = matches!(case, RoleFrameCase::PublishedJoinClose);
    let native = published_case.then(|| {
        provider_native_fixture_with_budget(
            store.clone(),
            false,
            false,
            false,
            None,
            NativeBudgetMode::Durable,
        )
    });
    let wire: Value = serde_json::from_str(include_str!(
        "../../../stateknot-core/tests/fixtures/core-graph-frame-call-v1.json"
    ))
    .unwrap();
    let mut parent: CompiledGraph = serde_json::from_value(wire["compiled"].clone()).unwrap();
    let mut child: CompiledGraph = serde_json::from_value(wire["child"].clone()).unwrap();
    if let Some(native) = &native {
        let child_policy = stateknot_core::GraphChildRunPolicy::new(
            stateknot_core::ChildRunTopologyLimits::new(2, 8, 4).unwrap(),
            [stateknot_core::ChildRunDeclaration::new(
                child.entry_nodes().iter().next().unwrap().clone(),
                stateknot_core::ChildRunSlot::new("analysis").unwrap(),
                native.definition.descriptor(),
                native.definition.graph(),
            )
            .unwrap()],
        )
        .unwrap();
        child = child.with_child_runs(child_policy).unwrap();
    }
    if wait_case {
        let node = child.entry_nodes().iter().next().unwrap().clone();
        child = CompiledGraph::compile(
            child.identity().clone(),
            child.input_schema().clone(),
            child.state_schema().clone(),
            child.update_schema().clone(),
            child.output_schema().clone(),
            child.reducer().clone(),
            child.entry_nodes().clone(),
            [stateknot_core::GraphNode::new(
                node.clone(),
                None,
                stateknot_core::GraphRoutes::default(),
                Some(stateknot_core::ReadyNodes::try_new([node]).unwrap()),
                true,
            )
            .unwrap()],
            child.limits(),
        )
        .unwrap();
    }
    if wait_case || published_case {
        let policy = parent.frame_calls().unwrap();
        let call = &policy.calls()[0];
        let replacement = stateknot_core::GraphFrameCallPolicy::new(
            policy.maximum_depth(),
            policy.maximum_frame_starts(),
            [stateknot_core::GraphFrameCall::new(
                call.node_id().clone(),
                call.slot().clone(),
                &child,
                call.return_route().clone(),
            )
            .unwrap()],
        )
        .unwrap();
        parent = parent.with_frame_calls(replacement).unwrap();
    }
    if let Some(native) = &native {
        let root_policy = stateknot_core::GraphChildRunPolicy::new(
            stateknot_core::ChildRunTopologyLimits::new(2, 8, 4).unwrap(),
            [stateknot_core::ChildRunDeclaration::new(
                NodeId::new("finish").unwrap(),
                stateknot_core::ChildRunSlot::new("analysis").unwrap(),
                native.definition.descriptor(),
                native.definition.graph(),
            )
            .unwrap()],
        )
        .unwrap();
        parent = parent.with_child_runs(root_policy).unwrap();
    }
    let tenant_id = tenant(match case {
        RoleFrameCase::Return => "role-frame-entry",
        RoleFrameCase::Wait => "role-frame-wait",
        RoleFrameCase::Close => "role-frame-close",
        RoleFrameCase::PublishedJoinClose => "role-frame-published-join-close",
    });
    for graph in [&parent, &child] {
        store
            .register_graph_definition(tenant_id.clone(), graph.clone())
            .await
            .unwrap();
    }
    if let Some(native) = &native {
        store
            .register_graph_definition(tenant_id.clone(), native.definition.graph().clone())
            .await
            .unwrap();
    }
    let driver = driver_fixture();
    let template = durable_admission_request(
        &driver,
        tenant_id.clone(),
        AgentRunIds::generate(),
        driver.graph.output_schema().clone(),
        driver.graph.input_schema().clone(),
    );
    let template = template.intent();
    let run = template.provenance().run_id();
    let intent = AgentAdmissionIntent::new(
        template.provenance().clone(),
        template.descriptor().clone(),
        template.request().clone(),
        template.budget_layers().iter().cloned(),
        parent.reference(),
        template.authority().clone(),
    )
    .unwrap();
    let payload = JournalPayload::new(
        parent.state_schema().clone(),
        AgentAdmission::JOURNAL_EVENT_KIND.parse().unwrap(),
        BoundedJson::try_from_value(json!({"intent_digest": intent.intent_digest().to_string()}))
            .unwrap(),
    )
    .unwrap();
    let append = JournalAppend::new(
        JournalExpectation::empty(),
        JournalEventIntent::control_plane(tenant_id.clone(), run, EventId::generate(), payload)
            .unwrap(),
    )
    .unwrap();
    let write = CheckpointWrite::initial(
        tenant_id.clone(),
        run,
        CheckpointId::generate(),
        parent.reference(),
        CheckpointState::new(
            parent.state_schema().clone(),
            BoundedJson::try_from_value(json!({"count":7,"source":"parent"})).unwrap(),
        )
        .unwrap(),
        parent.entry_nodes().clone(),
    )
    .unwrap();
    let AgentAdmissionCommitOutcome::Committed(admission) =
        Box::pin(store.admit_agent_run(intent, append, write, &RoleFrameSchemas))
            .await
            .unwrap()
    else {
        panic!("new role-separated Root admission")
    };
    let lease = store
        .claim_lease(&tenant_id, run, AttemptId::generate())
        .await
        .unwrap()
        .lease()
        .clone();
    let plan = GraphFrameEntryPlan::for_root(
        &parent.frame_calls().unwrap().calls()[0],
        &parent,
        admission.checkpoint(),
        &child,
        CheckpointId::generate(),
        AttemptId::generate(),
        lease.fence().clone(),
    )
    .unwrap();
    let usage = BudgetUsage::builder()
        .graph_depth(ExecutionCount::new(1))
        .event_bytes(ByteCount::new(
            serde_json_canonicalizer::to_vec(admission.event())
                .unwrap()
                .len() as u64,
        ))
        .checkpoint_bytes(ByteCount::new(
            serde_json_canonicalizer::to_vec(admission.checkpoint())
                .unwrap()
                .len() as u64,
        ))
        .build()
        .unwrap();
    let outcomes = futures_util::future::join_all((0..24).map(|_| {
        Box::pin(store.enter_graph_frame(
            plan.clone(),
            EventId::generate(),
            admission.event().head(),
            usage.clone(),
            &RoleFrameSchemas,
        ))
    }))
    .await;
    let mut committed = 0;
    let mut digest = None;
    for outcome in outcomes {
        let record = match outcome.unwrap() {
            GraphFrameEntryCommitOutcome::Committed(record) => {
                committed += 1;
                record
            }
            GraphFrameEntryCommitOutcome::Idempotent(record) => record,
            _ => panic!("unexpected frame entry outcome"),
        };
        assert_eq!(*digest.get_or_insert(record.digest()), record.digest());
    }
    assert_eq!(committed, 1);
    let entry = Box::pin(store.load_graph_frame_entry(&tenant_id, run, plan.frame().namespace()))
        .await
        .unwrap();
    assert_eq!(Some(entry.digest()), digest);
    assert_eq!(
        store
            .load_node_attempt(&tenant_id, &run, plan.attempt_id())
            .await
            .unwrap()
            .start(),
        entry.entry().start()
    );
    assert_eq!(
        store
            .load_current_checkpoint(&tenant_id, run)
            .await
            .unwrap()
            .as_ref(),
        Some(admission.checkpoint())
    );
    let counts: (i64,i64,i64) = query_as("SELECT (SELECT count(*) FROM stateknot.run_events WHERE tenant_id=$1 AND run_id=$2),(SELECT count(*) FROM stateknot.run_checkpoints WHERE tenant_id=$1 AND run_id=$2),(SELECT count(*) FROM stateknot.graph_frame_entries WHERE tenant_id=$1 AND run_id=$2)")
        .bind(tenant_id.as_str()).bind(*run.as_uuid()).fetch_one(&fixture.runtime).await.unwrap();
    assert_eq!(counts, (2, 2, 1));
    match case {
        RoleFrameCase::Wait => {
            Box::pin(scoped_wait(fixture, store, &entry, &child, lease.fence())).await;
        }
        RoleFrameCase::Return => {
            Box::pin(scoped_node_completion(store, &entry, &child, lease.fence())).await;
        }
        RoleFrameCase::Close => {
            Box::pin(scoped_close(fixture, store, &entry, lease.fence(), None)).await;
        }
        RoleFrameCase::PublishedJoinClose => {
            let saved = Box::pin(scoped_publish_join(
                store,
                &entry,
                native.as_ref().unwrap(),
                lease.fence(),
            ))
            .await;
            Box::pin(scoped_close(
                fixture,
                store,
                &entry,
                lease.fence(),
                Some(&saved),
            ))
            .await;
        }
    }
    denied(
        &fixture.retention,
        "SELECT * FROM stateknot.graph_frame_entries LIMIT 1",
    )
    .await;
}

// Exercise the actual scoped SQL path as the standalone runtime LOGIN.
#[allow(clippy::too_many_lines)]
async fn scoped_node_completion(
    store: &PostgresStore,
    entry: &stateknot_store_postgres::StoredGraphFrameEntry,
    graph: &CompiledGraph,
    fence: &stateknot_core::RunFence,
) {
    let plan = stateknot_core::ReadyNodeRecoveryPlanner::for_frame(
        entry.entry().checkpoint().clone(),
        fence.clone(),
    )
    .unwrap()
    .finish(entry.event().head(), entry.event().recorded_at())
    .unwrap();
    let node = plan.nodes()[0].activation().node_id().clone();
    let append = worker_append(
        fence.tenant_id().clone(),
        fence.run_id(),
        EventId::generate(),
        plan.journal_head().clone(),
        fence.clone(),
    );
    let started = Box::pin(store.start_recovered_graph_frame_node_attempt(
        append,
        &plan,
        &node,
        AttemptId::generate(),
    ))
    .await
    .unwrap();
    assert!(matches!(
        started,
        NodeAttemptCommitOutcome::Committed { .. }
    ));
    let intent = stateknot_core::PendingNodeResultIntent::new(
        started.attempt().start().activation().clone(),
        NodeStateChange::Unchanged,
        NodeControl::Terminal {
            output: NodeTerminalOutput::new(
                graph.output_schema().clone(),
                entry
                    .entry()
                    .checkpoint()
                    .checkpoint()
                    .state()
                    .data()
                    .clone(),
            )
            .unwrap(),
        },
        stateknot_core::NodeInvocationBindings::empty(),
    )
    .unwrap();
    let append = worker_append(
        fence.tenant_id().clone(),
        fence.run_id(),
        EventId::generate(),
        started.event().head(),
        fence.clone(),
    );
    let done = Box::pin(store.succeed_node_attempt(
        append.clone(),
        &started.attempt().start().head(),
        intent.clone(),
        BudgetUsage::zero(),
    ))
    .await
    .unwrap();
    assert!(matches!(done, NodeAttemptCommitOutcome::Committed { .. }));
    let retry = Box::pin(store.succeed_node_attempt(
        append,
        &started.attempt().start().head(),
        intent.clone(),
        BudgetUsage::zero(),
    ))
    .await
    .unwrap();
    assert!(matches!(retry, NodeAttemptCommitOutcome::Idempotent { .. }));
    assert_eq!(
        store
            .load_pending_node_result(intent.activation())
            .await
            .unwrap()
            .journal_head(),
        &done.event().head()
    );
    assert_eq!(
        store
            .load_node_attempt(
                fence.tenant_id(),
                &fence.run_id(),
                started.attempt().start().attempt_id()
            )
            .await
            .unwrap()
            .status(),
        NodeAttemptStatus::Succeeded
    );
    let result = store
        .load_pending_node_result(intent.activation())
        .await
        .unwrap();
    let reducer = TestReducer {
        reference: graph.reducer().clone(),
    };
    let barrier = graph
        .plan_frame_barrier(
            entry.entry().checkpoint(),
            std::slice::from_ref(&result),
            CheckpointId::generate(),
            &RoleFrameSchemas,
            &reducer,
        )
        .unwrap();
    let GraphFrameBarrierCommitOutcome::Committed(record) =
        Box::pin(store.commit_graph_frame_barrier(
            barrier.clone(),
            EventId::generate(),
            fence.clone(),
            done.event().head(),
            entry.direct_usage_after().unwrap(),
            &RoleFrameSchemas,
            &reducer,
        ))
        .await
        .unwrap()
    else {
        panic!("standalone runtime must commit a whole barrier");
    };
    let retry = Box::pin(store.commit_graph_frame_barrier(
        barrier.clone(),
        EventId::generate(),
        fence.clone(),
        done.event().head(),
        BudgetUsage::zero(),
        &RoleFrameSchemas,
        &reducer,
    ))
    .await
    .unwrap();
    assert!(matches!(
        retry,
        GraphFrameBarrierCommitOutcome::Idempotent(_)
    ));
    assert_eq!(
        store
            .load_graph_frame_checkpoint(
                fence.tenant_id(),
                fence.run_id(),
                record.checkpoint().frame().namespace(),
                record.checkpoint().checkpoint().checkpoint_id()
            )
            .await
            .unwrap(),
        *record.checkpoint()
    );
    let next = store
        .supersede_lease(fence.tenant_id(), fence.run_id(), AttemptId::generate())
        .await
        .unwrap()
        .lease()
        .fence()
        .clone();
    let observed = store
        .load_run(fence.tenant_id(), fence.run_id())
        .await
        .unwrap()
        .journal_head()
        .unwrap()
        .clone();
    let binding = Box::pin(store.rebind_graph_frame_caller(
        record.checkpoint().frame(),
        AttemptId::generate(),
        EventId::generate(),
        next.clone(),
        observed,
        record.direct_usage_after().unwrap(),
    ))
    .await
    .unwrap();
    assert!(matches!(
        binding,
        NodeAttemptCommitOutcome::Committed { .. }
    ));
    let retry = Box::pin(store.rebind_graph_frame_caller(
        record.checkpoint().frame(),
        AttemptId::generate(),
        EventId::generate(),
        next.clone(),
        entry.event().head(),
        BudgetUsage::zero(),
    ))
    .await
    .unwrap();
    assert!(matches!(retry, NodeAttemptCommitOutcome::Idempotent { .. }));
    assert_eq!(binding.attempt().start(), retry.attempt().start());
    assert_eq!(
        Box::pin(store.load_node_attempt(
            fence.tenant_id(),
            &fence.run_id(),
            binding.attempt().start().attempt_id()
        ))
        .await
        .unwrap()
        .start(),
        binding.attempt().start()
    );
    let usage = record
        .direct_usage_after()
        .unwrap()
        .checked_accumulate(
            &BudgetUsage::builder()
                .graph_steps(ExecutionCount::new(1))
                .retries(ExecutionCount::new(1))
                .event_bytes(ByteCount::new(
                    serde_json_canonicalizer::to_vec(binding.event())
                        .unwrap()
                        .len() as u64,
                ))
                .build()
                .unwrap(),
        )
        .unwrap();
    let GraphFrameReturnCommitOutcome::Committed(returned) = Box::pin(store.return_graph_frame(
        barrier.clone(),
        EventId::generate(),
        next.clone(),
        binding.event().head(),
        usage,
        &RoleFrameSchemas,
        &reducer,
    ))
    .await
    .unwrap() else {
        panic!("standalone runtime must settle a whole return");
    };
    assert_eq!(
        returned.completion().start(),
        &binding.attempt().start().head()
    );
    assert_eq!(
        Box::pin(store.load_graph_frame_return(
            fence.tenant_id(),
            fence.run_id(),
            record.checkpoint().frame().namespace()
        ))
        .await
        .unwrap()
        .unwrap()
        .digest(),
        returned.digest()
    );
    assert_eq!(
        Box::pin(store.load_pending_node_result(returned.result().intent().activation()))
            .await
            .unwrap(),
        *returned.result()
    );
    assert_eq!(
        Box::pin(store.load_node_attempt(
            fence.tenant_id(),
            &fence.run_id(),
            binding.attempt().start().attempt_id()
        ))
        .await
        .unwrap()
        .status(),
        NodeAttemptStatus::Succeeded
    );
    let retry = Box::pin(store.return_graph_frame(
        barrier,
        EventId::generate(),
        next,
        entry.event().head(),
        BudgetUsage::zero(),
        &RoleFrameSchemas,
        &reducer,
    ))
    .await
    .unwrap();
    let GraphFrameReturnCommitOutcome::Idempotent(retry) = retry else {
        panic!("whole return retry");
    };
    assert_eq!(retry.digest(), returned.digest());
}

async fn isolated_retention(fixture: &Fixture, runtime: &PostgresStore) {
    let retention = PostgresStore::connect(&fixture.retention_url, options())
        .await
        .unwrap();
    let shard = SchedulerShardId::new("role-profile-retention").unwrap();
    let registration =
        SchedulerFairnessPolicyRegistration::new(shard.clone(), br#"{"weights":[1]}"#, 1).unwrap();
    runtime
        .register_scheduler_fairness_policy(registration.clone())
        .await
        .unwrap();
    for _ in 0..3 {
        runtime
            .reserve_scheduler_fairness_slot(
                &shard,
                registration.policy_digest(),
                SchedulerReservationId::generate(),
            )
            .await
            .unwrap();
    }
    query("UPDATE stateknot.scheduler_fairness_reservations SET reserved_at=clock_timestamp()-interval '2 hours' WHERE sequence < 2")
        .execute(&fixture.owner).await.unwrap();
    let policy = SchedulerFairnessRetentionPolicy::new(Duration::from_secs(3600), 1).unwrap();
    assert!(matches!(
        runtime.prune_scheduler_fairness_reservations(policy).await,
        Err(StoreError::Database { .. })
    ));
    assert_eq!(
        retention
            .prune_scheduler_fairness_reservations(policy)
            .await
            .unwrap()
            .deleted(),
        1
    );
    assert_eq!(
        retention
            .prune_scheduler_fairness_reservations(policy)
            .await
            .unwrap()
            .deleted(),
        1
    );
    assert_eq!(
        retention
            .prune_scheduler_fairness_reservations(policy)
            .await
            .unwrap()
            .deleted(),
        0
    );
    assert_eq!(
        query_scalar::<_, i64>("SELECT count(*) FROM stateknot.scheduler_fairness_reservations")
            .fetch_one(&fixture.retention)
            .await
            .unwrap(),
        1
    );
    retention.close().await;
}

async fn put_run_policy(
    operator: &PgPool,
    tenant_id: &TenantId,
    operation: uuid::Uuid,
    revision: i64,
    terminal_age: Option<i32>,
) -> Result<Value, sqlx_core::error::Error> {
    query_scalar(
        "SELECT to_jsonb(receipt) FROM stateknot.put_run_retention_policy($1,$2,$3,$4) receipt",
    )
    .bind(tenant_id.as_str())
    .bind(operation)
    .bind(revision)
    .bind(terminal_age)
    .fetch_one(operator)
    .await
}

async fn retire_run(
    operator: &PgPool,
    tenant_id: &TenantId,
    run_id: RunId,
    operation: uuid::Uuid,
    revision: i64,
) -> Result<Value, sqlx_core::error::Error> {
    query_scalar("SELECT to_jsonb(receipt) FROM stateknot.retire_run($1,$2,$3,$4) receipt")
        .bind(tenant_id.as_str())
        .bind(*run_id.as_uuid())
        .bind(operation)
        .bind(revision)
        .fetch_one(operator)
        .await
}

async fn place_legal_hold(
    operator: &PgPool,
    tenant_id: &TenantId,
    run_id: RunId,
    hold_id: uuid::Uuid,
) -> Result<Value, sqlx_core::error::Error> {
    query_scalar("SELECT to_jsonb(receipt) FROM stateknot.place_run_legal_hold($1,$2,$3) receipt")
        .bind(tenant_id.as_str())
        .bind(*run_id.as_uuid())
        .bind(hold_id)
        .fetch_one(operator)
        .await
}

async fn release_legal_hold(
    operator: &PgPool,
    tenant_id: &TenantId,
    run_id: RunId,
    hold_id: uuid::Uuid,
    operation: uuid::Uuid,
) -> Result<Value, sqlx_core::error::Error> {
    query_scalar(
        "SELECT to_jsonb(receipt) FROM stateknot.release_run_legal_hold($1,$2,$3,$4) receipt",
    )
    .bind(tenant_id.as_str())
    .bind(*run_id.as_uuid())
    .bind(hold_id)
    .bind(operation)
    .fetch_one(operator)
    .await
}

fn assert_retention_error(result: Result<Value, sqlx_core::error::Error>, expected: &str) {
    let error = result.unwrap_err();
    assert_eq!(
        error.as_database_error().unwrap().code().as_deref(),
        Some(expected),
        "unexpected retention error: {error}"
    );
}

async fn enable_run_retention(fixture: &Fixture, tenant_id: &TenantId, run_id: RunId) {
    let operator = &fixture.operator;
    assert_retention_error(
        retire_run(operator, tenant_id, run_id, uuid::Uuid::now_v7(), 0).await,
        "55000",
    );

    let disable = uuid::Uuid::now_v7();
    let closed = put_run_policy(operator, tenant_id, disable, 0, None)
        .await
        .unwrap();
    assert_eq!(closed["revision"], 1);
    assert_eq!(closed["terminal_age_seconds"], Value::Null);
    assert_eq!(closed["recorded_by"], fixture.names[3]);
    assert_retention_error(
        retire_run(operator, tenant_id, run_id, uuid::Uuid::now_v7(), 1).await,
        "55000",
    );

    let (first, second) = tokio::join!(
        put_run_policy(operator, tenant_id, uuid::Uuid::now_v7(), 1, Some(0)),
        put_run_policy(operator, tenant_id, uuid::Uuid::now_v7(), 1, Some(0)),
    );
    let enabled = match (first, second) {
        (Ok(receipt), Err(error)) | (Err(error), Ok(receipt)) => {
            assert_retention_error(Err(error), "40001");
            receipt
        }
        other => panic!("one compare-and-set must win: {other:?}"),
    };
    assert_eq!(enabled["revision"], 2);
    assert_eq!(enabled["terminal_age_seconds"], 0);
    assert_eq!(
        put_run_policy(operator, tenant_id, disable, 0, None)
            .await
            .unwrap(),
        closed
    );
    assert_retention_error(
        put_run_policy(operator, tenant_id, disable, 0, Some(0)).await,
        "23505",
    );
    assert_retention_error(
        retire_run(operator, tenant_id, run_id, uuid::Uuid::now_v7(), 1).await,
        "40001",
    );
}

async fn run_legal_holds_gate_retirement(operator: &PgPool, tenant_id: &TenantId, run_id: RunId) {
    let first_hold = uuid::Uuid::now_v7();
    let second_hold = uuid::Uuid::now_v7();
    let placed = place_legal_hold(operator, tenant_id, run_id, first_hold)
        .await
        .unwrap();
    assert_eq!(placed["action"], "placed");
    place_legal_hold(operator, tenant_id, run_id, second_hold)
        .await
        .unwrap();
    assert_retention_error(
        retire_run(operator, tenant_id, run_id, uuid::Uuid::now_v7(), 2).await,
        "55000",
    );

    let release = uuid::Uuid::now_v7();
    let released = release_legal_hold(operator, tenant_id, run_id, first_hold, release)
        .await
        .unwrap();
    assert_eq!(released["action"], "released");
    assert_eq!(released["recorded_by"], placed["recorded_by"]);
    assert_eq!(
        place_legal_hold(operator, tenant_id, run_id, first_hold)
            .await
            .unwrap(),
        placed
    );
    assert_eq!(
        release_legal_hold(operator, tenant_id, run_id, first_hold, release)
            .await
            .unwrap(),
        released
    );
    assert_retention_error(
        retire_run(operator, tenant_id, run_id, uuid::Uuid::now_v7(), 2).await,
        "55000",
    );
    release_legal_hold(
        operator,
        tenant_id,
        run_id,
        second_hold,
        uuid::Uuid::now_v7(),
    )
    .await
    .unwrap();
}

async fn retained_journal(
    store: &PostgresStore,
    tenant_id: &TenantId,
    run_id: RunId,
) -> Vec<JournalHead> {
    let page = store
        .load_journal_page(tenant_id, run_id, None, JournalPageSize::new(64).unwrap())
        .await
        .unwrap();
    assert!(!page.has_more());
    page.events().iter().map(JournalEvent::head).collect()
}

async fn retention_run_snapshot(owner: &PgPool, tenant_id: &TenantId, run_id: RunId) -> Value {
    query_scalar("SELECT jsonb_build_object(
        'run', (SELECT to_jsonb(r) FROM stateknot.runs r WHERE tenant_id=$1 AND run_id=$2),
        'checkpoints', (SELECT jsonb_agg(to_jsonb(c) ORDER BY superstep) FROM stateknot.run_checkpoints c WHERE tenant_id=$1 AND run_id=$2)
    )")
    .bind(tenant_id.as_str())
    .bind(*run_id.as_uuid())
    .fetch_one(owner)
    .await
    .unwrap()
}

async fn runtime_observes_retirement(
    runtime: &PgPool,
    tenant_id: &TenantId,
    run_id: RunId,
) -> bool {
    query_scalar("SELECT stateknot.run_is_retired($1,$2)")
        .bind(tenant_id.as_str())
        .bind(*run_id.as_uuid())
        .fetch_one(runtime)
        .await
        .unwrap()
}

async fn retirement_preserves_scheduler_boundary(
    runtime: &PgPool,
    store: &PostgresStore,
    tenant_id: &TenantId,
    retired: RunId,
) {
    let fixture = crate::driver_fixture();
    let ids = AgentRunIds::generate();
    store
        .register_graph_definition(tenant_id.clone(), fixture.graph.clone())
        .await
        .unwrap();
    let request = crate::durable_admission_request(
        &fixture,
        tenant_id.clone(),
        ids,
        fixture.graph.output_schema().clone(),
        fixture.graph.input_schema().clone(),
    );
    let admission = DurableAgentAdmission::new(store.clone(), fixture.registry).unwrap();
    admission.admit(request).await.unwrap();
    let control_run = ids.run_id();
    assert!(!runtime_observes_retirement(runtime, tenant_id, control_run).await);

    let page = store
        .load_runnable_run_page(tenant_id, None, RunnableRunPageSize::new(4).unwrap())
        .await
        .unwrap();
    let candidates: Vec<_> = page
        .records()
        .iter()
        .map(|candidate| candidate.run().lifecycle().provenance().run_id())
        .collect();
    assert_eq!(candidates, [control_run]);
    assert!(matches!(
        store
            .claim_lease(tenant_id, retired, AttemptId::generate())
            .await,
        Err(StoreError::RunNotRunnable)
    ));
    assert!(matches!(
        store
            .supersede_lease(tenant_id, retired, AttemptId::generate())
            .await,
        Err(StoreError::RunNotRunnable)
    ));
    let acquired = store
        .claim_lease(tenant_id, control_run, AttemptId::generate())
        .await
        .unwrap();
    assert_eq!(acquired.lease().fence().run_id(), control_run);
    store.release_lease(acquired.lease().fence()).await.unwrap();
}

async fn qualify_populated_archive_upgrade(fixture: &Fixture, tenant_id: &TenantId, run_id: RunId) {
    const PREVIOUS_LEDGER: &str = "SELECT jsonb_agg(jsonb_build_array(version, encode(checksum,'hex'), success) ORDER BY version) FROM public._sqlx_migrations WHERE version<=41";
    const RETIREMENT_ROWS: &str = "SELECT jsonb_build_array((SELECT to_jsonb(r) FROM stateknot.run_retirements r WHERE tenant_id=$1 AND run_id=$2),(SELECT jsonb_agg(to_jsonb(h) ORDER BY h.hold_id,h.action) FROM stateknot.run_legal_holds h WHERE tenant_id=$1 AND run_id=$2))";
    const RETENTION_MIGRATION: &str =
        include_str!("../../../stateknot-store-postgres/migrations/0040_run_retention.sql");
    const HELPER: &str = "FUNCTION stateknot.require_new_run_retention_operation";
    let prior_ledger: Value = query_scalar(PREVIOUS_LEDGER)
        .fetch_one(&fixture.owner)
        .await
        .unwrap();
    assert_eq!(prior_ledger.as_array().unwrap().len(), 41);
    let prior_retirement: Value = query_scalar(RETIREMENT_ROWS)
        .bind(tenant_id.as_str())
        .bind(*run_id.as_uuid())
        .fetch_one(&fixture.owner)
        .await
        .unwrap();
    assert!(prior_retirement[0].is_object());
    assert!(!prior_retirement[1].as_array().unwrap().is_empty());
    let prior_run = retention_run_snapshot(&fixture.owner, tenant_id, run_id).await;

    // Reconstruct the exact earlier schema in the disposable, populated fixture.
    // Schemas 42 and 43 added empty ledgers. Schema 44 receipts derive from retained owner rows.
    let mut tx = fixture.owner.begin().await.unwrap();
    rewind_artifact_reference_receipts(&mut tx).await;
    raw_sql(REWIND_ARTIFACT_PUBLICATION)
        .execute(&mut *tx)
        .await
        .unwrap();
    let receipts: i64 = query_scalar("SELECT count(*) FROM stateknot.run_archive_receipts")
        .fetch_one(&mut *tx)
        .await
        .unwrap();
    assert_eq!(receipts, 0);
    raw_sql(
        "DROP FUNCTION stateknot.get_run_archive_receipt(text,uuid);
        DROP FUNCTION stateknot.record_run_archive(text,uuid,uuid,uuid,bytea,integer,jsonb);
        DROP FUNCTION stateknot.observe_run_archive_authority(text,uuid,integer);
        DROP FUNCTION stateknot.parse_run_archive_timestamp(text);
        DROP TABLE stateknot.run_archive_receipts;
        DELETE FROM public._sqlx_migrations WHERE version=42;",
    )
    .execute(&mut *tx)
    .await
    .unwrap();
    let original = RETENTION_MIGRATION
        .split_once(HELPER)
        .unwrap()
        .1
        .split_once("CREATE FUNCTION stateknot.put_run_retention_policy")
        .unwrap()
        .0;
    raw_sql(&format!("CREATE OR REPLACE {HELPER}{original}"))
        .execute(&mut *tx)
        .await
        .unwrap();
    tx.commit().await.unwrap();

    let version: i64 = query_scalar("SELECT max(version) FROM public._sqlx_migrations")
        .fetch_one(&fixture.owner)
        .await
        .unwrap();
    assert_eq!(version, 41);
    let owner_url = fixture.owner.connect_options().to_url_lossy();
    for _ in 0..2 {
        PostgresStore::migrate_database(owner_url.as_str(), options())
            .await
            .unwrap();
    }
    fixture.profile(true).await.unwrap();
    assert_eq!(
        query_scalar::<_, Value>(PREVIOUS_LEDGER)
            .fetch_one(&fixture.owner)
            .await
            .unwrap(),
        prior_ledger
    );
    let upgraded_retirement: Value = query_scalar(RETIREMENT_ROWS)
        .bind(tenant_id.as_str())
        .bind(*run_id.as_uuid())
        .fetch_one(&fixture.owner)
        .await
        .unwrap();
    assert_eq!(upgraded_retirement, prior_retirement);
    assert_eq!(
        retention_run_snapshot(&fixture.owner, tenant_id, run_id).await,
        prior_run
    );
}

struct ArchiveReceiptInput {
    tenant_id: TenantId,
    run_id: RunId,
    retirement: uuid::Uuid,
    authority: Digest,
    max_hold_records: i32,
    proof: Value,
}

impl ArchiveReceiptInput {
    async fn record<'executor>(
        &self,
        connection: impl PgExecutor<'executor>,
        operation: uuid::Uuid,
    ) -> Result<Value, sqlx_core::error::Error> {
        query_scalar("SELECT to_jsonb(receipt) FROM stateknot.record_run_archive($1,$2,$3,$4,$5,$6,$7) receipt")
            .bind(self.tenant_id.as_str())
            .bind(*self.run_id.as_uuid())
            .bind(operation)
            .bind(self.retirement)
            .bind(self.authority.as_bytes())
            .bind(self.max_hold_records)
            .bind(&self.proof)
            .fetch_one(connection)
            .await
    }
}

async fn archive_receipt_fixture(
    fixture: &Fixture,
    tenant_id: &TenantId,
    run_id: RunId,
    retirement: uuid::Uuid,
) -> ArchiveReceiptInput {
    let owner_url = fixture.owner.connect_options().to_url_lossy();
    let source = PostgresStore::connect(owner_url.as_str(), options())
        .await
        .unwrap();
    let snapshot = source
        .begin_retired_run_backup(tenant_id, run_id, NonZeroU32::new(64).unwrap())
        .await
        .unwrap();
    assert_eq!(
        snapshot.evidence().retirement_operation_id(),
        retirement.to_string()
    );
    let authority = snapshot.evidence().authority_digest();
    let backup_digest = Digest::sha256(serde_json::to_vec(snapshot.evidence()).unwrap());
    snapshot.finish().await.unwrap();
    source.close().await;

    let (observed, required, retained): (String, String, String) = query_as(
        r#"SELECT to_char(t,'YYYY-MM-DD"T"HH24:MI:SS.US"Z"'),
                  to_char(t + interval '30 days','YYYY-MM-DD"T"HH24:MI:SS.US"Z"'),
                  to_char(t + interval '60 days','YYYY-MM-DD"T"HH24:MI:SS.US"Z"')
           FROM (SELECT clock_timestamp() AT TIME ZONE 'UTC' AS t) clock"#,
    )
    .fetch_one(&fixture.owner)
    .await
    .unwrap();
    ArchiveReceiptInput {
        tenant_id: tenant_id.clone(),
        run_id,
        retirement,
        authority,
        max_hold_records: 64,
        proof: json!({
            "manifest_sha256": Digest::sha256(b"then verified archive manifest"),
            "backup_evidence_sha256": backup_digest,
            "bucket": "stateknot-backup-evidence",
            "bucket_owner": "123456789012",
            "key": "tenant/backup/retired-run.dump",
            "version_id": "version+/fixture=",
            "byte_length": 524_288,
            "object_sha256": Digest::sha256(b"fixture archive bytes"),
            "kms_key_arn": "arn:aws:kms:us-east-1:123456789012:key/12345678-1234-1234-1234-123456789012",
            "verified_at": observed,
            "restored_at": observed,
            "retention_required_until": required,
            "retain_until": retained,
        }),
    }
}

async fn record_after_retention_lock(
    fixture: &Fixture,
    input: &ArchiveReceiptInput,
    holding: sqlx_core::transaction::Transaction<'_, sqlx_postgres::Postgres>,
) -> Result<Value, sqlx_core::error::Error> {
    let mut writer = fixture.archive_writer.acquire().await.unwrap();
    let pid: i32 = query_scalar("SELECT pg_backend_pid()")
        .fetch_one(&mut *writer)
        .await
        .unwrap();
    let (attempt, ()) = tokio::join!(input.record(&mut *writer, uuid::Uuid::now_v7()), async {
        tokio::time::timeout(Duration::from_secs(10), async {
                while !query_scalar::<_, bool>("SELECT EXISTS (SELECT FROM pg_locks WHERE pid=$1 AND locktype='advisory' AND NOT granted)")
                    .bind(pid)
                    .fetch_one(&fixture.owner)
                    .await
                    .unwrap()
                {
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
            }).await.expect("archive writer must wait on the same tenant lock");
        holding.commit().await.unwrap();
    });
    attempt
}

async fn concurrently_place_archive_hold(fixture: &Fixture, input: &ArchiveReceiptInput) {
    let hold = uuid::Uuid::now_v7();
    let mut holding = fixture.operator.begin().await.unwrap();
    query("SELECT stateknot.place_run_legal_hold($1,$2,$3)")
        .bind(input.tenant_id.as_str())
        .bind(*input.run_id.as_uuid())
        .bind(hold)
        .execute(&mut *holding)
        .await
        .unwrap();
    let attempt = record_after_retention_lock(fixture, input, holding).await;
    assert_retention_error(attempt, "55000");
    release_legal_hold(
        &fixture.operator,
        &input.tenant_id,
        input.run_id,
        hold,
        uuid::Uuid::now_v7(),
    )
    .await
    .unwrap();
}

async fn check_archive_receipt(
    fixture: &Fixture,
    tenant_id: &TenantId,
    run_id: RunId,
    retirement: uuid::Uuid,
) {
    let mut input = Box::pin(archive_receipt_fixture(
        fixture, tenant_id, run_id, retirement,
    ))
    .await;
    let writer = &fixture.archive_writer;
    let operation = uuid::Uuid::now_v7();
    let (left, right) = tokio::join!(
        input.record(writer, operation),
        input.record(writer, operation)
    );
    let recorded = left.unwrap();
    assert_eq!(right.unwrap(), recorded);
    assert_eq!(recorded["recorded_by"], fixture.names[4]);
    assert_eq!(recorded["proof"], input.proof);
    assert_eq!(recorded["retirement_operation_id"], retirement.to_string());
    assert_eq!(recorded["policy_revision"], 2);
    assert_eq!(recorded["max_hold_records"], 64);
    let retrieved: Value = query_scalar(
        "SELECT to_jsonb(receipt) FROM stateknot.get_run_archive_receipt($1,$2) receipt",
    )
    .bind(tenant_id.as_str())
    .bind(operation)
    .fetch_one(writer)
    .await
    .unwrap();
    assert_eq!(retrieved, recorded);
    Box::pin(qualify_populated_artifact_archive_upgrade(
        fixture, &input, operation,
    ))
    .await;
    Box::pin(check_empty_artifact_archive_receipt(
        fixture, &input, operation,
    ))
    .await;
    assert_retention_error(
        put_run_policy(&fixture.operator, tenant_id, operation, 2, Some(0)).await,
        "23505",
    );

    input.max_hold_records -= 1;
    assert_retention_error(input.record(writer, operation).await, "23505");
    input.max_hold_records += 1;
    let original_proof = input.proof.clone();
    input.proof["byte_length"] = json!(1.5);
    assert_retention_error(input.record(writer, uuid::Uuid::now_v7()).await, "22023");
    input.proof = original_proof.clone();
    input.proof["version_id"] = json!("different-version");
    assert_retention_error(input.record(writer, operation).await, "23505");
    input.proof = original_proof;
    let original_tenant = input.tenant_id.clone();
    input.tenant_id = tenant("role-run-archive-other");
    assert_retention_error(input.record(writer, uuid::Uuid::now_v7()).await, "P0002");
    input.tenant_id = original_tenant;
    Box::pin(concurrently_place_archive_hold(fixture, &input)).await;
    assert_retention_error(input.record(writer, uuid::Uuid::now_v7()).await, "40001");
    let fresh = Box::pin(archive_receipt_fixture(
        fixture, tenant_id, run_id, retirement,
    ))
    .await;
    Box::pin(concurrently_disable_archive_policy(fixture, &fresh)).await;
    assert_eq!(input.record(writer, operation).await.unwrap(), recorded);
    for (mutation, expected) in [
        (
            "UPDATE stateknot.run_archive_receipts SET recorded_at=recorded_at WHERE false",
            "55000",
        ),
        (
            "DELETE FROM stateknot.run_archive_receipts WHERE false",
            "55000",
        ),
        ("TRUNCATE stateknot.run_archive_receipts", "0A000"),
        (
            "TRUNCATE stateknot.run_archive_receipts, stateknot.run_archive_artifact_receipts",
            "0A000",
        ),
        (
            "TRUNCATE stateknot.run_archive_receipts, stateknot.run_archive_artifact_receipts, stateknot.artifact_publication_delete_dispatches",
            "55000",
        ),
    ] {
        let error = query(mutation).execute(&fixture.owner).await.unwrap_err();
        assert_eq!(
            error.as_database_error().unwrap().code().as_deref(),
            Some(expected),
            "{mutation}: {error}",
        );
    }
}

async fn qualify_populated_artifact_archive_upgrade(
    fixture: &Fixture,
    input: &ArchiveReceiptInput,
    operation: uuid::Uuid,
) {
    let snapshot = || {
        query_scalar::<_, Value>(
            "SELECT jsonb_build_array(
               (SELECT jsonb_agg(jsonb_build_array(version,encode(checksum,'hex'),success)
                         ORDER BY version) FROM public._sqlx_migrations WHERE version<=44),
               (SELECT to_jsonb(receipt) FROM stateknot.run_archive_receipts receipt
                 WHERE tenant_id=$1 AND operation_id=$2))",
        )
        .bind(input.tenant_id.as_str())
        .bind(operation)
        .fetch_one(&fixture.owner)
    };
    let previous = snapshot().await.unwrap();
    assert_eq!(previous[0].as_array().unwrap().len(), 44);
    assert!(previous[1].is_object());

    let mut transaction = fixture.owner.begin().await.unwrap();
    artifact_publication_sweep::rewind(&mut transaction).await;
    raw_sql(REWIND_ARTIFACT_ARCHIVE)
        .execute(&mut *transaction)
        .await
        .unwrap();
    let version: i64 = query_scalar("SELECT max(version) FROM public._sqlx_migrations")
        .fetch_one(&mut *transaction)
        .await
        .unwrap();
    assert_eq!(version, 44);
    transaction.commit().await.unwrap();

    let owner_url = fixture.owner.connect_options().to_url_lossy();
    for _ in 0..2 {
        PostgresStore::migrate_database(owner_url.as_str(), options())
            .await
            .unwrap();
    }
    fixture.profile(true).await.unwrap();
    fixture.profile(false).await.unwrap();
    assert_eq!(snapshot().await.unwrap(), previous);
    let receipts: i64 =
        query_scalar("SELECT count(*) FROM stateknot.run_archive_artifact_receipts")
            .fetch_one(&fixture.owner)
            .await
            .unwrap();
    assert_eq!(
        receipts, 0,
        "schema 45 must not invent archive verification evidence"
    );
}

async fn check_empty_artifact_archive_receipt(
    fixture: &Fixture,
    input: &ArchiveReceiptInput,
    operation: uuid::Uuid,
) {
    let proof = json!({
        "manifest_sha256": input.proof["manifest_sha256"],
        "backup_evidence_sha256": input.proof["backup_evidence_sha256"],
        "inventory_sha256": Digest::sha256(b"fixture verified empty Artifact inventory"),
        "bucket": input.proof["bucket"],
        "bucket_owner": input.proof["bucket_owner"],
        "kms_key_arn": input.proof["kms_key_arn"],
        "verified_at": input.proof["verified_at"],
        "retention_required_until": input.proof["retention_required_until"],
        "retain_until": null,
        "total_bytes": 0,
        "objects": [],
    });
    let writer = &fixture.archive_writer;
    let record = |proof: &Value| {
        query_scalar::<_, Value>(
            "SELECT to_jsonb(receipt) FROM stateknot.record_run_archive_artifacts($1,$2,$3,$4) receipt",
        )
        .bind(input.tenant_id.as_str())
        .bind(*input.run_id.as_uuid())
        .bind(operation)
        .bind(proof.clone())
        .fetch_one(writer)
    };
    let (initial, replay) = tokio::join!(record(&proof), record(&proof));
    let recorded = initial.unwrap();
    assert_eq!(replay.unwrap(), recorded);
    assert_eq!(recorded["proof"], proof);
    assert_eq!(recorded["recorded_by"], fixture.names[4]);
    assert_eq!(recorded["policy_revision"], 2);
    let loaded: Value = query_scalar(
        "SELECT to_jsonb(receipt) FROM stateknot.get_run_archive_artifact_receipt($1,$2) receipt",
    )
    .bind(input.tenant_id.as_str())
    .bind(operation)
    .fetch_one(writer)
    .await
    .unwrap();
    assert_eq!(loaded, recorded);

    let mut changed = proof;
    changed["inventory_sha256"] = json!(Digest::sha256(b"different verified inventory"));
    assert_retention_error(record(&changed).await, "23505");
    for (mutation, expected) in [
        (
            "UPDATE stateknot.run_archive_artifact_receipts SET recorded_at=recorded_at WHERE false",
            "55000",
        ),
        (
            "DELETE FROM stateknot.run_archive_artifact_receipts WHERE false",
            "55000",
        ),
        // PostgreSQL checks referencing tables before firing statement triggers.
        ("TRUNCATE stateknot.run_archive_artifact_receipts", "0A000"),
        (
            "TRUNCATE stateknot.run_archive_artifact_receipts, stateknot.artifact_publication_delete_dispatches",
            "55000",
        ),
    ] {
        assert_retention_error(
            query(mutation)
                .execute(&fixture.owner)
                .await
                .map(|_| Value::Null),
            expected,
        );
    }
}

async fn concurrently_disable_archive_policy(fixture: &Fixture, input: &ArchiveReceiptInput) {
    let mut changing = fixture.operator.begin().await.unwrap();
    let revision: i64 = query_scalar(
        "SELECT receipt.revision FROM stateknot.put_run_retention_policy($1,$2,$3,NULL::integer) receipt",
    )
    .bind(input.tenant_id.as_str())
    .bind(uuid::Uuid::now_v7())
    .bind(2_i64)
    .fetch_one(&mut *changing)
    .await
    .unwrap();
    assert_eq!(revision, 3);
    assert_retention_error(
        record_after_retention_lock(fixture, input, changing).await,
        "55000",
    );
}

fn publication_artifact(tenant_id: &TenantId, run_id: RunId, event_id: EventId) -> ArtifactRef {
    let owner = PrincipalIdentity::new(
        "https://issuer.example.com/stateknot".parse().unwrap(),
        "role-profile-artifacts".parse().unwrap(),
    );
    ArtifactRef::new(
        ArtifactIdentity::new(tenant_id.clone(), ArtifactId::generate()),
        ArtifactPresentation::new(ArtifactName::new("artifact.txt").unwrap(), None),
        ArtifactRepresentation::new(
            "text/plain".parse().unwrap(),
            ArtifactModality::Text,
            ByteCount::new(4),
            Digest::sha256(b"body"),
            None,
        )
        .unwrap(),
        ContentMetadata::untrusted(
            ContentSource::Artifact,
            SecurityLabel::new("external/a2a").unwrap(),
        ),
        RetentionClass::new("standard").unwrap(),
        ArtifactProvenance::new(owner, None, run_id, event_id),
        ArtifactParents::empty(),
    )
    .unwrap()
}

fn publication_registration(
    artifact: &ArtifactRef,
    registration_key: Digest,
    object_key: String,
    version: &str,
) -> ArtifactRegistration {
    let locator = ArtifactStorageLocator::new(
        PUBLICATION_NAMESPACE,
        object_key,
        Some(version.to_owned()),
        None,
    )
    .unwrap();
    ArtifactRegistration::new(registration_key, artifact.clone(), locator)
}

async fn insert_artifact_as_runtime(
    runtime: &PgPool,
    registration: &ArtifactRegistration,
) -> Result<Value, sqlx_core::error::Error> {
    let artifact = registration.artifact();
    let identity = artifact.identity();
    let bytes = serde_json_canonicalizer::to_vec(artifact).unwrap();
    let locator = registration.locator();
    query_scalar(
        "INSERT INTO stateknot.artifacts
            (tenant_id,artifact_id,registration_key_digest,artifact_ref_digest,artifact_ref_bytes,
             content_byte_length,content_digest,provenance_run_id,provenance_event_id,
             storage_namespace,object_key,object_version,registered_at)
         VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,clock_timestamp())
         RETURNING to_jsonb(artifacts)",
    )
    .bind(identity.tenant_id().as_str())
    .bind(*identity.artifact_id().as_uuid())
    .bind(registration.registration_key().as_bytes())
    .bind(Digest::sha256(&bytes).as_bytes())
    .bind(&bytes)
    .bind(i64::try_from(artifact.representation().byte_length().get()).unwrap())
    .bind(artifact.representation().digest().as_bytes())
    .bind(*artifact.provenance().run_id().as_uuid())
    .bind(*artifact.provenance().event_id().as_uuid())
    .bind(locator.storage_namespace())
    .bind(locator.object_key())
    .bind(locator.object_version())
    .fetch_one(runtime)
    .await
}

async fn publication_upgrade_rows(owner: &PgPool, artifact: &ArtifactRef) -> Value {
    query_scalar(
        "SELECT jsonb_build_array(
           (SELECT to_jsonb(a) FROM stateknot.artifacts a WHERE tenant_id=$1 AND artifact_id=$2),
           (SELECT jsonb_agg(to_jsonb(r) ORDER BY operation_id)
            FROM stateknot.run_archive_receipts r WHERE tenant_id=$1 AND run_id=$3)
         )",
    )
    .bind(artifact.identity().tenant_id().as_str())
    .bind(*artifact.identity().artifact_id().as_uuid())
    .bind(*artifact.provenance().run_id().as_uuid())
    .fetch_one(owner)
    .await
    .unwrap()
}

async fn qualify_populated_publication_upgrade(
    fixture: &Fixture,
    store: &PostgresStore,
    tenant_id: &TenantId,
    run_id: RunId,
    event_id: EventId,
) {
    const LEDGER: &str = "SELECT jsonb_agg(jsonb_build_array(version,encode(checksum,'hex'),success) ORDER BY version) FROM public._sqlx_migrations WHERE version<=42";
    const PUBLICATION_COUNT: &str = "SELECT count(*) FROM stateknot.artifact_publications";
    let mut tx = fixture.owner.begin().await.unwrap();
    let publications: i64 = query_scalar(PUBLICATION_COUNT)
        .fetch_one(&mut *tx)
        .await
        .unwrap();
    assert_eq!(publications, 0);
    rewind_artifact_reference_receipts(&mut tx).await;
    raw_sql(REWIND_ARTIFACT_PUBLICATION)
        .execute(&mut *tx)
        .await
        .unwrap();
    let version: i64 = query_scalar("SELECT max(version) FROM public._sqlx_migrations")
        .fetch_one(&mut *tx)
        .await
        .unwrap();
    assert_eq!(version, 42);
    tx.commit().await.unwrap();
    let ledger: Value = query_scalar(LEDGER)
        .fetch_one(&fixture.owner)
        .await
        .unwrap();
    assert_eq!(ledger.as_array().unwrap().len(), 42);
    assert_eq!(ledger[41][0], 42);
    let legacy = publication_artifact(tenant_id, run_id, event_id);
    let registration = publication_registration(
        &legacy,
        Digest::sha256(b"schema 42 artifact"),
        format!("stateknot/artifacts/v1/{}", legacy.identity().artifact_id()),
        "schema-42-object-version",
    );
    Box::pin(insert_artifact_as_runtime(&fixture.runtime, &registration))
        .await
        .unwrap();
    let original = publication_upgrade_rows(&fixture.owner, &legacy).await;
    assert!(original[0].is_object());
    assert!(!original[1].as_array().unwrap().is_empty());

    let owner_url = fixture.owner.connect_options().to_url_lossy();
    for _ in 0..2 {
        PostgresStore::migrate_database(owner_url.as_str(), options())
            .await
            .unwrap();
    }
    fixture.profile(true).await.unwrap();
    assert_eq!(
        query_scalar::<_, Value>(LEDGER)
            .fetch_one(&fixture.owner)
            .await
            .unwrap(),
        ledger
    );
    assert_eq!(
        publication_upgrade_rows(&fixture.owner, &legacy).await,
        original
    );
    let recovered = Box::pin(store.reserve_artifact_publication(
        registration.registration_key(),
        &legacy,
        PUBLICATION_NAMESPACE,
    ))
    .await
    .unwrap();
    let ArtifactPublication::Registered(recovered) = recovered else {
        panic!("the upgraded legacy artifact must retain its original registration");
    };
    assert_eq!(recovered.registration(), &registration);
    assert_eq!(
        query_scalar::<_, i64>(PUBLICATION_COUNT)
            .fetch_one(&fixture.owner)
            .await
            .unwrap(),
        0
    );
}

#[allow(clippy::too_many_lines)]
async fn qualify_artifact_publication(
    fixture: &Fixture,
    store: &PostgresStore,
    tenant_id: &TenantId,
    run_id: RunId,
    event_id: EventId,
) {
    Box::pin(qualify_populated_publication_upgrade(
        fixture, store, tenant_id, run_id, event_id,
    ))
    .await;
    let artifact = publication_artifact(tenant_id, run_id, event_id);
    let artifact_id = artifact.identity().artifact_id();
    let registration_key = Digest::sha256(b"managed publication in role fixture");
    let tenant_digest = Digest::sha256(tenant_id.as_str().as_bytes()).to_string();
    let tenant_hash = tenant_digest.strip_prefix("sha256:").unwrap();
    let prefix = format!("stateknot/artifacts/v2/{tenant_hash}/{artifact_id}/");
    let unreserved = publication_registration(
        &artifact,
        registration_key,
        format!("{prefix}{}", uuid::Uuid::now_v7()),
        "unreserved-version",
    );
    assert_retention_error(
        Box::pin(insert_artifact_as_runtime(&fixture.runtime, &unreserved)).await,
        "55000",
    );

    let reserve =
        || store.reserve_artifact_publication(registration_key, &artifact, PUBLICATION_NAMESPACE);
    let mut gate = fixture.owner.begin().await.unwrap();
    query("SELECT stateknot.lock_artifact_publication_tenant($1)")
        .bind(tenant_id.as_str())
        .execute(&mut *gate)
        .await
        .unwrap();
    let (first, retry, ()) = tokio::join!(
        Box::pin(reserve()),
        Box::pin(reserve()),
        release_concurrent_publications(fixture, gate),
    );
    let (ArtifactPublication::Reserved(first_key), ArtifactPublication::Reserved(retry_key)) =
        (first.unwrap(), retry.unwrap())
    else {
        panic!("concurrent exact reservations must return the existing publication key");
    };
    assert_eq!(first_key, retry_key);
    assert!(first_key.starts_with(&prefix));
    let old = publication_registration(&artifact, registration_key, first_key, "late-version");
    let legacy = publication_registration(
        &artifact,
        registration_key,
        format!("stateknot/artifacts/v1/{artifact_id}"),
        "legacy-version",
    );
    assert_retention_error(
        Box::pin(insert_artifact_as_runtime(&fixture.runtime, &legacy)).await,
        "55000",
    );
    assert!(matches!(
        Box::pin(store.reserve_artifact_publication(
            Digest::sha256(b"conflicting registration key"),
            &artifact,
            PUBLICATION_NAMESPACE,
        ))
        .await,
        Err(StoreError::ArtifactRegistrationConflict)
    ));

    // Advance this isolated fixture's uncommitted reservation past the
    // database deadline while keeping its required one-hour duration.
    let expired = query(
        "UPDATE stateknot.artifact_publications
         SET started_at=started_at - interval '2 hours', expires_at=expires_at - interval '2 hours'
         WHERE tenant_id=$1 AND artifact_id=$2 AND committed_at IS NULL AND retired_at IS NULL",
    )
    .bind(tenant_id.as_str())
    .bind(*artifact_id.as_uuid())
    .execute(&fixture.owner)
    .await
    .unwrap();
    assert_eq!(expired.rows_affected(), 1);
    assert!(matches!(
        Box::pin(store.register_artifact(old.clone())).await,
        Err(StoreError::ArtifactPublicationUnavailable)
    ));
    let ArtifactPublication::Reserved(next_key) = Box::pin(reserve()).await.unwrap() else {
        panic!("an expired uncommitted intent must be replaced");
    };
    assert_ne!(next_key, old.locator().object_key());
    assert!(next_key.starts_with(&prefix));
    assert!(matches!(
        Box::pin(store.register_artifact(old)).await,
        Err(StoreError::ArtifactPublicationUnavailable)
    ));

    let current =
        publication_registration(&artifact, registration_key, next_key, "current-version");
    let committed = Box::pin(store.register_artifact(current.clone()))
        .await
        .unwrap();
    assert!(matches!(
        committed,
        ArtifactRegistrationOutcome::Registered(_)
    ));
    let ArtifactPublication::Registered(recovered) = Box::pin(reserve()).await.unwrap() else {
        panic!("a lost acknowledgement must recover the committed registration");
    };
    assert_eq!(&*recovered, committed.stored());
    let replay = Box::pin(store.register_artifact(current)).await.unwrap();
    assert!(matches!(replay, ArtifactRegistrationOutcome::Idempotent(_)));
    assert_eq!(replay.stored(), committed.stored());
    let observations: Vec<(bool, Option<String>)> = query_as(
        "SELECT retired_at IS NOT NULL, committed_version
         FROM stateknot.artifact_publications WHERE tenant_id=$1 AND artifact_id=$2
         ORDER BY started_at",
    )
    .bind(tenant_id.as_str())
    .bind(*artifact_id.as_uuid())
    .fetch_all(&fixture.owner)
    .await
    .unwrap();
    assert_eq!(
        observations,
        [(true, None), (false, Some("current-version".to_owned()))]
    );
}

async fn release_concurrent_publications(
    fixture: &Fixture,
    gate: sqlx_core::transaction::Transaction<'_, sqlx_postgres::Postgres>,
) {
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let waiting: i64 = query_scalar(
                "SELECT count(*) FROM pg_locks l JOIN pg_stat_activity a USING (pid)
                 WHERE a.datname=current_database() AND a.usename::text=$1
                   AND l.locktype='advisory' AND NOT l.granted",
            )
            .bind(&fixture.names[1])
            .fetch_one(&fixture.owner)
            .await
            .unwrap();
            if waiting == 2 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("both runtime reservations must wait on the tenant publication lock");
    gate.commit().await.unwrap();
}

async fn rewind_artifact_reference_receipts(
    transaction: &mut sqlx_core::transaction::Transaction<'_, sqlx_postgres::Postgres>,
) {
    // The synthetic sources predate this derived evidence. Keep every owner row.
    artifact_publication_sweep::rewind(transaction).await;
    raw_sql(REWIND_ARTIFACT_ARCHIVE)
        .execute(&mut **transaction)
        .await
        .unwrap();
    raw_sql(REWIND_ARTIFACT_REFERENCES)
        .execute(&mut **transaction)
        .await
        .unwrap();
}

async fn qualify_populated_artifact_reference_upgrade(
    fixture: &Fixture,
    tenant: &TenantId,
    run: RunId,
) {
    let snapshot = || {
        query_scalar::<_, Value>(
            "SELECT jsonb_build_array(
               (SELECT jsonb_agg(jsonb_build_array(version, encode(checksum,'hex'), success)
                         ORDER BY version) FROM public._sqlx_migrations WHERE version<=43),
               (SELECT jsonb_agg(to_jsonb(p) ORDER BY p.artifact_id,p.generation)
                  FROM stateknot.artifact_publications p
                 WHERE p.tenant_id=$1 AND p.provenance_run_id=$2),
               (SELECT jsonb_agg(to_jsonb(a) ORDER BY a.artifact_id)
                  FROM stateknot.artifacts a
                 WHERE a.tenant_id=$1 AND a.provenance_run_id=$2))",
        )
        .bind(tenant.as_str())
        .bind(*run.as_uuid())
        .fetch_one(&fixture.owner)
    };

    let previous = snapshot().await.unwrap();
    assert_eq!(previous[0].as_array().unwrap().len(), 43);
    assert!(!previous[1].as_array().unwrap().is_empty());
    assert!(!previous[2].as_array().unwrap().is_empty());
    let mut transaction = fixture.owner.begin().await.unwrap();
    rewind_artifact_reference_receipts(&mut transaction).await;
    let version: i64 = query_scalar("SELECT max(version) FROM public._sqlx_migrations")
        .fetch_one(&mut *transaction)
        .await
        .unwrap();
    assert_eq!(version, 43);
    transaction.commit().await.unwrap();

    let owner_url = fixture.owner.connect_options().to_url_lossy();
    for _ in 0..2 {
        PostgresStore::migrate_database(owner_url.as_str(), options())
            .await
            .unwrap();
    }
    fixture.profile(true).await.unwrap();
    assert_eq!(snapshot().await.unwrap(), previous);
    let receipts: (i64, i64) = query_as(
        "SELECT (SELECT count(*) FROM stateknot.artifact_reference_owners),
                (SELECT count(*) FROM stateknot.artifact_reference_pins)",
    )
    .fetch_one(&fixture.owner)
    .await
    .unwrap();
    assert_eq!(
        receipts,
        (0, 0),
        "migration must leave historical owners unclassified"
    );
}

async fn qualify_retirement_extensions(
    fixture: &Fixture,
    store: &PostgresStore,
    tenant_id: &TenantId,
    run_id: RunId,
    retirement: uuid::Uuid,
    event_id: EventId,
) {
    Box::pin(qualify_populated_archive_upgrade(
        fixture, tenant_id, run_id,
    ))
    .await;
    Box::pin(check_archive_receipt(
        fixture, tenant_id, run_id, retirement,
    ))
    .await;
    Box::pin(qualify_artifact_publication(
        fixture, store, tenant_id, run_id, event_id,
    ))
    .await;
    Box::pin(qualify_populated_artifact_reference_upgrade(
        fixture, tenant_id, run_id,
    ))
    .await;
    Box::pin(artifact_publication_sweep::qualify(
        fixture, store, tenant_id, run_id, event_id,
    ))
    .await;
}

async fn isolated_run_retention(fixture: &Fixture, store: &PostgresStore) {
    let operator = &fixture.operator;
    // Use the ordinary successful graph created with the standalone runtime LOGIN above.
    let (tenant_name, run_uuid): (String, uuid::Uuid) = query_as(
        "SELECT tenant_id,run_id FROM stateknot.runs WHERE tenant_id LIKE 'role-ordinary-root-v2-%' AND lifecycle_status='succeeded'",
    )
    .fetch_one(&fixture.owner)
    .await
    .unwrap();
    let tenant_id = TenantId::new(tenant_name).unwrap();
    let run_id = RunId::from_uuid(run_uuid).unwrap();
    let original = store.load_run(&tenant_id, run_id).await.unwrap();
    assert_eq!(original.lifecycle().status(), RunStatus::Succeeded);
    assert!(original.lease().is_none() && original.checkpoint().is_some());
    let chain = retained_journal(store, &tenant_id, run_id).await;
    assert_eq!(chain.last(), original.journal_head());
    assert!(!chain.is_empty());
    let original_rows = retention_run_snapshot(&fixture.owner, &tenant_id, run_id).await;
    assert!(!runtime_observes_retirement(&fixture.runtime, &tenant_id, run_id).await);

    Box::pin(enable_run_retention(fixture, &tenant_id, run_id)).await;
    let pending_run = RunId::generate();
    store
        .admit_run(provenance(tenant_id.clone(), pending_run))
        .await
        .unwrap();
    assert_retention_error(
        retire_run(operator, &tenant_id, pending_run, uuid::Uuid::now_v7(), 2).await,
        "55000",
    );
    let wrong_tenant = tenant("role-ordinary-root-v2-other");
    assert_retention_error(
        retire_run(operator, &wrong_tenant, run_id, uuid::Uuid::now_v7(), 0).await,
        "P0002",
    );
    assert_retention_error(
        place_legal_hold(operator, &wrong_tenant, run_id, uuid::Uuid::now_v7()).await,
        "P0002",
    );
    Box::pin(run_legal_holds_gate_retirement(
        operator, &tenant_id, run_id,
    ))
    .await;

    let operation = uuid::Uuid::now_v7();
    let receipt = retire_run(operator, &tenant_id, run_id, operation, 2)
        .await
        .unwrap();
    assert!(runtime_observes_retirement(&fixture.runtime, &tenant_id, run_id).await);
    assert!(!runtime_observes_retirement(&fixture.runtime, &wrong_tenant, run_id).await);
    assert_eq!(receipt["policy_revision"], 2);
    assert_eq!(receipt["recorded_by"], fixture.names[3]);
    let head = original.journal_head().unwrap();
    assert_eq!(receipt["journal_sequence"], head.sequence().get());
    assert_eq!(receipt["journal_event_id"], head.event_id().to_string());
    Box::pin(qualify_retirement_extensions(
        fixture,
        store,
        &tenant_id,
        run_id,
        operation,
        head.event_id(),
    ))
    .await;
    assert_eq!(
        retire_run(operator, &tenant_id, run_id, operation, 2)
            .await
            .unwrap(),
        receipt
    );
    assert_retention_error(
        retire_run(operator, &tenant_id, run_id, uuid::Uuid::now_v7(), 3).await,
        "23505",
    );
    let recorded: Value = query_scalar("SELECT to_jsonb(receipt) FROM stateknot.run_retirements receipt WHERE tenant_id=$1 AND run_id=$2")
        .bind(tenant_id.as_str()).bind(*run_id.as_uuid()).fetch_one(operator).await.unwrap();
    assert_eq!(recorded, receipt);

    let after = store.load_run(&tenant_id, run_id).await.unwrap();
    assert_eq!(after.journal_head(), original.journal_head());
    assert_eq!(after.checkpoint(), original.checkpoint());
    assert_eq!(
        serde_json::to_value(after.lifecycle()).unwrap(),
        serde_json::to_value(original.lifecycle()).unwrap()
    );
    assert_eq!(retained_journal(store, &tenant_id, run_id).await, chain);
    Box::pin(retirement_preserves_scheduler_boundary(
        &fixture.runtime,
        store,
        &tenant_id,
        run_id,
    ))
    .await;
    assert_eq!(
        retention_run_snapshot(&fixture.owner, &tenant_id, run_id).await,
        original_rows
    );
}

#[tokio::test]
async fn trusted_sql_role_profile_enforces_privileges_and_runs_durable_work() {
    let Some(fixture) = Fixture::create().await else {
        return;
    };
    privilege_rejections(&fixture).await;
    run_retention_privileges(&fixture).await;
    run_archive_privileges(&fixture).await;
    artifact_publication_privileges(&fixture).await;
    Box::pin(artifact_reference_privileges(&fixture)).await;
    artifact_publication_sweep::privileges(&fixture).await;
    drift_is_rejected(&fixture).await;
    let store = PostgresStore::connect(&fixture.runtime_url, options())
        .await
        .unwrap();
    Box::pin(runtime_failure_close(&store)).await;
    Box::pin(crate::ordinary_root::qualify_trusted_graph_with_store(
        &store,
        "role-ordinary-root-v2",
    ))
    .await;
    Box::pin(isolated_run_retention(&fixture, &store)).await;
    Box::pin(super::super::join::qualify_join_with_store(&store)).await;
    Box::pin(crate::qualify_agent_service_with_store(&store)).await;
    Box::pin(qualify_artifact_reference_receipts(&fixture, &store)).await;
    Box::pin(crate::qualify_provider_native_with_store(&store, false)).await;
    Box::pin(crate::qualify_provider_native_tool_recovery(
        &store,
        2,
        crate::ToolRecovery::ColdAfterReconciliation(&fixture.runtime_url),
    ))
    .await;
    node_completion_race(&store).await;
    skill_acting_window_authorization(&store).await;
    Box::pin(compound_frame_entry(
        &fixture,
        &store,
        RoleFrameCase::Return,
    ))
    .await;
    Box::pin(compound_frame_entry(&fixture, &store, RoleFrameCase::Wait)).await;
    Box::pin(compound_frame_entry(&fixture, &store, RoleFrameCase::Close)).await;
    Box::pin(compound_frame_entry(
        &fixture,
        &store,
        RoleFrameCase::PublishedJoinClose,
    ))
    .await;
    isolated_retention(&fixture, &store).await;
    let snapshot = "SELECT jsonb_agg(jsonb_build_array(tenant_id,run_id,journal_sequence,journal_digest) ORDER BY tenant_id,run_id) FROM stateknot.runs";
    let before: Value = query_scalar(snapshot)
        .fetch_one(&fixture.owner)
        .await
        .unwrap();
    fixture.profile(true).await.unwrap();
    let after: Value = query_scalar(snapshot)
        .fetch_one(&fixture.owner)
        .await
        .unwrap();
    assert_eq!(before, after);
    fixture.profile(false).await.unwrap();
    let version: String = query_scalar("SHOW server_version")
        .fetch_one(&fixture.owner)
        .await
        .unwrap();
    let schema_version: i64 = query_scalar("SELECT max(version) FROM public._sqlx_migrations")
        .fetch_one(&fixture.owner)
        .await
        .unwrap();
    assert_eq!(schema_version, 47);
    store.close().await;
    fixture.cleanup().await;
    emit_role_profile_evidence(schema_version, &version);
}

fn emit_role_profile_evidence(schema_version: i64, version: &str) {
    let mut evidence = json!({
            "profile":"trusted-server-roles-v1","schema":schema_version,"postgres":version,
            "separate_login_connections":true,"owner_is_non_superuser":true,
            "effective_acl_audit":true,"privilege_rejections":true,"drift_rejected":true,
        "runtime_failure_close":true,"join_checkpoint_recovery":true,
        "agent_service_submission":true,"provider_native_recovery":true,
        "concurrent_submission_and_completion":24,
        "skill_acting_window_authorization":true,
        "compound_frame_entry_race":24,
        "compound_frame_entry_reload":true,
        "scoped_node_start_success_reload":true,
        "scoped_barrier_commit_retry_reload":true,
        "framework_caller_rebind_retry_reload":true,
        "whole_frame_return_retry_reload":true,
        "whole_frame_wait_resolve_resume":true,
        "graph_wait_elapsed_and_registered_real_runtime_login":true,
        "graph_wait_runtime_update_delete_and_retention_rejected":true,
        "whole_frame_closure_retry_reload_terminal":true,
        "published_unconsumed_scoped_join_stop_v3_real_runtime_login":true,
        "partial_tool_charge_cold_recovery_real_runtime_login":true,
            "run_retention_operator_metadata_only":true,
            "run_retention_default_disabled_and_policy_cas":true,
            "run_retention_overlapping_holds":true,
            "run_retirement_preserves_journal_and_checkpoint":true,
            "run_retirement_visibility_runtime_acl":true,
            "run_archive_writer_execute_only":true,
            "archive_receipt_populated_schema41_upgrade":true,
            "run_archive_receipt_exact_replay_and_hold_race":true,
            "run_archive_receipt_policy_race":true,
            "run_retirement_rejects_leases_and_preserves_visible_control":true,
        "populated_reapply":true,
        "isolated_retention":true,"fixture_cleaned":true,
            "invariants":"passed"
    });
    evidence["artifact_publication_fencing"] = Value::Bool(true);
    evidence["artifact_publication_populated_schema42_upgrade"] = Value::Bool(true);
    evidence["artifact_reference_receipts"] = Value::Bool(true);
    evidence["artifact_archive_receipts"] = Value::Bool(true);
    evidence["artifact_publication_sweep"] = Value::Bool(true);
    println!("\nSTATEKNOT_ROLE_PROFILE_EVIDENCE={evidence}");
}

// A real standalone runtime LOGIN owns every scoped registration/resolution.
#[allow(clippy::too_many_lines)]
async fn scoped_wait(
    fixture: &Fixture,
    store: &PostgresStore,
    entry: &stateknot_store_postgres::StoredGraphFrameEntry,
    graph: &CompiledGraph,
    fence: &stateknot_core::RunFence,
) {
    let base = entry.entry().checkpoint();
    let ready = stateknot_core::ReadyNodeRecoveryPlanner::for_frame(base.clone(), fence.clone())
        .unwrap()
        .finish(entry.event().head(), entry.event().recorded_at())
        .unwrap();
    let node = base.checkpoint().ready_nodes().iter().next().unwrap();
    let started = Box::pin(store.start_recovered_graph_frame_node_attempt(
        worker_append(
            fence.tenant_id().clone(),
            fence.run_id(),
            EventId::generate(),
            entry.event().head(),
            fence.clone(),
        ),
        &ready,
        node,
        AttemptId::generate(),
    ))
    .await
    .unwrap();
    let interrupt_id = stateknot_core::InterruptId::generate();
    let principal = stateknot_core::PrincipalIdentity::new(
        "https://issuer.example.com/role-frame".parse().unwrap(),
        "approver".parse().unwrap(),
    );
    let payload = JournalPayload::new(
        graph.state_schema().clone(),
        "frame-approval-requested".parse().unwrap(),
        base.checkpoint().state().data().clone(),
    )
    .unwrap();
    let elapsed_timer_id = stateknot_core::TimerId::generate();
    let waits = stateknot_core::NodeWaits::try_new([
        stateknot_core::NodeWait::timer(
            elapsed_timer_id,
            stateknot_core::RunTimerKind::Sleep,
            started.event().recorded_at(),
        ),
        stateknot_core::NodeWait::interrupt(
            interrupt_id,
            stateknot_core::RunInterruptKind::Approval,
            payload.clone(),
            Digest::sha256(b"role frame action"),
            Some(principal.clone()),
            stateknot_core::ScopeSet::default(),
            None,
        ),
    ])
    .unwrap();
    let result = stateknot_core::PendingNodeResultIntent::new(
        started.attempt().start().activation().clone(),
        NodeStateChange::Unchanged,
        NodeControl::Wait { waits },
        stateknot_core::NodeInvocationBindings::empty(),
    )
    .unwrap();
    let done = Box::pin(store.succeed_node_attempt(
        worker_append(
            fence.tenant_id().clone(),
            fence.run_id(),
            EventId::generate(),
            started.event().head(),
            fence.clone(),
        ),
        &started.attempt().start().head(),
        result.clone(),
        BudgetUsage::zero(),
    ))
    .await
    .unwrap();
    let result = store
        .load_pending_node_result(result.activation())
        .await
        .unwrap();
    let reducer = TestReducer {
        reference: graph.reducer().clone(),
    };
    let plan = graph
        .plan_frame_barrier(
            base,
            std::slice::from_ref(&result),
            CheckpointId::generate(),
            &RoleFrameSchemas,
            &reducer,
        )
        .unwrap();
    let run = store
        .load_run(fence.tenant_id(), fence.run_id())
        .await
        .unwrap();
    let revision = run.lifecycle().revision();
    let GraphFrameBarrierCommitOutcome::Committed(saved) = Box::pin(store.commit_graph_frame_wait(
        plan.clone(),
        EventId::generate(),
        fence.clone(),
        done.event().head(),
        entry.direct_usage_after().unwrap(),
        revision,
        &RoleFrameSchemas,
        &reducer,
    ))
    .await
    .unwrap() else {
        panic!("whole role suspension");
    };
    assert_eq!(
        saved.wait_effect(),
        Some(stateknot_store_postgres::GraphWaitEffect::Waiting)
    );
    assert_eq!(saved.waits().unwrap().unwrap().len(), 1);
    let profiles: Vec<String> = query_scalar("SELECT profile FROM stateknot.graph_wait_conditions WHERE tenant_id=$1 AND run_id=$2 ORDER BY condition_ordinal")
        .bind(fence.tenant_id().as_str()).bind(*fence.run_id().as_uuid()).fetch_all(&fixture.runtime).await.unwrap();
    assert_eq!(profiles, ["graph_elapsed", "graph_registered"]);
    assert!(matches!(
        store
            .load_durable_timer(fence.tenant_id(), fence.run_id(), elapsed_timer_id)
            .await,
        Err(stateknot_store_postgres::StoreError::WaitRegistrationNotFound)
    ));
    let fresh = PostgresStore::connect(&fixture.runtime_url, options())
        .await
        .unwrap();
    let waiting = fresh
        .load_run(fence.tenant_id(), fence.run_id())
        .await
        .unwrap();
    assert_eq!(waiting.lifecycle().status(), RunStatus::Waiting);
    assert!(waiting.lease().is_none());
    let active = fresh
        .load_active_graph_frame(fence.tenant_id(), fence.run_id())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(active.checkpoint(), saved.checkpoint());
    assert_eq!(active.entry().digest(), entry.digest());
    assert_eq!(active.run().lifecycle().status(), RunStatus::Waiting);
    let request = fresh
        .load_interrupt_request(fence.tenant_id(), fence.run_id(), interrupt_id)
        .await
        .unwrap();
    let id = EventId::generate();
    let resolution = stateknot_core::InterruptResolutionIntent::new(
        &request,
        id,
        payload,
        stateknot_core::InterruptResolver::new(principal, stateknot_core::ScopeSet::default()),
    )
    .unwrap();
    let intent = JournalEventIntent::control_plane(
        fence.tenant_id().clone(),
        fence.run_id(),
        id,
        resolution.resolution_payload().clone(),
    )
    .unwrap();
    let append =
        JournalAppend::new(JournalExpectation::exact(saved.event().head()), intent).unwrap();
    fresh
        .resolve_interrupt(append, waiting.lifecycle().revision(), resolution)
        .await
        .unwrap();
    let resumed = fresh
        .load_run(fence.tenant_id(), fence.run_id())
        .await
        .unwrap();
    assert_eq!(resumed.lifecycle().status(), RunStatus::Active);
    let next = fresh
        .claim_lease(fence.tenant_id(), fence.run_id(), AttemptId::generate())
        .await
        .unwrap()
        .lease()
        .fence()
        .clone();
    let retry = Box::pin(fresh.commit_graph_frame_wait(
        plan,
        EventId::generate(),
        fence.clone(),
        entry.event().head(),
        BudgetUsage::zero(),
        revision,
        &RoleFrameSchemas,
        &reducer,
    ))
    .await
    .unwrap();
    assert!(matches!(
        retry,
        GraphFrameBarrierCommitOutcome::Idempotent(_)
    ));
    let checkpoint = Box::pin(fresh.load_graph_frame_checkpoint(
        fence.tenant_id(),
        fence.run_id(),
        saved.checkpoint().frame().namespace(),
        saved.checkpoint().checkpoint().checkpoint_id(),
    ))
    .await
    .unwrap();
    assert_eq!(checkpoint, *saved.checkpoint());
    let active = fresh
        .load_active_graph_frame(fence.tenant_id(), fence.run_id())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(active.checkpoint(), &checkpoint);
    assert_eq!(active.run().lifecycle().status(), RunStatus::Active);
    assert_eq!(active.run().lease().unwrap().fence(), &next);
    let ready =
        stateknot_core::ReadyNodeRecoveryPlanner::for_frame(checkpoint.clone(), next.clone())
            .unwrap()
            .finish(
                resumed.journal_head().unwrap().clone(),
                resumed.journal_head().unwrap().recorded_at(),
            )
            .unwrap();
    let started = Box::pin(fresh.start_recovered_graph_frame_node_attempt(
        worker_append(
            next.tenant_id().clone(),
            next.run_id(),
            EventId::generate(),
            resumed.journal_head().unwrap().clone(),
            next,
        ),
        &ready,
        checkpoint.checkpoint().ready_nodes().iter().next().unwrap(),
        AttemptId::generate(),
    ))
    .await
    .unwrap();
    assert_eq!(
        started.attempt().start().activation().graph_namespace(),
        checkpoint.frame().namespace()
    );
    fresh.close().await;
}

// Each mutation and full historical read uses the actual restricted runtime LOGIN.
#[allow(clippy::too_many_lines)]
async fn scoped_close(
    fixture: &Fixture,
    store: &PostgresStore,
    entry: &stateknot_store_postgres::StoredGraphFrameEntry,
    fence: &stateknot_core::RunFence,
    published: Option<&RolePublishedJoin>,
) {
    let append = |head| {
        JournalAppend::new(
            JournalExpectation::exact(head),
            JournalEventIntent::control_plane(
                fence.tenant_id().clone(),
                fence.run_id(),
                EventId::generate(),
                test_payload(),
            )
            .unwrap(),
        )
        .unwrap()
    };
    let run = store
        .load_run(fence.tenant_id(), fence.run_id())
        .await
        .unwrap();
    let request_append = if published.is_some() {
        assert_eq!(run.lifecycle().status(), RunStatus::Active);
        assert!(run.lease().is_none());
        role_join_control(
            fence,
            run.journal_head().unwrap().clone(),
            "role-published-join-cancellation-requested",
        )
    } else {
        append(entry.event().head())
    };
    let failure = Failure::new(
        FailureId::generate(),
        FailureCategory::Cancelled,
        "role.frame_cancelled".parse().unwrap(),
        "test.role".parse().unwrap(),
        "The role qualification closes its actual framework caller."
            .parse()
            .unwrap(),
        RetryAdvice::Never,
    )
    .unwrap();
    let failure = if published.is_some() {
        failure.with_caused_by_event(request_append.intent().event_id())
    } else {
        failure
    };
    let requested_at = if published.is_some() {
        store.observe_database_clock().await.unwrap()
    } else {
        entry.event().recorded_at()
    };
    let request = RunCancellationRequest::new(failure, requested_at).unwrap();
    store
        .append_control_plane(
            request_append,
            RunProjection::transition(
                run.lifecycle().revision(),
                RunTransition::RequestCancellation { request },
            ),
        )
        .await
        .unwrap();
    let requested = store
        .load_run(fence.tenant_id(), fence.run_id())
        .await
        .unwrap();
    let direct = if published.is_some() {
        assert_eq!(run.lifecycle().status(), RunStatus::Active);
        assert!(run.lease().is_none());
        let second = store
            .claim_lease(fence.tenant_id(), fence.run_id(), AttemptId::generate())
            .await
            .unwrap();
        assert!(second.lease().fence().epoch() > fence.epoch());
        Box::pin(role_published_direct(
            store,
            entry,
            &published.unwrap().owner,
            requested.journal_head().unwrap(),
        ))
        .await
    } else {
        entry.direct_usage_after().unwrap()
    };
    let whole_usage = store
        .include_child_usage(fence.tenant_id(), fence.run_id(), direct.clone())
        .await
        .unwrap();
    if let Some(saved) = published {
        assert_eq!(
            whole_usage,
            direct
                .checked_accumulate(&saved.child_usage.cumulative_only())
                .unwrap()
        );
    }
    let closed = store
        .close_graph_frames(
            fence.tenant_id(),
            fence.run_id(),
            EventId::generate(),
            requested.journal_head().unwrap().clone(),
            requested.lifecycle().revision(),
            direct.clone(),
        )
        .await
        .unwrap();
    let record = closed.record();
    if published.is_some() {
        assert!(matches!(
            &closed,
            stateknot_store_postgres::GraphFrameClosureCommitOutcome::Committed(_)
        ));
        let (reference, document) =
            PostgresStore::graph_frame_published_join_stop_event_schema().unwrap();
        assert_eq!(record.event().payload().schema(), &reference);
        assert_eq!(
            record.event().payload().data().as_value()["version"],
            json!(3)
        );
        let mut schemas = JsonSchemaRegistryBuilder::with_default_limits();
        schemas.register(reference.clone(), document).unwrap();
        schemas
            .build()
            .unwrap()
            .validate_bounded(&reference, record.event().payload().data())
            .unwrap();
    }
    assert_eq!(
        record.completions()[0].start(),
        &entry.entry().start().head()
    );
    assert_eq!(record.completions()[0].start().fence(), fence);
    let fresh = PostgresStore::connect(&fixture.runtime_url, options())
        .await
        .unwrap();
    assert_eq!(
        fresh
            .load_graph_frame_closure(fence.tenant_id(), fence.run_id())
            .await
            .unwrap()
            .unwrap()
            .digest(),
        record.digest()
    );
    let retry = fresh
        .close_graph_frames(
            fence.tenant_id(),
            fence.run_id(),
            EventId::generate(),
            entry.event().head(),
            run.lifecycle().revision(),
            BudgetUsage::zero(),
        )
        .await
        .unwrap();
    assert!(matches!(
        retry,
        stateknot_store_postgres::GraphFrameClosureCommitOutcome::Existing(_)
    ));
    assert_eq!(retry.record().digest(), record.digest());
    fresh
        .append_control_plane(
            append(record.event().head()),
            RunProjection::transition(
                requested.lifecycle().revision(),
                RunTransition::ConfirmCancellation {
                    completed_at: record.event().recorded_at(),
                    usage: whole_usage.clone(),
                },
            ),
        )
        .await
        .unwrap();
    assert_eq!(
        fresh
            .load_run(fence.tenant_id(), fence.run_id())
            .await
            .unwrap()
            .lifecycle()
            .status(),
        RunStatus::Cancelled
    );
    assert_eq!(
        fresh
            .load_graph_frame_closure(fence.tenant_id(), fence.run_id())
            .await
            .unwrap()
            .unwrap()
            .digest(),
        record.digest()
    );
    assert_eq!(
        fresh
            .load_node_attempt(
                fence.tenant_id(),
                &fence.run_id(),
                entry.entry().start().attempt_id()
            )
            .await
            .unwrap()
            .completion()
            .unwrap()
            .digest(),
        record.completions()[0].digest()
    );
    assert!(
        fresh
            .load_active_graph_frame(fence.tenant_id(), fence.run_id())
            .await
            .unwrap()
            .is_none()
    );
    denied(
        &fixture.runtime,
        "UPDATE stateknot.graph_frame_closures SET frame_count=frame_count WHERE false",
    )
    .await;
    denied(
        &fixture.runtime,
        "DELETE FROM stateknot.graph_frame_closed_callers WHERE false",
    )
    .await;
    denied(
        &fixture.retention,
        "SELECT * FROM stateknot.graph_frame_closures LIMIT 1",
    )
    .await;
    if let Some(saved) = published {
        Box::pin(role_verify_published_close(&fresh, saved, &direct)).await;
        let final_run = fresh
            .load_run(fence.tenant_id(), fence.run_id())
            .await
            .unwrap();
        assert_eq!(final_run.lifecycle().terminal_usage(), Some(&whole_usage));
        assert!(final_run.lease().is_none());
    }
    fresh.close().await;
}

// Actual published/unconsumed owner-stop work under the standalone runtime LOGIN.
// The child executes the real provider-native path; no terminal or Join row is fabricated.
struct RolePublishedJoin {
    owner: stateknot_core::NodeAttemptStartHead,
    published: stateknot_store_postgres::ChildJoinRecord,
    child: RunId,
    child_usage: BudgetUsage,
    account: stateknot_core::ChildRunBudgetAccount,
}

fn role_join_worker(fence: &RunFence, head: JournalHead, kind: &str) -> JournalAppend {
    JournalAppend::new(
        JournalExpectation::exact(head),
        JournalEventIntent::worker(
            fence.tenant_id().clone(),
            fence.run_id(),
            EventId::generate(),
            fence.clone(),
            payload(kind),
        )
        .unwrap(),
    )
    .unwrap()
}

fn role_join_control(fence: &RunFence, head: JournalHead, kind: &str) -> JournalAppend {
    JournalAppend::new(
        JournalExpectation::exact(head),
        JournalEventIntent::control_plane(
            fence.tenant_id().clone(),
            fence.run_id(),
            EventId::generate(),
            payload(kind),
        )
        .unwrap(),
    )
    .unwrap()
}

fn role_native_child_intent(
    parent: &stateknot_store_postgres::StoredAgentAdmission,
    native: &ProviderNativeFixture,
) -> AgentAdmissionIntent {
    let ids = AgentRunIds::generate();
    let original = parent.admission().intent();
    AgentAdmissionIntent::new(
        AgentResultProvenance::for_agent(
            original.provenance().tenant_id().clone(),
            ids.run_id(),
            ids.thread_id(),
            ids.invocation_id(),
            native.definition.descriptor(),
        ),
        native.definition.descriptor().clone(),
        AgentRequest::new(
            native.input_schema.clone(),
            BoundedJson::try_from_value(
                json!({"question":"Complete the actual child before parent cancellation."}),
            )
            .unwrap(),
            BudgetLimits::empty()
                .with_event_bytes(ByteCount::new(1_048_576))
                .with_checkpoint_bytes(ByteCount::new(1_048_576))
                .with_graph_steps(ExecutionCount::new(8))
                .with_input_bytes(ByteCount::new(65_536))
                .with_output_bytes(ByteCount::new(65_536)),
        ),
        original.budget_layers().iter().cloned(),
        native.definition.graph().reference(),
        original.authority().clone(),
    )
    .unwrap()
}

// Complete zero-provider parent work: retain the measured entry's committed
// step, depth and checkpoints. Verify the ordinary Start without counting it as
// another committed graph step, and measure actual Root input and event bytes.
async fn role_published_direct(
    store: &PostgresStore,
    entry: &stateknot_store_postgres::StoredGraphFrameEntry,
    owner: &stateknot_core::NodeAttemptStartHead,
    head: &JournalHead,
) -> BudgetUsage {
    let kinds = [
        "graph-node-attempt-started",
        "child-run-admitted",
        "child-join-registered",
        "child-run-settled",
        "child-join-published",
        "role-published-join-cancellation-requested",
    ];
    let entry_head = entry.event().head();
    let page = store
        .load_journal_page(
            entry_head.tenant_id(),
            entry_head.run_id(),
            Some(&entry_head),
            JournalPageSize::new(16).unwrap(),
        )
        .await
        .unwrap();
    assert!(!page.has_more());
    // The only callers observe exactly the ordinary Start, or the complete
    // six-event tail through cancellation. Reject every other prefix or suffix.
    assert!(matches!(page.events().len(), 1 | 6));
    assert_eq!(
        page.events().last().map(JournalEvent::head).as_ref(),
        Some(head)
    );
    assert_eq!(page.events()[0].head(), *owner.journal_head());
    let history = store
        .load_node_attempt_history_page(
            owner.activation(),
            None,
            NodeAttemptHistoryPageSize::new(2).unwrap(),
        )
        .await
        .unwrap();
    assert!(!history.has_more());
    assert_eq!(history.records().len(), 1);
    assert_eq!(history.records()[0].start().head(), *owner);
    assert_eq!(history.records()[0].status(), NodeAttemptStatus::Executing);
    assert!(history.records()[0].completion().is_none());
    let mut bytes = 0;
    for (event, kind) in page.events().iter().zip(kinds) {
        assert_eq!(event.payload().kind().as_str(), kind);
        bytes += serde_json_canonicalizer::to_vec(event).unwrap().len() as u64;
    }
    let admission = store
        .load_agent_admission(entry_head.tenant_id(), entry_head.run_id())
        .await
        .unwrap();
    let input_bytes =
        serde_json_canonicalizer::to_vec(admission.admission().intent().request().input())
            .unwrap()
            .len() as u64;
    entry
        .direct_usage_after()
        .unwrap()
        .checked_accumulate(
            &BudgetUsage::builder()
                .concurrent_branches(ExecutionCount::new(1))
                .fan_out(ExecutionCount::new(1))
                .input_bytes(ByteCount::new(input_bytes))
                .event_bytes(ByteCount::new(bytes))
                .build()
                .unwrap(),
        )
        .unwrap()
}

async fn role_run_native_child(
    store: &PostgresStore,
    native: &ProviderNativeFixture,
    tenant_id: &TenantId,
    child: RunId,
) -> BudgetUsage {
    let fence = store
        .claim_lease(tenant_id, child, AttemptId::generate())
        .await
        .unwrap()
        .lease()
        .fence()
        .clone();
    let child_loop = DurableAgentLoop::new(
        store.clone(),
        native.registry.clone(),
        Arc::new(ProviderNativeAgentLifecycleEvidence::new(
            native.definition.clone(),
            store.clone(),
        )),
        DurableGraphDriverOptions::default(),
        DurableGraphLifecycleOptions::default(),
    )
    .unwrap();
    let result = child_loop
        .run(fence, CancellationSignal::never())
        .await
        .unwrap();
    assert!(matches!(
        result.outcome(),
        AgentLoopOutcome::Succeeded(BarrierCommitOutcome::Committed { .. })
    ));
    drop(child_loop);
    let finished = store.load_run(tenant_id, child).await.unwrap();
    assert_eq!(finished.lifecycle().status(), RunStatus::Succeeded);
    assert!(finished.lease().is_none());
    let usage = finished.lifecycle().terminal_usage().unwrap().clone();
    assert_eq!(usage.model_turns().get(), 2);
    assert_eq!(usage.tool_calls().get(), 1);
    assert_eq!(usage.unpriced_cost_events(), ExecutionCount::ZERO);
    assert_eq!(native.model_calls.load(Ordering::SeqCst), 2);
    assert_eq!(native.tool_calls.load(Ordering::SeqCst), 1);
    usage
}

async fn role_start_join_owner(
    store: &PostgresStore,
    entry: &stateknot_store_postgres::StoredGraphFrameEntry,
    fence: &RunFence,
) -> stateknot_core::NodeAttemptStartHead {
    let plan = stateknot_core::ReadyNodeRecoveryPlanner::for_frame(
        entry.entry().checkpoint().clone(),
        fence.clone(),
    )
    .unwrap()
    .finish(entry.event().head(), entry.event().recorded_at())
    .unwrap();
    let node = plan.nodes()[0].activation().node_id().clone();
    let started = Box::pin(store.start_recovered_graph_frame_node_attempt(
        role_join_worker(
            fence,
            plan.journal_head().clone(),
            "graph-node-attempt-started",
        ),
        &plan,
        &node,
        AttemptId::generate(),
    ))
    .await
    .unwrap();
    assert!(matches!(
        started,
        NodeAttemptCommitOutcome::Committed { .. }
    ));
    started.attempt().start().head()
}

async fn role_admit_join_child(
    store: &PostgresStore,
    entry: &stateknot_store_postgres::StoredGraphFrameEntry,
    native: &ProviderNativeFixture,
    owner: &stateknot_core::NodeAttemptStartHead,
) -> (RunId, stateknot_core::ChildRunKey, JournalHead) {
    let fence = owner.fence();
    let parent = store
        .load_agent_admission(fence.tenant_id(), fence.run_id())
        .await
        .unwrap();
    let child = role_native_child_intent(&parent, native);
    let child_run = child.provenance().run_id();
    let key = stateknot_core::ChildRunKey::new(
        owner.activation().clone(),
        stateknot_core::ChildRunSlot::new("analysis").unwrap(),
    )
    .unwrap();
    let intent = stateknot_core::ChildRunAdmissionIntent::for_frame(
        parent.admission(),
        entry.entry().checkpoint(),
        key.clone(),
        child,
        native.definition.graph().clone(),
        native.definition.initial_state().unwrap(),
    )
    .unwrap();
    let (append, checkpoint) = child_write(&intent);
    let direct = Box::pin(role_published_direct(
        store,
        entry,
        owner,
        owner.journal_head(),
    ))
    .await;
    let spawned = Box::pin(store.admit_child_run(
        intent,
        owner,
        role_join_worker(fence, owner.journal_head().clone(), "child-run-admitted"),
        append,
        checkpoint,
        direct,
        &RoleFrameSchemas,
    ))
    .await
    .unwrap();
    assert!(matches!(spawned, ChildRunCommitOutcome::Committed(_)));
    (child_run, key, spawned.record().spawn().head())
}

async fn role_settle_publish_join(
    store: &PostgresStore,
    request: &stateknot_core::ChildRunJoinRequest,
    child_usage: &BudgetUsage,
    fence: &RunFence,
) -> stateknot_store_postgres::ChildJoinRecord {
    let parent = store
        .load_run(fence.tenant_id(), fence.run_id())
        .await
        .unwrap();
    assert_eq!(parent.lifecycle().status(), RunStatus::Active);
    assert!(parent.lease().is_none());
    let settled = Box::pin(store.settle_child_run(
        &request.keys()[0],
        role_join_control(
            fence,
            parent.journal_head().unwrap().clone(),
            "child-run-settled",
        ),
    ))
    .await
    .unwrap();
    let ChildRunSettlementOutcome::Committed { record, .. } = settled else {
        panic!("the real runtime LOGIN must commit its child settlement");
    };
    assert_eq!(record.settlement().unwrap().usage(), child_usage);
    let current = store
        .load_run(fence.tenant_id(), fence.run_id())
        .await
        .unwrap();
    let publication = store
        .publish_child_join(
            request,
            role_join_control(
                fence,
                current.journal_head().unwrap().clone(),
                "child-join-published",
            ),
        )
        .await
        .unwrap();
    assert!(matches!(
        publication,
        stateknot_store_postgres::ChildJoinCommitOutcome::Committed(_)
    ));
    publication.record().clone()
}

async fn scoped_publish_join(
    store: &PostgresStore,
    entry: &stateknot_store_postgres::StoredGraphFrameEntry,
    native: &ProviderNativeFixture,
    fence: &RunFence,
) -> RolePublishedJoin {
    let owner = Box::pin(role_start_join_owner(store, entry, fence)).await;
    let (child, key, head) = Box::pin(role_admit_join_child(store, entry, native, &owner)).await;
    let request = stateknot_core::ChildRunJoinRequest::new([key]).unwrap();
    let registered = store
        .register_child_join(
            request.clone(),
            &owner,
            role_join_worker(fence, head, "child-join-registered"),
        )
        .await
        .unwrap();
    assert!(matches!(
        registered,
        stateknot_store_postgres::ChildJoinCommitOutcome::Committed(_)
    ));
    let child_usage = Box::pin(role_run_native_child(
        store,
        native,
        fence.tenant_id(),
        child,
    ))
    .await;
    let published = Box::pin(role_settle_publish_join(
        store,
        &request,
        &child_usage,
        fence,
    ))
    .await;
    assert_eq!(published.registration(), registered.record().registration());
    assert!(published.head().is_some() && published.consumed().is_none());
    assert_eq!(published.binding().unwrap().terminals().len(), 1);
    assert_eq!(
        published.binding().unwrap().terminals()[0].usage(),
        &child_usage
    );
    let account = store
        .load_child_budget_account(fence.tenant_id(), fence.run_id())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(account.children().len(), 1);
    assert!(account.children()[0].settlement().is_some());
    assert_eq!(
        account.delegated_usage().unwrap(),
        child_usage.cumulative_only()
    );
    RolePublishedJoin {
        owner,
        published,
        child,
        child_usage,
        account,
    }
}

async fn role_verify_published_close(
    store: &PostgresStore,
    saved: &RolePublishedJoin,
    direct: &BudgetUsage,
) {
    let activation = saved.owner.activation();
    let joined = store.load_child_join(activation).await.unwrap().unwrap();
    assert_eq!(joined.request(), saved.published.request());
    assert_eq!(joined.registration(), saved.published.registration());
    assert_eq!(joined.head(), saved.published.head());
    assert!(joined.consumed().is_none());
    assert_eq!(joined.binding(), saved.published.binding());
    let attempt = store
        .load_node_attempt(
            activation.tenant_id(),
            &activation.run_id(),
            saved.owner.attempt_id(),
        )
        .await
        .unwrap();
    assert_eq!(attempt.start().head(), saved.owner);
    assert_eq!(attempt.status(), NodeAttemptStatus::Executing);
    assert!(attempt.completion().is_none());
    assert!(matches!(
        store.load_pending_node_result(activation).await,
        Err(StoreError::PendingNodeResultNotFound)
    ));
    let account = store
        .load_child_budget_account(activation.tenant_id(), activation.run_id())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(account.children(), saved.account.children());
    assert_eq!(account.direct_usage(), direct);
    assert_eq!(
        account.delegated_usage().unwrap(),
        saved.child_usage.cumulative_only()
    );
    let child = store
        .load_run(activation.tenant_id(), saved.child)
        .await
        .unwrap();
    assert_eq!(child.lifecycle().status(), RunStatus::Succeeded);
    assert_eq!(child.lifecycle().terminal_usage(), Some(&saved.child_usage));
    assert!(child.lease().is_none());
}
