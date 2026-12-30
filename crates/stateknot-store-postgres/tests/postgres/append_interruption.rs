// Copyright 2026 StateKnot contributors
// SPDX-License-Identifier: Apache-2.0

//! Interrupt the test writer's own `PostgreSQL` backend during journal writes.

use super::*;
use sqlx_core::raw_sql::raw_sql;

async fn snapshot(db: &PgPool, append: &JournalAppend) -> (String, i64, i64) {
    query_as(
        "SELECT to_jsonb(r)::text,
            (SELECT count(*) FROM stateknot.run_events e
             WHERE e.tenant_id = r.tenant_id AND e.run_id = r.run_id),
            (SELECT count(*) FROM stateknot.outbox_deliveries d
             WHERE d.tenant_id = r.tenant_id AND d.run_id = r.run_id)
         FROM stateknot.runs r WHERE r.tenant_id = $1 AND r.run_id = $2",
    )
    .bind(append.intent().tenant_id().as_str())
    .bind(*append.intent().run_id().as_uuid())
    .fetch_one(db)
    .await
    .unwrap()
}

#[derive(Clone, Copy)]
pub(super) enum Write<'a> {
    Start(&'a RunProjection),
    Outbox(&'a OutboxDeliveryIntent, &'a OutboxDeliveryIntent),
}

impl Write<'_> {
    async fn execute(
        self,
        store: &PostgresStore,
        append: &JournalAppend,
    ) -> Result<(), StoreError> {
        match self {
            Self::Start(projection) => store
                .append_control_plane(append.clone(), projection.clone())
                .await
                .map(drop),
            Self::Outbox(first, second) => store
                .append_control_plane_with_outbox(
                    append.clone(),
                    RunProjection::unchanged(),
                    vec![first.clone(), second.clone()],
                )
                .await
                .map(drop),
        }
    }
}

// The caller retries these exact immutable intents and verifies the original
// event and the idempotent ACK. No test trigger survives into that retry.
pub(super) async fn verify_rollback(
    db: &PgPool,
    store: &PostgresStore,
    append: &JournalAppend,
    write: Write<'_>,
) {
    let before = snapshot(db, append).await;
    assert_eq!((before.1, before.2), (0, 0));
    let run = append.intent().run_id();
    let mut rows = vec![(
        "run_events",
        "INSERT",
        String::new(),
        "journal event insert",
    )];
    let (marker, commit, head) = match write {
        Write::Start(_) => {
            // The projection and journal head share a single UPDATE. Fail
            // only if that statement would publish both expected changes.
            let event = append.intent().event_id();
            let condition = format!(
                " AND NEW.lifecycle_status = 'active' AND NEW.lifecycle_revision = 1 \
                  AND NEW.journal_sequence = 1 AND NEW.journal_event_id = '{event}'"
            );
            ("PROJECTION_WRITER_LOSS", "journal append commit", condition)
        }
        Write::Outbox(first, second) => {
            for delivery in [first, second] {
                rows.push((
                    "outbox_deliveries",
                    "INSERT",
                    format!(" AND NEW.delivery_id = '{}'", delivery.delivery_id()),
                    "outbox delivery insert",
                ));
            }
            (
                "OUTBOX_WRITER_LOSS",
                "journal outbox append commit",
                String::new(),
            )
        }
    };
    rows.push(("runs", "UPDATE", head.clone(), "run head update"));
    let mut cuts = Vec::new();
    for (table, action, condition, operation) in rows {
        for timing in ["BEFORE", "AFTER"] {
            cuts.push((
                table,
                format!("{timing} {action}"),
                condition.clone(),
                operation,
                false,
            ));
        }
    }
    cuts.push(("runs", "AFTER UPDATE".to_owned(), head, commit, true));

    for (table, edge, condition, operation, deferred) in cuts {
        let (kind, delay) = if deferred {
            ("CONSTRAINT", "DEFERRABLE INITIALLY DEFERRED")
        } else {
            ("", "")
        };
        // Only this generated Run can reach the hook. The backend can signal
        // only itself. A normal SQL exception must never count as a crash.
        raw_sql(&format!(
            "CREATE FUNCTION public.interrupt_append_test() RETURNS trigger LANGUAGE plpgsql AS $$
             BEGIN
                PERFORM pg_terminate_backend(pg_backend_pid());
                -- Give PostgreSQL an interrupt check before the fallback error.
                PERFORM pg_sleep(1);
                RAISE EXCEPTION 'test backend survived';
             END $$;
             CREATE {kind} TRIGGER interrupt_append_test {edge} ON stateknot.{table} {delay}
             FOR EACH ROW WHEN (NEW.run_id = '{run}'{condition})
             EXECUTE FUNCTION public.interrupt_append_test()"
        ))
        .execute(db)
        .await
        .unwrap();
        let result = write.execute(store, append).await;
        raw_sql(&format!(
            "DROP TRIGGER interrupt_append_test ON stateknot.{table};
             DROP FUNCTION public.interrupt_append_test()"
        ))
        .execute(db)
        .await
        .unwrap();
        let Err(StoreError::Database {
            operation: actual,
            source,
        }) = result
        else {
            panic!("{table} {edge} {delay} did not lose its writer: {result:?}");
        };
        assert_eq!(actual, operation);
        let code = source
            .as_database_error()
            .and_then(sqlx_core::error::DatabaseError::code);
        assert_eq!(code.as_deref(), Some("57P01"), "{source:?}");
        assert!(
            snapshot(db, append).await == before,
            "partial write at {table} {edge} {delay}"
        );
        eprintln!("{marker} {run} {table} {edge}{condition} {delay} {operation}");
    }
}
