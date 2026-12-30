// Copyright 2026 StateKnot contributors
// SPDX-License-Identifier: Apache-2.0

//! Exercise the Store through the Runtime suite's single-session COMMIT fault proxy.

use super::*;
use crate::commit_proxy::{CommitProxy, Cut, TransactionTarget};
use sqlx_core::{connection::ConnectOptions, query_scalar::query_scalar};
use sqlx_postgres::{PgConnectOptions, PgPool, PgPoolOptions};
use stateknot_store_postgres::AppendOutcome;

async fn snapshot(pool: &PgPool, tenant: &TenantId, run: RunId) -> String {
    // Compare the writing transaction IDs as well as values so that
    // rewriting the same contents cannot count as a read-only replay.
    query_scalar(
        "SELECT jsonb_build_array(r.xmin::text, to_jsonb(r), (
            SELECT jsonb_agg(jsonb_build_array(e.xmin::text, to_jsonb(e)) ORDER BY e.sequence)
            FROM stateknot.run_events e
            WHERE e.tenant_id=r.tenant_id AND e.run_id=r.run_id
         ))::text FROM stateknot.runs r WHERE r.tenant_id=$1 AND r.run_id=$2",
    )
    .bind(tenant.as_str())
    .bind(*run.as_uuid())
    .fetch_one(pool)
    .await
    .unwrap()
}

async fn interrupt(
    connection: PgConnectOptions,
    options: PostgresStoreOptions,
    cut: Cut,
    append: JournalAppend,
    projection: RunProjection,
) {
    // The only application write on this connection is the activation. The
    // proxy matches the lifecycle UPDATE before intercepting its COMMIT.
    let mut proxy =
        CommitProxy::start(&connection, cut, TransactionTarget::JournalActivation).await;
    let writer = PostgresStore::connect(
        connection
            .host("127.0.0.1")
            .port(proxy.port())
            .to_url_lossy()
            .as_str(),
        options.with_pool_size(1, 1),
    )
    .await
    .unwrap();
    let mut pending = Box::pin(writer.append_control_plane(append, projection));
    tokio::select! {
        () = proxy.wait_cut(cut) => {},
        result = &mut pending => panic!("activation finished before {cut:?}: {result:?}"),
    }
    // Drop both streams instead of releasing a held response. The writer
    // must observe the same ambiguous commit failure for both cuts.
    proxy.stop().await;
    let result = tokio::time::timeout(Duration::from_secs(15), pending)
        .await
        .unwrap();
    assert!(
        matches!(
            result,
            Err(StoreError::Database {
                operation: "journal append commit",
                ..
            })
        ),
        "{result:?}"
    );
    writer.close().await;
}

#[tokio::test]
async fn activation_recovers_the_original_event_after_commit_response_loss() {
    let _guard = DATABASE_TEST_MUTEX.lock().await;
    let Some(store) = test_store().await else {
        return;
    };
    let url = std::env::var(DATABASE_URL_ENV).unwrap();
    let pool = PgPoolOptions::new()
        .max_connections(1)
        .connect(&url)
        .await
        .unwrap();
    for cut in [Cut::BeforeCommit, Cut::CommitResponse] {
        let tenant = tenant("activation-ack");
        let run = RunId::generate();
        let admission = store
            .admit_run(provenance(tenant.clone(), run))
            .await
            .unwrap();
        let pending = admission.lifecycle();
        let start = RunTransition::Start {
            started_at: pending.admitted_at(),
        };
        let active = pending.clone().apply(start.clone()).unwrap();
        let projection = RunProjection::transition(pending.revision(), start);
        let event = EventId::generate();
        let append = control_append(tenant.clone(), run, event);
        let before = snapshot(&pool, &tenant, run).await;
        interrupt(
            url.parse().unwrap(),
            store.options().clone(),
            cut,
            append.clone(),
            projection.clone(),
        )
        .await;

        // Recovery has a new pool and only the immutable original request.
        let cold = PostgresStore::connect(&url, store.options().clone())
            .await
            .unwrap();
        let observed = snapshot(&pool, &tenant, run).await;
        let current = cold.load_run(&tenant, run).await.unwrap();
        let page = cold
            .load_journal_page(&tenant, run, None, JournalPageSize::new(2).unwrap())
            .await
            .unwrap();
        assert!(!page.has_more());
        match cut {
            Cut::BeforeCommit => {
                assert!(observed == before);
                assert!(current.journal_head().is_none());
                assert!(page.events().is_empty());
            }
            Cut::CommitResponse => {
                assert_eq!(page.events().len(), 1);
                assert_eq!(page.events()[0].event_id(), event);
                assert_eq!(current.journal_head(), Some(&page.events()[0].head()));
                assert!(
                    serde_json::to_vec(current.lifecycle()).unwrap()
                        == serde_json::to_vec(&active).unwrap()
                );
            }
        }

        let retry = cold
            .append_control_plane(append.clone(), projection.clone())
            .await
            .unwrap();
        match cut {
            Cut::BeforeCommit => assert!(matches!(retry, AppendOutcome::Committed(_))),
            Cut::CommitResponse => {
                assert!(matches!(retry, AppendOutcome::Idempotent(_)));
                assert_eq!(retry.event(), &page.events()[0]);
                assert!(snapshot(&pool, &tenant, run).await == observed);
            }
        }
        assert_eq!(retry.event().sequence().get(), 1);
        assert_eq!(retry.event().event_id(), event);
        let recovered = cold.load_run(&tenant, run).await.unwrap();
        assert_eq!(recovered.journal_head(), Some(&retry.event().head()));
        assert!(
            serde_json::to_vec(recovered.lifecycle()).unwrap()
                == serde_json::to_vec(&active).unwrap()
        );
        let committed = snapshot(&pool, &tenant, run).await;
        let replay = cold.append_control_plane(append, projection).await.unwrap();
        assert!(matches!(replay, AppendOutcome::Idempotent(_)));
        assert_eq!(replay.event(), retry.event());
        assert!(snapshot(&pool, &tenant, run).await == committed);
        eprintln!("JOURNAL_ACTIVATION_RECOVERY {cut:?} {run} {event}");
        cold.close().await;
    }
    pool.close().await;
    store.close().await;
}
