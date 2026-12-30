// Copyright 2026 StateKnot contributors
// SPDX-License-Identifier: Apache-2.0

//! Exercise the Store through the Runtime suite's single-session COMMIT fault proxy.

use super::*;
use crate::commit_proxy::{CommitProxy, Cut, TransactionTarget};
use sqlx_core::{connection::ConnectOptions, query_as::query_as};
use sqlx_postgres::{PgConnectOptions, PgPool, PgPoolOptions};
use stateknot_core::{
    DeliveryId, DestinationId, JournalHead, OutboxDelivery, OutboxDeliveryIntent,
    OutboxDestinationRef,
};
use stateknot_store_postgres::{AppendOutcome, OutboxEnqueueOutcome};

async fn snapshot(pool: &PgPool, tenant: &TenantId, run: RunId, expected: usize) -> String {
    // Compare the writing transaction IDs as well as values so that
    // rewriting the same contents cannot count as a read-only replay.
    let (rows, count): (String, i64) = query_as(
        "SELECT jsonb_build_array(r.xmin::text, to_jsonb(r), (
            SELECT jsonb_agg(jsonb_build_array(e.xmin::text, to_jsonb(e)) ORDER BY e.sequence)
            FROM stateknot.run_events e
            WHERE e.tenant_id=r.tenant_id AND e.run_id=r.run_id
         ), d.rows)::text, d.total FROM stateknot.runs r
         CROSS JOIN LATERAL (
             SELECT count(*) AS total,
                    jsonb_agg(jsonb_build_array(o.xmin::text, to_jsonb(o)) ORDER BY o.delivery_id) AS rows
             FROM stateknot.outbox_deliveries o
             WHERE o.tenant_id=r.tenant_id AND o.run_id=r.run_id
         ) d WHERE r.tenant_id=$1 AND r.run_id=$2",
    )
    .bind(tenant.as_str())
    .bind(*run.as_uuid())
    .fetch_one(pool)
    .await
    .unwrap();
    assert_eq!(count, i64::try_from(expected).unwrap());
    rows
}

struct Activation {
    append: JournalAppend,
    projection: RunProjection,
    intents: Vec<OutboxDeliveryIntent>,
}

impl Activation {
    async fn submit(&self, store: &PostgresStore) -> Result<AppendOutcome, StoreError> {
        let append = self.append.clone();
        let projection = self.projection.clone();
        if self.intents.is_empty() {
            return store.append_control_plane(append, projection).await;
        }
        let result = store
            .append_control_plane_with_outbox(append, projection, self.intents.clone())
            .await?;
        assert_eq!(result.deliveries().len(), self.intents.len());
        for (delivery, intent) in result.deliveries().iter().zip(&self.intents) {
            assert_eq!(delivery.intent(), intent);
            assert_eq!(delivery.origin(), &result.event().head());
        }
        match result {
            OutboxEnqueueOutcome::Committed { event, .. } => Ok(AppendOutcome::Committed(event)),
            OutboxEnqueueOutcome::Idempotent { event, .. } => Ok(AppendOutcome::Idempotent(event)),
            _ => panic!("unexpected outbox outcome"),
        }
    }

    async fn verify_deliveries(&self, store: &PostgresStore, head: &JournalHead) {
        for intent in &self.intents {
            let delivery = store
                .load_outbox_delivery(intent.tenant_id(), intent.run_id(), intent.delivery_id())
                .await
                .unwrap();
            assert_eq!(
                delivery,
                OutboxDelivery::commit(intent.clone(), head.clone()).unwrap()
            );
        }
    }
}

async fn prepare_pair(
    store: &PostgresStore,
    tenant: &TenantId,
    run: RunId,
    event: EventId,
) -> Vec<OutboxDeliveryIntent> {
    let config = test_payload();
    let destination =
        OutboxDestinationRef::new(tenant.clone(), DestinationId::generate(), config.digest());
    store
        .register_outbox_destination(destination.clone(), config)
        .await
        .unwrap();
    (0..2)
        .map(|_| {
            OutboxDeliveryIntent::new(
                tenant.clone(),
                run,
                DeliveryId::generate(),
                event,
                destination.clone(),
                test_payload(),
                Timestamp::MAX,
            )
            .unwrap()
        })
        .collect()
}

async fn interrupt(
    connection: PgConnectOptions,
    options: PostgresStoreOptions,
    cut: Cut,
    activation: &Activation,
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
    let mut pending = Box::pin(activation.submit(&writer));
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
    let expected = if activation.intents.is_empty() {
        "journal append commit"
    } else {
        "journal outbox append commit"
    };
    assert!(
        matches!(
            result,
            Err(StoreError::Database {
                operation,
                ..
            }) if operation == expected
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
        for with_outbox in [false, true] {
            recover(&store, &pool, &url, cut, with_outbox).await;
        }
    }
    pool.close().await;
    store.close().await;
}

async fn recover(store: &PostgresStore, pool: &PgPool, url: &str, cut: Cut, with_outbox: bool) {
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
    let activation = Activation {
        append: control_append(tenant.clone(), run, event),
        projection,
        intents: if with_outbox {
            prepare_pair(store, &tenant, run, event).await
        } else {
            Vec::new()
        },
    };
    let count = activation.intents.len();
    let before = snapshot(pool, &tenant, run, 0).await;
    interrupt(
        url.parse().unwrap(),
        store.options().clone(),
        cut,
        &activation,
    )
    .await;

    // Recovery has a new pool and only the immutable original request.
    let cold = PostgresStore::connect(url, store.options().clone())
        .await
        .unwrap();
    let expected = match cut {
        Cut::BeforeCommit => 0,
        Cut::CommitResponse => count,
    };
    let observed = snapshot(pool, &tenant, run, expected).await;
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
            activation
                .verify_deliveries(&cold, &page.events()[0].head())
                .await;
            assert!(
                serde_json::to_vec(current.lifecycle()).unwrap()
                    == serde_json::to_vec(&active).unwrap()
            );
        }
    }

    let retry = activation.submit(&cold).await.unwrap();
    match cut {
        Cut::BeforeCommit => assert!(matches!(retry, AppendOutcome::Committed(_))),
        Cut::CommitResponse => {
            assert!(matches!(retry, AppendOutcome::Idempotent(_)));
            assert_eq!(retry.event(), &page.events()[0]);
            assert!(snapshot(pool, &tenant, run, count).await == observed);
        }
    }
    assert_eq!(retry.event().sequence().get(), 1);
    assert_eq!(retry.event().event_id(), event);
    let recovered = cold.load_run(&tenant, run).await.unwrap();
    assert_eq!(recovered.journal_head(), Some(&retry.event().head()));
    assert!(
        serde_json::to_vec(recovered.lifecycle()).unwrap() == serde_json::to_vec(&active).unwrap()
    );
    activation
        .verify_deliveries(&cold, &retry.event().head())
        .await;
    let committed = snapshot(pool, &tenant, run, count).await;
    let replay = activation.submit(&cold).await.unwrap();
    assert!(matches!(replay, AppendOutcome::Idempotent(_)));
    assert_eq!(replay.event(), retry.event());
    assert!(snapshot(pool, &tenant, run, count).await == committed);
    eprintln!("JOURNAL_ACTIVATION_RECOVERY {cut:?} deliveries={count} {run} {event}");
    cold.close().await;
}
