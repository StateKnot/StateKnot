// Copyright 2026 StateKnot contributors
// SPDX-License-Identifier: Apache-2.0

//! Isolated child processes for recovery of a scoped Join's unresolved Tool.
use super::*;
use crate::process_harness::{parent_control, publish_ready, ready_and_park, watch_parent};
use stateknot_core::ToolInvocation;

#[derive(serde::Serialize, serde::Deserialize)]
#[serde(tag = "role", rename_all = "snake_case", deny_unknown_fields)]
pub(super) enum WorkerInput {
    Writer {
        key: ChildRunKey,
    },
    Recovery {
        key: ChildRunKey,
        invocation: InvocationId,
    },
}

struct PendingTool {
    invocation: ToolInvocation,
    reconciliation_event: EventId,
    writer: RunFence,
    thread: ThreadId,
    not_before: Timestamp,
}

async fn read_pending_tool(
    store: &PostgresStore,
    key: &ChildRunKey,
    native: &ProviderNativeFixture,
) -> PendingTool {
    let owner = store.load_child_run(key).await.unwrap();
    assert_eq!(owner.intent().key(), key);
    assert!(owner.settlement().is_none());
    let candidate = owner.intent().child();
    assert_eq!(candidate.graph(), &native.definition.graph().reference());

    let provenance = candidate.provenance();
    let tenant = key.tenant_id();
    let run = provenance.run_id();
    let child = owner.child().run();
    assert_eq!(child.lifecycle().provenance(), provenance);
    assert_eq!(child.lifecycle().status(), RunStatus::Active);
    assert!(child.lifecycle().terminal_usage().is_none() && child.lease().is_none());
    let not_before = child.scheduler_not_before().unwrap();

    let join = store.load_child_join(key.parent()).await.unwrap().unwrap();
    assert!(join.head().is_none() && join.binding().is_none() && join.consumed().is_none());
    let parent = store.load_run(tenant, key.parent_run_id()).await.unwrap();
    assert_eq!(parent.lifecycle().status(), RunStatus::Active);
    assert_eq!(parent.journal_head(), Some(&join.registration().head()));
    assert!(parent.lease().is_none());
    let account = store
        .load_child_budget_account(tenant, key.parent_run_id())
        .await
        .unwrap()
        .unwrap();
    assert!(account.entry(key).unwrap().settlement().is_none());
    assert_eq!(account.delegated_usage().unwrap(), BudgetUsage::zero());

    let checkpoint = store
        .load_current_checkpoint(tenant, run)
        .await
        .unwrap()
        .unwrap();
    let state = native.definition.restore_state(checkpoint.state()).unwrap();
    let ProviderNativeAgentPhase::Tools { plans, .. } = state.phase() else {
        panic!("the unresolved child must remain at its original Tools checkpoint");
    };
    let [plan] = plans.as_slice() else {
        panic!("the original checkpoint must name exactly one Tool invocation");
    };
    let invocation = store
        .load_tool_invocation(tenant, run, plan.invocation_id())
        .await
        .unwrap();
    assert!(matches!(
        invocation.state(),
        ToolInvocationState::Unknown { .. }
    ));
    let executing = invocation.previous().unwrap();
    assert_eq!(executing.status(), ToolInvocationStatus::Executing);
    assert_eq!(executing.attempt_id(), invocation.attempt_id());
    assert!(invocation.attempt_id().is_some());

    let attempts = store
        .load_node_attempt_history_page(
            invocation.intent().activation(),
            None,
            NodeAttemptHistoryPageSize::new(2).unwrap(),
        )
        .await
        .unwrap();
    assert!(!attempts.has_more());
    let [attempt] = attempts.records() else {
        panic!("one physical node attempt owns the unresolved invocation");
    };
    let writer = attempt.start().fence().clone();
    assert_eq!(child.last_fencing_epoch(), Some(writer.epoch()));
    assert_eq!(attempt.status(), NodeAttemptStatus::Failed);
    assert_eq!(attempt.completion().unwrap().usage(), &BudgetUsage::zero());
    let (event, revision) = store
        .load_tool_invocation_revision(tenant, run, plan.invocation_id(), invocation.revision())
        .await
        .unwrap();
    assert_eq!(revision.head(), invocation.head());
    assert_eq!(event.source().worker_fence(), Some(&writer));

    PendingTool {
        invocation,
        reconciliation_event: plan.reconciliation_event_id(),
        writer,
        thread: provenance.thread_id(),
        not_before,
    }
}

async fn write_unknown(key: &ChildRunKey) {
    watch_parent();
    let store = test_store().await.unwrap();
    let native = priced_fixture(&store, true);
    let child = store.load_child_run(key).await.unwrap();
    let run = child.intent().child().provenance().run_id();
    let writer = store
        .claim_lease(key.tenant_id(), run, AttemptId::generate())
        .await
        .unwrap()
        .lease()
        .fence()
        .clone();
    let worked = Box::pin(run_native_child(&store, &native, writer.clone())).await;
    let AgentLoopOutcome::Deferred { not_before, .. } = worked.outcome() else {
        panic!("the real child's unresolved Tool must defer: {worked:?}");
    };
    let pending = Box::pin(read_pending_tool(&store, key, &native)).await;
    assert_eq!(pending.not_before, *not_before);
    assert_eq!(pending.writer, writer);
    assert_eq!(native.model_calls.load(Ordering::SeqCst), 1);
    assert_eq!(native.tool_calls.load(Ordering::SeqCst), 1);
    assert_eq!(native.tool_probes.load(Ordering::SeqCst), 1);
    ready_and_park(json!({
        "pid": std::process::id(),
        "invocation": pending.invocation.intent().invocation_id(),
    }))
    .await;
}

struct ApprovedReceipt {
    original: ToolInvocation,
    thread: ThreadId,
    result: ToolResult,
    probes: Arc<AtomicUsize>,
}

impl ErasedTool for ApprovedReceipt {
    fn descriptor(&self) -> &ToolDescriptor {
        self.original.intent().descriptor()
    }

    fn supports_reconciliation(&self) -> bool {
        true
    }

    fn call(&self, _: ToolContext, _: ToolInput) -> BoxFuture<'_, Result<ToolResult, ToolError>> {
        panic!("the operator approved reading the original write result");
    }

    fn reconcile(
        &self,
        context: ToolReconciliationContext,
        input: ToolInput,
    ) -> BoxFuture<'_, Result<ToolReconciliationObservation, ToolReconciliationProbeError>> {
        let original = self.original.intent();
        let ToolInvocationState::Unknown { error } = self.original.state() else {
            panic!("the approval is for the exact unresolved invocation");
        };
        assert_eq!(context.tenant_id(), original.tenant_id());
        assert_eq!(context.run_id(), original.run_id());
        assert_eq!(context.thread_id(), self.thread);
        assert_eq!(context.invocation_id(), original.invocation_id());
        assert_eq!(Some(context.attempt_id()), self.original.attempt_id());
        assert_eq!(
            context.origin_event_id(),
            Some(self.original.previous().unwrap().journal_head().event_id())
        );
        assert_eq!(context.recovery_handle(), error.recovery_handle());
        assert_eq!(context.tool(), original.descriptor().metadata().identity());
        assert_eq!(&input, original.input());
        assert_eq!(self.probes.fetch_add(1, Ordering::SeqCst), 0);
        let result = self.result.clone();
        Box::pin(async move { Ok(ToolReconciliationObservation::Result(result)) })
    }
}

async fn reconcile_original(
    store: &PostgresStore,
    native: &ProviderNativeFixture,
    pending: &PendingTool,
    fence: &RunFence,
) -> ToolInvocation {
    let unknown = &pending.invocation;
    let intent = unknown.intent();
    let invocation = intent.invocation_id();
    let current = store
        .load_tool_invocation(fence.tenant_id(), fence.run_id(), invocation)
        .await
        .unwrap();
    assert_eq!(current.head(), unknown.head());
    let result = ToolResult::new(
        ToolResultProvenance::new(
            invocation,
            unknown.attempt_id().unwrap(),
            intent.descriptor().metadata().identity().clone(),
        ),
        intent.descriptor().output_schema().clone(),
        BoundedJson::try_from_value(json!({"receipt": "confirmed"})).unwrap(),
        ToolArtifacts::empty(),
    );
    let probes = Arc::new(AtomicUsize::new(0));
    let mut providers = ToolProviderRegistryBuilder::new();
    providers
        .register(Arc::new(ApprovedReceipt {
            original: current.clone(),
            thread: pending.thread,
            result: result.clone(),
            probes: Arc::clone(&probes),
        }))
        .unwrap();
    let executor = DurableInvocationExecutor::with_clock(
        store.clone(),
        native.registry.schemas().clone(),
        ModelProviderRegistryBuilder::new().build(),
        providers.build(),
        Arc::new(
            ProviderNativeAgentBudgetProvider::new(native.definition.clone(), store.clone())
                .unwrap(),
        ),
        Arc::new(FixedInvocationClock {
            observed_at: "2029-01-01T00:00:00.000000Z".parse().unwrap(),
        }),
        DurableInvocationExecutorOptions::default(),
    )
    .unwrap();
    let event_id = pending.reconciliation_event;
    let observed = executor
        .reconcile_tool(
            ToolReconciliationAttemptHandoff::new(
                fence.clone(),
                current,
                event_id,
                CancellationSignal::never(),
            )
            .unwrap(),
        )
        .await
        .unwrap();
    let ToolReconciliationAttemptOutcome::Resolved {
        kind: ToolReconciliationKind::Result,
        invocation: committed,
    } = observed
    else {
        panic!("the approved query must commit the original Tool result");
    };
    assert_eq!(probes.load(Ordering::SeqCst), 1);
    assert_eq!(committed.attempt_id(), unknown.attempt_id());
    assert_eq!(committed.previous(), Some(&unknown.head()));
    let (event, owned) = store
        .load_tool_invocation_revision(
            fence.tenant_id(),
            fence.run_id(),
            invocation,
            committed.revision(),
        )
        .await
        .unwrap();
    assert_eq!(event.event_id(), event_id);
    assert_eq!(event.source().worker_fence(), Some(fence));
    assert_eq!(owned.head(), committed.head());
    assert!(
        matches!(owned.state(), ToolInvocationState::Committed { result: stored } if stored == &result)
    );
    committed
}

async fn recover_child(key: &ChildRunKey, invocation: InvocationId) {
    let authorized = parent_control();
    let store = test_store().await.unwrap();
    let native = priced_fixture(&store, true);
    let pending = Box::pin(read_pending_tool(&store, key, &native)).await;
    assert_eq!(pending.invocation.intent().invocation_id(), invocation);
    publish_ready(&json!({"pid": std::process::id()}));
    authorized.await.unwrap();

    tokio::time::timeout(Duration::from_secs(20), async {
        while store.observe_database_clock().await.unwrap() < pending.not_before {
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    })
    .await
    .unwrap();
    let tenant = pending.writer.tenant_id();
    let run = pending.writer.run_id();
    let fence = store
        .claim_lease(tenant, run, AttemptId::generate())
        .await
        .unwrap()
        .lease()
        .fence()
        .clone();
    assert!(fence.epoch() > pending.writer.epoch());
    let committed = Box::pin(reconcile_original(&store, &native, &pending, &fence)).await;

    let child = Box::pin(run_native_child(&store, &native, fence.clone())).await;
    assert!(matches!(
        child.outcome(),
        AgentLoopOutcome::Succeeded(BarrierCommitOutcome::Committed { .. })
    ));
    assert!(child.report().node_attempts_started() > 0);
    assert!(child.report().node_attempts_completed() > 0);
    assert_eq!(native.model_calls.load(Ordering::SeqCst), 1);
    assert_eq!(native.tool_calls.load(Ordering::SeqCst), 0);
    assert_eq!(native.tool_probes.load(Ordering::SeqCst), 0);
    let current = store
        .load_tool_invocation(tenant, run, invocation)
        .await
        .unwrap();
    assert_eq!(current.head(), committed.head());

    let attempts = store
        .load_node_attempt_history_page(
            pending.invocation.intent().activation(),
            None,
            NodeAttemptHistoryPageSize::new(2).unwrap(),
        )
        .await
        .unwrap();
    assert!(!attempts.has_more());
    let [failed, succeeded] = attempts.records() else {
        panic!("recovery must complete exactly one replacement node attempt");
    };
    assert_eq!(failed.start().fence(), &pending.writer);
    assert_eq!(failed.status(), NodeAttemptStatus::Failed);
    assert_eq!(failed.completion().unwrap().usage(), &BudgetUsage::zero());
    assert_eq!(succeeded.start().fence(), &fence);
    assert_eq!(succeeded.status(), NodeAttemptStatus::Succeeded);
    let charged = succeeded.completion().unwrap().usage();
    assert_eq!(charged.tool_calls(), ExecutionCount::new(1));
    assert_eq!(charged.write_calls(), ExecutionCount::new(1));
    assert_eq!(
        charged.known_costs().get("USD".parse().unwrap()),
        Some(Money::new("USD".parse().unwrap(), 11))
    );
    store.close().await;
}

pub(super) async fn act(input: WorkerInput) {
    match input {
        WorkerInput::Writer { key } => Box::pin(write_unknown(&key)).await,
        WorkerInput::Recovery { key, invocation } => {
            Box::pin(recover_child(&key, invocation)).await;
        }
    }
}
