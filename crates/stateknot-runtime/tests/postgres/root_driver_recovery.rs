// Copyright 2026 StateKnot contributors
// SPDX-License-Identifier: Apache-2.0

//! Fresh Drivers replay complete Root dispositions with real Agent admission.

use super::*;
use stateknot_core::{
    InterruptId, InterruptRecord, InterruptResolutionIntent, InterruptResolver, RunInterruptKind,
    ScopeSet,
};

async fn admit(
    store: &PostgresStore,
    fixture: &DriverFixture,
    tenant: &TenantId,
    ids: AgentRunIds,
) {
    store
        .register_graph_definition(tenant.clone(), fixture.graph.clone())
        .await
        .unwrap();
    DurableAgentAdmission::new(store.clone(), fixture.registry.clone())
        .unwrap()
        .admit(durable_admission_request(
            fixture,
            tenant.clone(),
            ids,
            fixture.graph.output_schema().clone(),
            fixture.graph.input_schema().clone(),
        ))
        .await
        .unwrap();
}

fn driver(store: &PostgresStore, fixture: &DriverFixture, quantum: u32) -> DurableGraphDriver {
    DurableGraphDriver::new(
        store.clone(),
        fixture.registry.clone(),
        DurableGraphDriverOptions::new(
            GraphReplayLimits::default(),
            quantum,
            Duration::from_secs(10),
            Duration::from_secs(15 * 60),
            3,
            Duration::from_millis(25),
        )
        .unwrap(),
    )
    .unwrap()
}

fn interrupt_graph(template: &CompiledGraph, version: Version) -> CompiledGraph {
    let first = NodeId::new("Step_A").unwrap();
    let second = NodeId::new("Step.B").unwrap();
    let identity = capability("root-driver-wait-restart");
    CompiledGraph::compile(
        CapabilityIdentity::new(
            identity.owner().clone(),
            CapabilityReference::new(identity.name().clone(), version),
        ),
        template.input_schema().clone(),
        template.state_schema().clone(),
        template.update_schema().clone(),
        template.output_schema().clone(),
        template.reducer().clone(),
        ReadyNodes::try_new([first.clone()]).unwrap(),
        [
            GraphNode::new(
                first,
                None,
                GraphRoutes::empty(),
                Some(ReadyNodes::try_new([second.clone()]).unwrap()),
                false,
            )
            .unwrap(),
            GraphNode::new(second, None, GraphRoutes::empty(), None, true).unwrap(),
        ],
        template.limits(),
    )
    .unwrap()
}

fn register_interrupt_nodes(
    registry: &mut ExecutableGraphRegistryBuilder,
    graph: &CompiledGraph,
    waits: NodeWaits,
    first_calls: &Arc<AtomicUsize>,
    second_calls: &Arc<AtomicUsize>,
) {
    registry.register_graph(graph.clone()).unwrap();
    for (node, behavior, calls) in [
        (
            NodeId::new("Step_A").unwrap(),
            TestNodeBehavior::Wait(waits),
            first_calls,
        ),
        (
            NodeId::new("Step.B").unwrap(),
            TestNodeBehavior::Terminal(graph.output_schema().clone()),
            second_calls,
        ),
    ] {
        registry
            .register_node(Arc::new(TestNodeExecutor {
                graph: graph.reference(),
                node_id: node,
                behavior,
                delay: Duration::ZERO,
                calls: Arc::clone(calls),
            }))
            .unwrap();
    }
}

fn interrupt_fixture(
    id: InterruptId,
    principal: &PrincipalIdentity,
    newer_revision: Option<(&CompiledGraph, &Arc<AtomicUsize>)>,
) -> DriverFixture {
    let original = driver_fixture();
    let graph = interrupt_graph(&original.graph, Version::new(1, 0, 0));
    let waits = NodeWaits::try_new([NodeWait::interrupt(
        id,
        RunInterruptKind::Approval,
        test_payload(),
        Digest::sha256(b"actual Root driver interrupt restart"),
        Some(principal.clone()),
        ScopeSet::default(),
        None,
    )])
    .unwrap();
    let mut registry = ExecutableGraphRegistryBuilder::new(original.registry.schemas().clone());
    registry
        .register_reducer(Arc::new(TestReducer {
            reference: graph.reducer().clone(),
        }))
        .unwrap();
    register_interrupt_nodes(
        &mut registry,
        &graph,
        waits.clone(),
        &original.first_calls,
        &original.second_calls,
    );
    if let Some((newer, calls)) = newer_revision {
        register_interrupt_nodes(&mut registry, newer, waits, calls, calls);
    }
    DriverFixture {
        graph,
        registry: registry.build().unwrap(),
        first_calls: original.first_calls,
        second_calls: original.second_calls,
    }
}

async fn resolve(
    store: &PostgresStore,
    tenant: &TenantId,
    run: RunId,
    interrupt: InterruptId,
    principal: PrincipalIdentity,
) {
    let current = store.load_run(tenant, run).await.unwrap();
    let request = store
        .load_interrupt_request(tenant, run, interrupt)
        .await
        .unwrap();
    let event = EventId::generate();
    let intent = InterruptResolutionIntent::new(
        &request,
        event,
        test_payload(),
        InterruptResolver::new(principal, ScopeSet::default()),
    )
    .unwrap();
    let append = JournalAppend::new(
        JournalExpectation::exact(current.journal_head().unwrap().clone()),
        JournalEventIntent::control_plane(tenant.clone(), run, event, test_payload()).unwrap(),
    )
    .unwrap();
    let actual = store
        .resolve_interrupt(
            append.clone(),
            current.lifecycle().revision(),
            intent.clone(),
        )
        .await
        .unwrap();
    let ack = store
        .resolve_interrupt(append, current.lifecycle().revision(), intent)
        .await
        .unwrap();
    assert_eq!(actual.record(), ack.record());
}

async fn assert_resumed(
    store: &PostgresStore,
    fixture: &DriverFixture,
    tenant: &TenantId,
    run: RunId,
    checkpoint: CheckpointId,
    resumed: &stateknot_runtime::GraphDriveResult,
) {
    let GraphDriveOutcome::LifecycleBarrierReady(handoff) = resumed.outcome() else {
        panic!("actual resumed Root outcome {:?}", resumed.outcome());
    };
    assert!(matches!(
        handoff.plan().disposition(),
        GraphBarrierDisposition::Terminal { .. }
    ));
    let expected = Box::pin(store.load_checkpoint(tenant, run, checkpoint))
        .await
        .unwrap();
    assert_eq!(handoff.plan().barrier().base_checkpoint(), &expected.head());
    assert_eq!(
        handoff.plan().barrier().successor().graph(),
        expected.graph()
    );
    assert_eq!(resumed.report().whole_replay_passes(), 1);
    assert_eq!(resumed.report().node_attempts_started(), 1);
    assert_eq!(fixture.second_calls.load(Ordering::SeqCst), 1);
    assert!(!store.load_run(tenant, run).await.unwrap().is_quarantined());
}

async fn wait_handoff(
    store: &PostgresStore,
    fixture: &DriverFixture,
    tenant: &TenantId,
    ids: AgentRunIds,
) -> (RunFence, stateknot_runtime::GraphLifecycleBarrierHandoff) {
    Box::pin(admit(store, fixture, tenant, ids)).await;
    let first = store
        .claim_lease(tenant, ids.run_id(), AttemptId::generate())
        .await
        .unwrap()
        .lease()
        .clone();
    let initial = driver(store, fixture, 1024)
        .drive(first.fence().clone(), CancellationSignal::never())
        .await
        .unwrap();
    let GraphDriveOutcome::LifecycleBarrierReady(handoff) = initial.into_parts().0 else {
        panic!("actual Root Wait handoff required");
    };
    assert!(matches!(
        handoff.plan().disposition(),
        GraphBarrierDisposition::Wait { .. }
    ));
    (first.fence().clone(), *handoff)
}

async fn commit_wait(
    store: &PostgresStore,
    fixture: &DriverFixture,
    tenant: &TenantId,
    run: RunId,
    handoff: &stateknot_runtime::GraphLifecycleBarrierHandoff,
) -> (DurableGraphLifecycle, stateknot_store_postgres::StoredRun) {
    let lifecycle = DurableGraphLifecycle::new(
        store.clone(),
        fixture.registry.clone(),
        Arc::new(UnavailableLifecycleEvidence),
        DurableGraphLifecycleOptions::default(),
    )
    .unwrap();
    let committed = lifecycle.commit_barrier(handoff.clone()).await.unwrap();
    let GraphBarrierLifecycleOutcome::Waiting(wait) = committed else {
        panic!("actual whole Root Wait must commit");
    };
    assert_eq!(wait.waits().len(), 1);
    let saved = store.load_run(tenant, run).await.unwrap();
    assert_eq!(saved.lifecycle().status(), RunStatus::Waiting);
    assert!(saved.lease().is_none());
    assert_eq!(saved.unresolved_wait_count(), 1);
    (lifecycle, saved)
}

async fn commit_and_resolve_wait(
    store: &PostgresStore,
    fixture: &DriverFixture,
    tenant: &TenantId,
    ids: AgentRunIds,
    interrupt: InterruptId,
    principal: PrincipalIdentity,
    handoff: stateknot_runtime::GraphLifecycleBarrierHandoff,
) -> CheckpointId {
    let (lifecycle, saved) =
        Box::pin(commit_wait(store, fixture, tenant, ids.run_id(), &handoff)).await;
    Box::pin(resolve(store, tenant, ids.run_id(), interrupt, principal)).await;
    let resolved = store.load_run(tenant, ids.run_id()).await.unwrap();
    assert_eq!(resolved.lifecycle().status(), RunStatus::Active);
    assert_eq!(resolved.unresolved_wait_count(), 0);
    assert_eq!(resolved.checkpoint(), saved.checkpoint());
    assert!(matches!(
        lifecycle.commit_barrier(handoff).await.unwrap(),
        GraphBarrierLifecycleOutcome::Waiting(WaitCheckpointCommitOutcome::Idempotent { .. })
    ));
    saved.checkpoint().unwrap().checkpoint_id()
}

fn approver() -> PrincipalIdentity {
    PrincipalIdentity::new(
        "https://issuer.example.com/root-driver".parse().unwrap(),
        "approver".parse().unwrap(),
    )
}

pub(super) struct ApprovalRecovery {
    checkpoint: Checkpoint,
    record: InterruptRecord,
    previous_fence: RunFence,
    newer_graph: GraphReference,
}

impl ApprovalRecovery {
    pub(super) fn run_id(&self) -> RunId {
        self.checkpoint.run_id()
    }

    pub(super) async fn park(store: &PostgresStore, tenant: &TenantId) -> Self {
        let principal = approver();
        let interrupt = InterruptId::generate();
        let fixture = interrupt_fixture(interrupt, &principal, None);
        let ids = AgentRunIds::generate();
        let (previous_fence, handoff) = Box::pin(wait_handoff(store, &fixture, tenant, ids)).await;
        Box::pin(commit_wait(store, &fixture, tenant, ids.run_id(), &handoff)).await;
        let checkpoint = store
            .load_current_checkpoint(tenant, ids.run_id())
            .await
            .unwrap()
            .unwrap();
        let request = store
            .load_interrupt_request(tenant, ids.run_id(), interrupt)
            .await
            .unwrap();
        assert_eq!(checkpoint.graph(), &fixture.graph.reference());
        assert_eq!(request.intent().required_principal(), Some(&principal));
        assert_eq!(fixture.first_calls.load(Ordering::SeqCst), 1);
        assert_eq!(fixture.second_calls.load(Ordering::SeqCst), 0);
        let newer = interrupt_graph(&fixture.graph, Version::new(2, 0, 0));
        assert_eq!(
            newer.identity().owner(),
            checkpoint.graph().identity().owner()
        );
        assert_eq!(
            newer.identity().name(),
            checkpoint.graph().identity().name()
        );
        assert!(newer.identity().version() > checkpoint.graph().identity().version());
        assert_ne!(
            newer.definition_digest(),
            checkpoint.graph().definition_digest()
        );
        let newer_graph = newer.reference();
        store
            .register_graph_definition(tenant.clone(), newer)
            .await
            .unwrap();
        Self {
            checkpoint,
            record: InterruptRecord::unresolved(request),
            previous_fence,
            newer_graph,
        }
    }

    pub(super) async fn approve(&mut self, store: &PostgresStore, tenant: &TenantId) {
        let run = self.run_id();
        let interrupt = self.record.request().intent().interrupt_id();
        Box::pin(resolve(store, tenant, run, interrupt, approver())).await;
        let record = store
            .load_interrupt_record(tenant, run, interrupt)
            .await
            .unwrap();
        assert_eq!(record.request(), self.record.request());
        assert!(record.resolution().is_some());
        self.record = record;
        let ready = store.load_run(tenant, run).await.unwrap();
        assert_eq!(ready.lifecycle().status(), RunStatus::Active);
        assert_eq!(ready.unresolved_wait_count(), 0);
        assert!(ready.lease().is_none());
        assert!(ready.scheduler_ready_at().is_some());
    }

    pub(super) async fn resume(&self, restored: &PostgresStore, tenant: &TenantId) {
        let run = self.run_id();
        let interrupt = self.record.request().intent().interrupt_id();
        let admission = restored
            .load_visible_agent_admission(tenant, run)
            .await
            .unwrap();
        assert_eq!(admission.checkpoint().graph(), self.checkpoint.graph());
        let saved = admission.run();
        assert!(saved.lease().is_none());
        assert_eq!(self.checkpoint.tenant_id(), tenant);
        assert_eq!(
            restored
                .load_current_checkpoint(tenant, run)
                .await
                .unwrap()
                .as_ref(),
            Some(&self.checkpoint)
        );
        assert_eq!(
            restored
                .load_interrupt_record(tenant, run, interrupt)
                .await
                .unwrap(),
            self.record
        );
        assert!(matches!(
            restored
                .load_run(&crate::tenant("unrelated-wait-restore"), run)
                .await,
            Err(StoreError::RunNotFound)
        ));

        let principal = approver();
        let newer = restored
            .load_graph_definition(tenant, &self.newer_graph)
            .await
            .unwrap();
        let newer_calls = Arc::new(AtomicUsize::new(0));
        let rebuilt = interrupt_fixture(interrupt, &principal, Some((newer.graph(), &newer_calls)));
        assert!(rebuilt.registry.resolve(&self.newer_graph).is_some());
        assert_eq!(&rebuilt.graph.reference(), self.checkpoint.graph());
        if self.record.resolution().is_none() {
            assert_eq!(saved.lifecycle().status(), RunStatus::Waiting);
            assert_eq!(saved.unresolved_wait_count(), 1);
            assert!(matches!(
                restored
                    .claim_lease(tenant, run, AttemptId::generate())
                    .await,
                Err(StoreError::RunNotRunnable)
            ));
            Box::pin(resolve(restored, tenant, run, interrupt, principal)).await;
        }
        let ready = restored.load_run(tenant, run).await.unwrap();
        assert_eq!(ready.lifecycle().status(), RunStatus::Active);
        assert_eq!(ready.unresolved_wait_count(), 0);
        assert!(ready.scheduler_ready_at().is_some());
        let lease = restored
            .claim_lease(tenant, run, AttemptId::generate())
            .await
            .unwrap()
            .lease()
            .clone();
        assert!(lease.fence().epoch() > self.previous_fence.epoch());
        let resumed = driver(restored, &rebuilt, 1024)
            .drive(lease.fence().clone(), CancellationSignal::never())
            .await
            .unwrap();
        Box::pin(assert_resumed(
            restored,
            &rebuilt,
            tenant,
            run,
            self.checkpoint.checkpoint_id(),
            &resumed,
        ))
        .await;
        assert_eq!(rebuilt.first_calls.load(Ordering::SeqCst), 0);
        assert_eq!(newer_calls.load(Ordering::SeqCst), 0);
    }
}

#[tokio::test]
async fn root_continue_yield_then_fresh_higher_fence_driver_replays_whole_bundle() {
    let _guard = DATABASE_TEST_MUTEX.lock().await;
    let Some(store) = test_store().await else {
        return;
    };
    let fixture = driver_fixture();
    let tenant = tenant("root-driver-continue-restart");
    let ids = AgentRunIds::generate();
    Box::pin(admit(&store, &fixture, &tenant, ids)).await;
    let first = store
        .claim_lease(&tenant, ids.run_id(), AttemptId::generate())
        .await
        .unwrap()
        .lease()
        .clone();
    let initial = driver(&store, &fixture, 3)
        .drive(first.fence().clone(), CancellationSignal::never())
        .await
        .unwrap();
    assert!(matches!(
        initial.outcome(),
        GraphDriveOutcome::Yielded { .. }
    ));
    assert_eq!(initial.report().durable_events(), 3);
    assert_eq!(initial.report().whole_replay_passes(), 1);
    let saved = store.load_run(&tenant, ids.run_id()).await.unwrap();
    assert_eq!(saved.checkpoint().unwrap().superstep().get(), 1);
    assert!(saved.lease().is_none());
    assert_eq!(fixture.first_calls.load(Ordering::SeqCst), 1);
    assert_eq!(fixture.second_calls.load(Ordering::SeqCst), 0);
    let next = store
        .claim_lease(&tenant, ids.run_id(), AttemptId::generate())
        .await
        .unwrap()
        .lease()
        .clone();
    assert!(next.fence().epoch() > first.fence().epoch());
    let resumed = driver(&store, &fixture, 1024)
        .drive(next.fence().clone(), CancellationSignal::never())
        .await
        .unwrap();
    Box::pin(assert_resumed(
        &store,
        &fixture,
        &tenant,
        ids.run_id(),
        saved.checkpoint().unwrap().checkpoint_id(),
        &resumed,
    ))
    .await;
    assert_eq!(fixture.first_calls.load(Ordering::SeqCst), 1);
    store.close().await;
}

#[tokio::test]
async fn root_wait_resolution_and_original_ack_then_fresh_driver_replay() {
    let _guard = DATABASE_TEST_MUTEX.lock().await;
    let Some(store) = test_store().await else {
        return;
    };
    let principal = approver();
    let interrupt = InterruptId::generate();
    let fixture = interrupt_fixture(interrupt, &principal, None);
    let tenant = tenant("root-driver-wait-restart");
    let ids = AgentRunIds::generate();
    let (first, handoff) = Box::pin(wait_handoff(&store, &fixture, &tenant, ids)).await;
    let checkpoint = Box::pin(commit_and_resolve_wait(
        &store, &fixture, &tenant, ids, interrupt, principal, handoff,
    ))
    .await;
    let next = store
        .claim_lease(&tenant, ids.run_id(), AttemptId::generate())
        .await
        .unwrap()
        .lease()
        .clone();
    assert!(next.fence().epoch() > first.epoch());
    let resumed = driver(&store, &fixture, 1024)
        .drive(next.fence().clone(), CancellationSignal::never())
        .await
        .unwrap();
    Box::pin(assert_resumed(
        &store,
        &fixture,
        &tenant,
        ids.run_id(),
        checkpoint,
        &resumed,
    ))
    .await;
    assert_eq!(fixture.first_calls.load(Ordering::SeqCst), 1);
    store.close().await;
}
