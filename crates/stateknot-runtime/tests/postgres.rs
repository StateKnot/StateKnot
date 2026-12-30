// Copyright 2026 StateKnot contributors
// SPDX-License-Identifier: Apache-2.0

//! Real `PostgreSQL` durable graph-driver tests.

#[path = "postgres/graph_composition.rs"]
mod graph_composition;

#[path = "postgres/nested_driver.rs"]
mod nested_driver;

#[path = "postgres/root_driver_recovery.rs"]
mod root_driver_recovery;

#[path = "postgres/root_cancellation_control.rs"]
mod root_cancellation_control;

#[path = "postgres/child_admission.rs"]
mod child_admission;

#[path = "postgres/process_harness.rs"]
mod process_harness;

#[path = "postgres/commit_proxy.rs"]
mod commit_proxy;

#[path = "postgres/journal_activation.rs"]
mod journal_activation;

#[path = "postgres/ordinary_root.rs"]
mod ordinary_root;

#[path = "postgres/provider_native_uncompleted_usage.rs"]
mod provider_native_uncompleted_usage;

#[path = "postgres/scoped_join_close_process_faults.rs"]
mod scoped_join_close_process_faults;

use std::{
    collections::VecDeque,
    future,
    pin::Pin,
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    },
    task::{Context, Poll},
    time::{Duration, Instant},
};

use futures_core::Stream;
use serde_json::{Value, json};
use stateknot_core::{
    AgentAdmissionAuthority, AgentAdmissionBudgetLayer, AgentArtifacts, AgentDescriptor,
    AgentExecutionConfig, AgentRequest, AgentResultProvenance, AgentStructuredOutputStrategy,
    AgentSubmissionKey, AgentToolConcurrency, AgentTools, AttemptId, BoundedJson, BoxFuture,
    BoxStream, BudgetLimits, BudgetRemaining, BudgetUsage, ByteCount, CancellationSignal,
    CapabilityIdentity, CapabilityName, CapabilityReference, Checkpoint, CheckpointId,
    CheckpointState, CheckpointWrite, CompiledGraph, ContentMetadata, ContentPart, ContentSource,
    Digest, DurationMillis, ErasedTool, EventId, ExecutionCount, Extensions, Failure,
    FailureCategory, FailureCode, FailureId, FailureMessage, FailureOrigin,
    GraphBarrierDisposition, GraphExecutionLimits, GraphNode, GraphReducer, GraphReducerError,
    GraphReducerInput, GraphReducerReference, GraphReference, GraphRoutes,
    GraphSchemaValidationError, InvocationId, IssuerId, JournalAppend, JournalEventIntent,
    JournalEventKind, JournalExpectation, JournalPayload, JsonContent, KnownCosts, Model,
    ModelContext, ModelDescriptor, ModelError, ModelErrorPhase, ModelErrorProvenance, ModelEvent,
    ModelFinishReason, ModelInvocationIntent, ModelInvocationStatus, ModelOutputItem,
    ModelProviderReplay, ModelProviderReplayFormat, ModelProviderToolCallId, ModelRequest,
    ModelResponse, ModelResponseMode, ModelResponseProvenance, ModelToolCallProposal, ModelUsage,
    Money, NodeActivation, NodeControl, NodeId, NodeInvocationBindings, NodeStateChange,
    NodeTerminalOutput, NodeWait, NodeWaits, PrincipalIdentity, QuarantineId, ReadyNodes,
    ResolvedBudget, RetryAdvice, RunCancellationRequest, RunFence, RunId, RunStatus, RunTimerKind,
    RunTransition, SchedulerShardId, SchemaId, SchemaReference, SecurityLabel,
    SkillActingWindowDuration, SkillActingWindowId, SkillActingWindowOpenRequest,
    SkillActingWindowRevocationReason, SkillActivationApproval, SkillActivationApprovalId,
    SkillActivationScope, SkillActivationSource, SkillAuthorizationSubject, SubjectId, Superstep,
    TenantId, ThreadId, TimerId, Timestamp, TokenCount, ToolArtifacts, ToolContext, ToolDescriptor,
    ToolError, ToolErrorPhase, ToolErrorProvenance, ToolExecutionSemantics, ToolExternalEffect,
    ToolIdempotency, ToolInput, ToolInvocationIntent, ToolInvocationState, ToolInvocationStatus,
    ToolReconciliationContext, ToolReconciliationObservation, ToolReconciliationProbeError,
    ToolResult, ToolResultProvenance, ToolRisk, Version,
};
use stateknot_runtime::{
    AgentCancellationIds, AgentCancellationOutcome, AgentInvocationAccounting,
    AgentInvocationAccountingReference, AgentInvocationCharge, AgentLoopError, AgentLoopOutcome,
    AgentRunAdmissionOutcome, AgentRunIds, AgentRunTerminalOutcome, AgentServiceAuthorizationError,
    AgentServiceAuthorizer, AgentServiceCaller, AgentServiceError, AgentServiceRegistryBuilder,
    AgentServiceRunAuthorization, AgentServiceRunGrant, AgentServiceSubmissionAuthorization,
    AgentServiceSubmissionGrant, AgentServiceV1, AgentToolPolicy, AgentToolPolicyContext,
    AgentToolPolicyDecision, AgentToolPolicyError, AgentToolPolicyReference, DurableAgentAdmission,
    DurableAgentAdmissionError, DurableAgentAdmissionRequest, DurableAgentLoop, DurableAgentRuns,
    DurableAgentRunsError, DurableFairScheduler, DurableFairSchedulerOptions, DurableGraphDriver,
    DurableGraphDriverOptions, DurableGraphLifecycle, DurableGraphLifecycleOptions,
    DurableInvocationExecutor, DurableInvocationExecutorOptions, DurableTenantScheduler,
    DurableTenantSchedulerOptions, ExecutableGraphRegistry, ExecutableGraphRegistryBuilder,
    GraphBarrierLifecycleOutcome, GraphCancellationEvidence, GraphCancellationEvidenceContext,
    GraphDriveOutcome, GraphDriverError, GraphFailureEvidence, GraphFailureEvidenceContext,
    GraphLifecycleEvidenceError, GraphLifecycleEvidenceProvider, GraphNodeContext,
    GraphNodeExecution, GraphNodeExecutionError, GraphNodeExecutor, GraphNodeScheduling,
    GraphTerminalEvidence, GraphTerminalEvidenceContext, InvocationAttemptEventIds,
    InvocationBudgetContext, InvocationBudgetProvider, InvocationBudgetProviderError,
    InvocationClock, InvocationClockError, InvocationClockObservation, JsonSchemaRegistry,
    JsonSchemaRegistryBuilder, JsonSchemaRegistryLimits, ModelAttemptExecutionError,
    ModelAttemptHandoff, ModelAttemptOutcome, ModelAttemptTerminalKind, ModelEventSink,
    ModelEventSinkError, ModelProviderRegistryBuilder, ProviderNativeAgentBudgetBuildError,
    ProviderNativeAgentBudgetProvider, ProviderNativeAgentGraph,
    ProviderNativeAgentLifecycleEvidence, ProviderNativeAgentPhase, TenantFairnessWeight,
    TenantSchedulerOutcome, ToolAttemptHandoff, ToolAttemptOutcome, ToolAttemptTerminalKind,
    ToolProviderRegistryBuilder, ToolReconciliationAttemptHandoff,
    ToolReconciliationAttemptOutcome, ToolReconciliationCommitFailure, ToolReconciliationHandoff,
    ToolReconciliationKind, ToolReconciliationOutcome, WeightedFairnessPolicy,
    register_standard_agent_admission_event_schema,
    register_standard_agent_cancellation_event_schema,
    register_standard_agent_service_control_event_schema,
    register_standard_graph_driver_event_schema, register_standard_graph_lifecycle_event_schema,
    register_standard_invocation_execution_event_schema,
};
use stateknot_store_postgres::{
    AgentAdmissionCommitOutcome, BarrierCommitOutcome, CheckpointCommitOutcome,
    CorruptionQuarantineContext, GraphDefinitionRegistrationOutcome, GraphReplayLimits,
    JournalPageSize, LeaseReleaseOutcome, NodeAttemptCommitOutcome, NodeAttemptHistoryPageSize,
    PostgresStore, PostgresStoreOptions, PostgresTransportSecurity, RunProjection,
    RunnableRunPageSize, StoreError, WaitCheckpointCommitOutcome,
};

const DATABASE_URL_ENV: &str = "STATEKNOT_TEST_DATABASE_URL";
const REQUIRE_DATABASE_ENV: &str = "STATEKNOT_REQUIRE_POSTGRES_TESTS";
static DATABASE_TEST_MUTEX: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

#[derive(Clone)]
enum TestNodeBehavior {
    Continue,
    Fail,
    Wait(NodeWaits),
    Terminal(SchemaReference),
}

struct TestNodeExecutor {
    graph: GraphReference,
    node_id: NodeId,
    behavior: TestNodeBehavior,
    delay: Duration,
    calls: Arc<AtomicUsize>,
}

impl GraphNodeExecutor for TestNodeExecutor {
    fn graph(&self) -> &GraphReference {
        &self.graph
    }

    fn node_id(&self) -> &NodeId {
        &self.node_id
    }

    fn execute(
        &self,
        _: GraphNodeContext,
    ) -> BoxFuture<'_, Result<GraphNodeExecution, GraphNodeExecutionError>> {
        Box::pin(async move {
            self.calls.fetch_add(1, Ordering::SeqCst);
            if !self.delay.is_zero() {
                tokio::time::sleep(self.delay).await;
            }
            if matches!(self.behavior, TestNodeBehavior::Fail) {
                return Err(GraphNodeExecutionError::new(
                    test_failure("graph.node_failed", "Graph node failed safely."),
                    BudgetUsage::zero(),
                )
                .unwrap());
            }
            let control = match &self.behavior {
                TestNodeBehavior::Continue => NodeControl::Continue,
                TestNodeBehavior::Fail => unreachable!("failure returned before control"),
                TestNodeBehavior::Wait(waits) => NodeControl::Wait {
                    waits: waits.clone(),
                },
                TestNodeBehavior::Terminal(schema) => NodeControl::Terminal {
                    output: NodeTerminalOutput::new(
                        schema.clone(),
                        BoundedJson::try_from_value(json!({"ok": true})).unwrap(),
                    )
                    .unwrap(),
                },
            };
            Ok(GraphNodeExecution::new(
                NodeStateChange::Unchanged,
                control,
                NodeInvocationBindings::empty(),
                BudgetUsage::zero(),
            ))
        })
    }
}

struct JournalIsolatedTestNodeExecutor {
    graph: GraphReference,
    node_id: NodeId,
    gate: Arc<tokio::sync::Barrier>,
    completion_delay: Duration,
    calls: Arc<AtomicUsize>,
    active: Arc<AtomicUsize>,
    maximum_active: Arc<AtomicUsize>,
}

impl GraphNodeExecutor for JournalIsolatedTestNodeExecutor {
    fn graph(&self) -> &GraphReference {
        &self.graph
    }

    fn node_id(&self) -> &NodeId {
        &self.node_id
    }

    fn scheduling(&self) -> GraphNodeScheduling {
        GraphNodeScheduling::JournalIsolated
    }

    fn execute(
        &self,
        _: GraphNodeContext,
    ) -> BoxFuture<'_, Result<GraphNodeExecution, GraphNodeExecutionError>> {
        Box::pin(async move {
            self.calls.fetch_add(1, Ordering::SeqCst);
            let active = self.active.fetch_add(1, Ordering::SeqCst) + 1;
            self.maximum_active.fetch_max(active, Ordering::SeqCst);
            self.gate.wait().await;
            tokio::time::sleep(self.completion_delay).await;
            self.active.fetch_sub(1, Ordering::SeqCst);
            Ok(GraphNodeExecution::new(
                NodeStateChange::Unchanged,
                NodeControl::Continue,
                NodeInvocationBindings::empty(),
                BudgetUsage::zero(),
            ))
        })
    }
}

struct TestReducer {
    reference: GraphReducerReference,
}

impl GraphReducer for TestReducer {
    fn reference(&self) -> &GraphReducerReference {
        &self.reference
    }

    fn reduce(
        &self,
        state: &BoundedJson,
        _: &[GraphReducerInput<'_>],
    ) -> Result<BoundedJson, GraphReducerError> {
        Ok(state.clone())
    }
}

struct EmptyModelStream;

impl Stream for EmptyModelStream {
    type Item = Result<ModelEvent, ModelError>;

    fn poll_next(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        Poll::Ready(None)
    }
}

struct FiniteModelStream {
    events: VecDeque<Result<ModelEvent, ModelError>>,
}

impl Stream for FiniteModelStream {
    type Item = Result<ModelEvent, ModelError>;

    fn poll_next(mut self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        Poll::Ready(self.events.pop_front())
    }
}

struct StreamingModel {
    descriptor: ModelDescriptor,
    calls: Arc<AtomicUsize>,
}

impl Model for StreamingModel {
    fn descriptor(&self) -> &ModelDescriptor {
        &self.descriptor
    }

    fn invoke(
        &self,
        context: ModelContext,
        request: ModelRequest,
    ) -> BoxFuture<'_, Result<ModelResponse, ModelError>> {
        let response = model_response_for(&self.descriptor, &request, context.attempt_id());
        Box::pin(async move { Ok(response) })
    }

    fn stream(
        &self,
        context: ModelContext,
        _: ModelRequest,
    ) -> BoxStream<'_, Result<ModelEvent, ModelError>> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        Box::pin(FiniteModelStream {
            events: model_events_for(&self.descriptor, context.attempt_id())
                .into_iter()
                .map(Ok)
                .collect(),
        })
    }
}

#[derive(Default)]
struct RecordingModelEventSink {
    events: tokio::sync::Mutex<Vec<ModelEvent>>,
}

impl ModelEventSink for RecordingModelEventSink {
    fn emit(&self, event: ModelEvent) -> BoxFuture<'_, Result<(), ModelEventSinkError>> {
        Box::pin(async move {
            self.events.lock().await.push(event);
            Ok(())
        })
    }
}

struct LeaseRotatingModel {
    descriptor: ModelDescriptor,
    store: PostgresStore,
    calls: Arc<AtomicUsize>,
    replacement_fence: Arc<tokio::sync::Mutex<Option<RunFence>>>,
}

impl Model for LeaseRotatingModel {
    fn descriptor(&self) -> &ModelDescriptor {
        &self.descriptor
    }

    fn invoke(
        &self,
        context: ModelContext,
        request: ModelRequest,
    ) -> BoxFuture<'_, Result<ModelResponse, ModelError>> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        let response = model_response_for(&self.descriptor, &request, context.attempt_id());
        let store = self.store.clone();
        let tenant_id = context.tenant_id().clone();
        let run_id = context.run_id();
        let replacement_fence = Arc::clone(&self.replacement_fence);
        Box::pin(async move {
            let replacement = store
                .supersede_lease(&tenant_id, run_id, AttemptId::generate())
                .await
                .expect("test provider must rotate the live lease")
                .lease()
                .fence()
                .clone();
            *replacement_fence.lock().await = Some(replacement);
            Ok(response)
        })
    }

    fn stream(
        &self,
        _: ModelContext,
        _: ModelRequest,
    ) -> BoxStream<'_, Result<ModelEvent, ModelError>> {
        Box::pin(EmptyModelStream)
    }
}

struct CancellingModel {
    descriptor: ModelDescriptor,
    store: PostgresStore,
    calls: Arc<AtomicUsize>,
}

impl Model for CancellingModel {
    fn descriptor(&self) -> &ModelDescriptor {
        &self.descriptor
    }

    fn invoke(
        &self,
        context: ModelContext,
        request: ModelRequest,
    ) -> BoxFuture<'_, Result<ModelResponse, ModelError>> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        let response = model_response_for(&self.descriptor, &request, context.attempt_id());
        let store = self.store.clone();
        let tenant_id = context.tenant_id().clone();
        let run_id = context.run_id();
        Box::pin(async move {
            let run = store.load_run(&tenant_id, run_id).await.unwrap();
            let cancellation = RunCancellationRequest::new(
                Failure::new(
                    FailureId::generate(),
                    FailureCategory::Cancelled,
                    FailureCode::new("runtime.test.provider_cancel_race").unwrap(),
                    FailureOrigin::new("stateknot.runtime.integration").unwrap(),
                    FailureMessage::new("Cancellation raced with a model response.").unwrap(),
                    RetryAdvice::Never,
                )
                .unwrap(),
                run.lifecycle().changed_at(),
            )
            .unwrap();
            store
                .append_control_plane(
                    JournalAppend::new(
                        JournalExpectation::exact(run.journal_head().unwrap().clone()),
                        JournalEventIntent::control_plane(
                            tenant_id,
                            run_id,
                            EventId::generate(),
                            test_payload(),
                        )
                        .unwrap(),
                    )
                    .unwrap(),
                    RunProjection::transition(
                        run.lifecycle().revision(),
                        RunTransition::RequestCancellation {
                            request: cancellation,
                        },
                    ),
                )
                .await
                .unwrap();
            Ok(response)
        })
    }

    fn stream(
        &self,
        _: ModelContext,
        _: ModelRequest,
    ) -> BoxStream<'_, Result<ModelEvent, ModelError>> {
        Box::pin(EmptyModelStream)
    }
}

struct PendingWriteTool {
    descriptor: ToolDescriptor,
    calls: Arc<AtomicUsize>,
}

impl ErasedTool for PendingWriteTool {
    fn descriptor(&self) -> &ToolDescriptor {
        &self.descriptor
    }

    fn call(&self, _: ToolContext, _: ToolInput) -> BoxFuture<'_, Result<ToolResult, ToolError>> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        Box::pin(future::pending())
    }
}

struct ScriptedReconciliationTool {
    descriptor: ToolDescriptor,
    calls: Arc<AtomicUsize>,
    probes: Arc<AtomicUsize>,
    retry_after: DurationMillis,
    known_first_call: bool,
}

impl ErasedTool for ScriptedReconciliationTool {
    fn descriptor(&self) -> &ToolDescriptor {
        &self.descriptor
    }

    fn supports_reconciliation(&self) -> bool {
        true
    }

    fn call(
        &self,
        context: ToolContext,
        _: ToolInput,
    ) -> BoxFuture<'_, Result<ToolResult, ToolError>> {
        let call = self.calls.fetch_add(1, Ordering::SeqCst);
        if self.known_first_call && call == 0 {
            let result = ToolResult::for_invocation(
                &context,
                &self.descriptor,
                BoundedJson::try_from_value(json!({"receipt": "confirmed on first call"})).unwrap(),
                ToolArtifacts::empty(),
            );
            return Box::pin(async move { Ok(result) });
        }
        let failure = Failure::new(
            FailureId::generate(),
            FailureCategory::AmbiguousExternalOutcome,
            FailureCode::new("runtime.test.outcome_unknown").unwrap(),
            FailureOrigin::new("stateknot.runtime.integration").unwrap(),
            FailureMessage::new("The test write outcome is unknown.").unwrap(),
            RetryAdvice::ReconcileFirst,
        )
        .unwrap();
        let error = ToolError::new(
            failure,
            ToolErrorPhase::Execution,
            ToolExternalEffect::Unknown,
            ToolErrorProvenance::for_invocation(&context, &self.descriptor),
        )
        .unwrap();
        Box::pin(async move { Err(error) })
    }

    fn reconcile(
        &self,
        context: ToolReconciliationContext,
        _: ToolInput,
    ) -> BoxFuture<'_, Result<ToolReconciliationObservation, ToolReconciliationProbeError>> {
        let probe = self.probes.fetch_add(1, Ordering::SeqCst);
        let descriptor = self.descriptor.clone();
        Box::pin(async move {
            if probe == 0 {
                return Ok(ToolReconciliationObservation::pending(self.retry_after).unwrap());
            }
            Ok(ToolReconciliationObservation::Result(ToolResult::new(
                ToolResultProvenance::new(
                    context.invocation_id(),
                    context.attempt_id(),
                    descriptor.metadata().identity().clone(),
                ),
                descriptor.output_schema().clone(),
                BoundedJson::try_from_value(json!({"receipt": "confirmed"})).unwrap(),
                ToolArtifacts::empty(),
            )))
        })
    }
}

struct ProviderNativeScriptedModel {
    tool_count: usize,
    descriptor: ModelDescriptor,
    tool: ToolDescriptor,
    output_schema: SchemaReference,
    calls: Arc<AtomicUsize>,
    transcript_lengths: Arc<tokio::sync::Mutex<Vec<usize>>>,
    remaining_model_turns: Arc<tokio::sync::Mutex<Vec<u64>>>,
    failed_outcomes: Arc<AtomicUsize>,
}

fn provider_native_tool_proposals(
    tool: &ToolDescriptor,
    tool_count: usize,
) -> Vec<ModelOutputItem> {
    (0..tool_count)
        .map(|index| {
            ModelOutputItem::tool_call(
                ModelToolCallProposal::new(
                    tool.metadata().identity().clone(),
                    Some(
                        ModelProviderToolCallId::new(format!(
                            "call_stateknot_lookup_{:02}",
                            index + 1
                        ))
                        .unwrap(),
                    ),
                    BoundedJson::try_from_value(json!({"query": "durable agents"})).unwrap(),
                    Extensions::default(),
                )
                .unwrap(),
            )
        })
        .collect()
}

impl Model for ProviderNativeScriptedModel {
    fn descriptor(&self) -> &ModelDescriptor {
        &self.descriptor
    }

    fn invoke(
        &self,
        context: ModelContext,
        request: ModelRequest,
    ) -> BoxFuture<'_, Result<ModelResponse, ModelError>> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        let transcript_len = request.transcript().len();
        let tool_count = self.tool_count;
        let descriptor = self.descriptor.clone();
        let tool = self.tool.clone();
        let output_schema = self.output_schema.clone();
        let transcript_lengths = Arc::clone(&self.transcript_lengths);
        let remaining_model_turns = Arc::clone(&self.remaining_model_turns);
        let failed_outcomes = Arc::clone(&self.failed_outcomes);
        Box::pin(async move {
            transcript_lengths.lock().await.push(transcript_len);
            remaining_model_turns
                .lock()
                .await
                .push(context.budget().model_turns().get());
            let provenance = ModelResponseProvenance::new(
                context.attempt_id(),
                descriptor.metadata().identity().clone(),
                None,
                None,
            );
            let usage = ModelUsage::new(
                TokenCount::new(12),
                Some(TokenCount::new(2)),
                TokenCount::new(4),
                Some(TokenCount::new(1)),
            )
            .unwrap();
            if transcript_len == 0 {
                let proposals = provider_native_tool_proposals(&tool, tool_count);
                let response = ModelResponse::new(
                    provenance,
                    &descriptor,
                    &request,
                    proposals,
                    ModelFinishReason::ToolCalls,
                    usage,
                    Extensions::default(),
                )
                .unwrap();
                let replay = ModelProviderReplay::new(
                    ModelProviderReplayFormat::new("stateknot.test.v1").unwrap(),
                    BoundedJson::try_from_value(json!(
                        (0..tool_count)
                            .map(|index| json!({
                                "type": "function_call",
                                "call_id": format!("call_stateknot_lookup_{:02}", index + 1)
                            }))
                            .collect::<Vec<_>>()
                    ))
                    .unwrap(),
                )
                .unwrap();
                Ok(response.with_provider_replay(replay).unwrap())
            } else {
                assert_eq!(transcript_len, 1, "only one prior tool turn is expected");
                assert_eq!(
                    request.transcript().as_slice()[0].outcomes().len(),
                    tool_count
                );
                if request.transcript().as_slice()[0].outcomes()[0]
                    .error()
                    .is_some()
                {
                    failed_outcomes.fetch_add(1, Ordering::SeqCst);
                }
                let json_content = ContentPart::Json(JsonContent::new(
                    BoundedJson::try_from_value(json!({
                        "answer": "StateKnot resumed from its durable invocation ledger."
                    }))
                    .unwrap(),
                    Some(output_schema),
                    ContentMetadata::untrusted(
                        ContentSource::Model,
                        "internal/provider-native-test"
                            .parse::<SecurityLabel>()
                            .unwrap(),
                    ),
                ));
                let output = ModelOutputItem::content(json_content).unwrap();
                Ok(ModelResponse::new(
                    provenance,
                    &descriptor,
                    &request,
                    [output],
                    ModelFinishReason::Completed,
                    usage,
                    Extensions::default(),
                )
                .unwrap())
            }
        })
    }

    fn stream(
        &self,
        _: ModelContext,
        _: ModelRequest,
    ) -> BoxStream<'_, Result<ModelEvent, ModelError>> {
        Box::pin(EmptyModelStream)
    }
}

struct ProviderNativeRepairModel {
    descriptor: ModelDescriptor,
    output_schema: SchemaReference,
    malformed_failures: usize,
    invalid_responses: usize,
    tool_call_on_repair: bool,
    initial_tool_turn: bool,
    calls: Arc<AtomicUsize>,
    request_instruction_names: Arc<tokio::sync::Mutex<Vec<Vec<String>>>>,
    request_transcript_lengths: Arc<tokio::sync::Mutex<Vec<usize>>>,
    attempt_ids: Arc<tokio::sync::Mutex<Vec<AttemptId>>>,
}

fn malformed_repair_response_error(
    context: &ModelContext,
    descriptor: &ModelDescriptor,
    usage: ModelUsage,
) -> ModelError {
    ModelError::new(
        Failure::new(
            FailureId::generate(),
            FailureCategory::DataCorruption,
            FailureCode::new("response.malformed").unwrap(),
            FailureOrigin::new("stateknot.integrations.test").unwrap(),
            FailureMessage::new("The model provider returned a malformed response.").unwrap(),
            RetryAdvice::Never,
        )
        .unwrap(),
        ModelErrorPhase::Response,
        ModelErrorProvenance::new(
            context.attempt_id(),
            descriptor.metadata().identity().clone(),
            None,
            None,
            None,
        ),
        Some(usage),
    )
}

impl Model for ProviderNativeRepairModel {
    fn descriptor(&self) -> &ModelDescriptor {
        &self.descriptor
    }

    #[allow(clippy::too_many_lines)]
    fn invoke(
        &self,
        context: ModelContext,
        request: ModelRequest,
    ) -> BoxFuture<'_, Result<ModelResponse, ModelError>> {
        let call = self.calls.fetch_add(1, Ordering::SeqCst);
        let descriptor = self.descriptor.clone();
        let output_schema = self.output_schema.clone();
        let initial_tool_turn = self.initial_tool_turn && call == 0;
        let output_call = call.saturating_sub(usize::from(self.initial_tool_turn));
        let malformed = output_call < self.malformed_failures;
        let invalid = !malformed
            && output_call.saturating_sub(self.malformed_failures) < self.invalid_responses;
        let tool_call_on_repair = self.tool_call_on_repair;
        let request_instruction_names = Arc::clone(&self.request_instruction_names);
        let request_transcript_lengths = Arc::clone(&self.request_transcript_lengths);
        let attempt_ids = Arc::clone(&self.attempt_ids);
        Box::pin(async move {
            request_instruction_names.lock().await.push(
                request
                    .instructions()
                    .iter()
                    .map(|instruction| instruction.identity().name().as_str().to_owned())
                    .collect(),
            );
            request_transcript_lengths
                .lock()
                .await
                .push(request.transcript().len());
            attempt_ids.lock().await.push(context.attempt_id());
            if output_call != 0 {
                assert_eq!(
                    request.tools().len(),
                    usize::from(!request.transcript().is_empty())
                );
                assert_eq!(
                    request.tool_selection(),
                    &stateknot_core::ModelToolSelection::none()
                );
                assert_eq!(request.max_tool_calls_per_response(), ExecutionCount::ZERO);
            }
            let provenance = ModelResponseProvenance::new(
                context.attempt_id(),
                descriptor.metadata().identity().clone(),
                None,
                None,
            );
            let usage = ModelUsage::new(
                TokenCount::new(10),
                Some(TokenCount::new(2)),
                TokenCount::new(3),
                Some(TokenCount::new(1)),
            )
            .unwrap();
            if initial_tool_turn {
                let tool = request.tools().next().unwrap();
                let proposal = ModelToolCallProposal::new(
                    tool.metadata().identity().clone(),
                    Some(ModelProviderToolCallId::new("call_before_repair").unwrap()),
                    BoundedJson::try_from_value(json!({"query": "durable repair"})).unwrap(),
                    Extensions::default(),
                )
                .unwrap();
                let response = ModelResponse::new(
                    provenance,
                    &descriptor,
                    &request,
                    [ModelOutputItem::tool_call(proposal)],
                    ModelFinishReason::ToolCalls,
                    usage,
                    Extensions::default(),
                )
                .unwrap();
                return Ok(response
                    .with_provider_replay(
                        ModelProviderReplay::new(
                            ModelProviderReplayFormat::new("stateknot.test.v1").unwrap(),
                            BoundedJson::try_from_value(
                                json!([{"type": "function_call", "call_id": "call_before_repair"}]),
                            )
                            .unwrap(),
                        )
                        .unwrap(),
                    )
                    .unwrap());
            }
            if malformed {
                return Err(malformed_repair_response_error(
                    &context,
                    &descriptor,
                    usage,
                ));
            }
            if call != 0 && tool_call_on_repair {
                return Err(malformed_repair_response_error(
                    &context,
                    &descriptor,
                    usage,
                ));
            }
            let value = if invalid {
                json!({"not_answer": true})
            } else {
                json!({"answer": "The durable repair turn succeeded."})
            };
            let output = ModelOutputItem::content(ContentPart::Json(JsonContent::new(
                BoundedJson::try_from_value(value).unwrap(),
                Some(output_schema),
                ContentMetadata::untrusted(
                    ContentSource::Model,
                    "internal/provider-native-repair-test"
                        .parse::<SecurityLabel>()
                        .unwrap(),
                ),
            )))
            .unwrap();
            Ok(ModelResponse::new(
                provenance,
                &descriptor,
                &request,
                [output],
                ModelFinishReason::Completed,
                usage,
                Extensions::default(),
            )
            .unwrap())
        })
    }

    fn stream(
        &self,
        _: ModelContext,
        _: ModelRequest,
    ) -> BoxStream<'_, Result<ModelEvent, ModelError>> {
        Box::pin(EmptyModelStream)
    }
}

struct ProviderNativeLookupTool {
    descriptor: ToolDescriptor,
    calls: Arc<AtomicUsize>,
    fail: bool,
}

impl ErasedTool for ProviderNativeLookupTool {
    fn descriptor(&self) -> &ToolDescriptor {
        &self.descriptor
    }

    fn call(
        &self,
        context: ToolContext,
        _: ToolInput,
    ) -> BoxFuture<'_, Result<ToolResult, ToolError>> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        if self.fail {
            let failure = Failure::new(
                FailureId::generate(),
                FailureCategory::DependencyUnavailable,
                FailureCode::new("runtime.test.lookup_unavailable").unwrap(),
                FailureOrigin::new("stateknot.runtime.integration").unwrap(),
                FailureMessage::new("The test lookup dependency is unavailable.").unwrap(),
                RetryAdvice::Never,
            )
            .unwrap();
            let error = ToolError::new(
                failure,
                ToolErrorPhase::Execution,
                ToolExternalEffect::NotApplicable,
                ToolErrorProvenance::for_invocation(&context, &self.descriptor),
            )
            .unwrap();
            return Box::pin(async move { Err(error) });
        }
        let result = ToolResult::for_invocation(
            &context,
            &self.descriptor,
            BoundedJson::try_from_value(json!({"matches": 1})).unwrap(),
            ToolArtifacts::empty(),
        );
        Box::pin(async move { Ok(result) })
    }
}

struct OrderedParallelTool {
    descriptor: ToolDescriptor,
    calls: Arc<AtomicUsize>,
    active: Arc<AtomicUsize>,
    maximum_active: Arc<AtomicUsize>,
    write_overlap: Arc<AtomicBool>,
    first_read_pair: Arc<tokio::sync::Barrier>,
    write: bool,
}

impl ErasedTool for OrderedParallelTool {
    fn descriptor(&self) -> &ToolDescriptor {
        &self.descriptor
    }

    fn call(
        &self,
        context: ToolContext,
        input: ToolInput,
    ) -> BoxFuture<'_, Result<ToolResult, ToolError>> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        let active = Arc::clone(&self.active);
        let maximum_active = Arc::clone(&self.maximum_active);
        let write_overlap = Arc::clone(&self.write_overlap);
        let first_read_pair = Arc::clone(&self.first_read_pair);
        let descriptor = self.descriptor.clone();
        let write = self.write;
        let ordinal = input.value().as_value()["ordinal"].as_u64().unwrap();
        Box::pin(async move {
            let now_active = active.fetch_add(1, Ordering::SeqCst) + 1;
            maximum_active.fetch_max(now_active, Ordering::SeqCst);
            if write && now_active != 1 {
                write_overlap.store(true, Ordering::SeqCst);
            }
            // Prove actual concurrent dispatch without assuming that 160 ms of
            // wall time outlasts database scheduling on a loaded CI runner.
            if ordinal <= 1 {
                tokio::time::timeout(Duration::from_secs(8), first_read_pair.wait())
                    .await
                    .expect("both first read-only calls must overlap");
            }
            let delay = match ordinal {
                0 => Duration::from_millis(160),
                1 => Duration::from_millis(20),
                2 => Duration::from_millis(30),
                _ => Duration::from_millis(10),
            };
            tokio::time::sleep(delay).await;
            active.fetch_sub(1, Ordering::SeqCst);
            Ok(ToolResult::for_invocation(
                &context,
                &descriptor,
                BoundedJson::try_from_value(json!({"ordinal": ordinal})).unwrap(),
                ToolArtifacts::empty(),
            ))
        })
    }
}

struct OrderedParallelModel {
    descriptor: ModelDescriptor,
    read_tool: ToolDescriptor,
    write_tool: ToolDescriptor,
    output_schema: SchemaReference,
    calls: Arc<AtomicUsize>,
    transcript_order: Arc<tokio::sync::Mutex<Vec<String>>>,
}

impl Model for OrderedParallelModel {
    fn descriptor(&self) -> &ModelDescriptor {
        &self.descriptor
    }

    fn invoke(
        &self,
        context: ModelContext,
        request: ModelRequest,
    ) -> BoxFuture<'_, Result<ModelResponse, ModelError>> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        let descriptor = self.descriptor.clone();
        let read_tool = self.read_tool.clone();
        let write_tool = self.write_tool.clone();
        let output_schema = self.output_schema.clone();
        let transcript_order = Arc::clone(&self.transcript_order);
        Box::pin(async move {
            let provenance = ModelResponseProvenance::new(
                context.attempt_id(),
                descriptor.metadata().identity().clone(),
                None,
                None,
            );
            let usage = ModelUsage::new(
                TokenCount::new(12),
                Some(TokenCount::new(2)),
                TokenCount::new(4),
                Some(TokenCount::new(1)),
            )
            .unwrap();
            if request.transcript().is_empty() {
                let calls = [
                    (&read_tool, "call_parallel_0", 0_u64),
                    (&read_tool, "call_parallel_1", 1_u64),
                    (&write_tool, "call_write_2", 2_u64),
                    (&read_tool, "call_parallel_3", 3_u64),
                ]
                .into_iter()
                .map(|(tool, provider_call_id, ordinal)| {
                    ModelOutputItem::tool_call(
                        ModelToolCallProposal::new(
                            tool.metadata().identity().clone(),
                            Some(ModelProviderToolCallId::new(provider_call_id).unwrap()),
                            BoundedJson::try_from_value(json!({"ordinal": ordinal})).unwrap(),
                            Extensions::default(),
                        )
                        .unwrap(),
                    )
                });
                let response = ModelResponse::new(
                    provenance,
                    &descriptor,
                    &request,
                    calls,
                    ModelFinishReason::ToolCalls,
                    usage,
                    Extensions::default(),
                )
                .unwrap();
                let replay = ModelProviderReplay::new(
                    ModelProviderReplayFormat::new("stateknot.test.parallel.v1").unwrap(),
                    BoundedJson::try_from_value(json!([
                        {"type": "function_call", "call_id": "call_parallel_0"},
                        {"type": "function_call", "call_id": "call_parallel_1"},
                        {"type": "function_call", "call_id": "call_write_2"},
                        {"type": "function_call", "call_id": "call_parallel_3"}
                    ]))
                    .unwrap(),
                )
                .unwrap();
                Ok(response.with_provider_replay(replay).unwrap())
            } else {
                let turn = &request.transcript().as_slice()[0];
                let mut observed = Vec::with_capacity(turn.outcomes().len());
                for outcome in turn.outcomes() {
                    let ordinal = outcome.result().unwrap().output().as_value()["ordinal"]
                        .as_u64()
                        .unwrap();
                    observed.push(format!("{}:{ordinal}", outcome.provider_call_id().as_str()));
                }
                *transcript_order.lock().await = observed;
                let output = ModelOutputItem::content(ContentPart::Json(JsonContent::new(
                    BoundedJson::try_from_value(json!({"answer": "ordered"})).unwrap(),
                    Some(output_schema),
                    ContentMetadata::untrusted(
                        ContentSource::Model,
                        "internal/provider-native-parallel-test"
                            .parse::<SecurityLabel>()
                            .unwrap(),
                    ),
                )))
                .unwrap();
                Ok(ModelResponse::new(
                    provenance,
                    &descriptor,
                    &request,
                    [output],
                    ModelFinishReason::Completed,
                    usage,
                    Extensions::default(),
                )
                .unwrap())
            }
        })
    }

    fn stream(
        &self,
        _: ModelContext,
        _: ModelRequest,
    ) -> BoxStream<'_, Result<ModelEvent, ModelError>> {
        Box::pin(EmptyModelStream)
    }
}

struct FailOnceAgentToolPolicy {
    reference: AgentToolPolicyReference,
    calls: Arc<AtomicUsize>,
    fail_once: bool,
    pause_first: Option<Arc<PolicyPause>>,
}

struct PolicyPause {
    entered: tokio::sync::Notify,
    release: tokio::sync::Notify,
}

impl AgentToolPolicy for FailOnceAgentToolPolicy {
    fn reference(&self) -> &AgentToolPolicyReference {
        &self.reference
    }

    fn evaluate(
        &self,
        context: AgentToolPolicyContext,
    ) -> BoxFuture<'_, Result<AgentToolPolicyDecision, AgentToolPolicyError>> {
        let call = self.calls.fetch_add(1, Ordering::SeqCst);
        let fail_once = self.fail_once;
        let pause_first = self.pause_first.clone();
        Box::pin(async move {
            if call == 0 {
                if let Some(pause) = pause_first {
                    pause.entered.notify_one();
                    pause.release.notified().await;
                }
            }
            if fail_once && call == 0 {
                Err(AgentToolPolicyError::TemporarilyUnavailable)
            } else {
                Ok(AgentToolPolicyDecision::Allow {
                    evidence_digest: context.action_digest(),
                })
            }
        })
    }
}

struct KnownFreeInvocationAccounting {
    reference: AgentInvocationAccountingReference,
}

impl AgentInvocationAccounting for KnownFreeInvocationAccounting {
    fn reference(&self) -> &AgentInvocationAccountingReference {
        &self.reference
    }

    fn model_charge(&self, _: &stateknot_core::ModelInvocation) -> AgentInvocationCharge {
        AgentInvocationCharge::Known(KnownCosts::empty())
    }

    fn tool_charge(&self, _: &stateknot_core::ToolInvocation) -> AgentInvocationCharge {
        AgentInvocationCharge::Known(KnownCosts::empty())
    }
}

struct PricedInvocationAccounting {
    unpriced: bool,
    reference: AgentInvocationAccountingReference,
}

impl AgentInvocationAccounting for PricedInvocationAccounting {
    fn reference(&self) -> &AgentInvocationAccountingReference {
        &self.reference
    }

    fn model_charge(&self, _: &stateknot_core::ModelInvocation) -> AgentInvocationCharge {
        if self.unpriced {
            return AgentInvocationCharge::Unpriced;
        }
        AgentInvocationCharge::Known(
            KnownCosts::try_new([Money::new("USD".parse().unwrap(), 7)]).unwrap(),
        )
    }

    fn tool_charge(&self, _: &stateknot_core::ToolInvocation) -> AgentInvocationCharge {
        if self.unpriced {
            return AgentInvocationCharge::Unpriced;
        }
        AgentInvocationCharge::Known(
            KnownCosts::try_new([Money::new("USD".parse().unwrap(), 11)]).unwrap(),
        )
    }
}

struct StaticInvocationBudget {
    resolved: ResolvedBudget,
}

impl InvocationBudgetProvider for StaticInvocationBudget {
    fn remaining(
        &self,
        context: InvocationBudgetContext,
    ) -> BoxFuture<'_, Result<BudgetRemaining, InvocationBudgetProviderError>> {
        let remaining = self
            .resolved
            .remaining(&BudgetUsage::zero(), context.observed_at())
            .map_err(InvocationBudgetProviderError::new);
        Box::pin(async move { remaining })
    }
}

struct OneShotInvocationBudget {
    resolved: ResolvedBudget,
    calls: Arc<AtomicUsize>,
}

impl InvocationBudgetProvider for OneShotInvocationBudget {
    fn remaining(
        &self,
        context: InvocationBudgetContext,
    ) -> BoxFuture<'_, Result<BudgetRemaining, InvocationBudgetProviderError>> {
        let call = self.calls.fetch_add(1, Ordering::SeqCst);
        let remaining = if call == 0 {
            self.resolved
                .remaining(&BudgetUsage::zero(), context.observed_at())
                .map_err(InvocationBudgetProviderError::new)
        } else {
            Err(InvocationBudgetProviderError::new(std::io::Error::other(
                "budget must not be reevaluated during recovery",
            )))
        };
        Box::pin(async move { remaining })
    }
}

#[derive(Clone, Copy)]
struct FixedInvocationClock {
    observed_at: Timestamp,
}

impl InvocationClock for FixedInvocationClock {
    fn observe(&self) -> Result<InvocationClockObservation, InvocationClockError> {
        Ok(InvocationClockObservation::new(
            self.observed_at,
            Instant::now(),
        ))
    }
}

struct DriverFixture {
    graph: CompiledGraph,
    registry: ExecutableGraphRegistry,
    first_calls: Arc<AtomicUsize>,
    second_calls: Arc<AtomicUsize>,
}

struct ParallelDriverFixture {
    graph: CompiledGraph,
    registry: ExecutableGraphRegistry,
    branch_calls: Arc<AtomicUsize>,
    maximum_active: Arc<AtomicUsize>,
}

struct ProviderNativeFixture {
    definition: ProviderNativeAgentGraph,
    registry: ExecutableGraphRegistry,
    model_calls: Arc<AtomicUsize>,
    tool_calls: Arc<AtomicUsize>,
    tool_probes: Arc<AtomicUsize>,
    policy_calls: Arc<AtomicUsize>,
    transcript_lengths: Arc<tokio::sync::Mutex<Vec<usize>>>,
    remaining_model_turns: Arc<tokio::sync::Mutex<Vec<u64>>>,
    failed_outcomes: Arc<AtomicUsize>,
    input_schema: SchemaReference,
    policy_pause: Option<Arc<PolicyPause>>,
}

struct ProviderNativeParallelFixture {
    definition: ProviderNativeAgentGraph,
    registry: ExecutableGraphRegistry,
    model_calls: Arc<AtomicUsize>,
    tool_calls: Arc<AtomicUsize>,
    maximum_active_tools: Arc<AtomicUsize>,
    write_overlap: Arc<AtomicBool>,
    transcript_order: Arc<tokio::sync::Mutex<Vec<String>>>,
    input_schema: SchemaReference,
}

struct ProviderNativeRepairFixture {
    definition: ProviderNativeAgentGraph,
    registry: ExecutableGraphRegistry,
    model_calls: Arc<AtomicUsize>,
    tool_calls: Arc<AtomicUsize>,
    policy_calls: Arc<AtomicUsize>,
    request_instruction_names: Arc<tokio::sync::Mutex<Vec<Vec<String>>>>,
    request_transcript_lengths: Arc<tokio::sync::Mutex<Vec<usize>>>,
    attempt_ids: Arc<tokio::sync::Mutex<Vec<AttemptId>>>,
    input_schema: SchemaReference,
}

struct StaticAgentServiceAuthorizer {
    submission: AgentServiceSubmissionGrant,
    run: AgentServiceRunGrant,
    deny_submission: bool,
    deny_run_access: bool,
    submission_calls: Arc<AtomicUsize>,
    run_calls: Arc<AtomicUsize>,
}

impl AgentServiceAuthorizer for StaticAgentServiceAuthorizer {
    fn authorize_submission(
        &self,
        _: AgentServiceSubmissionAuthorization,
    ) -> BoxFuture<'_, Result<AgentServiceSubmissionGrant, AgentServiceAuthorizationError>> {
        self.submission_calls.fetch_add(1, Ordering::SeqCst);
        let denied = self.deny_submission;
        let grant = self.submission.clone();
        Box::pin(async move {
            if denied {
                Err(AgentServiceAuthorizationError::Denied)
            } else {
                Ok(grant)
            }
        })
    }

    fn authorize_run(
        &self,
        _: AgentServiceRunAuthorization,
    ) -> BoxFuture<'_, Result<AgentServiceRunGrant, AgentServiceAuthorizationError>> {
        self.run_calls.fetch_add(1, Ordering::SeqCst);
        let denied = self.deny_run_access;
        let grant = self.run.clone();
        Box::pin(async move {
            if denied {
                Err(AgentServiceAuthorizationError::Denied)
            } else {
                Ok(grant)
            }
        })
    }
}

fn provider_native_fixture(store: PostgresStore) -> ProviderNativeFixture {
    provider_native_fixture_with(store, true, false, false, None)
}

fn provider_native_failed_tool_fixture(store: PostgresStore) -> ProviderNativeFixture {
    provider_native_fixture_with(store, false, true, false, None)
}

fn provider_native_reconciliation_fixture(store: PostgresStore) -> ProviderNativeFixture {
    provider_native_fixture_with(store, false, false, true, None)
}

fn provider_native_stale_race_fixture(store: PostgresStore) -> ProviderNativeFixture {
    provider_native_fixture_with(
        store,
        false,
        false,
        false,
        Some(Arc::new(PolicyPause {
            entered: tokio::sync::Notify::new(),
            release: tokio::sync::Notify::new(),
        })),
    )
}

#[allow(clippy::too_many_lines)]
fn provider_native_fixture_with(
    store: PostgresStore,
    fail_policy_once: bool,
    fail_tool: bool,
    reconcile_tool: bool,
    policy_pause: Option<Arc<PolicyPause>>,
) -> ProviderNativeFixture {
    provider_native_fixture_with_budget(
        store,
        fail_policy_once,
        fail_tool,
        reconcile_tool,
        policy_pause,
        NativeBudgetMode::StaticFixture,
    )
}

#[derive(Clone, Copy)]
enum NativeBudgetMode {
    StaticFixture,
    Durable,
}

#[allow(clippy::too_many_lines, clippy::too_many_arguments)]
fn provider_native_fixture_with_budget(
    store: PostgresStore,
    fail_policy_once: bool,
    fail_tool: bool,
    reconcile_tool: bool,
    policy_pause: Option<Arc<PolicyPause>>,
    budget_mode: NativeBudgetMode,
) -> ProviderNativeFixture {
    provider_native_fixture_with_accounting(
        store,
        fail_policy_once,
        fail_tool,
        reconcile_tool,
        policy_pause,
        budget_mode,
        Arc::new(KnownFreeInvocationAccounting {
            reference: AgentInvocationAccountingReference::new(
                capability("provider-native-invocation-accounting"),
                Digest::sha256(b"provider-native known-free accounting v1"),
            ),
        }),
        1,
    )
}

#[allow(clippy::too_many_lines, clippy::too_many_arguments)]
fn provider_native_fixture_with_accounting(
    store: PostgresStore,
    fail_policy_once: bool,
    fail_tool: bool,
    reconcile_tool: bool,
    policy_pause: Option<Arc<PolicyPause>>,
    budget_mode: NativeBudgetMode,
    accounting: Arc<dyn AgentInvocationAccounting>,
    tool_count: usize,
) -> ProviderNativeFixture {
    let (input_schema, input_document) = schema("provider-native-input");
    let (output_schema, output_document) = schema("provider-native-output");
    let (tool_input_schema, tool_input_document) = schema("provider-native-tool-input");
    let (tool_output_schema, tool_output_document) = schema("provider-native-tool-output");
    let fixture: Value = serde_json::from_str(include_str!(
        "../../stateknot-core/tests/fixtures/core-agent-v1.json"
    ))
    .unwrap();
    let template =
        serde_json::from_value::<AgentDescriptor>(fixture["descriptors"]["valid"][0].clone())
            .unwrap();
    let tool_template = template.tools().iter().next().unwrap().clone();
    let semantics = if reconcile_tool {
        ToolExecutionSemantics::new(
            ToolRisk::IdempotentWrite,
            ToolIdempotency::RequiredKey,
            true,
            false,
        )
        .unwrap()
    } else {
        tool_template.semantics().clone()
    };
    let tool = ToolDescriptor::new(
        tool_template.metadata().clone(),
        tool_input_schema.clone(),
        tool_output_schema.clone(),
        semantics,
        tool_template.resources().clone(),
        tool_template.invocation().clone(),
        tool_template.limits().clone(),
    )
    .unwrap();
    let execution = AgentExecutionConfig::new(
        AgentStructuredOutputStrategy::ModelNative,
        ExecutionCount::new(3),
        ExecutionCount::ZERO,
        ExecutionCount::new(u64::try_from(tool_count).unwrap()),
        AgentToolConcurrency::sequential(),
    )
    .unwrap();
    let descriptor = AgentDescriptor::new(
        template.metadata().clone(),
        input_schema.clone(),
        output_schema.clone(),
        template.model().clone(),
        template.instructions().clone(),
        AgentTools::try_new([tool.clone()]).unwrap(),
        execution,
        template
            .budget_limits()
            .clone()
            .with_write_calls(ExecutionCount::new(u64::try_from(tool_count).unwrap())),
    )
    .unwrap();
    let model_calls = Arc::new(AtomicUsize::new(0));
    let tool_calls = Arc::new(AtomicUsize::new(0));
    let tool_probes = Arc::new(AtomicUsize::new(0));
    let policy_calls = Arc::new(AtomicUsize::new(0));
    let transcript_lengths = Arc::new(tokio::sync::Mutex::new(Vec::new()));
    let remaining_model_turns = Arc::new(tokio::sync::Mutex::new(Vec::new()));
    let failed_outcomes = Arc::new(AtomicUsize::new(0));
    let policy = Arc::new(FailOnceAgentToolPolicy {
        reference: AgentToolPolicyReference::new(
            capability("provider-native-tool-policy"),
            Digest::sha256(b"provider-native integration policy v1"),
        ),
        calls: Arc::clone(&policy_calls),
        fail_once: fail_policy_once,
        pause_first: policy_pause.clone(),
    });
    let definition = ProviderNativeAgentGraph::compile(
        descriptor,
        capability("provider-native-agent-graph"),
        capability("provider-native-agent-reducer"),
        "https://stknot.com/schemas/tests/provider-native-state/1.0.0"
            .parse::<SchemaId>()
            .unwrap(),
        "internal/provider-native-input"
            .parse::<SecurityLabel>()
            .unwrap(),
        policy,
        accounting,
    )
    .unwrap();

    let mut schema_builder = JsonSchemaRegistryBuilder::new(JsonSchemaRegistryLimits::default());
    for (reference, document) in [
        (input_schema.clone(), input_document),
        (output_schema.clone(), output_document),
        (tool_input_schema, tool_input_document),
        (tool_output_schema, tool_output_document),
    ] {
        schema_builder.register(reference, document).unwrap();
    }
    definition.register_schema(&mut schema_builder).unwrap();
    register_standard_graph_driver_event_schema(&mut schema_builder).unwrap();
    register_standard_graph_lifecycle_event_schema(&mut schema_builder).unwrap();
    register_standard_agent_cancellation_event_schema(&mut schema_builder).unwrap();
    register_standard_agent_service_control_event_schema(&mut schema_builder).unwrap();
    register_standard_agent_admission_event_schema(&mut schema_builder).unwrap();
    register_standard_invocation_execution_event_schema(&mut schema_builder).unwrap();
    let schemas = schema_builder.build().unwrap();

    let mut models = ModelProviderRegistryBuilder::new();
    models
        .register(Arc::new(ProviderNativeScriptedModel {
            tool_count,
            descriptor: definition.descriptor().model().clone(),
            tool: tool.clone(),
            output_schema,
            calls: Arc::clone(&model_calls),
            transcript_lengths: Arc::clone(&transcript_lengths),
            remaining_model_turns: Arc::clone(&remaining_model_turns),
            failed_outcomes: Arc::clone(&failed_outcomes),
        }))
        .unwrap();
    let mut tools = ToolProviderRegistryBuilder::new();
    if reconcile_tool {
        tools
            .register(Arc::new(ScriptedReconciliationTool {
                descriptor: tool,
                calls: Arc::clone(&tool_calls),
                probes: Arc::clone(&tool_probes),
                retry_after: DurationMillis::new(10_000).unwrap(),
                known_first_call: tool_count > 1,
            }))
            .unwrap();
    } else {
        tools
            .register(Arc::new(ProviderNativeLookupTool {
                descriptor: tool,
                calls: Arc::clone(&tool_calls),
                fail: fail_tool,
            }))
            .unwrap();
    }
    let budget: Arc<dyn InvocationBudgetProvider> =
        if matches!(budget_mode, NativeBudgetMode::Durable) {
            Arc::new(
                ProviderNativeAgentBudgetProvider::new(definition.clone(), store.clone()).unwrap(),
            )
        } else {
            Arc::new(StaticInvocationBudget {
                resolved: invocation_budget(),
            })
        };
    let invocation_executor = DurableInvocationExecutor::with_clock(
        store.clone(),
        schemas.clone(),
        models.build(),
        tools.build(),
        budget,
        Arc::new(FixedInvocationClock {
            observed_at: "2029-01-01T00:00:00.000000Z".parse().unwrap(),
        }),
        DurableInvocationExecutorOptions::default(),
    )
    .unwrap();
    let mut registry_builder = ExecutableGraphRegistryBuilder::new(schemas.clone());
    definition
        .register_executable(&mut registry_builder, store, invocation_executor, schemas)
        .unwrap();
    ProviderNativeFixture {
        definition,
        registry: registry_builder.build().unwrap(),
        model_calls,
        tool_calls,
        tool_probes,
        policy_calls,
        transcript_lengths,
        remaining_model_turns,
        failed_outcomes,
        input_schema,
        policy_pause,
    }
}

#[allow(clippy::too_many_lines)]
fn provider_native_repair_fixture(
    store: PostgresStore,
    invalid_responses: usize,
    maximum_repairs: u64,
    tool_call_on_repair: bool,
) -> ProviderNativeRepairFixture {
    provider_native_repair_fixture_with_failures(
        store,
        0,
        invalid_responses,
        maximum_repairs,
        tool_call_on_repair,
        false,
    )
}

#[allow(clippy::too_many_lines)]
fn provider_native_repair_fixture_with_failures(
    store: PostgresStore,
    malformed_failures: usize,
    invalid_responses: usize,
    maximum_repairs: u64,
    tool_call_on_repair: bool,
    initial_tool_turn: bool,
) -> ProviderNativeRepairFixture {
    let (input_schema, input_document) = schema("provider-native-repair-input");
    let (tool_input_schema, tool_input_document) = schema("provider-native-repair-tool-input");
    let (tool_output_schema, tool_output_document) = schema("provider-native-repair-tool-output");
    let output_schema_id = "https://stknot.com/schemas/tests/provider-native-repair-output/1.0.0";
    let output_document = json!({
        "$schema": "https://json-schema.org/draft/2020-12/schema",
        "$id": output_schema_id,
        "type": "object",
        "properties": {
            "answer": {"type": "string"}
        },
        "required": ["answer"],
        "additionalProperties": false
    });
    let output_schema = SchemaReference::new(
        output_schema_id.parse::<SchemaId>().unwrap(),
        Version::new(1, 0, 0),
        Digest::sha256(serde_json_canonicalizer::to_vec(&output_document).unwrap()),
    );
    let fixture: Value = serde_json::from_str(include_str!(
        "../../stateknot-core/tests/fixtures/core-agent-v1.json"
    ))
    .unwrap();
    let mut template = fixture["descriptors"]["valid"][0].clone();
    template["model"]["capabilities"]["tools"]["choices"] = json!(["auto", "none"]);
    let template = serde_json::from_value::<AgentDescriptor>(template).unwrap();
    let tool_template = template.tools().iter().next().unwrap().clone();
    let tool = ToolDescriptor::new(
        tool_template.metadata().clone(),
        tool_input_schema.clone(),
        tool_output_schema.clone(),
        tool_template.semantics().clone(),
        tool_template.resources().clone(),
        tool_template.invocation().clone(),
        tool_template.limits().clone(),
    )
    .unwrap();
    let execution = AgentExecutionConfig::new(
        AgentStructuredOutputStrategy::ModelNative,
        ExecutionCount::new(maximum_repairs + 2),
        ExecutionCount::new(maximum_repairs),
        ExecutionCount::new(1),
        AgentToolConcurrency::sequential(),
    )
    .unwrap();
    let descriptor = AgentDescriptor::new(
        template.metadata().clone(),
        input_schema.clone(),
        output_schema.clone(),
        template.model().clone(),
        template.instructions().clone(),
        AgentTools::try_new([tool.clone()]).unwrap(),
        execution,
        template.budget_limits().clone(),
    )
    .unwrap();
    let policy_calls = Arc::new(AtomicUsize::new(0));
    let policy = Arc::new(FailOnceAgentToolPolicy {
        reference: AgentToolPolicyReference::new(
            capability("provider-native-repair-tool-policy"),
            Digest::sha256(b"provider-native repair policy v1"),
        ),
        calls: Arc::clone(&policy_calls),
        fail_once: false,
        pause_first: None,
    });
    let definition = ProviderNativeAgentGraph::compile(
        descriptor,
        capability("provider-native-repair-agent-graph"),
        capability("provider-native-repair-agent-reducer"),
        "https://stknot.com/schemas/tests/provider-native-repair-state/1.0.0"
            .parse::<SchemaId>()
            .unwrap(),
        "internal/provider-native-repair-input"
            .parse::<SecurityLabel>()
            .unwrap(),
        policy,
        Arc::new(KnownFreeInvocationAccounting {
            reference: AgentInvocationAccountingReference::new(
                capability("provider-native-repair-accounting"),
                Digest::sha256(b"provider-native repair known-free accounting v1"),
            ),
        }),
    )
    .unwrap();

    let mut schema_builder = JsonSchemaRegistryBuilder::new(JsonSchemaRegistryLimits::default());
    schema_builder
        .register(input_schema.clone(), input_document)
        .unwrap();
    schema_builder
        .register(output_schema.clone(), output_document)
        .unwrap();
    schema_builder
        .register(tool_input_schema, tool_input_document)
        .unwrap();
    schema_builder
        .register(tool_output_schema, tool_output_document)
        .unwrap();
    definition.register_schema(&mut schema_builder).unwrap();
    register_standard_graph_driver_event_schema(&mut schema_builder).unwrap();
    register_standard_graph_lifecycle_event_schema(&mut schema_builder).unwrap();
    register_standard_agent_cancellation_event_schema(&mut schema_builder).unwrap();
    register_standard_agent_service_control_event_schema(&mut schema_builder).unwrap();
    register_standard_agent_admission_event_schema(&mut schema_builder).unwrap();
    register_standard_invocation_execution_event_schema(&mut schema_builder).unwrap();
    let schemas = schema_builder.build().unwrap();

    let model_calls = Arc::new(AtomicUsize::new(0));
    let tool_calls = Arc::new(AtomicUsize::new(0));
    let request_instruction_names = Arc::new(tokio::sync::Mutex::new(Vec::new()));
    let request_transcript_lengths = Arc::new(tokio::sync::Mutex::new(Vec::new()));
    let attempt_ids = Arc::new(tokio::sync::Mutex::new(Vec::new()));
    let mut models = ModelProviderRegistryBuilder::new();
    models
        .register(Arc::new(ProviderNativeRepairModel {
            descriptor: definition.descriptor().model().clone(),
            output_schema,
            malformed_failures,
            invalid_responses,
            tool_call_on_repair,
            initial_tool_turn,
            calls: Arc::clone(&model_calls),
            request_instruction_names: Arc::clone(&request_instruction_names),
            request_transcript_lengths: Arc::clone(&request_transcript_lengths),
            attempt_ids: Arc::clone(&attempt_ids),
        }))
        .unwrap();
    let mut tools = ToolProviderRegistryBuilder::new();
    tools
        .register(Arc::new(ProviderNativeLookupTool {
            descriptor: tool,
            calls: Arc::clone(&tool_calls),
            fail: false,
        }))
        .unwrap();
    let invocation_executor = DurableInvocationExecutor::with_clock(
        store.clone(),
        schemas.clone(),
        models.build(),
        tools.build(),
        Arc::new(StaticInvocationBudget {
            resolved: invocation_budget(),
        }),
        Arc::new(FixedInvocationClock {
            observed_at: "2029-01-01T00:00:00.000000Z".parse().unwrap(),
        }),
        DurableInvocationExecutorOptions::default(),
    )
    .unwrap();
    let mut registry_builder = ExecutableGraphRegistryBuilder::new(schemas.clone());
    definition
        .register_executable(&mut registry_builder, store, invocation_executor, schemas)
        .unwrap();
    ProviderNativeRepairFixture {
        definition,
        registry: registry_builder.build().unwrap(),
        model_calls,
        tool_calls,
        policy_calls,
        request_instruction_names,
        request_transcript_lengths,
        attempt_ids,
        input_schema,
    }
}

#[allow(clippy::too_many_lines)]
fn provider_native_parallel_fixture(
    store: PostgresStore,
    accounting: Arc<dyn AgentInvocationAccounting>,
) -> ProviderNativeParallelFixture {
    let (input_schema, input_document) = schema("provider-native-parallel-input");
    let (output_schema, output_document) = schema("provider-native-parallel-output");
    let (tool_input_schema, tool_input_document) = schema("provider-native-parallel-tool-input");
    let (tool_output_schema, tool_output_document) = schema("provider-native-parallel-tool-output");
    let fixture: Value = serde_json::from_str(include_str!(
        "../../stateknot-core/tests/fixtures/core-agent-v1.json"
    ))
    .unwrap();
    let template =
        serde_json::from_value::<AgentDescriptor>(fixture["descriptors"]["valid"][0].clone())
            .unwrap();
    let read_template = template.tools().iter().next().unwrap().clone();
    let read_tool = ToolDescriptor::new(
        read_template.metadata().clone(),
        tool_input_schema.clone(),
        tool_output_schema.clone(),
        read_template.semantics().clone(),
        read_template.resources().clone(),
        read_template.invocation().clone(),
        read_template.limits().clone(),
    )
    .unwrap();
    let mut write_template_value = serde_json::to_value(&read_template).unwrap();
    write_template_value["metadata"]["identity"]["capability"]["name"] = json!("tools.record");
    write_template_value["metadata"]["description"] = json!("Idempotent ordered test write");
    let write_template = serde_json::from_value::<ToolDescriptor>(write_template_value).unwrap();
    let write_tool = ToolDescriptor::new(
        write_template.metadata().clone(),
        tool_input_schema.clone(),
        tool_output_schema.clone(),
        ToolExecutionSemantics::new(
            ToolRisk::IdempotentWrite,
            ToolIdempotency::RequiredKey,
            false,
            false,
        )
        .unwrap(),
        write_template.resources().clone(),
        write_template.invocation().clone(),
        write_template.limits().clone(),
    )
    .unwrap();
    let execution = AgentExecutionConfig::new(
        AgentStructuredOutputStrategy::ModelNative,
        ExecutionCount::new(3),
        ExecutionCount::ZERO,
        ExecutionCount::new(4),
        AgentToolConcurrency::parallel_read_only(ExecutionCount::new(2)),
    )
    .unwrap();
    let descriptor = AgentDescriptor::new(
        template.metadata().clone(),
        input_schema.clone(),
        output_schema.clone(),
        template.model().clone(),
        template.instructions().clone(),
        AgentTools::try_new([read_tool.clone(), write_tool.clone()]).unwrap(),
        execution,
        template.budget_limits().clone(),
    )
    .unwrap();
    let policy_calls = Arc::new(AtomicUsize::new(0));
    let definition = ProviderNativeAgentGraph::compile(
        descriptor,
        capability("provider-native-parallel-agent-graph"),
        capability("provider-native-parallel-agent-reducer"),
        "https://stknot.com/schemas/tests/provider-native-parallel-state/1.0.0"
            .parse::<SchemaId>()
            .unwrap(),
        "internal/provider-native-parallel-input"
            .parse::<SecurityLabel>()
            .unwrap(),
        Arc::new(FailOnceAgentToolPolicy {
            reference: AgentToolPolicyReference::new(
                capability("provider-native-parallel-tool-policy"),
                Digest::sha256(b"provider-native parallel integration policy v1"),
            ),
            calls: policy_calls,
            fail_once: false,
            pause_first: None,
        }),
        accounting,
    )
    .unwrap();

    let mut schema_builder = JsonSchemaRegistryBuilder::new(JsonSchemaRegistryLimits::default());
    for (reference, document) in [
        (input_schema.clone(), input_document),
        (output_schema.clone(), output_document),
        (tool_input_schema, tool_input_document),
        (tool_output_schema, tool_output_document),
    ] {
        schema_builder.register(reference, document).unwrap();
    }
    definition.register_schema(&mut schema_builder).unwrap();
    register_standard_graph_driver_event_schema(&mut schema_builder).unwrap();
    register_standard_graph_lifecycle_event_schema(&mut schema_builder).unwrap();
    register_standard_agent_cancellation_event_schema(&mut schema_builder).unwrap();
    register_standard_agent_service_control_event_schema(&mut schema_builder).unwrap();
    register_standard_agent_admission_event_schema(&mut schema_builder).unwrap();
    register_standard_invocation_execution_event_schema(&mut schema_builder).unwrap();
    let schemas = schema_builder.build().unwrap();

    let model_calls = Arc::new(AtomicUsize::new(0));
    let tool_calls = Arc::new(AtomicUsize::new(0));
    let active = Arc::new(AtomicUsize::new(0));
    let maximum_active_tools = Arc::new(AtomicUsize::new(0));
    let write_overlap = Arc::new(AtomicBool::new(false));
    let first_read_pair = Arc::new(tokio::sync::Barrier::new(2));
    let transcript_order = Arc::new(tokio::sync::Mutex::new(Vec::new()));
    let mut models = ModelProviderRegistryBuilder::new();
    models
        .register(Arc::new(OrderedParallelModel {
            descriptor: definition.descriptor().model().clone(),
            read_tool: read_tool.clone(),
            write_tool: write_tool.clone(),
            output_schema,
            calls: Arc::clone(&model_calls),
            transcript_order: Arc::clone(&transcript_order),
        }))
        .unwrap();
    let mut tools = ToolProviderRegistryBuilder::new();
    for (tool, write) in [(read_tool, false), (write_tool, true)] {
        tools
            .register(Arc::new(OrderedParallelTool {
                descriptor: tool,
                calls: Arc::clone(&tool_calls),
                active: Arc::clone(&active),
                maximum_active: Arc::clone(&maximum_active_tools),
                write_overlap: Arc::clone(&write_overlap),
                first_read_pair: Arc::clone(&first_read_pair),
                write,
            }))
            .unwrap();
    }
    let invocation_executor = DurableInvocationExecutor::with_clock(
        store.clone(),
        schemas.clone(),
        models.build(),
        tools.build(),
        Arc::new(StaticInvocationBudget {
            resolved: invocation_budget(),
        }),
        Arc::new(FixedInvocationClock {
            observed_at: "2029-01-01T00:00:00.000000Z".parse().unwrap(),
        }),
        DurableInvocationExecutorOptions::default(),
    )
    .unwrap();
    let mut registry_builder = ExecutableGraphRegistryBuilder::new(schemas.clone());
    definition
        .register_executable(&mut registry_builder, store, invocation_executor, schemas)
        .unwrap();
    ProviderNativeParallelFixture {
        definition,
        registry: registry_builder.build().unwrap(),
        model_calls,
        tool_calls,
        maximum_active_tools,
        write_overlap,
        transcript_order,
        input_schema,
    }
}

struct StaticLifecycleEvidence {
    terminal: GraphTerminalEvidence,
    failure: Option<GraphFailureEvidence>,
}

impl GraphLifecycleEvidenceProvider for StaticLifecycleEvidence {
    fn terminal_evidence(
        &self,
        _: GraphTerminalEvidenceContext,
    ) -> BoxFuture<'_, Result<GraphTerminalEvidence, GraphLifecycleEvidenceError>> {
        let evidence = self.terminal.clone();
        Box::pin(async move { Ok(evidence) })
    }

    fn failure_evidence(
        &self,
        _: GraphFailureEvidenceContext,
    ) -> BoxFuture<'_, Result<GraphFailureEvidence, GraphLifecycleEvidenceError>> {
        let evidence = self.failure.clone();
        Box::pin(async move { evidence.ok_or(GraphLifecycleEvidenceError::Unavailable) })
    }

    fn cancellation_evidence(
        &self,
        _: GraphCancellationEvidenceContext,
    ) -> BoxFuture<'_, Result<GraphCancellationEvidence, GraphLifecycleEvidenceError>> {
        let evidence = GraphCancellationEvidence::new(self.terminal.usage().clone());
        Box::pin(async move { Ok(evidence) })
    }
}

struct UnavailableLifecycleEvidence;

impl GraphLifecycleEvidenceProvider for UnavailableLifecycleEvidence {
    fn terminal_evidence(
        &self,
        _: GraphTerminalEvidenceContext,
    ) -> BoxFuture<'_, Result<GraphTerminalEvidence, GraphLifecycleEvidenceError>> {
        Box::pin(async { Err(GraphLifecycleEvidenceError::TemporarilyUnavailable) })
    }

    fn failure_evidence(
        &self,
        _: GraphFailureEvidenceContext,
    ) -> BoxFuture<'_, Result<GraphFailureEvidence, GraphLifecycleEvidenceError>> {
        Box::pin(async { Err(GraphLifecycleEvidenceError::TemporarilyUnavailable) })
    }

    fn cancellation_evidence(
        &self,
        _: GraphCancellationEvidenceContext,
    ) -> BoxFuture<'_, Result<GraphCancellationEvidence, GraphLifecycleEvidenceError>> {
        Box::pin(async { Err(GraphLifecycleEvidenceError::TemporarilyUnavailable) })
    }
}

fn driver_fixture() -> DriverFixture {
    driver_fixture_with_first_delay(Duration::ZERO)
}

fn driver_fixture_with_first_delay(first_delay: Duration) -> DriverFixture {
    let (input_schema, input_document) = schema("driver-input");
    let (state_schema, state_document) = state_schema();
    let (update_schema, update_document) = schema("driver-update");
    let (output_schema, output_document) = schema("driver-output");
    let reducer_reference = GraphReducerReference::new(
        capability("driver-reducer"),
        Digest::sha256(b"stateknot runtime integration reducer v1"),
    );
    let first_id = NodeId::new("Step_A").unwrap();
    let second_id = NodeId::new("Step.B").unwrap();
    let graph = CompiledGraph::compile(
        capability("driver-graph"),
        input_schema.clone(),
        state_schema,
        update_schema,
        output_schema.clone(),
        reducer_reference.clone(),
        ReadyNodes::try_new([first_id.clone()]).unwrap(),
        [
            GraphNode::new(
                first_id.clone(),
                Some(ReadyNodes::try_new([second_id.clone()]).unwrap()),
                GraphRoutes::empty(),
                None,
                false,
            )
            .unwrap(),
            GraphNode::new(second_id.clone(), None, GraphRoutes::empty(), None, true).unwrap(),
        ],
        GraphExecutionLimits::new(Superstep::new(8).unwrap(), 1).unwrap(),
    )
    .unwrap();

    let mut schemas = JsonSchemaRegistryBuilder::new(JsonSchemaRegistryLimits::default());
    for (reference, document) in [
        (input_schema, input_document),
        (graph.state_schema().clone(), state_document),
        (graph.update_schema().clone(), update_document),
        (output_schema.clone(), output_document),
    ] {
        schemas.register(reference, document).unwrap();
    }
    register_standard_graph_driver_event_schema(&mut schemas).unwrap();
    register_standard_graph_lifecycle_event_schema(&mut schemas).unwrap();
    register_standard_agent_cancellation_event_schema(&mut schemas).unwrap();
    register_standard_agent_admission_event_schema(&mut schemas).unwrap();
    stateknot_runtime::register_standard_child_join_event_schema(&mut schemas).unwrap();
    stateknot_runtime::register_standard_run_failure_close_event_schema(&mut schemas).unwrap();
    stateknot_runtime::register_standard_child_reconciliation_event_schema(&mut schemas).unwrap();
    let schemas = schemas.build().unwrap();

    let first_calls = Arc::new(AtomicUsize::new(0));
    let second_calls = Arc::new(AtomicUsize::new(0));
    let graph_reference = graph.reference();
    let mut registry = ExecutableGraphRegistryBuilder::new(schemas);
    registry.register_graph(graph.clone()).unwrap();
    registry
        .register_reducer(Arc::new(TestReducer {
            reference: reducer_reference,
        }))
        .unwrap();
    registry
        .register_node(Arc::new(TestNodeExecutor {
            graph: graph_reference.clone(),
            node_id: first_id,
            behavior: TestNodeBehavior::Continue,
            delay: first_delay,
            calls: Arc::clone(&first_calls),
        }))
        .unwrap();
    registry
        .register_node(Arc::new(TestNodeExecutor {
            graph: graph_reference,
            node_id: second_id,
            behavior: TestNodeBehavior::Terminal(output_schema),
            delay: Duration::ZERO,
            calls: Arc::clone(&second_calls),
        }))
        .unwrap();

    DriverFixture {
        graph,
        registry: registry.build().unwrap(),
        first_calls,
        second_calls,
    }
}

fn parallel_driver_fixture() -> ParallelDriverFixture {
    let (input_schema, input_document) = schema("parallel-driver-input");
    let (state_schema, state_document) = state_schema();
    let (update_schema, update_document) = schema("parallel-driver-update");
    let (output_schema, output_document) = schema("parallel-driver-output");
    let reducer_reference = GraphReducerReference::new(
        capability("parallel-driver-reducer"),
        Digest::sha256(b"stateknot runtime parallel integration reducer v1"),
    );
    let branch_ids = [
        NodeId::new("branch-a").unwrap(),
        NodeId::new("branch-b").unwrap(),
        NodeId::new("branch-c").unwrap(),
    ];
    let join_id = NodeId::new("join").unwrap();
    let mut nodes = branch_ids
        .iter()
        .map(|node_id| {
            GraphNode::new(
                node_id.clone(),
                Some(ReadyNodes::try_new([join_id.clone()]).unwrap()),
                GraphRoutes::empty(),
                None,
                false,
            )
            .unwrap()
        })
        .collect::<Vec<_>>();
    nodes.push(GraphNode::new(join_id.clone(), None, GraphRoutes::empty(), None, true).unwrap());
    let graph = CompiledGraph::compile(
        capability("parallel-driver-graph"),
        input_schema.clone(),
        state_schema,
        update_schema,
        output_schema.clone(),
        reducer_reference.clone(),
        ReadyNodes::try_new(branch_ids.clone()).unwrap(),
        nodes,
        GraphExecutionLimits::new(Superstep::new(8).unwrap(), 3).unwrap(),
    )
    .unwrap();

    let mut schemas = JsonSchemaRegistryBuilder::new(JsonSchemaRegistryLimits::default());
    for (reference, document) in [
        (input_schema, input_document),
        (graph.state_schema().clone(), state_document),
        (graph.update_schema().clone(), update_document),
        (output_schema.clone(), output_document),
    ] {
        schemas.register(reference, document).unwrap();
    }
    register_standard_graph_driver_event_schema(&mut schemas).unwrap();
    register_standard_graph_lifecycle_event_schema(&mut schemas).unwrap();
    register_standard_agent_cancellation_event_schema(&mut schemas).unwrap();
    register_standard_agent_admission_event_schema(&mut schemas).unwrap();
    let schemas = schemas.build().unwrap();

    let branch_calls = Arc::new(AtomicUsize::new(0));
    let active = Arc::new(AtomicUsize::new(0));
    let maximum_active = Arc::new(AtomicUsize::new(0));
    let gate = Arc::new(tokio::sync::Barrier::new(branch_ids.len()));
    let graph_reference = graph.reference();
    let mut registry = ExecutableGraphRegistryBuilder::new(schemas);
    registry.register_graph(graph.clone()).unwrap();
    registry
        .register_reducer(Arc::new(TestReducer {
            reference: reducer_reference,
        }))
        .unwrap();
    for (node_id, completion_delay) in branch_ids.into_iter().zip([
        Duration::from_millis(180),
        Duration::from_millis(20),
        Duration::from_millis(90),
    ]) {
        registry
            .register_node(Arc::new(JournalIsolatedTestNodeExecutor {
                graph: graph_reference.clone(),
                node_id,
                gate: Arc::clone(&gate),
                completion_delay,
                calls: Arc::clone(&branch_calls),
                active: Arc::clone(&active),
                maximum_active: Arc::clone(&maximum_active),
            }))
            .unwrap();
    }
    registry
        .register_node(Arc::new(TestNodeExecutor {
            graph: graph_reference,
            node_id: join_id,
            behavior: TestNodeBehavior::Terminal(output_schema),
            delay: Duration::ZERO,
            calls: Arc::new(AtomicUsize::new(0)),
        }))
        .unwrap();

    ParallelDriverFixture {
        graph,
        registry: registry.build().unwrap(),
        branch_calls,
        maximum_active,
    }
}

fn wait_fixture() -> (DriverFixture, TimerId, Timestamp) {
    let (input_schema, input_document) = schema("wait-input");
    let (state_schema, state_document) = state_schema();
    let (update_schema, update_document) = schema("wait-update");
    let (output_schema, output_document) = schema("wait-output");
    let reducer_reference = GraphReducerReference::new(
        capability("wait-reducer"),
        Digest::sha256(b"stateknot runtime wait integration reducer v1"),
    );
    let pause_id = NodeId::new("Pause").unwrap();
    let resume_id = NodeId::new("Resume").unwrap();
    let graph = CompiledGraph::compile(
        capability("wait-graph"),
        input_schema.clone(),
        state_schema,
        update_schema,
        output_schema.clone(),
        reducer_reference.clone(),
        ReadyNodes::try_new([pause_id.clone()]).unwrap(),
        [
            GraphNode::new(
                pause_id.clone(),
                None,
                GraphRoutes::empty(),
                Some(ReadyNodes::try_new([resume_id.clone()]).unwrap()),
                false,
            )
            .unwrap(),
            GraphNode::new(resume_id.clone(), None, GraphRoutes::empty(), None, true).unwrap(),
        ],
        GraphExecutionLimits::new(Superstep::new(8).unwrap(), 1).unwrap(),
    )
    .unwrap();

    let mut schemas = JsonSchemaRegistryBuilder::new(JsonSchemaRegistryLimits::default());
    for (reference, document) in [
        (input_schema, input_document),
        (graph.state_schema().clone(), state_document),
        (graph.update_schema().clone(), update_document),
        (output_schema.clone(), output_document),
    ] {
        schemas.register(reference, document).unwrap();
    }
    register_standard_graph_driver_event_schema(&mut schemas).unwrap();
    register_standard_graph_lifecycle_event_schema(&mut schemas).unwrap();
    register_standard_agent_cancellation_event_schema(&mut schemas).unwrap();
    let schemas = schemas.build().unwrap();

    let timer_id = TimerId::generate();
    let due_at = "2099-01-01T00:00:00.000000Z".parse::<Timestamp>().unwrap();
    let waits =
        NodeWaits::try_new([NodeWait::timer(timer_id, RunTimerKind::Sleep, due_at)]).unwrap();
    let first_calls = Arc::new(AtomicUsize::new(0));
    let second_calls = Arc::new(AtomicUsize::new(0));
    let graph_reference = graph.reference();
    let mut registry = ExecutableGraphRegistryBuilder::new(schemas);
    registry.register_graph(graph.clone()).unwrap();
    registry
        .register_reducer(Arc::new(TestReducer {
            reference: reducer_reference,
        }))
        .unwrap();
    registry
        .register_node(Arc::new(TestNodeExecutor {
            graph: graph_reference.clone(),
            node_id: pause_id,
            behavior: TestNodeBehavior::Wait(waits),
            delay: Duration::ZERO,
            calls: Arc::clone(&first_calls),
        }))
        .unwrap();
    registry
        .register_node(Arc::new(TestNodeExecutor {
            graph: graph_reference,
            node_id: resume_id,
            behavior: TestNodeBehavior::Terminal(output_schema),
            delay: Duration::ZERO,
            calls: Arc::clone(&second_calls),
        }))
        .unwrap();

    (
        DriverFixture {
            graph,
            registry: registry.build().unwrap(),
            first_calls,
            second_calls,
        },
        timer_id,
        due_at,
    )
}

fn failure_fixture() -> DriverFixture {
    let (input_schema, input_document) = schema("failure-input");
    let (state_schema, state_document) = state_schema();
    let (update_schema, update_document) = schema("failure-update");
    let (output_schema, output_document) = schema("failure-output");
    let reducer_reference = GraphReducerReference::new(
        capability("failure-reducer"),
        Digest::sha256(b"stateknot runtime failure integration reducer v1"),
    );
    let node_id = NodeId::new("Fail").unwrap();
    let graph = CompiledGraph::compile(
        capability("failure-graph"),
        input_schema.clone(),
        state_schema,
        update_schema,
        output_schema.clone(),
        reducer_reference.clone(),
        ReadyNodes::try_new([node_id.clone()]).unwrap(),
        [GraphNode::new(node_id.clone(), None, GraphRoutes::empty(), None, true).unwrap()],
        GraphExecutionLimits::new(Superstep::new(8).unwrap(), 1).unwrap(),
    )
    .unwrap();

    let mut schemas = JsonSchemaRegistryBuilder::new(JsonSchemaRegistryLimits::default());
    for (reference, document) in [
        (input_schema, input_document),
        (graph.state_schema().clone(), state_document),
        (graph.update_schema().clone(), update_document),
        (output_schema, output_document),
    ] {
        schemas.register(reference, document).unwrap();
    }
    register_standard_graph_driver_event_schema(&mut schemas).unwrap();
    register_standard_graph_lifecycle_event_schema(&mut schemas).unwrap();
    register_standard_agent_cancellation_event_schema(&mut schemas).unwrap();
    register_standard_agent_admission_event_schema(&mut schemas).unwrap();
    let schemas = schemas.build().unwrap();

    let first_calls = Arc::new(AtomicUsize::new(0));
    let second_calls = Arc::new(AtomicUsize::new(0));
    let graph_reference = graph.reference();
    let mut registry = ExecutableGraphRegistryBuilder::new(schemas);
    registry.register_graph(graph.clone()).unwrap();
    registry
        .register_reducer(Arc::new(TestReducer {
            reference: reducer_reference,
        }))
        .unwrap();
    registry
        .register_node(Arc::new(TestNodeExecutor {
            graph: graph_reference,
            node_id,
            behavior: TestNodeBehavior::Fail,
            delay: Duration::ZERO,
            calls: Arc::clone(&first_calls),
        }))
        .unwrap();
    DriverFixture {
        graph,
        registry: registry.build().unwrap(),
        first_calls,
        second_calls,
    }
}

fn test_failure(code: &str, message: &str) -> Failure {
    Failure::new(
        FailureId::generate(),
        FailureCategory::Internal,
        FailureCode::new(code).unwrap(),
        FailureOrigin::new("stateknot.runtime.integration").unwrap(),
        FailureMessage::new(message).unwrap(),
        RetryAdvice::Never,
    )
    .unwrap()
}

fn terminal_evidence(graph: &CompiledGraph) -> GraphTerminalEvidence {
    let fixture: Value = serde_json::from_str(include_str!(
        "../../stateknot-core/tests/fixtures/core-agent-v1.json"
    ))
    .unwrap();
    let template =
        serde_json::from_value::<AgentDescriptor>(fixture["descriptors"]["valid"][0].clone())
            .unwrap();
    let descriptor = AgentDescriptor::new(
        template.metadata().clone(),
        graph.input_schema().clone(),
        graph.output_schema().clone(),
        template.model().clone(),
        template.instructions().clone(),
        template.tools().clone(),
        template.execution().clone(),
        template.budget_limits().clone(),
    )
    .unwrap();
    let request = AgentRequest::new(
        graph.input_schema().clone(),
        BoundedJson::try_from_value(json!({"request": true})).unwrap(),
        BudgetLimits::empty(),
    );
    let budget_fixture: Value = serde_json::from_str(include_str!(
        "../../stateknot-core/tests/fixtures/core-budget-v1.json"
    ))
    .unwrap();
    let budget =
        serde_json::from_value::<ResolvedBudget>(budget_fixture["resolved"]["valid"][0].clone())
            .unwrap();
    let usage = BudgetUsage::builder()
        .model_attempts(ExecutionCount::new(1))
        .model_turns(ExecutionCount::new(1))
        .input_bytes(ByteCount::new(1_024))
        .output_bytes(ByteCount::new(1_024))
        .known_costs(KnownCosts::empty())
        .build()
        .unwrap();
    GraphTerminalEvidence::new(descriptor, request, budget, AgentArtifacts::empty(), usage)
}

fn invocation_budget() -> ResolvedBudget {
    let fixture: Value = serde_json::from_str(include_str!(
        "../../stateknot-core/tests/fixtures/core-budget-v1.json"
    ))
    .unwrap();
    serde_json::from_value(fixture["resolved"]["valid"][0].clone()).unwrap()
}

fn invocation_schema_registry() -> JsonSchemaRegistry {
    let mut builder = JsonSchemaRegistryBuilder::new(JsonSchemaRegistryLimits::default());
    register_standard_invocation_execution_event_schema(&mut builder).unwrap();
    builder.build().unwrap()
}

fn invocation_schema_registry_with(
    reference: SchemaReference,
    document: Value,
) -> JsonSchemaRegistry {
    let mut builder = JsonSchemaRegistryBuilder::new(JsonSchemaRegistryLimits::default());
    register_standard_invocation_execution_event_schema(&mut builder).unwrap();
    builder.register(reference, document).unwrap();
    builder.build().unwrap()
}

fn invocation_activation(checkpoint: &Checkpoint) -> NodeActivation {
    let node_id = checkpoint.ready_nodes().iter().next().unwrap().clone();
    NodeActivation::for_ready_root(checkpoint, node_id).unwrap()
}

fn model_descriptor() -> ModelDescriptor {
    let fixture: Value = serde_json::from_str(include_str!(
        "../../stateknot-core/tests/fixtures/core-agent-v1.json"
    ))
    .unwrap();
    serde_json::from_value(fixture["descriptors"]["valid"][0]["model"].clone()).unwrap()
}

fn model_request() -> ModelRequest {
    let fixture: Value = serde_json::from_str(include_str!(
        "../../stateknot-core/tests/fixtures/core-model-request-v1.json"
    ))
    .unwrap();
    serde_json::from_value(fixture["requests"]["valid"][0].clone()).unwrap()
}

fn streaming_model_request() -> ModelRequest {
    let complete = model_request();
    let mut builder = ModelRequest::builder(complete.limits().clone())
        .tool_selection(complete.tool_selection().clone())
        .max_tool_calls_per_response(complete.max_tool_calls_per_response())
        .strict_tool_arguments(complete.requires_strict_tool_arguments())
        .output_modalities(complete.output_modalities().clone())
        .text_output_format(complete.text_output_format().cloned())
        .response_mode(ModelResponseMode::Streaming)
        .reasoning_summaries(complete.requires_reasoning_summaries())
        .extensions(complete.extensions().clone());
    for instruction in complete.instructions() {
        builder = builder.instruction(instruction.clone());
    }
    for message in complete.messages() {
        builder = builder.message(message.clone());
    }
    for tool in complete.tools() {
        builder = builder.tool(tool.clone());
    }
    builder.build().unwrap()
}

fn model_response_for(
    descriptor: &ModelDescriptor,
    request: &ModelRequest,
    attempt_id: AttemptId,
) -> ModelResponse {
    let mut fixture: Value = serde_json::from_str(include_str!(
        "../../stateknot-core/tests/fixtures/core-model-response-v1.json"
    ))
    .unwrap();
    let mut value = fixture["responses"]["valid"][0].take();
    value["provenance"]["attempt_id"] = serde_json::to_value(attempt_id).unwrap();
    value["provenance"]["model"] = serde_json::to_value(descriptor.metadata().identity()).unwrap();
    let response = serde_json::from_value::<ModelResponse>(value).unwrap();
    response.validate_for(descriptor, request).unwrap();
    response
}

fn model_events_for(descriptor: &ModelDescriptor, attempt_id: AttemptId) -> Vec<ModelEvent> {
    let fixture: Value = serde_json::from_str(include_str!(
        "../../stateknot-core/tests/fixtures/core-model-event-v1.json"
    ))
    .unwrap();
    fixture["events"]["valid"]
        .as_array()
        .unwrap()
        .iter()
        .cloned()
        .map(|mut value| {
            value["attempt_id"] = serde_json::to_value(attempt_id).unwrap();
            if value["event"]["type"] == "started" {
                value["event"]["content"]["provenance"]["attempt_id"] =
                    serde_json::to_value(attempt_id).unwrap();
                value["event"]["content"]["provenance"]["model"] =
                    serde_json::to_value(descriptor.metadata().identity()).unwrap();
            }
            serde_json::from_value(value).unwrap()
        })
        .collect()
}

fn tool_descriptor() -> ToolDescriptor {
    let fixture: Value = serde_json::from_str(include_str!(
        "../../stateknot-core/tests/fixtures/core-tool-v1.json"
    ))
    .unwrap();
    serde_json::from_value(fixture["descriptors"]["valid"][0].clone()).unwrap()
}

fn tool_input(descriptor: &ToolDescriptor) -> ToolInput {
    ToolInput::new(
        descriptor.input_schema().clone(),
        BoundedJson::try_from_value(json!({
            "amount": 42,
            "currency": "CNY"
        }))
        .unwrap(),
    )
    .unwrap()
}

fn durable_admission_request(
    fixture: &DriverFixture,
    tenant_id: TenantId,
    ids: AgentRunIds,
    output_schema: SchemaReference,
    authority_schema: SchemaReference,
) -> DurableAgentAdmissionRequest {
    let template = terminal_evidence(&fixture.graph);
    let descriptor = AgentDescriptor::new(
        template.descriptor().metadata().clone(),
        fixture.graph.input_schema().clone(),
        output_schema,
        template.descriptor().model().clone(),
        template.descriptor().instructions().clone(),
        template.descriptor().tools().clone(),
        template.descriptor().execution().clone(),
        template.descriptor().budget_limits().clone(),
    )
    .unwrap();
    let request = AgentRequest::new(
        fixture.graph.input_schema().clone(),
        BoundedJson::try_from_value(json!({"request": true})).unwrap(),
        BudgetLimits::empty(),
    );
    let policy = capability("runtime-agent-admission-policy");
    let evidence = JournalPayload::new(
        authority_schema,
        JournalEventKind::new(AgentAdmissionAuthority::EVIDENCE_KIND).unwrap(),
        BoundedJson::try_from_value(json!({"decision": "allow"})).unwrap(),
    )
    .unwrap();
    let authority = AgentAdmissionAuthority::new(
        policy.owner().clone(),
        descriptor.metadata().required_scopes().clone(),
        policy,
        Digest::sha256(b"runtime Agent admission policy v1"),
        evidence,
    )
    .unwrap();
    let mut budget_fixture: Value = serde_json::from_str(include_str!(
        "../../stateknot-core/tests/fixtures/core-agent-runtime-v1.json"
    ))
    .unwrap();
    budget_fixture["base_budget_layers"][0]["deadline"] = json!("2099-01-01T00:00:00.000000Z");
    let limits =
        serde_json::from_value::<BudgetLimits>(budget_fixture["base_budget_layers"][0].clone())
            .unwrap();
    let layer = AgentAdmissionBudgetLayer::new(
        capability("runtime-agent-admission-budget"),
        authority.evidence().digest(),
        limits,
    )
    .unwrap();
    let initial_state = CheckpointState::new(
        fixture.graph.state_schema().clone(),
        BoundedJson::try_from_value(json!({"step": "initial"})).unwrap(),
    )
    .unwrap();
    DurableAgentAdmissionRequest::new(
        tenant_id,
        ids,
        descriptor,
        request,
        [layer],
        fixture.graph.reference(),
        authority,
        initial_state,
    )
    .unwrap()
}

fn provider_native_admission_request(
    fixture: &ProviderNativeFixture,
    tenant_id: TenantId,
    ids: AgentRunIds,
) -> DurableAgentAdmissionRequest {
    provider_native_admission_request_for(
        &fixture.definition,
        &fixture.input_schema,
        tenant_id,
        ids,
    )
}

fn provider_native_admission_request_for(
    definition: &ProviderNativeAgentGraph,
    input_schema: &SchemaReference,
    tenant_id: TenantId,
    ids: AgentRunIds,
) -> DurableAgentAdmissionRequest {
    let descriptor = definition.descriptor().clone();
    let request = AgentRequest::new(
        input_schema.clone(),
        BoundedJson::try_from_value(json!({
            "question": "Can this run continue without repeating provider I/O?"
        }))
        .unwrap(),
        BudgetLimits::empty(),
    );
    let policy = capability("provider-native-admission-policy");
    let evidence = JournalPayload::new(
        input_schema.clone(),
        JournalEventKind::new(AgentAdmissionAuthority::EVIDENCE_KIND).unwrap(),
        BoundedJson::try_from_value(json!({"decision": "allow"})).unwrap(),
    )
    .unwrap();
    let authority = AgentAdmissionAuthority::new(
        policy.owner().clone(),
        descriptor.metadata().required_scopes().clone(),
        policy,
        Digest::sha256(b"provider-native admission policy v1"),
        evidence,
    )
    .unwrap();
    let mut budget_fixture: Value = serde_json::from_str(include_str!(
        "../../stateknot-core/tests/fixtures/core-agent-runtime-v1.json"
    ))
    .unwrap();
    budget_fixture["base_budget_layers"][0]["deadline"] = json!("2099-01-01T00:00:00.000000Z");
    let limits =
        serde_json::from_value::<BudgetLimits>(budget_fixture["base_budget_layers"][0].clone())
            .unwrap();
    let layer = AgentAdmissionBudgetLayer::new(
        capability("provider-native-admission-budget"),
        authority.evidence().digest(),
        limits,
    )
    .unwrap();
    DurableAgentAdmissionRequest::new(
        tenant_id,
        ids,
        descriptor,
        request,
        [layer],
        definition.graph().reference(),
        authority,
        definition.initial_state().unwrap(),
    )
    .unwrap()
}

async fn admit_parallel_agent(
    store: &PostgresStore,
    fixture: &ProviderNativeParallelFixture,
    tenant_id: &TenantId,
) -> (RunId, RunFence) {
    let ids = AgentRunIds::generate();
    let run_id = ids.run_id();
    store
        .register_graph_definition(tenant_id.clone(), fixture.definition.graph().clone())
        .await
        .unwrap();
    DurableAgentAdmission::new(store.clone(), fixture.registry.clone())
        .unwrap()
        .admit(provider_native_admission_request_for(
            &fixture.definition,
            &fixture.input_schema,
            tenant_id.clone(),
            ids,
        ))
        .await
        .unwrap();
    let fence = store
        .claim_lease(tenant_id, run_id, AttemptId::generate())
        .await
        .unwrap()
        .lease()
        .fence()
        .clone();
    (run_id, fence)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[allow(clippy::too_many_lines)]
async fn provider_native_parallel_read_only_tools_overlap_and_reenter_in_proposal_order() {
    let _database_test_guard = DATABASE_TEST_MUTEX.lock().await;
    let Some(store) = test_store().await else {
        return;
    };
    let fixture = provider_native_parallel_fixture(
        store.clone(),
        Arc::new(KnownFreeInvocationAccounting {
            reference: AgentInvocationAccountingReference::new(
                capability("provider-native-parallel-accounting"),
                Digest::sha256(b"provider-native parallel known-free accounting v1"),
            ),
        }),
    );
    assert!(matches!(
        ProviderNativeAgentBudgetProvider::new(fixture.definition.clone(), store.clone()),
        Err(ProviderNativeAgentBudgetBuildError::ParallelTools)
    ));
    let tenant_id = tenant("runtime-provider-native-parallel-tools");
    let (run_id, fence) = admit_parallel_agent(&store, &fixture, &tenant_id).await;
    let driver = DurableGraphDriver::new(
        store.clone(),
        fixture.registry.clone(),
        DurableGraphDriverOptions::default(),
    )
    .unwrap();

    let drive_result = tokio::time::timeout(
        Duration::from_secs(20),
        driver.drive(fence, CancellationSignal::never()),
    )
    .await
    .expect("bounded parallel read-only tools must complete")
    .unwrap();
    let handoff = match drive_result.into_parts().0 {
        GraphDriveOutcome::LifecycleBarrierReady(handoff) => handoff,
        other => panic!("parallel provider-native graph must finish: {other:?}"),
    };
    assert_eq!(fixture.model_calls.load(Ordering::SeqCst), 2);
    assert_eq!(fixture.tool_calls.load(Ordering::SeqCst), 4);
    assert_eq!(fixture.maximum_active_tools.load(Ordering::SeqCst), 2);
    assert!(!fixture.write_overlap.load(Ordering::SeqCst));
    assert_eq!(
        *fixture.transcript_order.lock().await,
        [
            "call_parallel_0:0",
            "call_parallel_1:1",
            "call_write_2:2",
            "call_parallel_3:3",
        ]
    );

    let page = store
        .load_journal_page(&tenant_id, run_id, None, JournalPageSize::new(64).unwrap())
        .await
        .unwrap();
    let tool_event_kinds = page
        .events()
        .iter()
        .filter_map(|event| {
            let kind = event.payload().kind().as_str();
            matches!(
                kind,
                "tool-invocation-prepared" | "tool-attempt-started" | "tool-result-committed"
            )
            .then(|| kind.to_owned())
        })
        .collect::<Vec<_>>();
    assert_eq!(
        tool_event_kinds,
        [
            "tool-invocation-prepared",
            "tool-attempt-started",
            "tool-invocation-prepared",
            "tool-attempt-started",
            "tool-result-committed",
            "tool-result-committed",
            "tool-invocation-prepared",
            "tool-attempt-started",
            "tool-result-committed",
            "tool-invocation-prepared",
            "tool-attempt-started",
            "tool-result-committed",
        ]
    );

    let lifecycle = DurableGraphLifecycle::new(
        store.clone(),
        fixture.registry,
        Arc::new(ProviderNativeAgentLifecycleEvidence::new(
            fixture.definition,
            store.clone(),
        )),
        DurableGraphLifecycleOptions::default(),
    )
    .unwrap();
    assert!(matches!(
        lifecycle.commit_barrier(*handoff).await.unwrap(),
        GraphBarrierLifecycleOutcome::Succeeded(BarrierCommitOutcome::Committed { .. })
    ));
    assert_eq!(
        store
            .load_run(&tenant_id, run_id)
            .await
            .unwrap()
            .lifecycle()
            .result()
            .unwrap()
            .usage()
            .tool_calls(),
        ExecutionCount::new(4)
    );
    Box::pin(assert_parallel_failure_replays_only_the_settled_sibling_charge(&store)).await;
    store.close().await;
}

#[allow(clippy::too_many_lines)]
async fn assert_parallel_failure_replays_only_the_settled_sibling_charge(store: &PostgresStore) {
    let fixture = provider_native_parallel_fixture(
        store.clone(),
        Arc::new(PricedInvocationAccounting {
            unpriced: false,
            reference: AgentInvocationAccountingReference::new(
                capability("provider-native-parallel-priced-accounting"),
                Digest::sha256(b"provider-native partial parallel read USD micros v1"),
            ),
        }),
    );
    let tenant_id = tenant("runtime-provider-native-parallel-partial");
    let (run_id, fence) = admit_parallel_agent(store, &fixture, &tenant_id).await;
    // Yield after the Model node and its checkpoint so both proposed IDs are durable.
    let driver = DurableGraphDriver::new(
        store.clone(),
        fixture.registry.clone(),
        DurableGraphDriverOptions::new(
            GraphReplayLimits::default(),
            3,
            Duration::from_secs(10),
            Duration::from_secs(15 * 60),
            3,
            Duration::from_millis(25),
        )
        .unwrap(),
    )
    .unwrap();
    let result = driver
        .drive(fence, CancellationSignal::never())
        .await
        .unwrap();
    assert!(matches!(
        result.outcome(),
        GraphDriveOutcome::Yielded { .. }
    ));
    let checkpoint = store
        .load_current_checkpoint(&tenant_id, run_id)
        .await
        .unwrap()
        .unwrap();
    let state = fixture
        .definition
        .restore_state(checkpoint.state())
        .unwrap();
    let ProviderNativeAgentPhase::Tools { plans, .. } = state.phase() else {
        panic!("expected the checkpoint before the parallel wave");
    };
    let fence = store
        .claim_lease(&tenant_id, run_id, AttemptId::generate())
        .await
        .unwrap()
        .lease()
        .fence()
        .clone();
    // Occupy only the first terminal's event ID. Both providers run and the
    // second commit can succeed after the first has returned an event conflict.
    let head = store
        .load_run(&tenant_id, run_id)
        .await
        .unwrap()
        .journal_head()
        .unwrap()
        .clone();
    store
        .append_worker(
            worker_append(
                tenant_id.clone(),
                run_id,
                plans[0].attempt_terminal_event_id(),
                head,
                fence.clone(),
            ),
            RunProjection::unchanged(),
        )
        .await
        .unwrap();
    let driver = DurableGraphDriver::new(
        store.clone(),
        fixture.registry.clone(),
        DurableGraphDriverOptions::default(),
    )
    .unwrap();
    let result = driver
        .drive(fence.clone(), CancellationSignal::never())
        .await
        .unwrap();
    assert!(
        matches!(result.outcome(), GraphDriveOutcome::Blocked(_)),
        "{:?}",
        result.outcome()
    );
    assert_eq!(fixture.tool_calls.load(Ordering::SeqCst), 2);
    assert_eq!(fixture.maximum_active_tools.load(Ordering::SeqCst), 2);
    let first = store
        .load_tool_invocation(&tenant_id, run_id, plans[0].invocation_id())
        .await
        .unwrap();
    assert!(matches!(
        first.state(),
        ToolInvocationState::Executing { .. }
    ));
    let sibling = store
        .load_tool_invocation(&tenant_id, run_id, plans[1].invocation_id())
        .await
        .unwrap();
    let ToolInvocationState::Committed { result } = sibling.state() else {
        panic!("the later read-only sibling must still commit");
    };
    let usage = BudgetUsage::builder()
        .tool_calls(ExecutionCount::new(1))
        .input_bytes(ByteCount::new(
            sibling.intent().input().value().stats().compact_bytes() as u64,
        ))
        .output_bytes(ByteCount::new(
            result.output().stats().compact_bytes() as u64
        ))
        .known_costs(KnownCosts::try_new([Money::new("USD".parse().unwrap(), 11)]).unwrap())
        .build()
        .unwrap();
    let binding = stateknot_core::NodeInvocationBinding::from_tool(&sibling).unwrap();
    let cold = PostgresStore::connect(
        &std::env::var(DATABASE_URL_ENV).unwrap(),
        store.options().clone(),
    )
    .await
    .unwrap();
    let history = cold
        .load_node_attempt_history_page(
            binding.activation(),
            None,
            NodeAttemptHistoryPageSize::new(2).unwrap(),
        )
        .await
        .unwrap();
    let [attempt] = history.records() else {
        panic!("expected a single failed Tools attempt")
    };
    let completion = attempt.completion().unwrap();
    let failure = completion.outcome().failure().unwrap();
    assert_eq!(failure.code().as_str(), "runtime.agent.invocation_executor");
    assert_eq!(completion.usage(), &usage);
    let charges = history.tool_charges(attempt.start().attempt_id()).unwrap();
    assert_eq!(charges, &[(binding, usage.clone())]);
    let journal = cold
        .load_journal_page(&tenant_id, run_id, None, JournalPageSize::new(64).unwrap())
        .await
        .unwrap();
    let event = journal.events().last().unwrap();
    assert_eq!(event.head(), *completion.journal_head());
    let intent = JournalEventIntent::worker(
        tenant_id.clone(),
        run_id,
        event.event_id(),
        fence,
        event.payload().clone(),
    )
    .unwrap();
    let append = JournalAppend::new(
        JournalExpectation::exact(sibling.journal_head().clone()),
        intent,
    )
    .unwrap();
    let replay = cold
        .fail_node_attempt_with_tool_charges(
            append,
            &attempt.start().head(),
            failure.clone(),
            usage,
            charges,
        )
        .await
        .unwrap();
    assert!(matches!(
        replay,
        NodeAttemptCommitOutcome::Idempotent { .. }
    ));
    assert_eq!(
        cold.load_run(&tenant_id, run_id)
            .await
            .unwrap()
            .journal_head(),
        Some(completion.journal_head())
    );
    cold.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[allow(clippy::too_many_lines)]
async fn provider_native_output_repair_resumes_from_checkpoint_without_redispatch() {
    let _database_test_guard = DATABASE_TEST_MUTEX.lock().await;
    let Some(store) = test_store().await else {
        return;
    };
    for initial_tool_turn in [false, true] {
        let fixture = provider_native_repair_fixture_with_failures(
            store.clone(),
            0,
            1,
            1,
            false,
            initial_tool_turn,
        );
        let prior_turns = if initial_tool_turn { 2 } else { 1 };
        let expected_attempts = prior_turns + 1;
        let event_quantum = if initial_tool_turn { 9 } else { 3 };
        let tenant_id = tenant("runtime-provider-native-output-repair");
        let ids = AgentRunIds::generate();
        let run_id = ids.run_id();
        store
            .register_graph_definition(tenant_id.clone(), fixture.definition.graph().clone())
            .await
            .unwrap();
        DurableAgentAdmission::new(store.clone(), fixture.registry.clone())
            .unwrap()
            .admit(provider_native_admission_request_for(
                &fixture.definition,
                &fixture.input_schema,
                tenant_id.clone(),
                ids,
            ))
            .await
            .unwrap();

        let first_driver = DurableGraphDriver::new(
            store.clone(),
            fixture.registry.clone(),
            DurableGraphDriverOptions::new(
                GraphReplayLimits::default(),
                event_quantum,
                Duration::from_secs(10),
                Duration::from_secs(15 * 60),
                3,
                Duration::from_millis(25),
            )
            .unwrap(),
        )
        .unwrap();
        let first_lease = store
            .claim_lease(&tenant_id, run_id, AttemptId::generate())
            .await
            .unwrap()
            .lease()
            .clone();
        let first = first_driver
            .drive(first_lease.fence().clone(), CancellationSignal::never())
            .await
            .unwrap();
        assert!(matches!(first.outcome(), GraphDriveOutcome::Yielded { .. }));
        assert_eq!(first.report().durable_events(), event_quantum);
        assert_eq!(fixture.model_calls.load(Ordering::SeqCst), prior_turns);

        let run = store.load_run(&tenant_id, run_id).await.unwrap();
        let checkpoint_pointer = run.checkpoint().unwrap();
        let checkpoint = store
            .load_checkpoint(&tenant_id, run_id, checkpoint_pointer.checkpoint_id())
            .await
            .unwrap();
        let repair_state = fixture
            .definition
            .restore_state(checkpoint.state())
            .unwrap();
        assert_eq!(repair_state.completed_turns().len(), prior_turns);
        let repair_marker = repair_state.completed_turns().last().unwrap();
        assert!(repair_marker.requires_output_repair());
        let first_invocation_id = repair_marker.model_invocation_id();
        let ProviderNativeAgentPhase::Model { plan: repair_plan } = repair_state.phase() else {
            panic!("the repair checkpoint must schedule a model turn")
        };
        assert_ne!(first_invocation_id, repair_plan.invocation_id());

        let second_driver = DurableGraphDriver::new(
            store.clone(),
            fixture.registry.clone(),
            DurableGraphDriverOptions::default(),
        )
        .unwrap();
        let second_lease = store
            .claim_lease(&tenant_id, run_id, AttemptId::generate())
            .await
            .unwrap()
            .lease()
            .clone();
        let second = second_driver
            .drive(second_lease.fence().clone(), CancellationSignal::never())
            .await
            .unwrap();
        let handoff = match second.into_parts().0 {
            GraphDriveOutcome::LifecycleBarrierReady(handoff) => handoff,
            other => panic!("repaired output must reach the lifecycle barrier: {other:?}"),
        };
        assert_eq!(
            fixture.model_calls.load(Ordering::SeqCst),
            expected_attempts
        );
        assert_eq!(
            fixture.tool_calls.load(Ordering::SeqCst),
            usize::from(initial_tool_turn)
        );
        assert_eq!(
            fixture.policy_calls.load(Ordering::SeqCst),
            usize::from(initial_tool_turn)
        );
        assert_eq!(
            *fixture.request_transcript_lengths.lock().await,
            if initial_tool_turn {
                vec![0, 1, 1]
            } else {
                vec![0, 0]
            },
            "invalid final output is ledger evidence, not a fabricated tool transcript"
        );
        let instruction_names = fixture.request_instruction_names.lock().await;
        assert_eq!(instruction_names.len(), expected_attempts);
        assert!(
            !instruction_names[0]
                .iter()
                .any(|name| name == "stateknot.output_repair")
        );
        assert_eq!(
            instruction_names.last().unwrap().last().map(String::as_str),
            Some("stateknot.output_repair")
        );
        drop(instruction_names);
        let attempt_ids = fixture.attempt_ids.lock().await;
        assert_eq!(attempt_ids.len(), expected_attempts);
        assert_eq!(
            attempt_ids
                .iter()
                .collect::<std::collections::BTreeSet<_>>()
                .len(),
            expected_attempts
        );
        drop(attempt_ids);

        let lifecycle = DurableGraphLifecycle::new(
            store.clone(),
            fixture.registry,
            Arc::new(ProviderNativeAgentLifecycleEvidence::new(
                fixture.definition,
                store.clone(),
            )),
            DurableGraphLifecycleOptions::default(),
        )
        .unwrap();
        assert!(matches!(
            lifecycle.commit_barrier(*handoff).await.unwrap(),
            GraphBarrierLifecycleOutcome::Succeeded(BarrierCommitOutcome::Committed { .. })
        ));
        let completed = store.load_run(&tenant_id, run_id).await.unwrap();
        let result = completed.lifecycle().result().unwrap();
        assert_eq!(
            result.output().as_value(),
            &json!({"answer": "The durable repair turn succeeded."})
        );
        assert_eq!(
            result.usage().model_attempts(),
            ExecutionCount::new(expected_attempts as u64)
        );
        assert_eq!(
            result.usage().model_turns(),
            ExecutionCount::new(expected_attempts as u64)
        );
        assert_eq!(
            result.usage().tool_calls(),
            ExecutionCount::new(u64::from(initial_tool_turn))
        );
    }
    store.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[allow(clippy::too_many_lines)]
async fn provider_native_malformed_adapter_response_repairs_from_failed_ledger() {
    let _database_test_guard = DATABASE_TEST_MUTEX.lock().await;
    let Some(store) = test_store().await else {
        return;
    };
    let fixture =
        provider_native_repair_fixture_with_failures(store.clone(), 1, 0, 1, false, false);
    let tenant_id = tenant("runtime-provider-native-malformed-response-repair");
    let ids = AgentRunIds::generate();
    let run_id = ids.run_id();
    store
        .register_graph_definition(tenant_id.clone(), fixture.definition.graph().clone())
        .await
        .unwrap();
    DurableAgentAdmission::new(store.clone(), fixture.registry.clone())
        .unwrap()
        .admit(provider_native_admission_request_for(
            &fixture.definition,
            &fixture.input_schema,
            tenant_id.clone(),
            ids,
        ))
        .await
        .unwrap();

    let first_driver = DurableGraphDriver::new(
        store.clone(),
        fixture.registry.clone(),
        DurableGraphDriverOptions::new(
            GraphReplayLimits::default(),
            3,
            Duration::from_secs(10),
            Duration::from_secs(15 * 60),
            3,
            Duration::from_millis(25),
        )
        .unwrap(),
    )
    .unwrap();
    let first_lease = store
        .claim_lease(&tenant_id, run_id, AttemptId::generate())
        .await
        .unwrap()
        .lease()
        .clone();
    let first = first_driver
        .drive(first_lease.fence().clone(), CancellationSignal::never())
        .await
        .unwrap();
    assert!(matches!(first.outcome(), GraphDriveOutcome::Yielded { .. }));
    assert_eq!(fixture.model_calls.load(Ordering::SeqCst), 1);

    let run = store.load_run(&tenant_id, run_id).await.unwrap();
    let checkpoint = store
        .load_checkpoint(
            &tenant_id,
            run_id,
            run.checkpoint().unwrap().checkpoint_id(),
        )
        .await
        .unwrap();
    let repair_state = fixture
        .definition
        .restore_state(checkpoint.state())
        .unwrap();
    assert_eq!(repair_state.completed_turns().len(), 1);
    assert!(repair_state.completed_turns()[0].requires_output_repair());
    let failed_invocation_id = repair_state.completed_turns()[0].model_invocation_id();
    let failed_invocation = store
        .load_model_invocation(&tenant_id, run_id, failed_invocation_id)
        .await
        .unwrap();
    assert_eq!(failed_invocation.status(), ModelInvocationStatus::Failed);
    let ProviderNativeAgentPhase::Model { plan: repair_plan } = repair_state.phase() else {
        panic!("a malformed response must schedule a distinct repair invocation")
    };
    assert_ne!(failed_invocation_id, repair_plan.invocation_id());

    let second_lease = store
        .claim_lease(&tenant_id, run_id, AttemptId::generate())
        .await
        .unwrap()
        .lease()
        .clone();
    let second_driver = DurableGraphDriver::new(
        store.clone(),
        fixture.registry.clone(),
        DurableGraphDriverOptions::default(),
    )
    .unwrap();
    let second = second_driver
        .drive(second_lease.fence().clone(), CancellationSignal::never())
        .await
        .unwrap();
    let handoff = match second.into_parts().0 {
        GraphDriveOutcome::LifecycleBarrierReady(handoff) => handoff,
        other => panic!("the adapter-backed repair must complete: {other:?}"),
    };
    assert_eq!(fixture.model_calls.load(Ordering::SeqCst), 2);
    assert_eq!(*fixture.request_transcript_lengths.lock().await, vec![0, 0]);
    let attempts = fixture.attempt_ids.lock().await;
    assert_eq!(attempts.len(), 2);
    assert_ne!(attempts[0], attempts[1]);
    drop(attempts);

    let lifecycle = DurableGraphLifecycle::new(
        store.clone(),
        fixture.registry,
        Arc::new(ProviderNativeAgentLifecycleEvidence::new(
            fixture.definition,
            store.clone(),
        )),
        DurableGraphLifecycleOptions::default(),
    )
    .unwrap();
    assert!(matches!(
        lifecycle.commit_barrier(*handoff).await.unwrap(),
        GraphBarrierLifecycleOutcome::Succeeded(BarrierCommitOutcome::Committed { .. })
    ));
    let completed = store.load_run(&tenant_id, run_id).await.unwrap();
    let usage = completed.lifecycle().result().unwrap().usage();
    assert_eq!(usage.model_attempts(), ExecutionCount::new(2));
    assert_eq!(usage.model_turns(), ExecutionCount::new(2));
    store.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[allow(clippy::too_many_lines)]
async fn provider_native_output_repair_exhaustion_fails_with_exact_usage() {
    let _database_test_guard = DATABASE_TEST_MUTEX.lock().await;
    let Some(store) = test_store().await else {
        return;
    };
    let fixture = provider_native_repair_fixture(store.clone(), usize::MAX, 1, false);
    let tenant_id = tenant("runtime-provider-native-output-repair-exhausted");
    let ids = AgentRunIds::generate();
    let run_id = ids.run_id();
    store
        .register_graph_definition(tenant_id.clone(), fixture.definition.graph().clone())
        .await
        .unwrap();
    DurableAgentAdmission::new(store.clone(), fixture.registry.clone())
        .unwrap()
        .admit(provider_native_admission_request_for(
            &fixture.definition,
            &fixture.input_schema,
            tenant_id.clone(),
            ids,
        ))
        .await
        .unwrap();
    let lease = store
        .claim_lease(&tenant_id, run_id, AttemptId::generate())
        .await
        .unwrap()
        .lease()
        .clone();
    let driver = DurableGraphDriver::new(
        store.clone(),
        fixture.registry.clone(),
        DurableGraphDriverOptions::default(),
    )
    .unwrap();
    let drive_result = driver
        .drive(lease.fence().clone(), CancellationSignal::never())
        .await
        .unwrap();
    let blocked = match drive_result.into_parts().0 {
        GraphDriveOutcome::Blocked(blocked) => blocked,
        other => panic!("repair exhaustion must produce a failure handoff: {other:?}"),
    };
    assert_eq!(blocked.blockers().failed(), 1);
    assert_eq!(fixture.model_calls.load(Ordering::SeqCst), 2);
    assert_eq!(fixture.tool_calls.load(Ordering::SeqCst), 0);
    assert_eq!(fixture.policy_calls.load(Ordering::SeqCst), 0);
    assert_eq!(*fixture.request_transcript_lengths.lock().await, vec![0, 0]);

    let lifecycle = DurableGraphLifecycle::new(
        store.clone(),
        fixture.registry,
        Arc::new(ProviderNativeAgentLifecycleEvidence::new(
            fixture.definition,
            store.clone(),
        )),
        DurableGraphLifecycleOptions::default(),
    )
    .unwrap();
    assert!(matches!(
        lifecycle.resolve_blocked(*blocked).await.unwrap(),
        GraphBarrierLifecycleOutcome::Failed(stateknot_store_postgres::AppendOutcome::Committed(_))
    ));
    let failed = store.load_run(&tenant_id, run_id).await.unwrap();
    assert_eq!(failed.lifecycle().status(), RunStatus::Failed);
    assert_eq!(
        failed
            .lifecycle()
            .terminal_failure()
            .unwrap()
            .code()
            .as_str(),
        "runtime.agent.output_repair_exhausted"
    );
    let usage = failed.lifecycle().terminal_usage().unwrap();
    assert_eq!(usage.model_attempts(), ExecutionCount::new(2));
    assert_eq!(usage.model_turns(), ExecutionCount::new(2));
    store.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[allow(clippy::too_many_lines)]
async fn provider_native_output_repair_never_executes_a_proposed_tool() {
    let _database_test_guard = DATABASE_TEST_MUTEX.lock().await;
    let Some(store) = test_store().await else {
        return;
    };
    let fixture = provider_native_repair_fixture(store.clone(), 1, 1, true);
    let tenant_id = tenant("runtime-provider-native-output-repair-tool-rejected");
    let ids = AgentRunIds::generate();
    let run_id = ids.run_id();
    store
        .register_graph_definition(tenant_id.clone(), fixture.definition.graph().clone())
        .await
        .unwrap();
    DurableAgentAdmission::new(store.clone(), fixture.registry.clone())
        .unwrap()
        .admit(provider_native_admission_request_for(
            &fixture.definition,
            &fixture.input_schema,
            tenant_id.clone(),
            ids,
        ))
        .await
        .unwrap();
    let lease = store
        .claim_lease(&tenant_id, run_id, AttemptId::generate())
        .await
        .unwrap()
        .lease()
        .clone();
    let driver = DurableGraphDriver::new(
        store.clone(),
        fixture.registry.clone(),
        DurableGraphDriverOptions::default(),
    )
    .unwrap();
    let drive_result = driver
        .drive(lease.fence().clone(), CancellationSignal::never())
        .await
        .unwrap();
    let blocked = match drive_result.into_parts().0 {
        GraphDriveOutcome::Blocked(blocked) => blocked,
        other => panic!("a repair-time tool proposal must fail closed: {other:?}"),
    };
    assert_eq!(fixture.model_calls.load(Ordering::SeqCst), 2);
    assert_eq!(fixture.policy_calls.load(Ordering::SeqCst), 0);
    assert_eq!(fixture.tool_calls.load(Ordering::SeqCst), 0);

    let lifecycle = DurableGraphLifecycle::new(
        store.clone(),
        fixture.registry,
        Arc::new(ProviderNativeAgentLifecycleEvidence::new(
            fixture.definition,
            store.clone(),
        )),
        DurableGraphLifecycleOptions::default(),
    )
    .unwrap();
    assert!(matches!(
        lifecycle.resolve_blocked(*blocked).await.unwrap(),
        GraphBarrierLifecycleOutcome::Failed(stateknot_store_postgres::AppendOutcome::Committed(_))
    ));
    let failed = store.load_run(&tenant_id, run_id).await.unwrap();
    assert_eq!(
        failed
            .lifecycle()
            .terminal_failure()
            .unwrap()
            .code()
            .as_str(),
        "runtime.agent.output_repair_exhausted"
    );
    assert_eq!(
        failed
            .lifecycle()
            .terminal_usage()
            .unwrap()
            .model_attempts(),
        ExecutionCount::new(2)
    );
    store.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn agent_service_authorizes_submits_recovers_and_cancels_without_redispatch() {
    let _database_test_guard = DATABASE_TEST_MUTEX.lock().await;
    let Some(store) = test_store().await else {
        return;
    };
    Box::pin(qualify_agent_service_with_store(&store)).await;
    store.close().await;
}

#[allow(clippy::too_many_lines)]
async fn qualify_agent_service_with_store(store: &PostgresStore) {
    let store = store.clone();
    let fixture = provider_native_fixture(store.clone());
    let tenant_id = tenant("runtime-agent-service-v1");
    store
        .register_graph_definition(tenant_id.clone(), fixture.definition.graph().clone())
        .await
        .unwrap();

    let descriptor = fixture.definition.descriptor().clone();
    let admission_policy = capability("agent-service-admission-policy");
    let principal = admission_policy.owner().clone();
    let evidence = JournalPayload::new(
        fixture.input_schema.clone(),
        JournalEventKind::new(AgentAdmissionAuthority::EVIDENCE_KIND).unwrap(),
        BoundedJson::try_from_value(json!({"decision": "allow"})).unwrap(),
    )
    .unwrap();
    let authority = AgentAdmissionAuthority::new(
        principal.clone(),
        descriptor.metadata().required_scopes().clone(),
        admission_policy,
        Digest::sha256(b"agent service admission policy v1"),
        evidence,
    )
    .unwrap();
    let mut budget_fixture: Value = serde_json::from_str(include_str!(
        "../../stateknot-core/tests/fixtures/core-agent-runtime-v1.json"
    ))
    .unwrap();
    budget_fixture["base_budget_layers"][0]["deadline"] = json!("2099-01-01T00:00:00.000000Z");
    let limits =
        serde_json::from_value::<BudgetLimits>(budget_fixture["base_budget_layers"][0].clone())
            .unwrap();
    let budget_layer = AgentAdmissionBudgetLayer::new(
        capability("agent-service-admission-budget"),
        authority.evidence().digest(),
        limits,
    )
    .unwrap();
    let run_policy = capability("agent-service-run-policy");
    let run_grant = AgentServiceRunGrant::new(
        principal.clone(),
        run_policy,
        Digest::sha256(b"agent service run policy v1"),
        Digest::sha256(b"agent service run decision allow"),
    );
    let submission_grant = AgentServiceSubmissionGrant::new(authority, vec![budget_layer]);
    let submission_calls = Arc::new(AtomicUsize::new(0));
    let run_calls = Arc::new(AtomicUsize::new(0));
    let authorizer = Arc::new(StaticAgentServiceAuthorizer {
        submission: submission_grant.clone(),
        run: run_grant.clone(),
        deny_submission: false,
        deny_run_access: false,
        submission_calls: Arc::clone(&submission_calls),
        run_calls: Arc::clone(&run_calls),
    });
    let mut deployments = AgentServiceRegistryBuilder::new();
    deployments
        .register(Arc::new(fixture.definition.clone()))
        .unwrap();
    let deployments = deployments.build();
    let service = AgentServiceV1::new(
        store.clone(),
        fixture.registry.clone(),
        deployments.clone(),
        authorizer,
    )
    .unwrap();
    let caller = AgentServiceCaller::new(tenant_id.clone(), principal.clone());
    let key = AgentSubmissionKey::new("request_runtime_agent_service_v1_01").unwrap();
    let request = AgentRequest::new(
        fixture.input_schema.clone(),
        BoundedJson::try_from_value(json!({"question": "Is this durable?"})).unwrap(),
        BudgetLimits::empty(),
    );
    let agent = descriptor.metadata().identity().clone();

    let admitted = futures_util::future::join_all(
        (0..24).map(|_| service.submit(caller.clone(), &key, &agent, request.clone())),
    )
    .await
    .into_iter()
    .map(Result::unwrap)
    .collect::<Vec<_>>();
    assert_eq!(
        admitted
            .iter()
            .filter(|outcome| matches!(outcome, AgentRunAdmissionOutcome::Committed(_)))
            .count(),
        1
    );
    let run_id = admitted[0].snapshot().provenance().run_id();
    assert!(
        admitted
            .iter()
            .all(|outcome| outcome.snapshot().provenance().run_id() == run_id)
    );
    let admitted = &admitted[0];
    let run_id = admitted.snapshot().provenance().run_id();

    // A retry regenerates provider-native initial IDs, but the service first
    // compares the durable logical request and resolves the original run.
    let retry = service
        .submit(caller.clone(), &key, &agent, request.clone())
        .await
        .unwrap();
    assert!(matches!(retry, AgentRunAdmissionOutcome::Idempotent(_)));
    assert_eq!(retry.snapshot().provenance().run_id(), run_id);
    assert_eq!(
        service
            .load_by_key(caller.clone(), &key)
            .await
            .unwrap()
            .provenance()
            .run_id(),
        run_id
    );

    let ids = AgentCancellationIds::generate();
    let cancelled = service
        .request_cancellation(caller.clone(), run_id, ids)
        .await
        .unwrap();
    assert!(matches!(cancelled, AgentCancellationOutcome::Committed(_)));
    assert_eq!(
        cancelled.snapshot().status(),
        RunStatus::CancellationRequested
    );
    let retry = service
        .request_cancellation(caller.clone(), run_id, ids)
        .await
        .unwrap();
    assert!(matches!(retry, AgentCancellationOutcome::Idempotent(_)));
    assert_eq!(retry.snapshot().status(), RunStatus::CancellationRequested);
    let stored = store
        .load_agent_admission(&tenant_id, run_id)
        .await
        .unwrap();
    let cancellation = stored.run().lifecycle().cancellation_request().unwrap();
    assert_eq!(cancellation.failure().id(), ids.failure_id());
    assert_eq!(
        cancellation.failure().caused_by_event_id(),
        Some(ids.event_id())
    );
    assert!(cancellation.requested_at() >= admitted.snapshot().changed_at());
    assert!(cancellation.requested_at() <= stored.run().journal_head().unwrap().recorded_at());
    assert!(matches!(
        service
            .request_cancellation(
                caller.clone(),
                run_id,
                AgentCancellationIds::new(EventId::generate(), ids.failure_id()),
            )
            .await,
        Err(AgentServiceError::ConflictingCancellation)
    ));
    assert!(matches!(
        service
            .request_cancellation(caller.clone(), run_id, AgentCancellationIds::generate())
            .await,
        Err(AgentServiceError::ConflictingCancellation)
    ));

    let denied = AgentServiceV1::new(
        store.clone(),
        fixture.registry,
        deployments,
        Arc::new(StaticAgentServiceAuthorizer {
            // The denial proof still carries a structurally valid grant, but
            // policy rejects before either run or deployment lookup.
            submission: submission_grant,
            run: run_grant,
            deny_submission: true,
            deny_run_access: true,
            submission_calls: Arc::clone(&submission_calls),
            run_calls: Arc::clone(&run_calls),
        }),
    )
    .unwrap();
    let missing_agent = capability("agent-service-missing-deployment");
    let missing_key = AgentSubmissionKey::new("request_runtime_agent_service_v1_denied").unwrap();
    assert!(matches!(
        denied
            .submit(caller.clone(), &missing_key, &missing_agent, request,)
            .await,
        Err(AgentServiceError::Authorization(
            AgentServiceAuthorizationError::Denied
        ))
    ));
    assert!(matches!(
        denied.load(caller, RunId::generate()).await,
        Err(AgentServiceError::Authorization(
            AgentServiceAuthorizationError::Denied
        ))
    ));
    assert!(submission_calls.load(Ordering::SeqCst) >= 3);
    assert!(run_calls.load(Ordering::SeqCst) >= 5);
    assert_eq!(fixture.model_calls.load(Ordering::SeqCst), 0);
    assert_eq!(fixture.tool_calls.load(Ordering::SeqCst), 0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn durable_agent_admission_facade_validates_and_converges_exact_retries() {
    let _database_test_guard = DATABASE_TEST_MUTEX.lock().await;
    let Some(store) = test_store().await else {
        return;
    };
    let fixture = driver_fixture();
    let tenant_id = tenant("runtime-agent-admission");
    store
        .register_graph_definition(tenant_id.clone(), fixture.graph.clone())
        .await
        .unwrap();
    let facade = DurableAgentAdmission::new(store.clone(), fixture.registry.clone()).unwrap();
    let ids = AgentRunIds::generate();
    let request = durable_admission_request(
        &fixture,
        tenant_id.clone(),
        ids,
        fixture.graph.output_schema().clone(),
        fixture.graph.input_schema().clone(),
    );
    let restored = serde_json::from_value::<DurableAgentAdmissionRequest>(
        serde_json::to_value(&request).unwrap(),
    )
    .unwrap();
    assert_eq!(restored, request);

    let committed = facade.admit(request.clone()).await.unwrap();
    assert!(matches!(
        committed,
        AgentAdmissionCommitOutcome::Committed(_)
    ));
    let retry = facade.admit(restored).await.unwrap();
    assert!(matches!(retry, AgentAdmissionCommitOutcome::Idempotent(_)));
    let stored = retry.stored();
    assert_eq!(stored.run().lifecycle().status(), RunStatus::Active);
    assert_eq!(stored.event().sequence().get(), 1);
    assert_eq!(stored.checkpoint().superstep(), Superstep::INITIAL);
    assert_eq!(
        stored.event().payload().schema().id().as_str(),
        "https://stknot.com/schemas/runtime/agent-admission-event/1.0.0"
    );

    let mismatch_ids = AgentRunIds::generate();
    let mismatch = durable_admission_request(
        &fixture,
        tenant_id.clone(),
        mismatch_ids,
        fixture.graph.input_schema().clone(),
        fixture.graph.input_schema().clone(),
    );
    assert!(matches!(
        facade.admit(mismatch).await,
        Err(DurableAgentAdmissionError::GraphOutputSchemaMismatch)
    ));
    assert!(matches!(
        store.load_run(&tenant_id, mismatch_ids.run_id()).await,
        Err(StoreError::RunNotFound)
    ));

    let rejected_ids = AgentRunIds::generate();
    let rejected = durable_admission_request(
        &fixture,
        tenant_id.clone(),
        rejected_ids,
        fixture.graph.output_schema().clone(),
        fixture.graph.state_schema().clone(),
    );
    assert!(matches!(
        facade.admit(rejected).await,
        Err(DurableAgentAdmissionError::AuthoritySchema {
            source: stateknot_core::GraphSchemaValidationError::Rejected
        })
    ));
    assert!(matches!(
        store.load_run(&tenant_id, rejected_ids.run_id()).await,
        Err(StoreError::RunNotFound)
    ));
    store.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn provider_native_graph_recovers_committed_model_without_redispatch_and_completes_lifecycle()
{
    let _database_test_guard = DATABASE_TEST_MUTEX.lock().await;
    let Some(store) = test_store().await else {
        return;
    };
    Box::pin(qualify_provider_native_with_store(&store, false)).await;
    store.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn provider_native_budget_recovers_prior_model_and_tool_usage_from_postgres() {
    let _database_test_guard = DATABASE_TEST_MUTEX.lock().await;
    let Some(store) = test_store().await else {
        return;
    };
    Box::pin(qualify_provider_native_with_store(&store, true)).await;
    store.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn provider_native_recovered_response_does_not_charge_new_physical_attempt() {
    let _database_test_guard = DATABASE_TEST_MUTEX.lock().await;
    let Some(store) = test_store().await else {
        return;
    };
    let fixture = provider_native_fixture_with_accounting(
        store.clone(),
        true,
        false,
        false,
        None,
        NativeBudgetMode::Durable,
        Arc::new(PricedInvocationAccounting {
            unpriced: false,
            reference: AgentInvocationAccountingReference::new(
                capability("provider-native-priced-accounting"),
                Digest::sha256(b"provider-native model 7 tool 11 USD micros v1"),
            ),
        }),
        1,
    );
    let usage = Box::pin(qualify_provider_native_with_fixture(
        &store, fixture, true, true,
    ))
    .await;
    assert_eq!(
        usage.known_costs().get("USD".parse().unwrap()),
        Some(Money::new("USD".parse().unwrap(), 25))
    );
    store.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn provider_native_recovered_unpriced_response_retains_monetary_blocker() {
    let _database_test_guard = DATABASE_TEST_MUTEX.lock().await;
    let Some(store) = test_store().await else {
        return;
    };
    let fixture = provider_native_fixture_with_accounting(
        store.clone(),
        true,
        false,
        false,
        None,
        NativeBudgetMode::StaticFixture,
        Arc::new(PricedInvocationAccounting {
            unpriced: true,
            reference: AgentInvocationAccountingReference::new(
                capability("provider-native-unpriced-recovery"),
                Digest::sha256(b"provider-native unavailable price v1"),
            ),
        }),
        1,
    );
    let usage = Box::pin(qualify_provider_native_with_fixture(
        &store, fixture, false, false,
    ))
    .await;
    assert_eq!(usage.unpriced_cost_events(), ExecutionCount::new(1));
    store.close().await;
}

#[allow(clippy::too_many_lines)]
async fn qualify_provider_native_with_store(store: &PostgresStore, durable_budget: bool) {
    let store = store.clone();
    let fixture = if durable_budget {
        provider_native_fixture_with_budget(
            store.clone(),
            true,
            false,
            false,
            None,
            NativeBudgetMode::Durable,
        )
    } else {
        provider_native_fixture(store.clone())
    };
    Box::pin(qualify_provider_native_with_fixture(
        &store,
        fixture,
        durable_budget,
        true,
    ))
    .await;
}

#[allow(clippy::too_many_lines)]
async fn qualify_provider_native_with_fixture(
    store: &PostgresStore,
    fixture: ProviderNativeFixture,
    durable_budget: bool,
    priced: bool,
) -> BudgetUsage {
    let tenant_id = tenant(if durable_budget {
        "runtime-provider-native-budget"
    } else {
        "runtime-provider-native-agent"
    });
    let ids = AgentRunIds::generate();
    let run_id = ids.run_id();
    assert!(matches!(
        store
            .register_graph_definition(tenant_id.clone(), fixture.definition.graph().clone())
            .await
            .unwrap(),
        GraphDefinitionRegistrationOutcome::Registered(_)
            | GraphDefinitionRegistrationOutcome::Idempotent(_)
    ));
    let admission = DurableAgentAdmission::new(store.clone(), fixture.registry.clone()).unwrap();
    admission
        .admit(provider_native_admission_request(
            &fixture,
            tenant_id.clone(),
            ids,
        ))
        .await
        .unwrap();
    let initial_checkpoint = store
        .load_current_checkpoint(&tenant_id, run_id)
        .await
        .unwrap()
        .unwrap();
    let initial_activation = NodeActivation::for_ready_root(
        &initial_checkpoint,
        initial_checkpoint
            .ready_nodes()
            .iter()
            .next()
            .unwrap()
            .clone(),
    )
    .unwrap();
    // Bound the first drive to exactly one physical node attempt. The policy
    // retry delay is intentionally short in production, so a slow CI worker
    // may otherwise make the retry due before the driver observes it and
    // legally finish the graph in this same call.
    let first_driver = DurableGraphDriver::new(
        store.clone(),
        fixture.registry.clone(),
        DurableGraphDriverOptions::new(
            GraphReplayLimits::default(),
            2,
            Duration::from_secs(10),
            Duration::from_secs(15 * 60),
            3,
            Duration::from_millis(25),
        )
        .unwrap(),
    )
    .unwrap();

    let first_lease = store
        .claim_lease(&tenant_id, run_id, AttemptId::generate())
        .await
        .unwrap()
        .lease()
        .clone();
    let first = first_driver
        .drive(first_lease.fence().clone(), CancellationSignal::never())
        .await
        .unwrap();
    assert!(
        matches!(
            first.outcome(),
            GraphDriveOutcome::Yielded {
                release: LeaseReleaseOutcome::Released
            }
        ),
        "unexpected first drive outcome: {:?}",
        first.outcome()
    );
    assert_eq!(first.report().durable_events(), 2);
    assert_eq!(fixture.model_calls.load(Ordering::SeqCst), 1);
    assert_eq!(fixture.tool_calls.load(Ordering::SeqCst), 0);
    assert_eq!(fixture.policy_calls.load(Ordering::SeqCst), 1);

    // The first policy evaluation failed only after the model response was
    // durably committed. A later physical node attempt must consume that exact
    // ledger response and must not call the model again for the same turn.
    tokio::time::sleep(Duration::from_millis(250)).await;
    let driver = DurableGraphDriver::new(
        store.clone(),
        fixture.registry.clone(),
        DurableGraphDriverOptions::default(),
    )
    .unwrap();
    let second_lease = store
        .claim_lease(&tenant_id, run_id, AttemptId::generate())
        .await
        .unwrap()
        .lease()
        .clone();
    let second = driver
        .drive(second_lease.fence().clone(), CancellationSignal::never())
        .await
        .unwrap();
    let (outcome, report) = second.into_parts();
    if !priced {
        assert!(matches!(outcome, GraphDriveOutcome::Blocked(_)));
        assert_eq!(fixture.model_calls.load(Ordering::SeqCst), 1);
        assert_eq!(fixture.tool_calls.load(Ordering::SeqCst), 1);
        assert_eq!(fixture.policy_calls.load(Ordering::SeqCst), 2);
        let history = store
            .load_node_attempt_history_page(
                &initial_activation,
                None,
                NodeAttemptHistoryPageSize::new(2).unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(history.records().len(), 2);
        assert!(!history.has_more());
        let original = history.records()[0].completion().unwrap().usage();
        let recovered = history.records()[1].completion().unwrap().usage();
        assert_eq!(recovered, original);
        assert_eq!(recovered.unpriced_cost_events(), ExecutionCount::new(1));
        let run = store.load_run(&tenant_id, run_id).await.unwrap();
        assert_eq!(run.lifecycle().status(), RunStatus::Active);
        assert!(run.lifecycle().terminal_usage().is_none());
        return recovered.clone();
    }
    let handoff = match outcome {
        GraphDriveOutcome::LifecycleBarrierReady(handoff) => handoff,
        other => {
            panic!("provider-native graph must reach its terminal lifecycle barrier: {other:?}")
        }
    };
    assert!(report.node_attempts_completed() >= 3);
    assert_eq!(fixture.model_calls.load(Ordering::SeqCst), 2);
    assert_eq!(fixture.tool_calls.load(Ordering::SeqCst), 1);
    assert_eq!(fixture.policy_calls.load(Ordering::SeqCst), 2);
    assert_eq!(*fixture.transcript_lengths.lock().await, vec![0, 1]);
    if durable_budget {
        assert_eq!(*fixture.remaining_model_turns.lock().await, vec![12, 11]);
    }

    let recovered_attempts = store
        .load_node_attempt_history_page(
            &initial_activation,
            None,
            NodeAttemptHistoryPageSize::new(2).unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(recovered_attempts.records().len(), 2);
    assert!(!recovered_attempts.has_more());
    let failed = recovered_attempts.records()[0].completion().unwrap();
    let recovered = recovered_attempts.records()[1].completion().unwrap();
    assert_eq!(failed.usage().model_attempts(), ExecutionCount::new(1));
    assert_eq!(failed.usage().model_turns(), ExecutionCount::new(1));
    assert_eq!(
        recovered.usage(),
        &BudgetUsage::zero(),
        "reusing an already charged model response performs no new physical I/O"
    );

    let terminal_base = store
        .load_checkpoint(
            &tenant_id,
            run_id,
            handoff.plan().barrier().base_checkpoint().checkpoint_id(),
        )
        .await
        .unwrap();
    let terminal_activation = NodeActivation::for_ready_root(
        &terminal_base,
        terminal_base.ready_nodes().iter().next().unwrap().clone(),
    )
    .unwrap();
    let fresh = store
        .load_node_attempt_history_page(
            &terminal_activation,
            None,
            NodeAttemptHistoryPageSize::new(1).unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(fresh.records().len(), 1);
    assert!(!fresh.has_more());
    let fresh_usage = fresh.records()[0].completion().unwrap().usage();
    assert_eq!(fresh_usage.model_attempts(), ExecutionCount::new(1));
    assert_eq!(fresh_usage.model_turns(), ExecutionCount::new(1));
    assert_eq!(fresh_usage.known_costs(), failed.usage().known_costs());

    let lifecycle = DurableGraphLifecycle::new(
        store.clone(),
        fixture.registry,
        Arc::new(ProviderNativeAgentLifecycleEvidence::new(
            fixture.definition,
            store.clone(),
        )),
        DurableGraphLifecycleOptions::default(),
    )
    .unwrap();
    let committed = lifecycle.commit_barrier(*handoff).await.unwrap();
    assert!(matches!(
        committed,
        GraphBarrierLifecycleOutcome::Succeeded(BarrierCommitOutcome::Committed { .. })
    ));
    let run = store.load_run(&tenant_id, run_id).await.unwrap();
    assert_eq!(run.lifecycle().status(), RunStatus::Succeeded);
    assert!(run.lease().is_none());
    let result = run.lifecycle().result().unwrap();
    assert_eq!(
        result.output().as_value(),
        &json!({"answer": "StateKnot resumed from its durable invocation ledger."})
    );
    assert_eq!(result.usage().model_attempts(), ExecutionCount::new(2));
    assert_eq!(result.usage().model_turns(), ExecutionCount::new(2));
    assert_eq!(result.usage().tool_calls(), ExecutionCount::new(1));
    result.usage().clone()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[allow(clippy::too_many_lines)]
async fn provider_native_graph_reconciles_unknown_tool_without_repeating_business_io() {
    let _database_test_guard = DATABASE_TEST_MUTEX.lock().await;
    let Some(store) = test_store().await else {
        return;
    };
    Box::pin(qualify_provider_native_tool_recovery(
        &store,
        1,
        ToolRecovery::Uninterrupted,
    ))
    .await;
    store.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn provider_native_partial_tool_retry_charges_only_newly_reconciled_usage() {
    let _database_test_guard = DATABASE_TEST_MUTEX.lock().await;
    let Some(store) = test_store().await else {
        return;
    };
    let database_url = std::env::var(DATABASE_URL_ENV).unwrap();
    for recovery in [
        ToolRecovery::Uninterrupted,
        ToolRecovery::ColdAfterReconciliation(&database_url),
    ] {
        Box::pin(qualify_provider_native_tool_recovery(&store, 2, recovery)).await;
    }
    store.close().await;
}

#[derive(Clone, Copy)]
enum ToolRecovery<'a> {
    Uninterrupted,
    ColdAfterReconciliation(&'a str),
}

#[allow(clippy::too_many_lines)]
async fn qualify_provider_native_tool_recovery(
    store: &PostgresStore,
    tool_count: usize,
    recovery: ToolRecovery<'_>,
) {
    let fixture = if tool_count == 1 {
        provider_native_reconciliation_fixture(store.clone())
    } else {
        provider_native_fixture_with_accounting(
            store.clone(),
            false,
            false,
            true,
            None,
            NativeBudgetMode::StaticFixture,
            Arc::new(PricedInvocationAccounting {
                unpriced: false,
                reference: AgentInvocationAccountingReference::new(
                    capability("provider-native-priced-tool-recovery"),
                    Digest::sha256(b"provider-native partial tool recovery USD micros v1"),
                ),
            }),
            tool_count,
        )
    };
    let tenant_id = tenant("runtime-provider-native-reconciliation");
    let ids = AgentRunIds::generate();
    let run_id = ids.run_id();
    store
        .register_graph_definition(tenant_id.clone(), fixture.definition.graph().clone())
        .await
        .unwrap();
    DurableAgentAdmission::new(store.clone(), fixture.registry.clone())
        .unwrap()
        .admit(provider_native_admission_request(
            &fixture,
            tenant_id.clone(),
            ids,
        ))
        .await
        .unwrap();
    let driver = DurableGraphDriver::new(
        store.clone(),
        fixture.registry.clone(),
        DurableGraphDriverOptions::default(),
    )
    .unwrap();

    let first_lease = store
        .claim_lease(&tenant_id, run_id, AttemptId::generate())
        .await
        .unwrap()
        .lease()
        .clone();
    let first = driver
        .drive(first_lease.fence().clone(), CancellationSignal::never())
        .await
        .unwrap();
    assert!(
        matches!(first.outcome(), GraphDriveOutcome::Deferred { .. }),
        "pending reconciliation must become a durable delayed retry: {:?}",
        first.outcome()
    );
    assert_eq!(fixture.model_calls.load(Ordering::SeqCst), 1);
    assert_eq!(fixture.tool_calls.load(Ordering::SeqCst), tool_count);
    assert_eq!(fixture.tool_probes.load(Ordering::SeqCst), 1);
    assert_eq!(fixture.policy_calls.load(Ordering::SeqCst), tool_count);
    assert!(
        store
            .load_run(&tenant_id, run_id)
            .await
            .unwrap()
            .lease()
            .is_none()
    );

    let tool_checkpoint = store
        .load_current_checkpoint(&tenant_id, run_id)
        .await
        .unwrap()
        .unwrap();
    let tool_activation = NodeActivation::for_ready_root(
        &tool_checkpoint,
        tool_checkpoint.ready_nodes().iter().next().unwrap().clone(),
    )
    .unwrap();
    let state = fixture
        .definition
        .restore_state(tool_checkpoint.state())
        .unwrap();
    let ProviderNativeAgentPhase::Tools { plans, .. } = state.phase() else {
        panic!("an unresolved external effect must retain its Tools checkpoint");
    };
    let uncertain = store
        .load_tool_invocation(&tenant_id, run_id, plans.last().unwrap().invocation_id())
        .await
        .unwrap();
    assert!(matches!(
        uncertain.state(),
        ToolInvocationState::Unknown { .. }
    ));
    let prior = store
        .load_node_attempt_history_page(
            &tool_activation,
            None,
            NodeAttemptHistoryPageSize::new(1).unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(prior.records().len(), 1);
    let prior_usage = prior.records()[0].completion().unwrap().usage();
    assert_eq!(
        prior_usage.tool_calls(),
        ExecutionCount::new(u64::try_from(tool_count - 1).unwrap())
    );
    if tool_count == 2 {
        assert_eq!(
            prior_usage.known_costs().get("USD".parse().unwrap()),
            Some(Money::new("USD".parse().unwrap(), 11))
        );
    }
    assert!(
        store
            .load_run(&tenant_id, run_id)
            .await
            .unwrap()
            .lifecycle()
            .terminal_usage()
            .is_none()
    );

    tokio::time::sleep(Duration::from_millis(10_500)).await;
    let second_lease = store
        .claim_lease(&tenant_id, run_id, AttemptId::generate())
        .await
        .unwrap()
        .lease()
        .clone();
    if let ToolRecovery::ColdAfterReconciliation(database_url) = recovery {
        drop(driver);
        Box::pin(
            provider_native_uncompleted_usage::complete_after_interrupted_reconciliation(
                store,
                &fixture,
                &tool_activation,
                plans,
                second_lease.fence(),
                database_url,
            ),
        )
        .await;
        return;
    }
    let second = driver
        .drive(second_lease.fence().clone(), CancellationSignal::never())
        .await
        .unwrap();
    let handoff = match second.into_parts().0 {
        GraphDriveOutcome::LifecycleBarrierReady(handoff) => handoff,
        other => panic!("reconciled provider-native graph must complete: {other:?}"),
    };

    assert_eq!(fixture.model_calls.load(Ordering::SeqCst), 2);
    assert_eq!(fixture.tool_calls.load(Ordering::SeqCst), tool_count);
    assert_eq!(fixture.tool_probes.load(Ordering::SeqCst), 2);
    assert_eq!(fixture.policy_calls.load(Ordering::SeqCst), tool_count);
    assert_eq!(*fixture.transcript_lengths.lock().await, vec![0, 1]);

    let attempts = store
        .load_node_attempt_history_page(
            &tool_activation,
            None,
            NodeAttemptHistoryPageSize::new(2).unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(attempts.records().len(), 2);
    assert!(!attempts.has_more());
    let recovered_usage = attempts.records()[1].completion().unwrap().usage();
    assert_eq!(recovered_usage.tool_calls(), ExecutionCount::new(1));
    assert_eq!(recovered_usage.write_calls(), ExecutionCount::new(1));
    if tool_count == 2 {
        assert_eq!(
            recovered_usage.known_costs().get("USD".parse().unwrap()),
            Some(Money::new("USD".parse().unwrap(), 11))
        );
    }

    let lifecycle = DurableGraphLifecycle::new(
        store.clone(),
        fixture.registry,
        Arc::new(ProviderNativeAgentLifecycleEvidence::new(
            fixture.definition,
            store.clone(),
        )),
        DurableGraphLifecycleOptions::default(),
    )
    .unwrap();
    assert!(matches!(
        lifecycle.commit_barrier(*handoff).await.unwrap(),
        GraphBarrierLifecycleOutcome::Succeeded(BarrierCommitOutcome::Committed { .. })
    ));
    let run = store.load_run(&tenant_id, run_id).await.unwrap();
    assert_eq!(run.lifecycle().status(), RunStatus::Succeeded);
    assert_eq!(
        run.lifecycle().result().unwrap().usage().tool_calls(),
        ExecutionCount::new(u64::try_from(tool_count).unwrap())
    );
    if tool_count == 2 {
        assert_eq!(
            run.lifecycle()
                .result()
                .unwrap()
                .usage()
                .known_costs()
                .get("USD".parse().unwrap()),
            Some(Money::new("USD".parse().unwrap(), 36))
        );
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[allow(clippy::too_many_lines)]
async fn provider_native_higher_fence_wins_stale_policy_race_without_external_redispatch() {
    let _database_test_guard = DATABASE_TEST_MUTEX.lock().await;
    let Some(store) = test_store().await else {
        return;
    };
    let fixture = provider_native_stale_race_fixture(store.clone());
    let pause = fixture.policy_pause.clone().unwrap();
    let tenant_id = tenant("runtime-provider-native-stale-race");
    let ids = AgentRunIds::generate();
    let run_id = ids.run_id();
    store
        .register_graph_definition(tenant_id.clone(), fixture.definition.graph().clone())
        .await
        .unwrap();
    DurableAgentAdmission::new(store.clone(), fixture.registry.clone())
        .unwrap()
        .admit(provider_native_admission_request(
            &fixture,
            tenant_id.clone(),
            ids,
        ))
        .await
        .unwrap();
    let first_lease = store
        .claim_lease(&tenant_id, run_id, AttemptId::generate())
        .await
        .unwrap()
        .lease()
        .clone();
    let driver = DurableGraphDriver::new(
        store.clone(),
        fixture.registry.clone(),
        DurableGraphDriverOptions::default(),
    )
    .unwrap();
    let first_driver = driver.clone();
    let first_fence = first_lease.fence().clone();
    let first = tokio::spawn(async move {
        first_driver
            .drive(first_fence, CancellationSignal::never())
            .await
    });
    tokio::time::timeout(Duration::from_secs(10), pause.entered.notified())
        .await
        .expect("the old worker must pause after committing its first model response");
    assert_eq!(fixture.model_calls.load(Ordering::SeqCst), 1);
    assert_eq!(fixture.tool_calls.load(Ordering::SeqCst), 0);

    let successor = store
        .supersede_lease(&tenant_id, run_id, AttemptId::generate())
        .await
        .unwrap()
        .lease()
        .clone();
    let recovered = driver
        .drive(successor.fence().clone(), CancellationSignal::never())
        .await
        .expect("the higher fence must recover the committed model response");
    let handoff = match recovered.into_parts().0 {
        GraphDriveOutcome::LifecycleBarrierReady(handoff) => handoff,
        other => panic!("the higher fence must finish the provider-native graph: {other:?}"),
    };
    assert_eq!(fixture.model_calls.load(Ordering::SeqCst), 2);
    assert_eq!(fixture.tool_calls.load(Ordering::SeqCst), 1);
    assert_eq!(*fixture.transcript_lengths.lock().await, vec![0, 1]);

    pause.release.notify_one();
    let stale = tokio::time::timeout(Duration::from_secs(10), first)
        .await
        .expect("the stale worker must stop after its policy call is released")
        .expect("the stale worker task must not panic");
    assert!(
        stale.is_err(),
        "the old fence must not commit a competing node result"
    );
    assert_eq!(fixture.model_calls.load(Ordering::SeqCst), 2);
    assert_eq!(fixture.tool_calls.load(Ordering::SeqCst), 1);
    assert_eq!(fixture.policy_calls.load(Ordering::SeqCst), 2);

    let lifecycle = DurableGraphLifecycle::new(
        store.clone(),
        fixture.registry,
        Arc::new(ProviderNativeAgentLifecycleEvidence::new(
            fixture.definition,
            store.clone(),
        )),
        DurableGraphLifecycleOptions::default(),
    )
    .unwrap();
    assert!(matches!(
        lifecycle.commit_barrier(*handoff).await.unwrap(),
        GraphBarrierLifecycleOutcome::Succeeded(BarrierCommitOutcome::Committed { .. })
    ));
    assert_eq!(
        store
            .load_run(&tenant_id, run_id)
            .await
            .unwrap()
            .lifecycle()
            .status(),
        RunStatus::Succeeded
    );
    store.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[allow(clippy::too_many_lines)]
async fn provider_native_cancellation_recovers_exact_usage_and_replays_confirmation() {
    let _database_test_guard = DATABASE_TEST_MUTEX.lock().await;
    let Some(store) = test_store().await else {
        return;
    };
    let fixture = provider_native_stale_race_fixture(store.clone());
    let pause = fixture.policy_pause.clone().unwrap();
    let tenant_id = tenant("runtime-provider-native-cancellation");
    let ids = AgentRunIds::generate();
    let run_id = ids.run_id();
    store
        .register_graph_definition(tenant_id.clone(), fixture.definition.graph().clone())
        .await
        .unwrap();
    DurableAgentAdmission::new(store.clone(), fixture.registry.clone())
        .unwrap()
        .admit(provider_native_admission_request(
            &fixture,
            tenant_id.clone(),
            ids,
        ))
        .await
        .unwrap();
    let facade = DurableAgentRuns::new(store.clone(), fixture.registry.clone()).unwrap();
    let lease = store
        .claim_lease(&tenant_id, run_id, AttemptId::generate())
        .await
        .unwrap()
        .lease()
        .clone();
    let driver_options = DurableGraphDriverOptions::default()
        .with_cancellation_timing(Duration::from_millis(25), Duration::from_millis(100))
        .unwrap();
    let driver =
        DurableGraphDriver::new(store.clone(), fixture.registry.clone(), driver_options).unwrap();
    let driver_task = tokio::spawn({
        let driver = driver.clone();
        let fence = lease.fence().clone();
        async move { driver.drive(fence, CancellationSignal::never()).await }
    });

    tokio::time::timeout(Duration::from_secs(10), pause.entered.notified())
        .await
        .expect("policy must pause after the first model response is durable");
    assert_eq!(fixture.model_calls.load(Ordering::SeqCst), 1);
    assert_eq!(fixture.tool_calls.load(Ordering::SeqCst), 0);
    let live = store.load_run(&tenant_id, run_id).await.unwrap();
    let failure = Failure::new(
        FailureId::generate(),
        FailureCategory::Cancelled,
        FailureCode::new("runtime.provider_native.cancelled").unwrap(),
        FailureOrigin::new("stateknot.runtime.integration").unwrap(),
        FailureMessage::new("Provider-native execution was cancelled safely.").unwrap(),
        RetryAdvice::Never,
    )
    .unwrap();
    let failure_id = failure.id();
    let request = RunCancellationRequest::new(failure, live.lifecycle().changed_at()).unwrap();
    store
        .append_control_plane(
            JournalAppend::new(
                JournalExpectation::exact(live.journal_head().unwrap().clone()),
                JournalEventIntent::control_plane(
                    tenant_id.clone(),
                    run_id,
                    EventId::generate(),
                    test_payload(),
                )
                .unwrap(),
            )
            .unwrap(),
            RunProjection::transition(
                live.lifecycle().revision(),
                RunTransition::RequestCancellation { request },
            ),
        )
        .await
        .unwrap();

    let drive_result = tokio::time::timeout(Duration::from_secs(10), driver_task)
        .await
        .expect("driver must observe durable cancellation within its bounded cadence")
        .expect("driver task must not panic")
        .unwrap();
    let handoff = match drive_result.into_parts().0 {
        GraphDriveOutcome::CancellationRequested(handoff) => handoff,
        other => panic!("durable cancellation must reach lifecycle handoff: {other:?}"),
    };
    assert_eq!(handoff.failure_id(), failure_id);
    assert_eq!(fixture.model_calls.load(Ordering::SeqCst), 1);
    assert_eq!(fixture.tool_calls.load(Ordering::SeqCst), 0);
    assert_eq!(fixture.policy_calls.load(Ordering::SeqCst), 1);

    let lifecycle = DurableGraphLifecycle::new(
        store.clone(),
        fixture.registry,
        Arc::new(ProviderNativeAgentLifecycleEvidence::new(
            fixture.definition,
            store.clone(),
        )),
        DurableGraphLifecycleOptions::default(),
    )
    .unwrap();
    let committed = lifecycle
        .confirm_cancellation((*handoff).clone())
        .await
        .unwrap();
    let committed_event_id = match committed {
        GraphBarrierLifecycleOutcome::Cancelled(
            stateknot_store_postgres::AppendOutcome::Committed(event),
        ) => {
            assert_eq!(
                event.payload().schema().id().as_str(),
                "https://stknot.com/schemas/runtime/agent-cancellation-event/1.0.0"
            );
            event.event_id()
        }
        other => panic!("first cancellation confirmation must commit: {other:?}"),
    };
    assert!(matches!(
        lifecycle.confirm_cancellation(*handoff).await.unwrap(),
        GraphBarrierLifecycleOutcome::Cancelled(
            stateknot_store_postgres::AppendOutcome::Idempotent(_)
        )
    ));

    let run = store.load_run(&tenant_id, run_id).await.unwrap();
    assert_eq!(run.lifecycle().status(), RunStatus::Cancelled);
    assert!(run.lease().is_none());
    assert_eq!(run.journal_head().unwrap().event_id(), committed_event_id);
    let usage = run.lifecycle().terminal_usage().unwrap();
    assert_eq!(usage.model_attempts(), ExecutionCount::new(1));
    assert_eq!(usage.model_turns(), ExecutionCount::new(1));
    assert_eq!(usage.tool_calls(), ExecutionCount::ZERO);
    let public = facade.load(&tenant_id, run_id).await.unwrap();
    assert!(matches!(
        public.outcome(),
        Some(AgentRunTerminalOutcome::Cancelled { failure, usage, .. })
            if failure.id() == failure_id
                && usage.model_attempts() == ExecutionCount::new(1)
                && usage.tool_calls() == ExecutionCount::ZERO
    ));
    pause.release.notify_one();
    store.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[allow(clippy::too_many_lines)]
async fn agent_loop_confirms_preexecution_cancellation_without_provider_dispatch() {
    let _database_test_guard = DATABASE_TEST_MUTEX.lock().await;
    let Some(store) = test_store().await else {
        return;
    };
    let fixture = provider_native_fixture(store.clone());
    let tenant_id = tenant("runtime-agent-loop-preexecution-cancellation");
    let ids = AgentRunIds::generate();
    let run_id = ids.run_id();
    store
        .register_graph_definition(tenant_id.clone(), fixture.definition.graph().clone())
        .await
        .unwrap();
    let admitted = DurableAgentAdmission::new(store.clone(), fixture.registry.clone())
        .unwrap()
        .admit(provider_native_admission_request(
            &fixture,
            tenant_id.clone(),
            ids,
        ))
        .await
        .unwrap();
    let failure = Failure::new(
        FailureId::generate(),
        FailureCategory::Cancelled,
        FailureCode::new("runtime.provider_native.preexecution_cancelled").unwrap(),
        FailureOrigin::new("stateknot.runtime.integration").unwrap(),
        FailureMessage::new("Provider-native execution was cancelled before dispatch.").unwrap(),
        RetryAdvice::Never,
    )
    .unwrap();
    let request =
        RunCancellationRequest::new(failure, admitted.stored().run().lifecycle().changed_at())
            .unwrap();
    store
        .append_control_plane(
            JournalAppend::new(
                JournalExpectation::exact(admitted.stored().event().head()),
                JournalEventIntent::control_plane(
                    tenant_id.clone(),
                    run_id,
                    EventId::generate(),
                    test_payload(),
                )
                .unwrap(),
            )
            .unwrap(),
            RunProjection::transition(
                admitted.stored().run().lifecycle().revision(),
                RunTransition::RequestCancellation { request },
            ),
        )
        .await
        .unwrap();
    let lease = store
        .claim_lease(&tenant_id, run_id, AttemptId::generate())
        .await
        .unwrap()
        .lease()
        .clone();
    let agent_loop = DurableAgentLoop::new(
        store.clone(),
        fixture.registry,
        Arc::new(ProviderNativeAgentLifecycleEvidence::new(
            fixture.definition,
            store.clone(),
        )),
        DurableGraphDriverOptions::default(),
        DurableGraphLifecycleOptions::default(),
    )
    .unwrap();
    let result = agent_loop
        .run(lease.fence().clone(), CancellationSignal::never())
        .await
        .unwrap();
    assert!(matches!(
        result.outcome(),
        AgentLoopOutcome::CancellationConfirmed(
            stateknot_store_postgres::AppendOutcome::Committed(_)
        )
    ));
    assert_eq!(fixture.model_calls.load(Ordering::SeqCst), 0);
    assert_eq!(fixture.tool_calls.load(Ordering::SeqCst), 0);
    let run = store.load_run(&tenant_id, run_id).await.unwrap();
    assert_eq!(run.lifecycle().status(), RunStatus::Cancelled);
    assert_eq!(run.lifecycle().terminal_usage(), Some(&BudgetUsage::zero()));
    assert!(run.lease().is_none());
    store.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[allow(clippy::too_many_lines)]
async fn cancellation_evidence_unavailability_fails_closed_without_zero_usage() {
    let _database_test_guard = DATABASE_TEST_MUTEX.lock().await;
    let Some(store) = test_store().await else {
        return;
    };
    let fixture = provider_native_fixture(store.clone());
    let tenant_id = tenant("runtime-cancellation-evidence-unavailable");
    let ids = AgentRunIds::generate();
    let run_id = ids.run_id();
    store
        .register_graph_definition(tenant_id.clone(), fixture.definition.graph().clone())
        .await
        .unwrap();
    let admitted = DurableAgentAdmission::new(store.clone(), fixture.registry.clone())
        .unwrap()
        .admit(provider_native_admission_request(
            &fixture,
            tenant_id.clone(),
            ids,
        ))
        .await
        .unwrap();
    let failure = Failure::new(
        FailureId::generate(),
        FailureCategory::Cancelled,
        FailureCode::new("runtime.cancellation.evidence_unavailable").unwrap(),
        FailureOrigin::new("stateknot.runtime.integration").unwrap(),
        FailureMessage::new("Cancellation evidence is temporarily unavailable.").unwrap(),
        RetryAdvice::Never,
    )
    .unwrap();
    let request =
        RunCancellationRequest::new(failure, admitted.stored().run().lifecycle().changed_at())
            .unwrap();
    store
        .append_control_plane(
            JournalAppend::new(
                JournalExpectation::exact(admitted.stored().event().head()),
                JournalEventIntent::control_plane(
                    tenant_id.clone(),
                    run_id,
                    EventId::generate(),
                    test_payload(),
                )
                .unwrap(),
            )
            .unwrap(),
            RunProjection::transition(
                admitted.stored().run().lifecycle().revision(),
                RunTransition::RequestCancellation { request },
            ),
        )
        .await
        .unwrap();
    let lease = store
        .claim_lease(&tenant_id, run_id, AttemptId::generate())
        .await
        .unwrap()
        .lease()
        .clone();
    let agent_loop = DurableAgentLoop::new(
        store.clone(),
        fixture.registry,
        Arc::new(UnavailableLifecycleEvidence),
        DurableGraphDriverOptions::default(),
        DurableGraphLifecycleOptions::default(),
    )
    .unwrap();
    assert!(matches!(
        agent_loop
            .run(lease.fence().clone(), CancellationSignal::never())
            .await,
        Err(AgentLoopError::Lifecycle { .. })
    ));
    assert_eq!(fixture.model_calls.load(Ordering::SeqCst), 0);
    assert_eq!(fixture.tool_calls.load(Ordering::SeqCst), 0);
    let run = store.load_run(&tenant_id, run_id).await.unwrap();
    assert_eq!(run.lifecycle().status(), RunStatus::CancellationRequested);
    assert!(run.lifecycle().terminal_usage().is_none());
    assert!(run.lease().is_none());
    store.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[allow(clippy::too_many_lines)]
async fn provider_native_graph_continues_after_known_failed_tool_and_binds_terminal_revision() {
    let _database_test_guard = DATABASE_TEST_MUTEX.lock().await;
    let Some(store) = test_store().await else {
        return;
    };
    let fixture = provider_native_failed_tool_fixture(store.clone());
    let tenant_id = tenant("runtime-provider-native-failed-tool");
    let ids = AgentRunIds::generate();
    let run_id = ids.run_id();
    store
        .register_graph_definition(tenant_id.clone(), fixture.definition.graph().clone())
        .await
        .unwrap();
    DurableAgentAdmission::new(store.clone(), fixture.registry.clone())
        .unwrap()
        .admit(provider_native_admission_request(
            &fixture,
            tenant_id.clone(),
            ids,
        ))
        .await
        .unwrap();
    let lease = store
        .claim_lease(&tenant_id, run_id, AttemptId::generate())
        .await
        .unwrap()
        .lease()
        .clone();
    let driver = DurableGraphDriver::new(
        store.clone(),
        fixture.registry.clone(),
        DurableGraphDriverOptions::default(),
    )
    .unwrap();
    let drive_result = driver
        .drive(lease.fence().clone(), CancellationSignal::never())
        .await
        .unwrap();
    let handoff = match drive_result.into_parts().0 {
        GraphDriveOutcome::LifecycleBarrierReady(handoff) => handoff,
        other => panic!("failed tool must remain a consumable transcript outcome: {other:?}"),
    };
    assert_eq!(fixture.model_calls.load(Ordering::SeqCst), 2);
    assert_eq!(fixture.tool_calls.load(Ordering::SeqCst), 1);
    assert_eq!(fixture.policy_calls.load(Ordering::SeqCst), 1);
    assert_eq!(fixture.failed_outcomes.load(Ordering::SeqCst), 1);
    assert_eq!(*fixture.transcript_lengths.lock().await, vec![0, 1]);

    let lifecycle = DurableGraphLifecycle::new(
        store.clone(),
        fixture.registry,
        Arc::new(ProviderNativeAgentLifecycleEvidence::new(
            fixture.definition,
            store.clone(),
        )),
        DurableGraphLifecycleOptions::default(),
    )
    .unwrap();
    assert!(matches!(
        lifecycle.commit_barrier(*handoff).await.unwrap(),
        GraphBarrierLifecycleOutcome::Succeeded(BarrierCommitOutcome::Committed { .. })
    ));
    let run = store.load_run(&tenant_id, run_id).await.unwrap();
    let result = run.lifecycle().result().unwrap();
    assert_eq!(run.lifecycle().status(), RunStatus::Succeeded);
    assert_eq!(result.usage().model_attempts(), ExecutionCount::new(2));
    assert_eq!(result.usage().tool_calls(), ExecutionCount::new(1));
    store.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[allow(clippy::too_many_lines)]
async fn public_agent_run_facade_revalidates_active_and_successful_snapshots() {
    let _database_test_guard = DATABASE_TEST_MUTEX.lock().await;
    let Some(store) = test_store().await else {
        return;
    };
    let fixture = driver_fixture();
    let tenant_id = tenant("runtime-public-agent-run");
    store
        .register_graph_definition(tenant_id.clone(), fixture.graph.clone())
        .await
        .unwrap();
    let ids = AgentRunIds::generate();
    let request = durable_admission_request(
        &fixture,
        tenant_id.clone(),
        ids,
        fixture.graph.output_schema().clone(),
        fixture.graph.input_schema().clone(),
    );
    let intent = request.intent();
    let usage = BudgetUsage::builder()
        .model_attempts(ExecutionCount::new(1))
        .model_turns(ExecutionCount::new(1))
        .input_bytes(ByteCount::new(1_024))
        .output_bytes(ByteCount::new(1_024))
        .known_costs(KnownCosts::empty())
        .build()
        .unwrap();
    let terminal = GraphTerminalEvidence::new(
        intent.descriptor().clone(),
        intent.request().clone(),
        intent.budget().clone(),
        AgentArtifacts::empty(),
        usage,
    );
    let facade = DurableAgentRuns::new(store.clone(), fixture.registry.clone()).unwrap();
    let key = AgentSubmissionKey::new("request_runtime_public_agent_run_01").unwrap();

    let admitted = facade.submit(&key, request.clone()).await.unwrap();
    assert!(matches!(admitted, AgentRunAdmissionOutcome::Committed(_)));
    let active = admitted.snapshot();
    assert_eq!(active.provenance().run_id(), ids.run_id());
    assert_eq!(active.status(), RunStatus::Active);
    assert_eq!(active.revision().get(), 1);
    assert!(active.outcome().is_none());
    assert!(!active.is_quarantined());
    let retry_request = durable_admission_request(
        &fixture,
        tenant_id.clone(),
        AgentRunIds::generate(),
        fixture.graph.output_schema().clone(),
        fixture.graph.input_schema().clone(),
    );
    let retry = facade.submit(&key, retry_request.clone()).await.unwrap();
    assert!(matches!(retry, AgentRunAdmissionOutcome::Idempotent(_)));
    assert_eq!(retry.snapshot().provenance().run_id(), ids.run_id());
    assert_eq!(
        facade
            .load_by_key(&tenant_id, &key)
            .await
            .unwrap()
            .provenance()
            .run_id(),
        ids.run_id()
    );

    let conflicting_request = DurableAgentAdmissionRequest::new(
        tenant_id.clone(),
        AgentRunIds::generate(),
        retry_request.intent().descriptor().clone(),
        AgentRequest::new(
            fixture.graph.input_schema().clone(),
            BoundedJson::try_from_value(json!({"request": false})).unwrap(),
            BudgetLimits::empty(),
        ),
        retry_request.intent().budget_layers().iter().cloned(),
        retry_request.intent().graph().clone(),
        retry_request.intent().authority().clone(),
        retry_request.initial_state().clone(),
    )
    .unwrap();
    assert!(matches!(
        facade.submit(&key, conflicting_request).await,
        Err(DurableAgentRunsError::Admission(
            DurableAgentAdmissionError::Store(StoreError::AgentSubmissionConflict)
        ))
    ));

    let lease = store
        .claim_lease(&tenant_id, ids.run_id(), AttemptId::generate())
        .await
        .unwrap()
        .lease()
        .clone();
    let agent_loop = DurableAgentLoop::new(
        store.clone(),
        fixture.registry,
        Arc::new(StaticLifecycleEvidence {
            terminal,
            failure: None,
        }),
        DurableGraphDriverOptions::default(),
        DurableGraphLifecycleOptions::default(),
    )
    .unwrap();
    let driven = agent_loop
        .run(lease.fence().clone(), CancellationSignal::never())
        .await
        .unwrap();
    assert!(matches!(
        driven.outcome(),
        AgentLoopOutcome::Succeeded(BarrierCommitOutcome::Committed { .. })
    ));

    let succeeded = facade.load(&tenant_id, ids.run_id()).await.unwrap();
    assert_eq!(succeeded.status(), RunStatus::Succeeded);
    let result = match succeeded.outcome().unwrap() {
        AgentRunTerminalOutcome::Succeeded { result } => result,
        outcome => panic!("expected a successful public result, got {outcome:?}"),
    };
    assert_eq!(result.output().as_value(), &json!({"ok": true}));
    assert_eq!(result.provenance(), succeeded.provenance());
    let succeeded_by_key = facade.load_by_key(&tenant_id, &key).await.unwrap();
    assert_eq!(succeeded_by_key.status(), RunStatus::Succeeded);
    assert_eq!(succeeded_by_key.revision(), succeeded.revision());
    assert!(matches!(
        succeeded_by_key.outcome(),
        Some(AgentRunTerminalOutcome::Succeeded { .. })
    ));

    let wire = serde_json::to_value(&succeeded).unwrap();
    let restored = serde_json::from_value::<stateknot_runtime::AgentRunSnapshot>(wire).unwrap();
    assert_eq!(restored.status(), RunStatus::Succeeded);
    assert!(matches!(
        restored.outcome(),
        Some(AgentRunTerminalOutcome::Succeeded { .. })
    ));
    let mut impossible = serde_json::to_value(&restored).unwrap();
    impossible["status"] = serde_json::to_value(RunStatus::Active).unwrap();
    assert!(serde_json::from_value::<stateknot_runtime::AgentRunSnapshot>(impossible).is_err());
    let mut incomplete = serde_json::to_value(&restored).unwrap();
    incomplete.as_object_mut().unwrap().remove("outcome");
    assert!(serde_json::from_value::<stateknot_runtime::AgentRunSnapshot>(incomplete).is_err());
    store.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[allow(clippy::too_many_lines)]
async fn public_agent_run_facade_exposes_only_confirmed_cancellation_as_terminal() {
    let _database_test_guard = DATABASE_TEST_MUTEX.lock().await;
    let Some(store) = test_store().await else {
        return;
    };
    let fixture = driver_fixture();
    let tenant_id = tenant("runtime-public-agent-cancelled");
    store
        .register_graph_definition(tenant_id.clone(), fixture.graph.clone())
        .await
        .unwrap();
    let facade = DurableAgentRuns::new(store.clone(), fixture.registry.clone()).unwrap();
    let ids = AgentRunIds::generate();
    let run_id = ids.run_id();
    let key = AgentSubmissionKey::new("request_runtime_public_cancelled_01").unwrap();
    facade
        .submit(
            &key,
            durable_admission_request(
                &fixture,
                tenant_id.clone(),
                ids,
                fixture.graph.output_schema().clone(),
                fixture.graph.input_schema().clone(),
            ),
        )
        .await
        .unwrap();

    let admitted = store
        .load_agent_admission(&tenant_id, run_id)
        .await
        .unwrap();
    let cancellation_failure = Failure::new(
        FailureId::generate(),
        FailureCategory::Cancelled,
        FailureCode::new("runtime.public_cancelled").unwrap(),
        FailureOrigin::new("stateknot.runtime.integration").unwrap(),
        FailureMessage::new("The public Agent run was cancelled safely.").unwrap(),
        RetryAdvice::Never,
    )
    .unwrap();
    let cancellation_failure_id = cancellation_failure.id();
    let cancellation = RunCancellationRequest::new(
        cancellation_failure,
        admitted.run().lifecycle().changed_at(),
    )
    .unwrap();
    let requested = store
        .append_control_plane(
            JournalAppend::new(
                JournalExpectation::exact(admitted.event().head()),
                JournalEventIntent::control_plane(
                    tenant_id.clone(),
                    run_id,
                    EventId::generate(),
                    test_payload(),
                )
                .unwrap(),
            )
            .unwrap(),
            RunProjection::transition(
                admitted.run().lifecycle().revision(),
                RunTransition::RequestCancellation {
                    request: cancellation,
                },
            ),
        )
        .await
        .unwrap();
    let cancelling = facade.load_by_key(&tenant_id, &key).await.unwrap();
    assert_eq!(cancelling.status(), RunStatus::CancellationRequested);
    assert!(cancelling.outcome().is_none());

    let requested_run = store.load_run(&tenant_id, run_id).await.unwrap();
    store
        .append_control_plane(
            JournalAppend::new(
                JournalExpectation::exact(requested.event().head()),
                JournalEventIntent::control_plane(
                    tenant_id.clone(),
                    run_id,
                    EventId::generate(),
                    test_payload(),
                )
                .unwrap(),
            )
            .unwrap(),
            RunProjection::transition(
                requested_run.lifecycle().revision(),
                RunTransition::ConfirmCancellation {
                    completed_at: requested.event().recorded_at(),
                    usage: BudgetUsage::zero(),
                },
            ),
        )
        .await
        .unwrap();

    let cancelled = facade.load(&tenant_id, run_id).await.unwrap();
    assert_eq!(cancelled.status(), RunStatus::Cancelled);
    let AgentRunTerminalOutcome::Cancelled {
        failure,
        completed_at,
        usage,
    } = cancelled.outcome().unwrap()
    else {
        panic!("expected a cancelled public outcome")
    };
    assert_eq!(failure.id(), cancellation_failure_id);
    assert_eq!(failure.category(), FailureCategory::Cancelled);
    assert_eq!(failure.retry_advice(), RetryAdvice::Never);
    assert_eq!(*completed_at, cancelled.changed_at());
    assert_eq!(usage, &BudgetUsage::zero());
    store.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[allow(clippy::too_many_lines)]
async fn model_executor_rebinds_terminal_evidence_after_lease_takeover_without_redispatch() {
    let _database_test_guard = DATABASE_TEST_MUTEX.lock().await;
    let Some(store) = test_store().await else {
        return;
    };
    let fixture = driver_fixture();
    let tenant_id = tenant("runtime-model-executor");
    let run_id = RunId::generate();
    let checkpoint = start_run(&store, &fixture.graph, tenant_id.clone(), run_id).await;
    let lease = store
        .claim_lease(&tenant_id, run_id, AttemptId::generate())
        .await
        .unwrap()
        .lease()
        .clone();
    let descriptor = model_descriptor();
    let request = model_request();
    let invocation_id = InvocationId::generate();
    let intent = ModelInvocationIntent::new(
        invocation_activation(checkpoint.checkpoint()),
        invocation_id,
        descriptor.clone(),
        request,
    )
    .unwrap();
    let prepared = store
        .prepare_model_invocation(
            worker_append(
                tenant_id.clone(),
                run_id,
                EventId::generate(),
                checkpoint.event().head(),
                lease.fence().clone(),
            ),
            intent,
        )
        .await
        .unwrap();

    let calls = Arc::new(AtomicUsize::new(0));
    let budget_calls = Arc::new(AtomicUsize::new(0));
    let replacement_fence = Arc::new(tokio::sync::Mutex::new(None));
    let mut models = ModelProviderRegistryBuilder::new();
    models
        .register(Arc::new(LeaseRotatingModel {
            descriptor,
            store: store.clone(),
            calls: Arc::clone(&calls),
            replacement_fence: Arc::clone(&replacement_fence),
        }))
        .unwrap();
    let executor = DurableInvocationExecutor::new(
        store.clone(),
        invocation_schema_registry(),
        models.build(),
        ToolProviderRegistryBuilder::new().build(),
        Arc::new(OneShotInvocationBudget {
            resolved: invocation_budget(),
            calls: Arc::clone(&budget_calls),
        }),
        DurableInvocationExecutorOptions::default(),
    )
    .unwrap();
    let handoff = ModelAttemptHandoff::new(
        lease.fence().clone(),
        prepared.invocation().clone(),
        AttemptId::generate(),
        InvocationAttemptEventIds::generate(),
        CancellationSignal::never(),
        None,
    )
    .unwrap();

    let terminal_error = match executor.execute_model(handoff.clone()).await {
        Err(ModelAttemptExecutionError::Terminal(error)) => error,
        outcome => panic!("lease takeover must retain terminal model evidence: {outcome:?}"),
    };
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    let new_fence = replacement_fence
        .lock()
        .await
        .take()
        .expect("provider must publish the replacement fence");
    assert_ne!(new_fence.epoch(), lease.fence().epoch());
    let recovery = terminal_error
        .into_recovery()
        .rebind_fence(new_fence)
        .unwrap();
    assert_eq!(recovery.kind(), ModelAttemptTerminalKind::Response);
    let committed = executor.commit_model_terminal(recovery).await.unwrap();
    assert!(matches!(
        committed,
        ModelAttemptOutcome::Dispatched {
            terminal: ModelAttemptTerminalKind::Response,
            ..
        }
    ));
    assert_eq!(
        store
            .load_model_invocation(&tenant_id, run_id, invocation_id)
            .await
            .unwrap()
            .status(),
        ModelInvocationStatus::Committed
    );

    assert!(matches!(
        executor.execute_model(handoff).await.unwrap(),
        ModelAttemptOutcome::Recovered { .. }
    ));
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    assert_eq!(budget_calls.load(Ordering::SeqCst), 1);
    store.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[allow(clippy::too_many_lines)]
async fn model_executor_commits_real_terminal_evidence_after_cancellation_advances_journal() {
    let _database_test_guard = DATABASE_TEST_MUTEX.lock().await;
    let Some(store) = test_store().await else {
        return;
    };
    let fixture = driver_fixture();
    let tenant_id = tenant("runtime-model-cancellation-race");
    let run_id = RunId::generate();
    let checkpoint = start_run(&store, &fixture.graph, tenant_id.clone(), run_id).await;
    let lease = store
        .claim_lease(&tenant_id, run_id, AttemptId::generate())
        .await
        .unwrap()
        .lease()
        .clone();
    let descriptor = model_descriptor();
    let invocation_id = InvocationId::generate();
    let prepared = store
        .prepare_model_invocation(
            worker_append(
                tenant_id.clone(),
                run_id,
                EventId::generate(),
                checkpoint.event().head(),
                lease.fence().clone(),
            ),
            ModelInvocationIntent::new(
                invocation_activation(checkpoint.checkpoint()),
                invocation_id,
                descriptor.clone(),
                model_request(),
            )
            .unwrap(),
        )
        .await
        .unwrap();
    let calls = Arc::new(AtomicUsize::new(0));
    let mut models = ModelProviderRegistryBuilder::new();
    models
        .register(Arc::new(CancellingModel {
            descriptor,
            store: store.clone(),
            calls: Arc::clone(&calls),
        }))
        .unwrap();
    let executor = DurableInvocationExecutor::new(
        store.clone(),
        invocation_schema_registry(),
        models.build(),
        ToolProviderRegistryBuilder::new().build(),
        Arc::new(StaticInvocationBudget {
            resolved: invocation_budget(),
        }),
        DurableInvocationExecutorOptions::default(),
    )
    .unwrap();
    let handoff = ModelAttemptHandoff::new(
        lease.fence().clone(),
        prepared.invocation().clone(),
        AttemptId::generate(),
        InvocationAttemptEventIds::generate(),
        CancellationSignal::never(),
        None,
    )
    .unwrap();
    assert!(matches!(
        executor.execute_model(handoff.clone()).await.unwrap(),
        ModelAttemptOutcome::Dispatched {
            terminal: ModelAttemptTerminalKind::Response,
            ..
        }
    ));
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    assert_eq!(
        store
            .load_model_invocation(&tenant_id, run_id, invocation_id)
            .await
            .unwrap()
            .status(),
        ModelInvocationStatus::Committed
    );
    let run = store.load_run(&tenant_id, run_id).await.unwrap();
    assert_eq!(run.lifecycle().status(), RunStatus::CancellationRequested);
    assert_eq!(run.journal_head().unwrap().sequence().get(), 5);
    assert!(matches!(
        executor.execute_model(handoff).await.unwrap(),
        ModelAttemptOutcome::Recovered { .. }
    ));
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    store.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[allow(clippy::too_many_lines)]
async fn streaming_model_executor_validates_emits_accumulates_and_deduplicates() {
    let _database_test_guard = DATABASE_TEST_MUTEX.lock().await;
    let Some(store) = test_store().await else {
        return;
    };
    let fixture = driver_fixture();
    let tenant_id = tenant("runtime-streaming-model");
    let run_id = RunId::generate();
    let checkpoint = start_run(&store, &fixture.graph, tenant_id.clone(), run_id).await;
    let lease = store
        .claim_lease(&tenant_id, run_id, AttemptId::generate())
        .await
        .unwrap()
        .lease()
        .clone();
    let descriptor = model_descriptor();
    let invocation_id = InvocationId::generate();
    let intent = ModelInvocationIntent::new(
        invocation_activation(checkpoint.checkpoint()),
        invocation_id,
        descriptor.clone(),
        streaming_model_request(),
    )
    .unwrap();
    let prepared = store
        .prepare_model_invocation(
            worker_append(
                tenant_id.clone(),
                run_id,
                EventId::generate(),
                checkpoint.event().head(),
                lease.fence().clone(),
            ),
            intent,
        )
        .await
        .unwrap();

    let calls = Arc::new(AtomicUsize::new(0));
    let sink = Arc::new(RecordingModelEventSink::default());
    let mut models = ModelProviderRegistryBuilder::new();
    models
        .register(Arc::new(StreamingModel {
            descriptor,
            calls: Arc::clone(&calls),
        }))
        .unwrap();
    let executor = DurableInvocationExecutor::new(
        store.clone(),
        invocation_schema_registry(),
        models.build(),
        ToolProviderRegistryBuilder::new().build(),
        Arc::new(StaticInvocationBudget {
            resolved: invocation_budget(),
        }),
        DurableInvocationExecutorOptions::default(),
    )
    .unwrap();
    let handoff = ModelAttemptHandoff::new(
        lease.fence().clone(),
        prepared.invocation().clone(),
        AttemptId::generate(),
        InvocationAttemptEventIds::generate(),
        CancellationSignal::never(),
        Some(sink.clone()),
    )
    .unwrap();
    assert!(matches!(
        executor.execute_model(handoff.clone()).await.unwrap(),
        ModelAttemptOutcome::Dispatched {
            terminal: ModelAttemptTerminalKind::Response,
            ..
        }
    ));
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    let events = sink.events.lock().await;
    assert_eq!(events.len(), 7);
    for (sequence, event) in events.iter().enumerate() {
        assert_eq!(event.sequence().get(), u64::try_from(sequence).unwrap());
    }
    drop(events);
    assert_eq!(
        store
            .load_model_invocation(&tenant_id, run_id, invocation_id)
            .await
            .unwrap()
            .status(),
        ModelInvocationStatus::Committed
    );

    assert!(matches!(
        executor.execute_model(handoff).await.unwrap(),
        ModelAttemptOutcome::Recovered { .. }
    ));
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    assert_eq!(sink.events.lock().await.len(), 7);
    store.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[allow(clippy::too_many_lines)]
async fn timed_out_tool_write_reconciles_without_redispatch_or_invalid_schema_commit() {
    let _database_test_guard = DATABASE_TEST_MUTEX.lock().await;
    let Some(store) = test_store().await else {
        return;
    };
    let fixture = driver_fixture();
    let tenant_id = tenant("runtime-tool-executor");
    let run_id = RunId::generate();
    let checkpoint = start_run(&store, &fixture.graph, tenant_id.clone(), run_id).await;
    let lease = store
        .claim_lease(&tenant_id, run_id, AttemptId::generate())
        .await
        .unwrap()
        .lease()
        .clone();
    let template = tool_descriptor();
    let (tool_input_schema, _) = schema("reconciliation-tool-input");
    let (tool_output_schema, tool_output_document) = schema("reconciliation-tool-output");
    let descriptor = ToolDescriptor::new(
        template.metadata().clone(),
        tool_input_schema,
        tool_output_schema.clone(),
        template.semantics().clone(),
        template.resources().clone(),
        template.invocation().clone(),
        template.limits().clone(),
    )
    .unwrap();
    let invocation_id = InvocationId::generate();
    let intent = ToolInvocationIntent::new(
        invocation_activation(checkpoint.checkpoint()),
        invocation_id,
        descriptor.clone(),
        tool_input(&descriptor),
        descriptor.limits().clone(),
    )
    .unwrap();
    let prepared = store
        .prepare_tool_invocation(
            worker_append(
                tenant_id.clone(),
                run_id,
                EventId::generate(),
                checkpoint.event().head(),
                lease.fence().clone(),
            ),
            intent,
        )
        .await
        .unwrap();

    let calls = Arc::new(AtomicUsize::new(0));
    let mut tools = ToolProviderRegistryBuilder::new();
    tools
        .register(Arc::new(PendingWriteTool {
            descriptor: descriptor.clone(),
            calls: Arc::clone(&calls),
        }))
        .unwrap();
    let executor = DurableInvocationExecutor::with_clock(
        store.clone(),
        invocation_schema_registry_with(tool_output_schema, tool_output_document),
        ModelProviderRegistryBuilder::new().build(),
        tools.build(),
        Arc::new(StaticInvocationBudget {
            resolved: invocation_budget(),
        }),
        Arc::new(FixedInvocationClock {
            observed_at: "2029-12-31T23:59:59.000000Z".parse().unwrap(),
        }),
        DurableInvocationExecutorOptions::default(),
    )
    .unwrap();
    let handoff = ToolAttemptHandoff::new(
        lease.fence().clone(),
        prepared.invocation().clone(),
        AttemptId::generate(),
        InvocationAttemptEventIds::generate(),
        CancellationSignal::never(),
        None,
    )
    .unwrap();
    assert!(matches!(
        executor.execute_tool(handoff.clone()).await.unwrap(),
        ToolAttemptOutcome::Dispatched {
            terminal: ToolAttemptTerminalKind::Error,
            ..
        }
    ));
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    let stored = store
        .load_tool_invocation(&tenant_id, run_id, invocation_id)
        .await
        .unwrap();
    assert_eq!(stored.status(), ToolInvocationStatus::Unknown);
    let ToolInvocationState::Unknown { error } = stored.state() else {
        panic!("timed-out write must retain ambiguous outcome evidence")
    };
    assert_eq!(error.external_effect(), ToolExternalEffect::Unknown);
    assert_eq!(
        error.failure().category(),
        FailureCategory::AmbiguousExternalOutcome
    );
    assert_eq!(error.failure().retry_advice(), RetryAdvice::ReconcileFirst);

    assert!(matches!(
        executor.execute_tool(handoff.clone()).await.unwrap(),
        ToolAttemptOutcome::Recovered { .. }
    ));
    assert_eq!(calls.load(Ordering::SeqCst), 1);

    let attempt_id = stored.attempt_id().unwrap();
    let invalid_result = ToolResult::new(
        ToolResultProvenance::new(
            invocation_id,
            attempt_id,
            descriptor.metadata().identity().clone(),
        ),
        descriptor.output_schema().clone(),
        BoundedJson::try_from_value(json!("not-an-object")).unwrap(),
        ToolArtifacts::empty(),
    );
    let invalid_reconciliation = ToolReconciliationHandoff::result(
        lease.fence().clone(),
        stored.clone(),
        EventId::generate(),
        invalid_result,
    )
    .unwrap();
    let invalid_error = executor
        .commit_tool_reconciliation(invalid_reconciliation)
        .await
        .unwrap_err();
    assert!(matches!(
        invalid_error.source_error(),
        ToolReconciliationCommitFailure::OutputSchema {
            source: GraphSchemaValidationError::Rejected,
        }
    ));
    assert_eq!(
        store
            .load_tool_invocation(&tenant_id, run_id, invocation_id)
            .await
            .unwrap()
            .status(),
        ToolInvocationStatus::Unknown
    );

    let result = ToolResult::new(
        ToolResultProvenance::new(
            invocation_id,
            attempt_id,
            descriptor.metadata().identity().clone(),
        ),
        descriptor.output_schema().clone(),
        BoundedJson::try_from_value(json!({"receipt": "confirmed"})).unwrap(),
        ToolArtifacts::empty(),
    );
    let reconciliation = ToolReconciliationHandoff::result(
        lease.fence().clone(),
        stored,
        EventId::generate(),
        result,
    )
    .unwrap();
    let committed = executor
        .commit_tool_reconciliation(reconciliation.clone())
        .await
        .unwrap();
    assert!(matches!(
        committed,
        ToolReconciliationOutcome::Committed { .. }
    ));
    assert_eq!(committed.kind(), ToolReconciliationKind::Result);
    assert_eq!(
        committed.invocation().status(),
        ToolInvocationStatus::Committed
    );
    assert_eq!(
        committed.event().payload().kind().as_str(),
        "tool-reconciliation-result-committed"
    );
    let repeated = executor
        .commit_tool_reconciliation(reconciliation)
        .await
        .unwrap();
    assert!(matches!(
        repeated,
        ToolReconciliationOutcome::Idempotent { .. }
    ));
    assert_eq!(repeated.event().event_id(), committed.event().event_id());

    assert!(matches!(
        executor.execute_tool(handoff).await.unwrap(),
        ToolAttemptOutcome::Recovered { .. }
    ));
    assert_eq!(calls.load(Ordering::SeqCst), 1);

    let second_invocation_id = InvocationId::generate();
    let run = store.load_run(&tenant_id, run_id).await.unwrap();
    let second_prepared = store
        .prepare_tool_invocation(
            worker_append(
                tenant_id.clone(),
                run_id,
                EventId::generate(),
                run.journal_head().unwrap().clone(),
                lease.fence().clone(),
            ),
            ToolInvocationIntent::new(
                invocation_activation(checkpoint.checkpoint()),
                second_invocation_id,
                descriptor.clone(),
                tool_input(&descriptor),
                descriptor.limits().clone(),
            )
            .unwrap(),
        )
        .await
        .unwrap();
    let second_handoff = ToolAttemptHandoff::new(
        lease.fence().clone(),
        second_prepared.invocation().clone(),
        AttemptId::generate(),
        InvocationAttemptEventIds::generate(),
        CancellationSignal::never(),
        None,
    )
    .unwrap();
    assert!(matches!(
        executor.execute_tool(second_handoff.clone()).await.unwrap(),
        ToolAttemptOutcome::Dispatched {
            terminal: ToolAttemptTerminalKind::Error,
            ..
        }
    ));
    let second_unknown = store
        .load_tool_invocation(&tenant_id, run_id, second_invocation_id)
        .await
        .unwrap();
    assert_eq!(second_unknown.status(), ToolInvocationStatus::Unknown);
    assert_eq!(calls.load(Ordering::SeqCst), 2);

    let reconciled_failure = Failure::new(
        FailureId::generate(),
        FailureCategory::DependencyUnavailable,
        FailureCode::new("runtime.test.reconciled_not_applied").unwrap(),
        FailureOrigin::new("stateknot.runtime.integration").unwrap(),
        FailureMessage::new("Authoritative status proves the write was not applied.").unwrap(),
        RetryAdvice::Never,
    )
    .unwrap();
    let reconciled_error = ToolError::new(
        reconciled_failure,
        ToolErrorPhase::Execution,
        ToolExternalEffect::NotApplied,
        ToolErrorProvenance::new(
            second_invocation_id,
            second_unknown.attempt_id().unwrap(),
            descriptor.metadata().identity().clone(),
        ),
    )
    .unwrap();
    let error_reconciliation = ToolReconciliationHandoff::error(
        lease.fence().clone(),
        second_unknown,
        EventId::generate(),
        reconciled_error,
    )
    .unwrap();
    let failed = executor
        .commit_tool_reconciliation(error_reconciliation.clone())
        .await
        .unwrap();
    assert_eq!(failed.kind(), ToolReconciliationKind::Error);
    assert_eq!(failed.invocation().status(), ToolInvocationStatus::Failed);
    assert_eq!(
        failed.event().payload().kind().as_str(),
        "tool-reconciliation-error-committed"
    );
    assert!(
        executor
            .commit_tool_reconciliation(error_reconciliation)
            .await
            .unwrap()
            .is_idempotent()
    );
    assert!(matches!(
        executor.execute_tool(second_handoff).await.unwrap(),
        ToolAttemptOutcome::Recovered { .. }
    ));
    assert_eq!(calls.load(Ordering::SeqCst), 2);
    store.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[allow(clippy::too_many_lines)]
async fn provider_probe_persists_pending_then_commits_once_and_recovers_without_io() {
    let _database_test_guard = DATABASE_TEST_MUTEX.lock().await;
    let Some(store) = test_store().await else {
        return;
    };
    let fixture = driver_fixture();
    let tenant_id = tenant("runtime-provider-reconciliation");
    let run_id = RunId::generate();
    let checkpoint = start_run(&store, &fixture.graph, tenant_id.clone(), run_id).await;
    let lease = store
        .claim_lease(&tenant_id, run_id, AttemptId::generate())
        .await
        .unwrap()
        .lease()
        .clone();
    let template = tool_descriptor();
    let (input_schema, _) = schema("provider-reconciliation-input");
    let (output_schema, output_document) = schema("provider-reconciliation-output");
    let descriptor = ToolDescriptor::new(
        template.metadata().clone(),
        input_schema,
        output_schema.clone(),
        template.semantics().clone(),
        template.resources().clone(),
        template.invocation().clone(),
        template.limits().clone(),
    )
    .unwrap();
    let invocation_id = InvocationId::generate();
    let prepared = store
        .prepare_tool_invocation(
            worker_append(
                tenant_id.clone(),
                run_id,
                EventId::generate(),
                checkpoint.event().head(),
                lease.fence().clone(),
            ),
            ToolInvocationIntent::new(
                invocation_activation(checkpoint.checkpoint()),
                invocation_id,
                descriptor.clone(),
                tool_input(&descriptor),
                descriptor.limits().clone(),
            )
            .unwrap(),
        )
        .await
        .unwrap();
    let calls = Arc::new(AtomicUsize::new(0));
    let probes = Arc::new(AtomicUsize::new(0));
    let mut tools = ToolProviderRegistryBuilder::new();
    tools
        .register(Arc::new(ScriptedReconciliationTool {
            descriptor: descriptor.clone(),
            calls: Arc::clone(&calls),
            probes: Arc::clone(&probes),
            retry_after: DurationMillis::new(25).unwrap(),
            known_first_call: false,
        }))
        .unwrap();
    let executor = DurableInvocationExecutor::with_clock(
        store.clone(),
        invocation_schema_registry_with(output_schema, output_document),
        ModelProviderRegistryBuilder::new().build(),
        tools.build(),
        Arc::new(StaticInvocationBudget {
            resolved: invocation_budget(),
        }),
        Arc::new(FixedInvocationClock {
            observed_at: "2029-12-31T23:59:30.000000Z".parse().unwrap(),
        }),
        DurableInvocationExecutorOptions::default(),
    )
    .unwrap();
    let attempt_id = AttemptId::generate();
    let attempt = ToolAttemptHandoff::new(
        lease.fence().clone(),
        prepared.invocation().clone(),
        attempt_id,
        InvocationAttemptEventIds::generate(),
        CancellationSignal::never(),
        None,
    )
    .unwrap();
    let dispatched = executor.execute_tool(attempt).await.unwrap();
    let (ToolAttemptOutcome::Dispatched {
        invocation: unknown,
        ..
    }
    | ToolAttemptOutcome::Recovered {
        invocation: unknown,
    }) = dispatched
    else {
        panic!("unexpected future tool-attempt outcome")
    };
    assert_eq!(unknown.status(), ToolInvocationStatus::Unknown);
    assert_eq!(calls.load(Ordering::SeqCst), 1);

    let unknown_head = unknown.head();
    let prior_owner = ToolReconciliationAttemptHandoff::new(
        lease.fence().clone(),
        unknown.clone(),
        EventId::generate(),
        CancellationSignal::never(),
    )
    .unwrap();
    let current = store
        .supersede_lease(&tenant_id, run_id, AttemptId::generate())
        .await
        .unwrap()
        .lease()
        .clone();
    assert!(current.fence().epoch() > lease.fence().epoch());
    assert!(matches!(
        executor.reconcile_tool(prior_owner.clone()).await,
        Err(
            stateknot_runtime::ToolReconciliationAttemptExecutionError::Store(
                StoreError::StaleFence
            )
        )
    ));
    assert_eq!(probes.load(Ordering::SeqCst), 0);
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    assert_eq!(
        store
            .load_tool_invocation(&tenant_id, run_id, invocation_id)
            .await
            .unwrap()
            .head(),
        unknown_head
    );
    assert_eq!(
        store
            .load_run(&tenant_id, run_id)
            .await
            .unwrap()
            .journal_head(),
        Some(unknown_head.journal_head())
    );

    let reconciliation = ToolReconciliationAttemptHandoff::new(
        current.fence().clone(),
        unknown,
        EventId::generate(),
        CancellationSignal::never(),
    )
    .unwrap();
    let pending = executor
        .reconcile_tool(reconciliation.clone())
        .await
        .unwrap();
    assert!(matches!(
        pending,
        ToolReconciliationAttemptOutcome::Pending { retry_after, .. }
            if retry_after == DurationMillis::new(25).unwrap()
    ));
    assert_eq!(pending.invocation().head(), unknown_head);
    assert_eq!(probes.load(Ordering::SeqCst), 1);

    let resolved = executor.reconcile_tool(reconciliation).await.unwrap();
    assert!(matches!(
        resolved,
        ToolReconciliationAttemptOutcome::Resolved {
            kind: ToolReconciliationKind::Result,
            ..
        }
    ));
    assert_eq!(
        resolved.invocation().status(),
        ToolInvocationStatus::Committed
    );
    assert_eq!(probes.load(Ordering::SeqCst), 2);

    let terminal = resolved.invocation().head();
    // Replay can read the committed result even after ownership changes.
    // No provider query or additional durable transition may occur.
    let recovered = executor.reconcile_tool(prior_owner).await.unwrap();
    assert!(matches!(
        recovered,
        ToolReconciliationAttemptOutcome::Resolved {
            kind: ToolReconciliationKind::Result,
            ..
        }
    ));
    assert_eq!(recovered.invocation().head(), terminal);
    assert_eq!(
        store
            .load_run(&tenant_id, run_id)
            .await
            .unwrap()
            .journal_head(),
        Some(terminal.journal_head())
    );
    assert_eq!(probes.load(Ordering::SeqCst), 2);
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    store.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn durable_fair_scheduler_preserves_exact_cross_tenant_share_across_ticks() {
    let _database_test_guard = DATABASE_TEST_MUTEX.lock().await;
    let Some(store) = test_store().await else {
        return;
    };
    let fixture = driver_fixture();
    let primary = tenant("fair-runtime-primary");
    let secondary = tenant("fair-runtime-secondary");
    let policy = WeightedFairnessPolicy::new(
        SchedulerShardId::new(format!("runtime-fairness-{}", RunId::generate())).unwrap(),
        [
            TenantFairnessWeight::new(primary.clone(), 3).unwrap(),
            TenantFairnessWeight::new(secondary.clone(), 1).unwrap(),
        ],
    )
    .unwrap();
    let scheduler = DurableFairScheduler::register(
        store.clone(),
        fixture.registry,
        Arc::new(UnavailableLifecycleEvidence),
        DurableGraphDriverOptions::default(),
        DurableGraphLifecycleOptions::default(),
        DurableTenantSchedulerOptions::default(),
        policy,
        DurableFairSchedulerOptions::default(),
    )
    .await
    .unwrap();

    let mut selected = Vec::new();
    for expected_sequence in 0..4_u64 {
        let tick = scheduler.tick(CancellationSignal::never()).await.unwrap();
        assert_eq!(tick.reservation().sequence(), expected_sequence);
        assert_eq!(u64::from(tick.reservation().slot()), expected_sequence);
        assert!(matches!(
            tick.tenant_tick().outcome(),
            TenantSchedulerOutcome::Idle
        ));
        selected.push(tick.tenant_id().clone());
    }
    assert_eq!(
        selected.iter().filter(|tenant| **tenant == primary).count(),
        3
    );
    assert_eq!(
        selected
            .iter()
            .filter(|tenant| **tenant == secondary)
            .count(),
        1
    );
    store.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn terminal_handoff_lost_ack_retries_without_rereading_success_evidence() {
    let _database_test_guard = DATABASE_TEST_MUTEX.lock().await;
    let Some(store) = test_store().await else {
        return;
    };
    let fixture = driver_fixture();
    let evidence = terminal_evidence(&fixture.graph);
    let tenant_id = tenant("runtime-lifecycle-terminal");
    let run_id = RunId::generate();
    let admitted_provenance = AgentResultProvenance::for_agent(
        tenant_id.clone(),
        run_id,
        ThreadId::generate(),
        InvocationId::generate(),
        evidence.descriptor(),
    );
    start_run_with_provenance(
        &store,
        &fixture.graph,
        admitted_provenance,
        json!({"step": "initial"}),
    )
    .await;
    let lease = store
        .claim_lease(&tenant_id, run_id, AttemptId::generate())
        .await
        .unwrap()
        .lease()
        .clone();
    let driver = DurableGraphDriver::new(
        store.clone(),
        fixture.registry.clone(),
        DurableGraphDriverOptions::default(),
    )
    .unwrap();
    let drive_result = driver
        .drive(lease.fence().clone(), CancellationSignal::never())
        .await
        .unwrap();
    let (outcome, _) = drive_result.into_parts();
    let GraphDriveOutcome::LifecycleBarrierReady(handoff) = outcome else {
        panic!("graph must reach a terminal lifecycle handoff")
    };
    let handoff = *handoff;
    let terminal_event_id = handoff.event_id();
    let lifecycle = DurableGraphLifecycle::new(
        store.clone(),
        fixture.registry.clone(),
        Arc::new(StaticLifecycleEvidence {
            terminal: evidence,
            failure: None,
        }),
        DurableGraphLifecycleOptions::default(),
    )
    .unwrap();

    let committed = lifecycle.commit_barrier(handoff.clone()).await.unwrap();
    assert!(matches!(
        committed,
        GraphBarrierLifecycleOutcome::Succeeded(BarrierCommitOutcome::Committed { .. })
    ));
    let retry_lifecycle = DurableGraphLifecycle::new(
        store.clone(),
        fixture.registry,
        Arc::new(UnavailableLifecycleEvidence),
        DurableGraphLifecycleOptions::default(),
    )
    .unwrap();
    let retry = retry_lifecycle.commit_barrier(handoff).await.unwrap();
    assert!(matches!(
        retry,
        GraphBarrierLifecycleOutcome::Succeeded(BarrierCommitOutcome::Idempotent { .. })
    ));

    let stored = store.load_run(&tenant_id, run_id).await.unwrap();
    assert_eq!(stored.lifecycle().status(), RunStatus::Succeeded);
    assert!(stored.lease().is_none());
    assert_eq!(stored.journal_head().unwrap().event_id(), terminal_event_id);
    assert_eq!(
        stored.lifecycle().result().unwrap().output().as_value(),
        &json!({"ok": true})
    );
    store.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[allow(clippy::too_many_lines)]
async fn wait_handoff_replays_exactly_after_a_later_cancellation_advances_the_run() {
    let _database_test_guard = DATABASE_TEST_MUTEX.lock().await;
    let Some(store) = test_store().await else {
        return;
    };
    let (fixture, timer_id, due_at) = wait_fixture();
    let evidence = terminal_evidence(&fixture.graph);
    let tenant_id = tenant("runtime-lifecycle-wait");
    let run_id = RunId::generate();
    start_run(&store, &fixture.graph, tenant_id.clone(), run_id).await;
    let lease = store
        .claim_lease(&tenant_id, run_id, AttemptId::generate())
        .await
        .unwrap()
        .lease()
        .clone();
    let driver = DurableGraphDriver::new(
        store.clone(),
        fixture.registry.clone(),
        DurableGraphDriverOptions::default(),
    )
    .unwrap();
    let drive_result = driver
        .drive(lease.fence().clone(), CancellationSignal::never())
        .await
        .unwrap();
    let (outcome, _) = drive_result.into_parts();
    let GraphDriveOutcome::LifecycleBarrierReady(handoff) = outcome else {
        panic!("graph must reach a wait lifecycle handoff")
    };
    assert!(matches!(
        handoff.plan().disposition(),
        GraphBarrierDisposition::Wait { .. }
    ));
    let handoff = *handoff;
    let wait_event_id = handoff.event_id();
    let lifecycle = DurableGraphLifecycle::new(
        store.clone(),
        fixture.registry,
        Arc::new(StaticLifecycleEvidence {
            terminal: evidence,
            failure: None,
        }),
        DurableGraphLifecycleOptions::default(),
    )
    .unwrap();

    let committed = lifecycle.commit_barrier(handoff.clone()).await.unwrap();
    let GraphBarrierLifecycleOutcome::Waiting(wait_commit) = committed else {
        panic!("wait handoff must commit a wait barrier")
    };
    assert!(matches!(
        &wait_commit,
        WaitCheckpointCommitOutcome::Committed { .. }
    ));
    assert_eq!(wait_commit.event().head().event_id(), wait_event_id);
    assert_eq!(wait_commit.waits().len(), 1);
    let stateknot_core::DurableWait::Timer { timer } = &wait_commit.waits()[0] else {
        panic!("registered wait must remain a timer")
    };
    assert_eq!(timer.marker().timer_id(), timer_id);
    assert_eq!(timer.marker().due_at(), due_at);
    assert_eq!(
        timer.marker().scheduled_at(),
        wait_commit.event().head().recorded_at()
    );

    let retry = lifecycle.commit_barrier(handoff.clone()).await.unwrap();
    assert!(matches!(
        retry,
        GraphBarrierLifecycleOutcome::Waiting(WaitCheckpointCommitOutcome::Idempotent { .. })
    ));
    let stored = store.load_run(&tenant_id, run_id).await.unwrap();
    assert_eq!(stored.lifecycle().status(), RunStatus::Waiting);
    assert!(stored.lease().is_none());
    assert_eq!(stored.unresolved_wait_count(), 1);
    assert_eq!(stored.next_timer_due_at(), Some(due_at));
    assert_eq!(stored.journal_head().unwrap().event_id(), wait_event_id);

    let cancellation_event_id = EventId::generate();
    let cancellation = RunCancellationRequest::new(
        Failure::new(
            FailureId::generate(),
            FailureCategory::Cancelled,
            FailureCode::new("runtime.test_cancelled").unwrap(),
            FailureOrigin::new("stateknot.runtime.integration").unwrap(),
            FailureMessage::new("The integration run was cancelled after waiting.").unwrap(),
            RetryAdvice::Never,
        )
        .unwrap(),
        stored.lifecycle().changed_at(),
    )
    .unwrap();
    let cancellation_append = JournalAppend::new(
        JournalExpectation::exact(wait_commit.event().head()),
        JournalEventIntent::control_plane(
            tenant_id.clone(),
            run_id,
            cancellation_event_id,
            test_payload(),
        )
        .unwrap(),
    )
    .unwrap();
    let abandoned = store
        .append_control_plane_abandon_waits(
            cancellation_append,
            stored.lifecycle().revision(),
            RunTransition::RequestCancellation {
                request: cancellation,
            },
        )
        .await
        .unwrap();
    assert_eq!(abandoned.abandonments().len(), 1);

    let late_retry = lifecycle.commit_barrier(handoff).await.unwrap();
    let GraphBarrierLifecycleOutcome::Waiting(late_retry) = late_retry else {
        panic!("the original wait handoff must remain replayable")
    };
    assert!(matches!(
        late_retry,
        WaitCheckpointCommitOutcome::Idempotent { .. }
    ));
    assert_eq!(late_retry.event().head().event_id(), wait_event_id);
    assert_eq!(late_retry.waits(), wait_commit.waits());

    let advanced = store.load_run(&tenant_id, run_id).await.unwrap();
    assert_eq!(
        advanced.lifecycle().status(),
        RunStatus::CancellationRequested
    );
    assert_eq!(advanced.unresolved_wait_count(), 0);
    assert!(advanced.lease().is_none());
    assert_eq!(
        advanced.journal_head().unwrap().event_id(),
        cancellation_event_id
    );
    store.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[allow(clippy::too_many_lines)]
async fn failed_supervision_lost_ack_retries_without_rereading_failure_evidence() {
    let _database_test_guard = DATABASE_TEST_MUTEX.lock().await;
    let Some(store) = test_store().await else {
        return;
    };
    let fixture = failure_fixture();
    let terminal = terminal_evidence(&fixture.graph);
    let aggregate_failure = test_failure(
        "graph.run_failed",
        "Graph execution exhausted its durable recovery policy.",
    );
    let aggregate_failure_id = aggregate_failure.id();
    let tenant_id = tenant("runtime-lifecycle-failure");
    store
        .register_graph_definition(tenant_id.clone(), fixture.graph.clone())
        .await
        .unwrap();
    let facade = DurableAgentRuns::new(store.clone(), fixture.registry.clone()).unwrap();
    let ids = AgentRunIds::generate();
    let run_id = ids.run_id();
    let key = AgentSubmissionKey::new("request_runtime_public_failed_01").unwrap();
    facade
        .submit(
            &key,
            durable_admission_request(
                &fixture,
                tenant_id.clone(),
                ids,
                fixture.graph.output_schema().clone(),
                fixture.graph.input_schema().clone(),
            ),
        )
        .await
        .unwrap();
    let lease = store
        .claim_lease(&tenant_id, run_id, AttemptId::generate())
        .await
        .unwrap()
        .lease()
        .clone();
    let driver = DurableGraphDriver::new(
        store.clone(),
        fixture.registry.clone(),
        DurableGraphDriverOptions::default(),
    )
    .unwrap();
    let drive_result = driver
        .drive(lease.fence().clone(), CancellationSignal::never())
        .await
        .unwrap();
    let (outcome, _) = drive_result.into_parts();
    let GraphDriveOutcome::Blocked(blocked) = outcome else {
        panic!("terminal node failure must produce a supervision handoff")
    };
    assert_eq!(blocked.blockers().failed(), 1);
    assert_eq!(blocked.blockers().in_flight(), 0);
    let blocked = *blocked;
    let failure_event_id = blocked.event_id();
    let lifecycle = DurableGraphLifecycle::new(
        store.clone(),
        fixture.registry.clone(),
        Arc::new(StaticLifecycleEvidence {
            terminal,
            failure: Some(GraphFailureEvidence::new(
                aggregate_failure,
                BudgetUsage::zero(),
            )),
        }),
        DurableGraphLifecycleOptions::default(),
    )
    .unwrap();

    let committed = lifecycle.resolve_blocked(blocked.clone()).await.unwrap();
    assert!(matches!(
        committed,
        GraphBarrierLifecycleOutcome::Failed(stateknot_store_postgres::AppendOutcome::Committed(_))
    ));
    let retry_lifecycle = DurableGraphLifecycle::new(
        store.clone(),
        fixture.registry,
        Arc::new(UnavailableLifecycleEvidence),
        DurableGraphLifecycleOptions::default(),
    )
    .unwrap();
    let retry = retry_lifecycle.resolve_blocked(blocked).await.unwrap();
    assert!(matches!(
        retry,
        GraphBarrierLifecycleOutcome::Failed(stateknot_store_postgres::AppendOutcome::Idempotent(
            _
        ))
    ));
    let stored = store.load_run(&tenant_id, run_id).await.unwrap();
    assert_eq!(stored.lifecycle().status(), RunStatus::Failed);
    assert_eq!(
        stored.lifecycle().terminal_failure().unwrap().id(),
        aggregate_failure_id
    );
    assert!(stored.lease().is_none());
    assert_eq!(stored.journal_head().unwrap().event_id(), failure_event_id);
    assert_eq!(fixture.first_calls.load(Ordering::SeqCst), 1);
    let public = facade.load_by_key(&tenant_id, &key).await.unwrap();
    assert_eq!(public.status(), RunStatus::Failed);
    let AgentRunTerminalOutcome::Failed {
        failure,
        completed_at,
        usage,
    } = public.outcome().unwrap()
    else {
        panic!("expected a failed public outcome")
    };
    assert_eq!(failure.id(), aggregate_failure_id);
    assert_eq!(*completed_at, public.changed_at());
    assert_eq!(usage, &BudgetUsage::zero());
    store.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn durable_agent_loop_drives_and_commits_one_claimed_run_to_success() {
    let _database_test_guard = DATABASE_TEST_MUTEX.lock().await;
    let Some(store) = test_store().await else {
        return;
    };
    let fixture = driver_fixture();
    let evidence = terminal_evidence(&fixture.graph);
    let tenant_id = tenant("runtime-agent-loop-success");
    let run_id = RunId::generate();
    let admitted_provenance = AgentResultProvenance::for_agent(
        tenant_id.clone(),
        run_id,
        ThreadId::generate(),
        InvocationId::generate(),
        evidence.descriptor(),
    );
    start_run_with_provenance(
        &store,
        &fixture.graph,
        admitted_provenance,
        json!({"step": "initial"}),
    )
    .await;
    let lease = store
        .claim_lease(&tenant_id, run_id, AttemptId::generate())
        .await
        .unwrap()
        .lease()
        .clone();
    let agent_loop = DurableAgentLoop::new(
        store.clone(),
        fixture.registry,
        Arc::new(StaticLifecycleEvidence {
            terminal: evidence,
            failure: None,
        }),
        DurableGraphDriverOptions::default(),
        DurableGraphLifecycleOptions::default(),
    )
    .unwrap();

    let result = agent_loop
        .run(lease.fence().clone(), CancellationSignal::never())
        .await
        .unwrap();
    assert!(matches!(
        result.outcome(),
        AgentLoopOutcome::Succeeded(BarrierCommitOutcome::Committed { .. })
    ));
    assert_eq!(result.report().node_attempts_completed(), 2);
    assert_eq!(result.report().barriers_committed(), 1);
    let stored = store.load_run(&tenant_id, run_id).await.unwrap();
    assert_eq!(stored.lifecycle().status(), RunStatus::Succeeded);
    assert!(stored.lease().is_none());
    store.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn durable_agent_loop_releases_lease_when_terminal_evidence_is_unavailable() {
    let _database_test_guard = DATABASE_TEST_MUTEX.lock().await;
    let Some(store) = test_store().await else {
        return;
    };
    let fixture = driver_fixture();
    let tenant_id = tenant("runtime-agent-loop-evidence-error");
    let run_id = RunId::generate();
    start_run(&store, &fixture.graph, tenant_id.clone(), run_id).await;
    let lease = store
        .claim_lease(&tenant_id, run_id, AttemptId::generate())
        .await
        .unwrap()
        .lease()
        .clone();
    let agent_loop = DurableAgentLoop::new(
        store.clone(),
        fixture.registry,
        Arc::new(UnavailableLifecycleEvidence),
        DurableGraphDriverOptions::default(),
        DurableGraphLifecycleOptions::default(),
    )
    .unwrap();

    let error = agent_loop
        .run(lease.fence().clone(), CancellationSignal::never())
        .await
        .unwrap_err();
    assert!(matches!(error, AgentLoopError::Lifecycle { .. }));
    let stored = store.load_run(&tenant_id, run_id).await.unwrap();
    assert_eq!(stored.lifecycle().status(), RunStatus::Active);
    assert!(stored.lease().is_none());
    store.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn journal_isolated_siblings_overlap_but_commit_in_canonical_node_order() {
    let _database_test_guard = DATABASE_TEST_MUTEX.lock().await;
    let Some(store) = test_store().await else {
        return;
    };
    let fixture = parallel_driver_fixture();
    let tenant_id = tenant("runtime-driver-parallel-siblings");
    let run_id = RunId::generate();
    start_run(&store, &fixture.graph, tenant_id.clone(), run_id).await;
    let lease = store
        .claim_lease(&tenant_id, run_id, AttemptId::generate())
        .await
        .unwrap()
        .lease()
        .clone();
    let options = DurableGraphDriverOptions::default()
        .with_parallel_node_limit(3)
        .unwrap();
    let driver = DurableGraphDriver::new(store.clone(), fixture.registry, options).unwrap();

    let result = tokio::time::timeout(
        Duration::from_secs(5),
        driver.drive(lease.fence().clone(), CancellationSignal::never()),
    )
    .await
    .expect("three journal-isolated siblings must reach their shared gate")
    .unwrap();
    assert!(matches!(
        result.outcome(),
        GraphDriveOutcome::LifecycleBarrierReady(_)
    ));
    assert_eq!(fixture.branch_calls.load(Ordering::SeqCst), 3);
    assert_eq!(fixture.maximum_active.load(Ordering::SeqCst), 3);
    assert_eq!(result.report().maximum_nodes_in_batch(), 3);
    assert_eq!(result.report().node_batches_started(), 2);

    let page = store
        .load_journal_page(&tenant_id, run_id, None, JournalPageSize::new(32).unwrap())
        .await
        .unwrap();
    assert!(!page.has_more());
    let node_events = page
        .events()
        .iter()
        .filter_map(|event| {
            let kind = event.payload().kind().as_str();
            if !matches!(
                kind,
                "graph-node-attempt-started" | "graph-node-attempt-succeeded"
            ) {
                return None;
            }
            Some((
                kind.to_owned(),
                event.payload().data().as_value()["node_id"]
                    .as_str()
                    .unwrap()
                    .to_owned(),
            ))
        })
        .collect::<Vec<_>>();
    assert_eq!(
        node_events,
        [
            ("graph-node-attempt-started".into(), "branch-a".into()),
            ("graph-node-attempt-started".into(), "branch-b".into()),
            ("graph-node-attempt-started".into(), "branch-c".into()),
            ("graph-node-attempt-succeeded".into(), "branch-a".into()),
            ("graph-node-attempt-succeeded".into(), "branch-b".into()),
            ("graph-node-attempt-succeeded".into(), "branch-c".into()),
            ("graph-node-attempt-started".into(), "join".into()),
            ("graph-node-attempt-succeeded".into(), "join".into()),
        ]
    );
    assert_eq!(
        store.release_lease(lease.fence()).await.unwrap(),
        LeaseReleaseOutcome::Released
    );
    store.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[allow(clippy::too_many_lines)]
async fn successor_fence_restarts_an_orphaned_parallel_sibling_batch_once() {
    let _database_test_guard = DATABASE_TEST_MUTEX.lock().await;
    let Some(store) = test_store().await else {
        return;
    };
    let fixture = parallel_driver_fixture();
    let tenant_id = tenant("runtime-driver-parallel-takeover");
    let run_id = RunId::generate();
    start_run(&store, &fixture.graph, tenant_id.clone(), run_id).await;
    let first_lease = store
        .claim_lease(&tenant_id, run_id, AttemptId::generate())
        .await
        .unwrap()
        .lease()
        .clone();
    let run = store.load_run(&tenant_id, run_id).await.unwrap();
    let context = CorruptionQuarantineContext::new(
        tenant_id.clone(),
        run_id,
        QuarantineId::generate(),
        JournalExpectation::exact(run.journal_head().unwrap().clone()),
        Digest::sha256(b"runtime parallel driver takeover integration evidence"),
    )
    .unwrap();
    let recovery = store
        .begin_claimed_run_recovery(first_lease.fence().clone(), context)
        .await
        .unwrap();
    let plan = recovery.plan_ready_nodes().await.unwrap();
    let orphaned_node_id = NodeId::new("branch-b").unwrap();
    let orphaned_activation = plan
        .nodes()
        .iter()
        .find(|node| node.activation().node_id() == &orphaned_node_id)
        .expect("branch-b must be ready in the initial checkpoint")
        .activation()
        .clone();
    let started = store
        .start_recovered_node_attempt(
            worker_append(
                tenant_id.clone(),
                run_id,
                EventId::generate(),
                plan.journal_head().clone(),
                first_lease.fence().clone(),
            ),
            &plan,
            &orphaned_node_id,
            AttemptId::generate(),
        )
        .await
        .unwrap();
    assert!(matches!(
        started,
        NodeAttemptCommitOutcome::Committed { .. }
    ));
    drop(recovery);

    let successor = store
        .supersede_lease(&tenant_id, run_id, AttemptId::generate())
        .await
        .unwrap()
        .lease()
        .clone();
    let options = DurableGraphDriverOptions::default()
        .with_parallel_node_limit(3)
        .unwrap();
    let driver = DurableGraphDriver::new(store.clone(), fixture.registry, options).unwrap();
    let result = tokio::time::timeout(
        Duration::from_secs(5),
        driver.drive(successor.fence().clone(), CancellationSignal::never()),
    )
    .await
    .expect("the successor fence must replace the orphaned sibling attempt")
    .unwrap();
    assert!(matches!(
        result.outcome(),
        GraphDriveOutcome::LifecycleBarrierReady(_)
    ));
    assert_eq!(fixture.branch_calls.load(Ordering::SeqCst), 3);
    assert_eq!(fixture.maximum_active.load(Ordering::SeqCst), 3);
    assert_eq!(result.report().maximum_nodes_in_batch(), 3);
    let attempts = store
        .load_node_attempt_history_page(
            &orphaned_activation,
            None,
            NodeAttemptHistoryPageSize::new(2).unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(attempts.records().len(), 2);
    assert!(!attempts.has_more());
    assert_eq!(attempts.records()[0].start().fence(), first_lease.fence());
    assert_eq!(attempts.records()[1].start().fence(), successor.fence());
    assert_eq!(
        attempts.records()[1].status(),
        stateknot_core::NodeAttemptStatus::Succeeded
    );
    assert_eq!(
        store.release_lease(successor.fence()).await.unwrap(),
        LeaseReleaseOutcome::Released
    );
    store.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn tenant_scheduler_scans_claims_executes_and_then_observes_idle() {
    let _database_test_guard = DATABASE_TEST_MUTEX.lock().await;
    let Some(store) = test_store().await else {
        return;
    };
    let fixture = driver_fixture();
    let evidence = terminal_evidence(&fixture.graph);
    let tenant_id = tenant("runtime-tenant-scheduler");
    let run_id = RunId::generate();
    let admitted_provenance = AgentResultProvenance::for_agent(
        tenant_id.clone(),
        run_id,
        ThreadId::generate(),
        InvocationId::generate(),
        evidence.descriptor(),
    );
    start_run_with_provenance(
        &store,
        &fixture.graph,
        admitted_provenance,
        json!({"step": "initial"}),
    )
    .await;
    let scheduler = DurableTenantScheduler::new(
        store.clone(),
        fixture.registry,
        Arc::new(StaticLifecycleEvidence {
            terminal: evidence,
            failure: None,
        }),
        DurableGraphDriverOptions::default(),
        DurableGraphLifecycleOptions::default(),
        DurableTenantSchedulerOptions::new(
            RunnableRunPageSize::new(4).unwrap(),
            2,
            3,
            Duration::from_millis(25),
        )
        .unwrap(),
    )
    .unwrap();

    let tick = scheduler
        .tick(tenant_id.clone(), CancellationSignal::never())
        .await
        .unwrap();
    let TenantSchedulerOutcome::Executed {
        run_id: selected,
        result,
    } = tick.outcome()
    else {
        panic!("scheduler must execute the only runnable run")
    };
    assert_eq!(*selected, run_id);
    assert!(matches!(result.outcome(), AgentLoopOutcome::Succeeded(_)));
    assert_eq!(tick.report().pages_scanned(), 1);
    assert_eq!(tick.report().candidates_scanned(), 1);

    let idle = scheduler
        .tick(tenant_id.clone(), CancellationSignal::never())
        .await
        .unwrap();
    assert!(matches!(idle.outcome(), TenantSchedulerOutcome::Idle));
    assert_eq!(idle.report().pages_scanned(), 1);
    let stored = store.load_run(&tenant_id, run_id).await.unwrap();
    assert_eq!(stored.lifecycle().status(), RunStatus::Succeeded);
    store.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn driver_advances_then_replays_a_noninitial_checkpoint_before_terminal_handoff() {
    let _database_test_guard = DATABASE_TEST_MUTEX.lock().await;
    let Some(store) = test_store().await else {
        return;
    };
    let fixture = driver_fixture();
    let tenant_id = tenant("runtime-driver-replay");
    let run_id = RunId::generate();
    start_run(&store, &fixture.graph, tenant_id.clone(), run_id).await;

    let first_lease = store
        .claim_lease(&tenant_id, run_id, AttemptId::generate())
        .await
        .unwrap()
        .lease()
        .clone();
    let options = DurableGraphDriverOptions::new(
        GraphReplayLimits::default(),
        3,
        Duration::from_secs(10),
        Duration::from_secs(60),
        3,
        Duration::from_millis(25),
    )
    .unwrap();
    let driver = DurableGraphDriver::new(store.clone(), fixture.registry.clone(), options).unwrap();
    let first = driver
        .drive(first_lease.fence().clone(), CancellationSignal::never())
        .await
        .unwrap();
    assert!(matches!(
        first.outcome(),
        GraphDriveOutcome::Yielded {
            release: LeaseReleaseOutcome::Released
        }
    ));
    assert_eq!(first.report().durable_events(), 3);
    assert_eq!(first.report().node_attempts_started(), 1);
    assert_eq!(first.report().node_attempts_completed(), 1);
    assert_eq!(first.report().barriers_committed(), 1);
    assert_eq!(fixture.first_calls.load(Ordering::SeqCst), 1);
    assert_eq!(fixture.second_calls.load(Ordering::SeqCst), 0);
    assert_eq!(
        store
            .load_current_checkpoint(&tenant_id, run_id)
            .await
            .unwrap()
            .unwrap()
            .superstep()
            .get(),
        1
    );

    let second_lease = store
        .claim_lease(&tenant_id, run_id, AttemptId::generate())
        .await
        .unwrap()
        .lease()
        .clone();
    let second = driver
        .drive(second_lease.fence().clone(), CancellationSignal::never())
        .await
        .unwrap();
    let GraphDriveOutcome::LifecycleBarrierReady(handoff) = second.outcome() else {
        panic!("second superstep must reach a terminal lifecycle handoff")
    };
    assert!(matches!(
        handoff.plan().disposition(),
        GraphBarrierDisposition::Terminal { .. }
    ));
    assert_eq!(handoff.plan().barrier().successor().superstep().get(), 2);
    assert_eq!(second.report().replay().barriers_replayed(), 1);
    assert_eq!(second.report().replay().checkpoints_validated(), 2);
    assert_eq!(fixture.first_calls.load(Ordering::SeqCst), 1);
    assert_eq!(fixture.second_calls.load(Ordering::SeqCst), 1);
    assert_eq!(
        store.release_lease(second_lease.fence()).await.unwrap(),
        LeaseReleaseOutcome::Released
    );
    store.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn same_fence_inflight_start_is_never_executed_twice() {
    let _database_test_guard = DATABASE_TEST_MUTEX.lock().await;
    let Some(store) = test_store().await else {
        return;
    };
    let fixture = driver_fixture();
    let evidence = terminal_evidence(&fixture.graph);
    let tenant_id = tenant("runtime-driver-inflight");
    let run_id = RunId::generate();
    start_run(&store, &fixture.graph, tenant_id.clone(), run_id).await;
    let lease = store
        .claim_lease(&tenant_id, run_id, AttemptId::generate())
        .await
        .unwrap()
        .lease()
        .clone();
    let run = store.load_run(&tenant_id, run_id).await.unwrap();
    let context = CorruptionQuarantineContext::new(
        tenant_id.clone(),
        run_id,
        QuarantineId::generate(),
        JournalExpectation::exact(run.journal_head().unwrap().clone()),
        Digest::sha256(b"runtime driver in-flight integration evidence"),
    )
    .unwrap();
    let recovery = store
        .begin_claimed_run_recovery(lease.fence().clone(), context)
        .await
        .unwrap();
    let plan = recovery.plan_ready_nodes().await.unwrap();
    let node_id = NodeId::new("Step_A").unwrap();
    let append = worker_append(
        tenant_id.clone(),
        run_id,
        EventId::generate(),
        plan.journal_head().clone(),
        lease.fence().clone(),
    );
    let started = store
        .start_recovered_node_attempt(append, &plan, &node_id, AttemptId::generate())
        .await
        .unwrap();
    assert!(matches!(
        started,
        NodeAttemptCommitOutcome::Committed { .. }
    ));
    drop(recovery);

    let driver = DurableGraphDriver::new(
        store.clone(),
        fixture.registry.clone(),
        DurableGraphDriverOptions::default(),
    )
    .unwrap();
    let drive_result = driver
        .drive(lease.fence().clone(), CancellationSignal::never())
        .await
        .unwrap();
    let (outcome, _) = drive_result.into_parts();
    let GraphDriveOutcome::Blocked(blocked) = outcome else {
        panic!("same-fence unfinished start must block duplicate execution")
    };
    assert_eq!(blocked.blockers().in_flight(), 1);
    assert_eq!(fixture.first_calls.load(Ordering::SeqCst), 0);
    assert_eq!(fixture.second_calls.load(Ordering::SeqCst), 0);
    let lifecycle = DurableGraphLifecycle::new(
        store.clone(),
        fixture.registry,
        Arc::new(StaticLifecycleEvidence {
            terminal: evidence,
            failure: None,
        }),
        DurableGraphLifecycleOptions::default(),
    )
    .unwrap();
    let released = lifecycle.resolve_blocked(*blocked).await.unwrap();
    assert!(matches!(
        released,
        GraphBarrierLifecycleOutcome::Released(LeaseReleaseOutcome::Released)
    ));
    store.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn long_running_node_renews_its_lease_until_completion() {
    let _database_test_guard = DATABASE_TEST_MUTEX.lock().await;
    let Some(store) = test_store_with_lease_duration(Duration::from_secs(1)).await else {
        return;
    };
    let fixture = driver_fixture_with_first_delay(Duration::from_millis(1_300));
    let tenant_id = tenant("runtime-driver-renewal");
    let run_id = RunId::generate();
    start_run(&store, &fixture.graph, tenant_id.clone(), run_id).await;
    let lease = store
        .claim_lease(&tenant_id, run_id, AttemptId::generate())
        .await
        .unwrap()
        .lease()
        .clone();
    let options = DurableGraphDriverOptions::new(
        GraphReplayLimits::default(),
        3,
        Duration::from_millis(100),
        Duration::from_secs(3),
        3,
        Duration::from_millis(25),
    )
    .unwrap();
    let driver = DurableGraphDriver::new(store.clone(), fixture.registry, options).unwrap();
    let result = driver
        .drive(lease.fence().clone(), CancellationSignal::never())
        .await
        .unwrap();
    assert!(matches!(
        result.outcome(),
        GraphDriveOutcome::Yielded {
            release: LeaseReleaseOutcome::Released
        }
    ));
    assert!(result.report().lease_renewals() >= 5);
    assert_eq!(result.report().node_attempts_completed(), 1);
    assert_eq!(fixture.first_calls.load(Ordering::SeqCst), 1);
    store.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn near_expiry_lease_is_refreshed_before_node_code_is_launched() {
    let _database_test_guard = DATABASE_TEST_MUTEX.lock().await;
    let Some(store) = test_store_with_lease_duration(Duration::from_secs(1)).await else {
        return;
    };
    let fixture = driver_fixture_with_first_delay(Duration::from_millis(500));
    let tenant_id = tenant("runtime-driver-preflight-renewal");
    let run_id = RunId::generate();
    start_run(&store, &fixture.graph, tenant_id.clone(), run_id).await;
    let lease = store
        .claim_lease(&tenant_id, run_id, AttemptId::generate())
        .await
        .unwrap()
        .lease()
        .clone();
    // Enter the driver's below-half-life refresh path while retaining enough
    // scheduling margin for a loaded CI host to reach the first database read.
    tokio::time::sleep(Duration::from_millis(600)).await;

    let options = DurableGraphDriverOptions::new(
        GraphReplayLimits::default(),
        2,
        Duration::from_millis(200),
        Duration::from_secs(2),
        3,
        Duration::from_millis(25),
    )
    .unwrap();
    let driver = DurableGraphDriver::new(store.clone(), fixture.registry, options).unwrap();
    let result = driver
        .drive(lease.fence().clone(), CancellationSignal::never())
        .await
        .unwrap();

    assert!(matches!(
        result.outcome(),
        GraphDriveOutcome::Yielded {
            release: LeaseReleaseOutcome::Released
        }
    ));
    assert!(result.report().lease_renewals() >= 2);
    assert_eq!(result.report().node_attempts_completed(), 1);
    assert_eq!(fixture.first_calls.load(Ordering::SeqCst), 1);
    store.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn invalid_initial_checkpoint_state_is_quarantined_before_node_launch() {
    let _database_test_guard = DATABASE_TEST_MUTEX.lock().await;
    let Some(store) = test_store().await else {
        return;
    };
    let fixture = driver_fixture();
    let tenant_id = tenant("runtime-driver-invalid-initial-state");
    let run_id = RunId::generate();
    start_run_with_state(
        &store,
        &fixture.graph,
        tenant_id.clone(),
        run_id,
        json!({"step": 1}),
    )
    .await;
    let lease = store
        .claim_lease(&tenant_id, run_id, AttemptId::generate())
        .await
        .unwrap()
        .lease()
        .clone();
    let driver = DurableGraphDriver::new(
        store.clone(),
        fixture.registry,
        DurableGraphDriverOptions::default(),
    )
    .unwrap();

    let error = driver
        .drive(lease.fence().clone(), CancellationSignal::never())
        .await
        .unwrap_err();
    assert!(matches!(
        error,
        GraphDriverError::Store { source }
            if matches!(source.as_ref(), StoreError::RunQuarantined)
    ));
    assert_eq!(fixture.first_calls.load(Ordering::SeqCst), 0);
    assert_eq!(fixture.second_calls.load(Ordering::SeqCst), 0);
    let quarantined = store.load_run(&tenant_id, run_id).await.unwrap();
    assert!(quarantined.is_quarantined());
    assert!(quarantined.lease().is_none());
    store.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn successor_fence_takes_over_an_unfinished_attempt_once() {
    let _database_test_guard = DATABASE_TEST_MUTEX.lock().await;
    let Some(store) = test_store().await else {
        return;
    };
    let fixture = driver_fixture();
    let tenant_id = tenant("runtime-driver-takeover");
    let run_id = RunId::generate();
    start_run(&store, &fixture.graph, tenant_id.clone(), run_id).await;
    let first_lease = store
        .claim_lease(&tenant_id, run_id, AttemptId::generate())
        .await
        .unwrap()
        .lease()
        .clone();
    let run = store.load_run(&tenant_id, run_id).await.unwrap();
    let context = CorruptionQuarantineContext::new(
        tenant_id.clone(),
        run_id,
        QuarantineId::generate(),
        JournalExpectation::exact(run.journal_head().unwrap().clone()),
        Digest::sha256(b"runtime driver takeover integration evidence"),
    )
    .unwrap();
    let recovery = store
        .begin_claimed_run_recovery(first_lease.fence().clone(), context)
        .await
        .unwrap();
    let plan = recovery.plan_ready_nodes().await.unwrap();
    let node_id = NodeId::new("Step_A").unwrap();
    let started = store
        .start_recovered_node_attempt(
            worker_append(
                tenant_id.clone(),
                run_id,
                EventId::generate(),
                plan.journal_head().clone(),
                first_lease.fence().clone(),
            ),
            &plan,
            &node_id,
            AttemptId::generate(),
        )
        .await
        .unwrap();
    assert!(matches!(
        started,
        NodeAttemptCommitOutcome::Committed { .. }
    ));
    drop(recovery);

    let successor = store
        .supersede_lease(&tenant_id, run_id, AttemptId::generate())
        .await
        .unwrap()
        .lease()
        .clone();
    let options = DurableGraphDriverOptions::new(
        GraphReplayLimits::default(),
        2,
        Duration::from_secs(10),
        Duration::from_secs(60),
        3,
        Duration::from_millis(25),
    )
    .unwrap();
    let driver = DurableGraphDriver::new(store.clone(), fixture.registry, options).unwrap();
    let result = driver
        .drive(successor.fence().clone(), CancellationSignal::never())
        .await
        .unwrap();
    assert!(matches!(
        result.outcome(),
        GraphDriveOutcome::Yielded {
            release: LeaseReleaseOutcome::Released
        }
    ));
    assert_eq!(result.report().node_attempts_started(), 1);
    assert_eq!(result.report().node_attempts_completed(), 1);
    assert_eq!(fixture.first_calls.load(Ordering::SeqCst), 1);
    store.close().await;
}

async fn test_store() -> Option<PostgresStore> {
    test_store_with_lease_duration(Duration::from_secs(30)).await
}

async fn test_store_with_lease_duration(lease_duration: Duration) -> Option<PostgresStore> {
    test_store_with_lease_duration_and_timeouts(
        lease_duration,
        Duration::from_secs(5),
        Duration::from_secs(20),
    )
    .await
}

async fn test_store_with_lease_duration_and_timeouts(
    lease_duration: Duration,
    lock_timeout: Duration,
    statement_timeout: Duration,
) -> Option<PostgresStore> {
    let database_url = match std::env::var(DATABASE_URL_ENV) {
        Ok(value) => value,
        Err(std::env::VarError::NotPresent) if std::env::var_os(REQUIRE_DATABASE_ENV).is_some() => {
            panic!("mandatory PostgreSQL test URL is missing")
        }
        Err(std::env::VarError::NotPresent) => return None,
        Err(std::env::VarError::NotUnicode(_)) => {
            panic!("PostgreSQL test URL must be valid Unicode")
        }
    };
    let options = PostgresStoreOptions::default()
        .with_transport_security(PostgresTransportSecurity::Disabled)
        .with_pool_size(1, 8)
        .with_acquire_timeout(Duration::from_secs(30))
        .with_transaction_timeouts(lock_timeout, statement_timeout)
        .with_lease_timing(lease_duration, Duration::from_secs(5 * 60));
    PostgresStore::migrate_database(&database_url, options.clone())
        .await
        .expect("migrations must succeed");
    Some(
        PostgresStore::connect(&database_url, options)
            .await
            .expect("test PostgreSQL must connect with an exact schema"),
    )
}

async fn start_run(
    store: &PostgresStore,
    graph: &CompiledGraph,
    tenant_id: TenantId,
    run_id: RunId,
) -> CheckpointCommitOutcome {
    start_run_with_state(store, graph, tenant_id, run_id, json!({"step": "initial"})).await
}

async fn start_run_with_state(
    store: &PostgresStore,
    graph: &CompiledGraph,
    tenant_id: TenantId,
    run_id: RunId,
    state_value: Value,
) -> CheckpointCommitOutcome {
    start_run_with_provenance(store, graph, provenance(tenant_id, run_id), state_value).await
}

async fn start_run_with_provenance(
    store: &PostgresStore,
    graph: &CompiledGraph,
    provenance: AgentResultProvenance,
    state_value: Value,
) -> CheckpointCommitOutcome {
    let tenant_id = provenance.tenant_id().clone();
    let run_id = provenance.run_id();
    let registered = store
        .register_graph_definition(tenant_id.clone(), graph.clone())
        .await
        .unwrap();
    assert!(matches!(
        registered,
        GraphDefinitionRegistrationOutcome::Registered(_)
            | GraphDefinitionRegistrationOutcome::Idempotent(_)
    ));
    let admitted = store.admit_run(provenance).await.unwrap();
    let state = CheckpointState::new(
        graph.state_schema().clone(),
        BoundedJson::try_from_value(state_value).unwrap(),
    )
    .unwrap();
    let write = CheckpointWrite::initial(
        tenant_id.clone(),
        run_id,
        CheckpointId::generate(),
        graph.reference(),
        state,
        graph.entry_nodes().clone(),
    )
    .unwrap();
    store
        .append_control_plane_checkpoint(
            control_append(tenant_id, run_id, EventId::generate()),
            RunProjection::transition(
                admitted.lifecycle().revision(),
                RunTransition::Start {
                    started_at: admitted.lifecycle().admitted_at(),
                },
            ),
            write,
        )
        .await
        .unwrap()
}

fn schema(name: &str) -> (SchemaReference, Value) {
    let id = format!("https://stknot.com/schemas/tests/{name}/1.0.0");
    let document = json!({
        "$schema": "https://json-schema.org/draft/2020-12/schema",
        "$id": id,
        "type": "object"
    });
    let canonical = serde_json_canonicalizer::to_vec(&document).unwrap();
    (
        SchemaReference::new(
            id.parse::<SchemaId>().unwrap(),
            Version::new(1, 0, 0),
            Digest::sha256(canonical),
        ),
        document,
    )
}

fn state_schema() -> (SchemaReference, Value) {
    let id = "https://stknot.com/schemas/tests/driver-state/1.0.0";
    let document = json!({
        "$schema": "https://json-schema.org/draft/2020-12/schema",
        "$id": id,
        "type": "object",
        "properties": {"step": {"type": "string"}},
        "required": ["step"],
        "additionalProperties": false
    });
    let canonical = serde_json_canonicalizer::to_vec(&document).unwrap();
    (
        SchemaReference::new(
            id.parse::<SchemaId>().unwrap(),
            Version::new(1, 0, 0),
            Digest::sha256(canonical),
        ),
        document,
    )
}

fn capability(name: &str) -> CapabilityIdentity {
    CapabilityIdentity::new(
        PrincipalIdentity::new(
            "https://issuer.example.com/stateknot"
                .parse::<IssuerId>()
                .unwrap(),
            "runtime-driver-tests".parse::<SubjectId>().unwrap(),
        ),
        CapabilityReference::new(CapabilityName::new(name).unwrap(), Version::new(1, 0, 0)),
    )
}

fn provenance(tenant_id: TenantId, run_id: RunId) -> AgentResultProvenance {
    AgentResultProvenance::new(
        tenant_id,
        run_id,
        ThreadId::generate(),
        InvocationId::generate(),
        capability("driver-agent"),
    )
}

fn tenant(prefix: &str) -> TenantId {
    TenantId::new(format!("{prefix}-{}", RunId::generate())).unwrap()
}

fn test_payload() -> JournalPayload {
    JournalPayload::new(
        SchemaReference::new(
            "https://stknot.com/schemas/tests/control-event/1.0.0"
                .parse::<SchemaId>()
                .unwrap(),
            Version::new(1, 0, 0),
            Digest::sha256(b"runtime integration control event schema"),
        ),
        JournalEventKind::new("runtime-integration").unwrap(),
        BoundedJson::try_from_value(json!({"test": true})).unwrap(),
    )
    .unwrap()
}

fn control_append(tenant_id: TenantId, run_id: RunId, event_id: EventId) -> JournalAppend {
    JournalAppend::new(
        JournalExpectation::empty(),
        JournalEventIntent::control_plane(tenant_id, run_id, event_id, test_payload()).unwrap(),
    )
    .unwrap()
}

fn worker_append(
    tenant_id: TenantId,
    run_id: RunId,
    event_id: EventId,
    head: stateknot_core::JournalHead,
    fence: RunFence,
) -> JournalAppend {
    JournalAppend::new(
        JournalExpectation::exact(head),
        JournalEventIntent::worker(tenant_id, run_id, event_id, fence, test_payload()).unwrap(),
    )
    .unwrap()
}
