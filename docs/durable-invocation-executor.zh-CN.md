<!--
Copyright 2026 StateKnot contributors
SPDX-License-Identifier: Apache-2.0
-->

# 可恢复 Model/Tool 调用执行

`stateknot-runtime` 现在包含 Model/Tool 持久化账本与外部 Adapter
之间的 Provider-neutral 执行边界，已随精确版本 `0.1.0-alpha.1` 公共预览发布。
本文件记录代码已经执行的集成与恢复合约。OpenAI Responses、Anthropic Messages、一个严格 MCP
2026-07-28 Client-side Remote Tool 与一个严格 A2A 1.0 Remote Agent Profile
已接入该合约；这不代表 Stable API、更广 Protocol Conformance 或 Live-provider/
Partner Qualification 已完成。

英文版见 [Durable model and tool invocation execution](durable-invocation-executor.md)。

## 已实现边界

Runtime 当前提供：

- 启动阶段构建的不可变 `ModelProviderRegistry` 与
  `ToolProviderRegistry`，以精确的 Owner/Name/Version Capability Identity
  为键；
- Dispatch 前同时校验已持久化的 Invocation、启动快照和当前 Object-safe Provider
  的完整 Descriptor；
- 可信 `InvocationBudgetProvider` 边界：从持久化 Run Provenance
  解析有限剩余额度，不接受调用者自行填写的 Remaining Budget；
- 成对的墙钟与单调时钟观测，分别用于基于持久化记录的记账决策和活动 Deadline；
- 带稳定 Start/Terminal Event Identity 的 Durable-before-dispatch
  Model/Tool `StartAttempt` Commit；
- Unary Model、语义 Streaming 校验与累积，以及必需的持久化 Stream Event Sink；
- Tool 执行，并对 Write Effect 的 Cancellation/Deadline 歧义做显式分类；
- 针对精确 Unknown Tool Attempt 执行一次有界 Provider Reconciliation Probe，包含有限
  Deadline、Cooperative Cancellation、Poll Advice 校验与 Terminal Evidence 原子提交；
- 使用相同事务意图的有界 PostgreSQL 重试与精确 Lost-ACK Convergence；
- 保留 Terminal Handoff，只重试持久化而不重复 Provider/Tool I/O；
- 分阶段 Tool Path，把 Durable Start、Exactly-one Provider I/O 与 Terminal Commit 分离，
  供有界、有序的 Read-only Coordinator 使用；
- 关闭的 Public-safe Journal Schema，明确排除 Prompt、Argument、Response、Error、Endpoint Identity 与 Credential。

Model 或 Tool 代码运行期间不会保持数据库事务。

## 启动时冻结精确 Provider

只有在 Descriptor 和 Schema 已验证后才能注册 Adapter。每次部署构建新的不可变 Registry Snapshot；活动 Worker 下方的 Provider Selection 不得动态变化。

```rust,ignore
let mut model_bindings = ModelProviderRegistryBuilder::new();
model_bindings.register(model_adapter)?;

let mut tool_bindings = ToolProviderRegistryBuilder::new();
tool_bindings.register(tool_adapter)?;

let mut schemas = JsonSchemaRegistryBuilder::with_default_limits();
register_standard_invocation_execution_event_schema(&mut schemas)?;
register_application_schemas(&mut schemas)?;

let executor = DurableInvocationExecutor::new(
    store,
    schemas.build()?,
    model_bindings.build(),
    tool_bindings.build(),
    budget_provider,
    DurableInvocationExecutorOptions::default(),
)?;
```

Alias、Model Family、可变 Endpoint Routing 和 Fallback Selection
必须在 Invocation Intent 持久化前解析完成。恢复只接受持久化记录中的精确 Descriptor；缺失或变化的 Binding 会在外部 I/O 前 Fail Closed。

## 执行一个物理 Attempt

调用方需要保留一个 `ModelAttemptHandoff` 或 `ToolAttemptHandoff`，其中包含：

- 精确且仍存活的 `RunFence`；
- Prepared 或已被显式允许重试的已持久化的 Invocation Revision；
- 新的 Run-wide 物理 `AttemptId`；
- 分离且稳定的 Start/Terminal `EventId`；
- Cooperative Cancellation Signal；
- 必需的 Model Stream Sink 或可选 Tool Progress Sink。

使用该 Handoff 调用一次 `execute_model` 或 `execute_tool`。Executor 会：

1. 校验 Tenant/Run Scope 与可启动 Ledger State；
2. 检查该物理 Attempt 是否已经推进持久化 Ledger；
3. 解析精确 Provider 与可信 Remaining Budget；
4. 提交 `StartAttempt` 及其 Journal Event；
5. 只有全新的 `Committed` 结果才获得 Dispatch 权限；
6. 校验 Provider 的完整 Response、Stream、Result 或 Error；
7. 对精确 Invocation Head 提交 Terminal Fact。

以 Idempotent 方式观察到的 Start 只返回 `Recovered`，绝不再次调用外部 Adapter。它可能表示数据库 ACK 丢失，也可能表示另一个 Executor，因此不是新的 Dispatch Authority。

### 面向 Ordered Coordinator 的分阶段 Tool 执行

普通集成应调用 `execute_tool`。可信、有界 Coordinator 可以把同一个操作拆成三步：

1. `start_tool_attempt` 返回 `ToolAttemptStartOutcome`；只有 `Started` 携带新的 Dispatch
   Authority，`Recovered` 明确禁止 Provider I/O。
2. `dispatch_started_tool` 消费 `ToolDispatchHandoff`，精确执行一次 Provider Call，返回
   保留 Payload 的 `ToolTerminalCommitHandoff`，但不写 Terminal Journal Fact。
3. `commit_tool_terminal` 消费 Terminal Evidence，且不再执行 Provider I/O。

这个拆分允许 Coordinator 串行提交 Start、重叠 Policy-safe Read-only Call，再按语义顺序
串行提交 Terminal；它不授权 Parallel Write。Coordinator 必须限制 Retained Payload 数量，
Commit 或显式保留每一个 Terminal Handoff，在 Owner 取消时 Abort Child Task，并按照普通
Terminal Recovery Evidence 的规则对这些不可序列化值进行脱敏。丢弃 Dispatch Handoff 会
留下可观察的 `Executing` Ledger Revision，绝不会静默授予未来调用方重新 Dispatch 的权限。

## Streaming 合约

Streaming Request 必须携带 `Arc<dyn ModelEventSink>`。Runtime
按顺序验证并累积每一个语义 `ModelEvent`，等待 Sink 接受该精确 Event
后才继续 Poll。Sink 实现必须先按 `(attempt_id, sequence)` 基于持久化记录去重，再向外部暴露 Event。

累积出的 `ModelResponse` 只有在独立的 Terminal Ledger Commit
成功后才成为权威结果。缺少 Terminal Stream Event、Sequence 违规、无效 Provider Error、Sink Failure、Cancellation 或 Deadline 都会形成 Public-safe Model Error，不会形成成功 Response。

## Tool 歧义绝不转换成盲目重试

Read-only Tool 可以记录结果已知的 Cancellation 或 Deadline Failure。对于 Idempotent/Non-idempotent Write，取消、超时或无效 Failure Contract
可能发生在外部状态已改变之后。Executor 因此记录：

- `FailureCategory::AmbiguousExternalOutcome`；
- `ToolExternalEffect::Unknown`；
- `RetryAdvice::ReconcileFirst`。

Tool 持久化账本保持 `Unknown`，直到应用自己的 Reconciliation
确认外部结果。Executor 不会因为本地 Future 被丢弃就再次调用 Tool。

`ErasedTool` 可显式实现 `supports_reconciliation` 与 `reconcile`。如果不可变 Descriptor
没有声明 Status-query Support，启动 Registry 会拒绝 Provider 的实现声明；反向情况
是合法的：Descriptor 可以声明该 Operation，而当前 Binding 把执行留给独立授权的人工
Reconciler。

`DurableInvocationExecutor::reconcile_tool` 会在 Provider I/O 前重新加载精确 Invocation，
并且只接受原 Physical Attempt。它传入 `ToolReconciliationContext`：包含有界 Identity、
需要时稳定的 Idempotency Key、与已 Admission Run Deadline 取交集后的 Timeout，以及
Cancellation。Provider 只可返回：

- `Result` 或 Known-effect `Error`：完成 Schema/Provenance 校验，并通过稳定 Audit Event
  原子提交；
- `Pending`：不修改 Invocation，同时给出经过校验的 1 ms–1 h 延迟，交给基于持久化计划的 Node
  Retry；
- `ToolReconciliationProbeError`：Public-safe、不会递归 Reconcile，Retry Advice 只能是
  有界 `SafeAfter` 或 `Never`。

若重新加载时 Invocation 已 Terminal，Executor 会直接返回，不再 Probe。Unknown-effect
`Error`、递归 `ReconcileFirst`、非法 Poll Delay、Identity Drift 或不支持的 Observation
全部 Fail Closed。

`ToolReconciliationHandoff::result` 与 `::error` 现在提供可信 Runtime Commit Boundary。它们只接受绑定到精确 Unknown Invocation 与 Attempt 的证据。Result Evidence 在发生任何数据库 Mutation 前，还必须通过冻结的本地 Output Schema 校验。随后 `commit_tool_reconciliation` 会追加独立 Audit Event，并在 Live Worker Fence 下原子推进 Ledger，不执行 Provider Lookup 或 Tool I/O。相同 Event 的重试精确幂等；同一 Run 的 Successor Fence 可通过 `rebind_fence` 重新绑定。

Known Effect Evidence 会把 Invocation 解析为 `Failed`，成功证据会解析为 `Committed`，Effect 仍然未知的证据会有意保留 `Unknown`。Network Service 必须在这个 Trusted Worker/Operations API 前增加 Authorization 与 Evidence-source Policy。

Provider SDK 的隐藏重试同样必须关闭，除非 Adapter 能证明它复用精确 Provider Request Identity，并满足持久化 Descriptor 声明的语义。StateKnot 本身不会隐藏一次外部重试。

## 不重复 Dispatch 的 Terminal Commit 恢复

如果 Provider I/O 已完成，但 Terminal Database Commit 无法确认，
`execute_model` 或 `execute_tool` 返回拥有精确、Payload-redacted Recovery Handoff 的 Terminal Error。

```rust,ignore
match executor.execute_model(handoff).await {
    Ok(outcome) => consume(outcome),
    Err(ModelAttemptExecutionError::Terminal(error)) => {
        let recovery = error.into_recovery();
        persist_for_immediate_retry(recovery);
    }
    Err(error) => handle_pre_dispatch_failure(error),
}
```

只能把该值传给 `commit_model_terminal` 或 `commit_tool_terminal`；两者都不会执行 Provider I/O。如果原 Lease 在外部调用期间过期，先取得同一 Tenant/Run 的当前 Live Fence，再调用 `rebind_fence`。Store 仍会做权威的 Live-fence 校验。

Terminal Recovery Payload 含应用数据，因此有意不支持序列化或打印。只在可信进程内存中保留，并在有界 Lease Recovery Workflow 内立即重试。若进程在外部完成后、Terminal 持久化前崩溃，恢复从持久化 Executing Ledger 开始：Write Tool 必须 Reconcile；Model 是否可重新尝试由应用根据持久化 Retry Contract 决定。

### 写入进程退出后，如何处置已留存的工具错误

先按原租户、Run 和调用 ID 重读记录。若已是 `Unknown`，跳过错误写入。若仍为
`Executing`，租约过期无法证明外部操作的结果。只有可信宿主独立留存了原始
`ToolError` 及其对应的执行记录头，才可继续以下步骤。否则保留原状态，转交人工核查。
禁止重建私有 Terminal Handoff 或重发业务请求。

1. 核验证据来源和完整性。宿主的当前授权必须绑定原执行记录头、外部效果为
   `Unknown` 的完整错误、当前有效的 Worker Fence 和唯一且固定的恢复事件 ID。
   单独审计这次授权。
2. 在日志头未变化的情况下，构造精确匹配该头的 Worker `JournalAppend`，
   使用通过 Schema 校验的 `tool-error-committed` 事件，以 `RecordError` 调用
   `PostgresStore::advance_tool_invocation`。错误内容不得进入事件载荷或日志。
   若确认丢失，原样重放追加请求、预期调用头与状态转换。若发生冲突，先重读并重新评估。
3. 重读已持久化的 `Unknown`，再单独取得当前查询授权，通过 `reconcile_tool`
   核对原始回执。没有授权或证据不足时，保持结果未决。

[PostgreSQL 进程中断测试](../crates/stateknot-runtime/tests/postgres/failure_close_tool_unknown_transition_commit_loss.rs)
由测试控制进程保管夹具的原始错误和回执。实际部署须自行提供可信的证据保管和授权机制。

## Budget 与 Deadline 所有权

`InvocationBudgetProvider::remaining` 必须重新加载已 Admission Run
的不可变 Budget 和累计持久化 Usage，对精确 Invocation/Attempt 执行 Policy，并在给定可信时间返回有限 `BudgetRemaining`。Executor 在 Durable Start
前检查 Model Attempt/Turn/Token/Byte Capacity，以及 Tool/Write-call Capacity。

已启动 Attempt 的恢复发生在 Provider Lookup、Clock Access 和 Budget Evaluation
之前。这个顺序不可改变：即使部署已变化，或原始 Start 后额度已消耗，Lost ACK 仍必须可以恢复。

## 公开 Journal Schema

通过 `register_standard_invocation_execution_event_schema` 安装 Schema。其不可变 Identity 为：

```text
https://stknot.com/schemas/runtime/invocation-execution-event/1.0.0
```

八种 Operation 覆盖 Model/Tool Preparation、Start，以及 Terminal Response/Result/Error Fact。每个 Event 只暴露 Binding Kind、Logical Invocation ID、Physical Attempt ID 和 Intent Digest。应用 Payload 保留在各自有界 Ledger 中。Reconciliation 复用不可变 Tool Result/Error Operation Shape，同时使用独立 Journal Event Kind 让恢复动作可审计。

## 运维要求

至少观测：

- 按 Boundary Kind 分类的 Admission、Durable Start、No-dispatch Recovery 与 Terminal Commit；
- Provider Duration、Deadline/Cancellation Result 与 Contract Violation；
- 已接受 Stream Event 与 Durable Sink Failure；
- 等待 Reconciliation 的 Ambiguous Tool Outcome；
- Mutation Retry 与保留的 Terminal Handoff；
- Exact-provider Lookup 与 Budget-provider Failure。

若 Terminal Handoff 在 Lease Recovery 前仍无法 Commit、出现任何 Contract Violation，或 `Unknown` Tool Invocation 持续增长，应告警。禁止从 Recovery Handoff 记录 Descriptor Secret、Request/Input Byte、Response/Result、Model Error 或 Tool Error。

## 验证证据与剩余 Blocker

真实 PostgreSQL Integration Coverage 已证明：

- Model Call 期间原 Fence 被取代后，Terminal Evidence 会被保留、Rebind 到新 Live Fence、只 Commit 一次，并且后续重试不重新计算 Budget、不重新 Dispatch；
- 七个语义 Model Stream Event 按序到达持久化 Sink，累积为已提交 Response，Duplicate Recovery 不再产生 Event 或 Provider Call；
- Timed-out Idempotent-write Tool 记录 Ambiguous/Reconcile-first Outcome；Schema-invalid Reconciliation 被拒绝且不发生 Mutation；权威 Result 或 Known-effect Error Evidence 可提交；相同重试会收敛，且 Tool 不会被再次调用；
- 严格 MCP Adapter 在真实 Loopback MCP Exchange 与 PostgreSQL 16/17 上通过同一套 Durable-before-dispatch 与 Reconciliation Proof；
- 严格 A2A Adapter 在 PostgreSQL 16/17 上证明真实 Loopback Send 前已有 Executing
  Revision、Lost Response 会持久化为 `Unknown`，且 Recovery 不会重新 Dispatch 同一
  Invocation；
- Provider-native Agent Run 会持久化 Unknown Tool Call、为 Pending Reconciliation
  安排持久化延迟 Retry、在后续 Lease 下解析结果并继续 Model Turn；两次 Probe 期间只有
  一次 Business Call。

该边界仍是 pre-alpha。第一方 OpenAI Responses/Anthropic Messages Adapter 与强类型 Agent
Contract、原子 Admission，以及在预置 Provider-native Graph 内从持久化记录组装 Transcript 已实现；
应用持久化 Model Stream Sink、Authorization-first Network Reconciliation Service、部署专用 Price Table 与 Artifact Evidence、Telemetry 与 Live-provider Qualification 尚未完成，因此还不能
声称生产支持。
