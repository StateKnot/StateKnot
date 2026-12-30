<!--
Copyright 2026 StateKnot contributors
SPDX-License-Identifier: Apache-2.0
-->

# Core 公共合约示例

状态：已经实现的源码证据，对应
[RFC-0001](rfcs/0001-core-domain-and-capability-model.md) 的第 1 项验证门禁。
RFC 仍为 Draft，公共 API 尚未稳定。已发布 `0.1.0-alpha.1` 仍是预览版；
本指南跟踪当前源码证据，不表示所有增量已包含在发布包中。

四个 `stateknot-core` 示例无需 Model Provider SDK、Tokio、数据库、HTTP Server
或协议 SDK 即可编译和运行。它们调用真实的有界构造器与 Fail-closed 校验路径，
不是伪代码。

## 运行验证

`JournalPayload.data` 与 `AgentResult.output` 按构造器已接受的
`JsonLimits::MAXIMUM` 解码。完整 Journal envelope 仍须满足 2 MiB 上限，结果的
provenance 与用量检查继续生效；合法大值往返不再隐含受 reader 的 256 KiB 默认值限制。
独立 `BoundedJson` 保留默认 256 KiB profile。回归还验证完整 envelope 越界拒绝，以及
解码字符串越界时提前停止、不会继续读取后面的畸形字段。规范字节与 schema pin 不变。

```console
cargo check -p stateknot-core --examples --locked
cargo run -p stateknot-core --example first_agent --locked
cargo run -p stateknot-core --example typed_tool --locked
cargo run -p stateknot-core --example model_stream --locked
cargo run -p stateknot-core --example protocol_adapter --locked
cargo test -p stateknot-core --test dependency_boundary --locked
cargo test -p stateknot-core --test fixture_catalog --locked
cargo test -p stateknot-core --test child_account_upgrade --locked
cargo test -p stateknot-core --test public_type_inventory --locked
cargo test -p stateknot-core --test public_enum_variants --locked
cargo test -p stateknot-core --test canonical_execution_wires --locked
cargo test -p stateknot-core --test canonical_time --locked
PROPTEST_RNG_SEED=20261008 cargo test -p stateknot-core --test canonical_values --test value_properties --test nested_json_properties --test budget_composite_properties --test graph_state_properties --locked
cargo test -p stateknot-core -p stateknot-integrations -p stateknot --doc --locked
cargo test -p stateknot-runtime --test tool_registration --locked
```

CI 包含单独命名的示例编译步骤。依赖边界集成测试还会读取锁定的 Cargo
Metadata，并把全部直接普通依赖和开发依赖与已审查白名单比较。新增、重命名直接
依赖或加入 Target-specific 依赖，都会让门禁失败，直到 Core Runtime-neutrality
审查被显式更新。

## 封闭的兼容性 Fixture 语料库

版本化的 `catalog-v1.json` 对当前提交的全部 50 份 Core 兼容性 Fixture
文档建立封闭清单。每个条目以 SHA-256 绑定文件的精确字节，其中包括刻意无法按
RFC 8785 Canonicalize 的非法输入反例。目录根摘要则通过带 Domain Separation 的
RFC 8785 Preimage，绑定有序的路径、Schema 与内容摘要记录。

授权部分现已固定两种完整 Tool Receipt（绑定与未绑定 Skill Acting Window），
以及完整的 Skill Approval、Open Request、Acting Window 与 Revocation 记录。
可执行向量会校验每个保留摘要、Payload Redaction、封闭 Schema、严格的 Source /
Duration 解码，并验证 Identity、Input、Expiry、Reason 或 Digest 被篡改后必须
Fail Closed。

集成门禁会拒绝未登记、缺失、乱序、重复、过大、包含重复键、路径越界、Schema
冲突、内容变化或没有 Rust 测试引用的 Fixture。每份已登记文档仍必须被可执行的
Rust 兼容性测试消费；只有 Digest 不等于测试覆盖。

这让现有证据语料可审查且可检测篡改。下方清单已补齐当前根导出类型的逐型基准，
目录数量本身不是覆盖率；变体组合、属性/fuzz 和历史验收仍有独立门禁。

[RFC-0023 草案](rfcs/0023-media-type-input-schema.md) 修正 `MediaType` 输入/default
schema，使其接受 reader 已支持并规范化的大小写混合名称。精确 CI 反例及真实
上一源码的 artifact schema 已保留。35 个受影响的嵌套输入 pin 显式变化；全部
原有 314 个输出 pin 和规范 wire 保持一致。使用新的不可变输入 schema/Tool 版本，
为已准入工作和回滚保留匹配的原 executable 与 registry。最终源码验收及草案
接受仍待完成。

### 跨版本恢复子 Run 预算账户

[升级测试](../crates/stateknot-core/tests/child_account_upgrade.rs)读取已发布的
[`stateknot-core 0.1.0-alpha.1`](https://github.com/StateKnot/StateKnot/tree/9f697735b8a0164197bd06697d07d8c63d169b68/crates/stateknot-core)
写出的预留和结算记录，并分别核对规范字节的摘要。预留记录与
`core-admission-transcript-wires-v1.json` 的 `/children/accounts/1` 相同。
[已结算快照](../crates/stateknot-core/tests/fixtures/core-child-account-alpha-v1.json)
记录了一个失败的子 Run。无论从结算前还是结算后恢复，应用同一回执只计入
7 个输入令牌和 11 微美元。子 Run 的扇出峰值留在子级。父 Run 后续用量可耗尽
美元余额。即使只超出 1 微美元，账户也保留超额费用并阻止继续准入。
测试还验证冲突回执、未知账户版本和用量损坏会被分别拒绝。

复现时，在工作区外的空目录中解压已发布的 crate。先核对原包的 SHA-256 为
`2c262ff26419879425dd7435107c128513e45f6ba763df5ce453605c35b3ac7e`。
把[测试导出函数](qualification/child-account-alpha-writer.rs)追加到解压副本的
`src/child_run_budget_tests.rs`，在副本内运行
`cargo +1.88.0 test --locked --lib export_account_for_upgrade`。
将 `reserved.json` 和 `settled.json` 的 SHA-256 与升级测试中的两个常量比对。
这两份快照均使用账户格式 v1。数据库升级、进程替换和其他发布版本仍须分别验证。

### 值类型的 Fixture 与属性测试映射

[`canonical_values.rs`](../crates/stateknot-core/tests/canonical_values.rs)
将 38 个公开值类型映射到固定的正向和负向向量。每个正向值经过解码、保持原值的
序列化、RFC 8785 规范化，再从相同规范字节解码，摘要必须保持一致。测试使用真实
公开类型，覆盖全部 18 种宏生成的 UUIDv7 标识符。源码清单门禁会拒绝新增标识符
却没有接入类型化 Fixture 和属性测试的变更。

| 公开类型 | 固定 Fixture 分区 |
| --- | --- |
| `RunId`、`ThreadId`、`EventId`、`FailureId`、`MessageId`、`ArtifactId`、`AuthorizationReceiptId`、`SkillActivationApprovalId`、`SkillActingWindowId`、`InvocationId`、`InterruptId`、`TimerId`、`DeliveryId`、`DestinationId`、`CheckpointId`、`QuarantineId`、`AttemptId`、`SchedulerReservationId` | `core-identifiers-v1.json`：`uuid_v7` |
| `TenantId`、`SchedulerShardId`、`AgentSubmissionKey` | `core-identifiers-v1.json`：`tenants`、`shards`、`submission_keys` |
| `Version`、`Digest` | `core-scalars-v1.json`：`versions`、`digests` |
| `Timestamp`、`DurationMillis` | `core-time-v2.json`：`timestamps`、`durations_millis` |
| `TokenCount`、`ByteCount`、`ExecutionCount`、`CurrencyCode`、`Money` | `core-accounting-v1.json`：`counts`、`currencies`、`money` |
| `IssuerId`、`SubjectId`、`PrincipalIdentity` | `core-identity-v1.json`：`issuers`、`subjects`、`principal_identities` |
| `SchemaId`、`SchemaReference` | `core-schema-v1.json`：`ids`、`references` |
| `CapabilityName`、`Scope`、`ScopeSet` | `core-authorization-v1.json`：`capability_names`、`scopes`、`scope_sets` |

[`value_properties.rs`](../crates/stateknot-core/tests/value_properties.rs)、
[`nested_json_properties.rs`](../crates/stateknot-core/tests/nested_json_properties.rs)、
[`budget_composite_properties.rs`](../crates/stateknot-core/tests/budget_composite_properties.rs) 和
[`graph_state_properties.rs`](../crates/stateknot-core/tests/graph_state_properties.rs)
提供 RFC-0001 第 3 项要求的独立模型。加上 18 个标识符属性，共 44 个属性测试，
每个运行 256 个有界生成样例。CI 固定种子便于复现，完整工作区测试同时保留普通
随机种子运行。

| 要求 | 可执行模型与保留的既有覆盖 |
| --- | --- |
| 构造边界 | 身份的 ASCII/长度文法与构造和 Serde 一致；UUID 保留全部身份位，拒绝其他所有版本和 variant 类别；版本/摘要保留完整整数和字节值；时间覆盖完整范围并拒绝越界；时长拒绝数字格式、溢出和精度丢失；币种要求大写 ASCII。Schema ID 要求规范 HTTPS，issuer 身份刻意保留精确大小写。Core 各模块已有的内容、descriptor 和调用限制属性继续执行。 |
| 规范化稳定性 | 表中每个类型经过规范解码后保持 wire 值和摘要。任意 Unicode 对象键与独立 UTF-16 排序模型一致，固定补充平面/私用区反例防止误用 Rust 字符串顺序。含 Unicode key/value 和安全整数叶子的嵌套数组/对象与独立递归规范字节模型及 SHA-256 一致。现有 JSON、Graph、Checkpoint、barrier 和恢复顺序属性继续执行。 |
| 预算算术 | 三种 count 和 Money 的加、减、乘与 checked `u64` 一致；跨币种运算失败。时长算术与非负 `i64` 一致。七个复合模型通过独立 `u128` 会计与币种 map 核对全部 20 个用量字段、19 个有限标量限制、三种峰值、部分限制层交集及 16 个币种上限，覆盖累计、合法/非法累计余量、收窄、deadline 等值、direct + child 预留及剩余容量扣除。每个生成的容量样例也执行成功路径；确定性矩阵逐字段/币种拒绝溢出及第 17 种币种。`budget.rs`、`budget_reservation_tests.rs` 和 `child_run_budget_tests.rs` 的既有属性与结算检查继续执行。 |
| 委托交集 | caller、grant、policy scope 与三方位集合交集一致，满足结合律且不能扩大任何参与方权限。已有两方交换律和幂等模型继续执行。 |
| 扩展限制 | 完整 map 字节、单 key 字节和条目数接受精确边界，拒绝收窄一个单位；重复条目失败。独立嵌套树模型核对紧凑字节、深度、容器条目、排除 key 的值节点、解码字符串字节与 key 字节；raw/materialized 构造均符合收窄 profile，精确边界通过、减一拒绝，尾部空白命中 raw 字节门禁。Opaque/schema-bound 扩展的构造和收紧会重新验证原先较宽的值，不能绕过逐值限制。既有插入顺序/字节会计属性与硬限制确定性测试继续执行。 |

### 子任务结算与恢复

[子任务账户模型](../crates/stateknot-core/src/child_run_budget_tests.rs)在上述模型之外，
分别检查尚未结算、已结算一个子任务和全部结算三个状态。两个子任务各预留四分之一容量，
按生成的顺序结算。每次重新读取规范字节后，用独立计数核对父任务直接用量、已结算费用、
输入令牌及美元和人民币剩余额度。未结算的预留占用容量，只有实际费用计入支出。
已知超支必须保留，重放不能再次收费。该模型验证 Core 值，数据库事务和进程恢复另测。

这个模型位于 Core 的库内测试中。Quality 任务使用下方固定种子单独运行它，
并核对指定名称的测试确实通过。完整工作区测试另用随机种子运行该模型。

```sh
PROPTEST_RNG_SEED=20261008 cargo test --locked -p stateknot-core --lib -- \
  child_run_admission::tests::budget_account::sibling_account_recovers_spend_and_capacity_at_each_settlement --exact
```

### 三个验收场景的领域值映射

以下按[场景工作流](scenarios/README.md)核对 RFC-0001 第 8 项。应用载荷须使用固定的
`SchemaReference` 和有界数据。成功解码本身不授予权限。

| 工作流 | 领域值与绑定 | Core 之外的责任 |
| --- | --- | --- |
| GS-001 提交与 SSE | `TenantId`、`AgentSubmissionKey` 和 `AgentAdmissionIntent` 标识请求。`AgentAdmissionAuthority` 记录主体、权限范围、策略身份、摘要和证据。`JournalHead` 将事件位置和摘要绑定到 Run。 | 宿主验证签发方、隔离租户、逐操作授权，包括重放。SSE 游标属于传输层。 |
| GS-001 调查与报告 | `AgentRequest` 承载事件输入。`Message` 及 `ContentMetadata` 标注不可信内容。`ModelInvocation` 和 `ToolInvocation` 记录尝试与结果。`AgentResult` 承载结构化报告、制品、来源和用量。 | 报告 schema 必须限制证据引用、操作和剩余风险的大小。只有应用可提供受信的 `Instruction`。 |
| GS-001 写入与 GS-002 审批 | `InterruptRequestIntent` 绑定租户、Run、中断 ID、动作摘要、主体要求、范围和到期时间。`InterruptResolutionIntent` 将审批人和决定绑定到原请求头。`ToolAuthorizationReceipt` 绑定描述符、输入、策略和物理尝试。 | 签发和核验审批令牌时，宿主须绑定工具版本、规范参数、风险、审批人、策略、一次性随机值和到期时间。参数改变后原回执不能授权。幂等工具从原 `InvocationId` 派生 `ToolIdempotencyKey`。凭据在持久化载荷之外解析。 |
| GS-001/002 限额与失败 | `ResolvedBudget` 涵盖轮数、令牌数、调用、写入、截止时间、并发、字节与各币种上限。用 `BudgetUsage` 和 `ChildRunBudgetAccount` 核算。`RunFailure`、`RunCancellationRequest` 与 `RunLifecycle` 保留结果。 | 计价和审批策略来自固定部署。无法证明结果的写入保持 `Unknown`，直到可对原 `ToolInvocation` 对账。持久化的 `JournalEvent` 提供审计来源，导出归 R3。 |
| GS-002 计划、挂起与灰度部署 | 固定请求中的目标、`ArtifactRef` 中的计划和 `Checkpoint` 中的图与状态 schema。`InterruptRecord` 和 `DurableTimerRecord` 保存等待。`RunLease` 与 `RunFence` 控制接管。`PendingNodeResult` 与 `CheckpointBarrier` 将已完成工作绑定到后继路由。 | 图须声明不同审批权限和灰度、二次审批、回退分支。Store 执行栅栏与保留规则。法律保全和归档证据独立于 `RetentionClass`。 |
| GS-003 发现与委托 | 适配器核验 `A2aAgentCard`、`A2aAgentInterface` 和 `A2aSecurityScheme`。远端上下文、任务与消息 ID 独立于本地 `RunId` 和 `InvocationId`。发送前绑定本地权限、收窄后的 `ScopeSet`、截止时间、预算和允许的制品表示。 | 宿主控制目的地、凭据受众、扩展协商和数据释放。远端元数据不能扩大本地权限。 |
| GS-003 回应、更新与取消 | `A2aMessage`、`A2aTask`、`A2aSendMessageResponse`、`A2aTaskStatus` 与 `A2aStreamEvent` 属于适配器。追加输入须绑定 `RunInterruptKind::Input` 并经过授权解决。本地取消请求不能证明远端已终止。 | R4 须持久化 ID 映射、事件游标及取消结果。`OutboxDeliveryIntent` 和 `DeliveryFence` 提供本地投递事实。目的地鉴权、重试到期和接收方去重须独立取证。 |
| GS-001/002/003 制品交接 | `ArtifactIdentity` 限定租户与 ID。`ArtifactRepresentation` 绑定媒体类型、长度、摘要与可选 schema。`ArtifactProvenance` 关联主体、Run 与事件。`ContentMetadata` 记录信任、安全标签和脱敏状态。`ArtifactParents` 和 `RetentionClass` 保留来源关系及保留类别。 | 发布前核实实际字节和准确的存储版本。远端 URL 须经接收策略核验。对象生命周期验收归 R2。 |

这些绑定说明各场景所需的领域值。完整审批服务、持久化 A2A 投影和三个场景的实测仍需独立证据。

### Graph 状态与 checkpoint 模型

两个模型覆盖 [RFC-0002](rfcs/0002-deterministic-graph-and-scheduler.md) 当前根
barrier 和 checkpoint 完整性契约。生成样例同时打乱节点定义插入顺序与结果输入
顺序，比较相同的已提交事实及固定 journal anchor。对顺序敏感的 reducer 必须与
独立构造的状态一致；显式 route 必须与独立集合并集模型一致。两份已提交后继
checkpoint 的规范字节与摘要必须完全相同。

含 Unicode key 的 map 状态组成一至十三代 checkpoint。独立 UTF-16 规范字节模型
核对状态、意图与记录三类摘要的 preimage，包括 domain separator、精确
schema/graph reference、父 head 与 journal anchor。每条记录从这些字节往返；修改
状态 data 却保留旧摘要时必须拒绝。Barrier 使用精确 schema pin 与严格 typed
应用校验器，没有任意接受输入的替代校验。

这些是纯 Core 模型，不构成 runtime schema 注册、数据库事务、不同实际 journal
历史、同 Run 嵌套执行或生产容量的资格验证。既有 graph/barrier/recovery 及真实
PostgreSQL 检查仍须执行，RFC-0002 保持 Draft。

本轮值类型证据继续保留。下面的根导出清单补齐全部当前公开序列化类型的
基准映射；剩余变体组合、嵌套属性及历史迁移验收继续开放。这些测试不构成生产容量、fuzz 资格验证或新版本发布。

[`canonical_time.rs`](../crates/stateknot-core/tests/canonical_time.rs) 还检查时间戳
20 个数字位置上的全部 2,360 种 ASCII 非数字替换，以及保持字节长度和分隔符的
Unicode 替换。直接解析、JSON 文本/值 reader 和保留的嵌套 Run transition 均拒绝
非法时间戳。所有构建 profile 都先校验数字，再执行算术；有效 wire 字节、范围和
schema pin 保持精确一致。

### 完整执行 wire 的类型映射

[`canonical_execution_wires.rs`](../crates/stateknot-core/tests/canonical_execution_wires.rs)
为另外 67 个公开类型提供逐型映射：62 个封闭对象/带标签的变体及五种身份集合。
显式 JSON pointer 将 `core-execution-wires-v1.json` 中的 104 个正向向量交给真实
公开 reader。每个向量在规范往返后保留 wire 值、RFC 8785 字节和摘要。对象向量
拒绝错误形状、未知授权字段及原始重复键；32 个显式选择的本地可验证摘要字段
额外拒绝替换和遗漏。集合拒绝错误形状、重复身份，并固定空集合是否允许。

| 公开类型 | 完整 fixture 类型族 |
| --- | --- |
| `CompiledGraph`, `GraphExecutionLimits`, `GraphNode`, `GraphReducerReference`, `GraphRoute`, `GraphRoutes`, `ReadyNodes` | `graph` |
| `CheckpointHead`, `CheckpointState`, `CheckpointWrite`, `GraphReference`, `CheckpointBarrier`, `BarrierResultHeads` | `barrier` |
| `NodeActivation`, `RunFence`, `JournalHead`, `NodeAttempt`, `NodeAttemptStart`, `NodeAttemptStartHead`, `NodeAttemptCompletion`, `NodeAttemptOutcome` | `node_attempt`, `node_result` |
| `NodeControl`, `NodeStateChange`, `NodeStateUpdate`, `NodeTerminalOutput`, `NodeWait`, `NodeWaits`, `NodeInvocationBinding`, `NodeInvocationBindings`, `PendingNodeResult`, `PendingNodeResultHead`, `PendingNodeResultIntent` | `node_result`, `durable_wait`, `model_invocation` |
| `DeliveryFence`, `OutboxDestinationRef`, `OutboxDelivery`, `OutboxDeliveryIntent`, `OutboxDeliveryHead`, `OutboxAttempt`, `OutboxAttemptStart`, `OutboxAttemptStartHead`, `OutboxAttemptCompletion`, `OutboxAttemptOutcome` | `outbox` |
| `InterruptRecord`, `InterruptRequest`, `InterruptRequestHead`, `InterruptRequestIntent`, `InterruptResolution`, `InterruptResolutionIntent`, `InterruptResolver`, `DurableTimer`, `DurableTimerHead`, `DurableTimerRecord`, `TimerFiring`, `TimerFiringIntent`, `TimerRegistrationIntent`, `WaitRegistrationIntent`, `DurableWait` | `durable_wait` |
| `ModelInvocation`, `ModelInvocationIntent`, `ModelInvocationHead`, `ModelInvocationState`, `ModelInvocationTransition` | `model_invocation` |
| `ToolInvocation`, `ToolInvocationIntent`, `ToolInvocationHead`, `ToolInvocationState`, `ToolInvocationTransition` | `tool_invocation` |

无字段的带标签变体现通过共享封闭对象 reader 拒绝额外字段，修复节点
control/state change、prepared model/tool state、Journal source/expectation
及 Pending Run state 的既定默认拒绝契约。有效 wire 字节、Rust 变体和生成的
schema pin 保持一致。此前被吞掉的字段属于非法输入；本次不重写已存记录，
也不将这类输入视作历史兼容向量。已严格解码的 RetryAdvice 保留为回归对照。

原有八个类型族测试将构造器和完整历史逐值对照到新文档，同时保留先前冻结的
摘要断言。先前 39 份文档的字节保持一致。新向量包含未完成/成功/失败的节点与
Outbox attempt、未解决/已解决的 interrupt、未触发/已触发的 timer、四种节点
control、model/tool 两种绑定、模型重试及已提交工具调用历史。

仅含引用的摘要不一定能在该类型内部独立验证：schema pin、外部目的地快照和
部分 invocation head 需要可信注册表或完整历史。矩阵只对显式选择的字段要求
本地 checksum 拒绝，并继续保留上下文相关的完整性和派发测试。本项是当前源码的
fixture 证据；N-1/N-2 迁移、剩余类型族/变体组合及完整 C2/C3 审计继续开放。

### 封闭的公开类型与 schema 清单

[`public_type_inventory.rs`](../crates/stateknot-core/tests/public_type_inventory.rs)
将全部 584 个根导出项与
[机器可读清单](../crates/stateknot-core/tests/fixtures/core-public-type-inventory-v1.json)
逐一比较：569 个类型、11 个 trait、四个常量。编译器核对 314 个同时支持
`Serialize` 与 `DeserializeOwned` 的类型、两个仅支持输出的类型，以及
253 个已审查且没有 `Serialize` 或 `DeserializeOwned` 的 Rust 类型实例。每个 reader 均有显式
fixture 文件/JSON pointer、规范 wire 摘要和生成的 JSON Schema 摘要；
`BudgetRemaining` 提供第 315 个 schema pin；独立输出清单另固定全部 315 个
序列化 profile，已变更 pin 必须显式审查。319 项矩阵检查拒绝不匹配的
标量/集合形状、189 个封闭对象向量的未知字段及原始重复已知键。
Bounded JSON 与扩展 map 保留开放 key 语义。新增导出、缺少逐型证据和意外
引入的 Serde 实现会使 CI 失败，直至完成明确审查。

### 嵌套字段与可选语言标签

[字段遍历程序](../crates/stateknot-core/tests/support/wire_members.rs)按实际编码位置
定位每个对象成员，包括数组中的对象。类型清单的 315 份样本包含 5,988 个字段位置，
其中 5,199 个位于嵌套对象中。298 个枚举分支包含 1,116 个位置，其中 897 个位于
嵌套对象中。两组语料有重叠。每个位置分别重复一次原字段，即使宽松解析器仍能
读出原值，类型读取器也须拒绝重复键。[schema 回归](../fuzz/src/lib.rs)另行逐个
省略字段和替换为 null。读取器接受的输入必须符合输入 schema，重新编码后还要
通过输出 schema 验证和往返检查。

[RFC-0029](rfcs/0029-text-content-language-input.md)修正了上述检查发现的偏差。
`TextContent.language` 省略或为 null 时均读作 `None`，写出时均省略该字段。
[20 个输入 schema](../crates/stateknot-core/tests/fixtures/core-text-language-input-schemas-v1.json)
发生变化，其中 19 个属于外层类型。全部 315 个输出摘要不变。升级时分配新的不可变
输入 schema URI、schema 版本和 Tool 版本。为已准入的任务和回滚保留原注册表及
执行器。[注册测试](../crates/stateknot-runtime/tests/tool_registration.rs)核实了
新执行器遇到旧输入摘要时会在调用工具之前拒绝启动。

未发布的 `AgentTerminalValidationInputs` 保存真实可信 descriptor 的身份、
输入/输出 schema、完整 `AgentRequest` 与 `ResolvedBudget`。
`AgentResult::validate_for_terminal_inputs` 复用 `validate_for` 的原验证谓词
和错误顺序；预期 provenance 仍须来自已认证的原 Run。构造或解码不授予准入或
执行权限。封闭 reader 保留请求输入的原最大 profile，Debug 隐藏输入内容。
固定的类型化 fixture 与回归覆盖原错误顺序、成本、最大字段、往返、超限输入
提前拒绝、positional/未知字段。普通 Root 持久化及上线流程仍在
[RFC-0022 草案](rfcs/0022-namespaced-graph-frames.md)下开发。

[RFC-0022 草案](rfcs/0022-namespaced-graph-frames.md) 当前新增六个实验性帧
reader、四个 Rust-only 错误类型、两个 Rust-only plan 和一个入栈复合记录。帧身份/检查点与调用声明有独立当前源码
fixture、九项帧检查、两个各 256 样例的独立模型及编译器负向检查。
`CompiledGraph` 的可选 `frame_calls` 纳入定义摘要，因而其生成 schema 和
包含它的 `ChildRunAdmissionIntent` schema 的两个 profile 均显式更新；
其余原有 schema pin、根图 canonical wire 和定义摘要保持一致。
类型检查不构成嵌套执行支持；编译器/注册表闭包、driver/SQL 及故障验收
在草稿 PR 中持续开发。下方 RFC-0021 的 181 个对象及 308 个 pin 是其
采用时的原有基线，六个新增对象沿用同样的 map-only 门禁。
Scoped recovery 保留完整 frame，拒绝 sibling/root 证据，并在接管后复用
已提交结果。帧屏障核对精确 ready activation、有界结果集和规范顺序，
复用根图的 schema/reducer/control 校验；旧根屏障保持关闭。另有四项恢复、
五项屏障检查和一个各 256 样例的独立求和/摘要模型，数据不能推断
active leaf、fence 或父返回权限。
调用准备核对精确声明、目标及 caller，并创建隔离的初始状态快照；返回准备
要求精确子 checkpoint 与 terminal plan，仅生成固定 route 的父节点结果。
调用 profile 共十一项构造器检查。这些 Rust-only 方法复用原有数据类型，
不新增 wire/schema pin，也不授权持久化或派发。PostgreSQL 迁移 27 加入
scoped 外键及显式根查询；帧入栈/返回事务、等待所有权和故障验收仍待交付。

`GraphFrameEntryPlan` 在事件生成前绑定精确 caller/target、隔离 checkpoint
意图、独立框架 attempt 和 worker fence。版本化本地事件 schema 仅携带身份
与摘要；materialize 核对完整事件与精确前驱，生成同一 journal anchor 的 start、
scoped checkpoint 和一个复合投影摘要。`verify_committed` 重新核对全部组成，
拒绝独立有效的替换 start/checkpoint 及单个组件投影。九项 Core 检查及生产离线
schema 注册表检查覆盖该数据边界；Rust-only plan/记录/错误没有新增公开 Serde
reader 或改变原有类型 schema pin。实际入栈事务、继承限制、active leaf 和
数据库时钟下的 live fence 校验仍须实现。

实验性 Store Schema 28–32 已接通完整准入、帧内普通节点、作用域屏障、框架 caller
接管和完整返回。专用返回事务将已保存的 terminal 证明与当前物理 caller、精确父
结果、完成、stack 弹出及 journal 原子结算；父状态通过自己的屏障继续推进。
恢复先验证全部组件，再考虑新回调或权限。共享 DIRECT 用量下界和有界事务内
证明在嵌套返回后保持有效。非空源码升级、默认栈七层级联和真实受限 LOGIN
路径有原生测试。迁移 32 用版本 2 的完整 Store 屏障原子绑定叶帧等待、原生命周期
版本、全部注册及 Run 等待投影；保留版本 1 非等待字节与 Core pin。恢复验证完整
解析/触发/放弃事实，全部条件完成后在新租约下续接原叶帧。默认栈回归与独立
runtime LOGIN 路径已经执行，最终源码验收仍待收齐。全帧关闭、实际嵌套 driver 和完整故障验收仍是
独立草案门禁，不改变已发布 alpha.1 的支持范围。

`PostgresStore::load_active_graph_frame` 在同一有界 repeatable-read 快照内认证
活动叶的完整检查点，以及最多七层入口、当前检查点和物理 caller 的紧凑绑定。
接管保留实际历史和整个 Run 的结构性 DIRECT 下界；缺失 stack、隐藏开放作用域、
虚增生命周期计数和等待终态替换会被拒绝。取消后的快照继续保留开放栈，交由
后续完整关闭事务处理。读取不授予执行权限，结构下界不能替代普通节点/provider
的完整会计。Schema 32、Core pin 与既有 wire 不变；整栈关闭和真实嵌套 Driver
仍待完成。


[RFC-0021](rfcs/0021-core-object-readers.md) 要求全部 181 个封闭对象 reader
使用已公布的对象形状。流式 map 门禁复用原 owned 字段 reader、重复/未知字段
检查和构造器，无需额外 JSON 树。矩阵通过文本和 Value 两种 reader 拒绝按
真实声明顺序生成的数组，以及空、截短、扩展形式。Tool、Agent、Journal、
Checkpoint、子 Run 准入和 Join 的嵌套 schema reference 有直接回归；实际
Tool 注册表在应用调用前拒绝嵌套数组，合法对象仍按精确输出 pin 派发。

调用方须使用不可变 schema 指定的对象形式。以前被接受的 positional JSON
现被拒绝，不回填数据或改写 pin。这些对象支持规范 JSON 契约，不支持以
sequence 表示对象的二进制格式解码。标量、类型集合、BoundedJson 和开放扩展
保持原契约。原 43 份 fixture、规范 wire 摘要及两组各 308 个 schema pin
保持一致；修正仅在源码中采用，不改变已发布的 alpha.1 包。

`core-admission-transcript-wires-v1.json` 补齐准入、reservation、子 Run
会计/Join、provider replay/tool outcome、Run 生命周期和组合 source 的
完整 wire。六个原有构造族逐值复现完整载荷；先前 40 份文档保留精确字节。
`BudgetRemaining` 与 `GraphNodeSource` 保持仅输出：生产者被实际检查，
未经审查加入 owned reader 会导致编译失败。泛型 Rust 类型的拒绝门禁采用
清单中明确记录的代表实例，不证明所有未来条件泛型实现都无法序列化。

当前根导出类型清单缺口已补齐。所选向量不是全部变体组合或历史版本枚举。
C2 可选/嵌套组合审查、C3 复合/属性审计和 C6 真实 N-1/N-2 验收仍需分别完成；
下述有界 C4 门禁独立运行，RFC-0001 保持 Draft。

### 封闭的公开枚举替代分支

[`public_enum_variants.rs`](../crates/stateknot-core/tests/public_enum_variants.rs)
以 73 项检查覆盖全部 71 个公开 reader/writer 枚举及其 298 个序列化替代分支。
编译器核对的类型清单须与根导出清单一致；每类固定 case 须与生成 schema
的分支精确对应且没有重复。每个 case 保留生产者字节、规范往返与固定摘要；
对象分支拒绝声明顺序数组、未知字段和每个原始重复已知键，原根矩阵的形状与
双向 pin 检查继续保留。

[`core-public-enum-variants-v1.json`](../crates/stateknot-core/tests/fixtures/core-public-enum-variants-v1.json)
复用现有语料中可被独立验证的子值，并以公开构造器补齐 28 个缺少向量的分支，
包括生命周期、结果协调、模型能力及 Outbox。源码审查确认 Rust 枚举变体和
schema 替代分支均为 298 个。可选字段采用实际生产者形式；外层负向 fixture
不表示其中每个嵌套子值都非法。原 43 份文档保持精确字节，仅目录元数据新增
第 44 份文档并固定其已审查字节。

Fuzz 回归和种子生成器使每个分支进入实际输入、输出 schema oracle。
这些是当前源码向量，不是历史发布，也不穷举可选与嵌套值的组合。
其他复合属性、历史版本及场景验收继续执行各自门禁。

## 有界 fuzz 与输出 schema 验收

[`fuzz/qualify.py`](../fuzz/qualify.py) 运行三个实际生产边界的 ASan/libFuzzer
入口：严格有界 JSON/JCS、全部 314 个 typed reader、实际离线 runtime schema
注册表。先执行实际反序列化，再以离线输入 schema 检查被接受的输入，避免
提前验证掩盖 reader 接受的额外形状；输出 schema oracle 继续执行。
固定种子变异前逐一重放全部语料，保留失败字节和新覆盖样本，记录
源文件、依赖及编译器摘要。每个目标限制输入 128 KiB、单输入 10 秒、RSS
2,048 MiB，以及最多 10,000 次执行或 60 秒变异。runner 拥有进程组，为每轮
创建独立语料目录，拒绝源快照或锁文件变化。nightly 与开发引擎独立固定，
不改变产品 Rust 1.88 和依赖，也不通过 `cfg(fuzzing)` 禁用完整性检查。

复现步骤、畸形 Unicode/重复键/深层/超大输入及失败处理见
[fuzz 指南](../fuzz/README.md)。最终不可变源码必须通过 `Core bounded fuzz`
CI；该有限 profile 不证明穷尽覆盖、历史迁移、生产容量或独立安全验收。

[RFC-0020](rfcs/0020-core-optional-output-schemas.md) 复用真实借用型 serializer
wire，修正 `Failure`、`ToolError` 和 Capability 生命周期的可选输出 schema。
原输入 schema/wire pin 保持精确一致，全部 308 个输出 pin 独立固定。真实
父提交生成的旧输出 schema 验证了 Tool adapter 的启动拒绝且零应用调用。
输出字节变化需要新 schema/Tool 版本，已准入工作保留旧可执行版本及注册表；
不能重写持久 pin。

## 每个示例证明什么

| 示例 | 可编译合约 | 明确不作出的声明 |
| --- | --- | --- |
| [`first_agent`](../crates/stateknot-core/examples/first_agent.rs) | 构造不可变 Agent/Model Descriptor、Schema-bound 有界输入、限制性 Request Limit 与完整有限的 Resolved Budget。 | 不接纳 Run、不访问 Provider，也不执行 Graph。 |
| [`typed_tool`](../crates/stateknot-core/examples/typed_tool.rs) | 生成类型化 Input/Output Schema，Canonicalize 并固定 Digest，通过离线 Registry 校验 Rust Schema，再构造框架拥有的 `ToolAdapter`。 | 不执行 Tool Attempt，也不授权外部副作用。示例内 Registry 只用于演示；生产集成使用不可变 JSON Schema 2020-12 Registry。 |
| [`model_stream`](../crates/stateknot-core/examples/model_stream.rs) | 构造有限 Streaming Request 与 Attempt Context，检查 Model Capability，再把连续的 Started → Output → Completed Event 校验为有界 `ModelResponse`；同时编译对象安全的 `Model::stream` 入口。 | 不提供 Provider、Executor、Transport、Credential 或持久化 Attempt Ledger。 |
| [`protocol_adapter`](../crates/stateknot-core/examples/protocol_adapter.rs) | 解析封闭的外部 Request，在本地分配可信 Schema Identity，限制调用方指定的输出字节，解析 Agent 合约，并拒绝注入的 Authority Field。 | 它不是 HTTP、MCP 或 A2A Transport，也不会创建持久化 Admission。 |

## 编译期隐私回归

Core 的 Rustdoc 分别检查 `CancellationSignal`、`ModelContext`、`ToolContext`
和 `ToolReconciliationContext` 不能满足 `serde::Serialize`。正向对照验证四个
公共类型与现有 Clone 合约，同时证明持久化 `BudgetUsage` 可满足相同的 Serde
约束。Agent HTTP 凭据文档另行验证 `AgentHttpCredential` 可构造且 Debug 脱敏，
并拒绝其序列化约束。删除导入或误加序列化实现均不能让这组证据继续通过。

其余回归覆盖 `ToolIdempotencyKey`、全部五个第一方 zeroizing 凭据包装类型
（`AgentHttpCredential`、`ClientSecret`、`ApiKey`、`A2aSecret`、
`McpServerBearerCredential`），以及静态 Provider、MCP 授权、OAuth 注册和 A2A
安全/push 凭据载体。构造对照执行公共导入和 Debug 脱敏。SDK 的
`McpOAuthStoredCredentials` 与 `McpOAuthStoredAuthorizationState` 仍允许序列化，
用于调用方拥有的加密存储；不能进入普通 Run 状态或审计 Payload。见
[OAuth 存储边界](mcp-oauth.zh-CN.md)。

两个完整 Tool 编译失败实现分别缺少输入和输出的 `JsonSchema`；正向实现补齐两个
derive。[生产注册表测试](../crates/stateknot-runtime/tests/tool_registration.rs)
验证实际方向性 Serde 输出、非法 meta-schema、非对象输入、缺失/替换 pin 和变化后的
Descriptor。拒绝派发路径断言应用调用次数为零。适配器按反序列化生成输入契约，按
序列化生成输出契约；新增输出注册入口及兼容性规则见
[RFC-0019](rfcs/0019-typed-tool-schema-directions.md) 和[本地 Tool 指南](local-tools.zh-CN.md)。

CI 包含 Rust 1.88 全工作区 Rustdoc 测试；`--all-targets` 测试与 `cargo doc` 不会
执行这些示例。这些限定检查提供当前已列出类型和 typed adapter 的 C5 证据，不能
证明任意自定义 Serde 实现，也不能关闭整个 RFC。跨阶段缺口见
[R1 验收清单](r1-contract-gap-ledger.zh-CN.md)。

## 生产集成边界

这些示例刻意停在 Core 合约构造层。生产宿主仍须认证并授权调用方，解析不可变的
Tenant-owned Descriptor 与 Schema，提交持久化 Admission，通过 Invocation Ledger
执行外部 Attempt，在 Lease/Fence 下驱动 Checkpoint，并在暴露 Result 前重新校验
Terminal Evidence。对应的已实现边界见[强类型 Agent 指南](typed-agent.zh-CN.md)、
[持久化准入指南](durable-agent-admission.zh-CN.md)和
[可恢复 Agent Loop 指南](durable-agent-loop.zh-CN.md)。

四个示例只关闭 RFC-0001 的第 1 项验证门禁。封闭 Fixture 目录只是第 2 项的
证据基础，不代表已完成所需的类型级覆盖。Fuzzing、历史迁移、场景映射与完整安全审查也仍是验收条件。StateKnot 仍是预览版，
RFC-0001 仍为 Draft。
