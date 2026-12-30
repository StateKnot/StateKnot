<!--
Copyright 2026 StateKnot contributors
SPDX-License-Identifier: Apache-2.0
-->

# StateKnot 生产完善里程碑与会话交接

更新日期：2026-10-19，Asia/Shanghai。执行顺序：R0 至 R7。

StateKnot 已具备持久化 Agent 和 Graph、模型与工具执行、多租户调度、审批恢复及 MCP/A2A 适配的实现基础。整体生产验收仍未完成。后续工作集中在契约收尾、数据生命周期、运维观测、可靠协议服务、可部署运行时和完整生产验证。

本计划用于新会话接续开发。每个阶段只有在实现、必要测试、文档和验收证据完成后才能关闭；不以代码量、文档完成或缩减 CI 通过代替生产验收。

## 规范依据与执行原则

以下文件继续控制支持范围和发布要求；本计划重新安排剩余工作的执行顺序，不自动修改这些契约：

- [v1 范围与明确排除项](v1-scope.md)。
- [三个验收场景与参考环境](scenarios/README.md)。
- [现有路线图与实现跟踪](roadmap.md)。
- [RFC 流程](rfcs/README.md)。
- [版本与发布政策](versioning-and-releases.zh-CN.md)、[发布操作](../RELEASING.md)和[安全政策](../SECURITY.md)。

项目负责人要求所有方案和实现均以生产可用为目标。Ponytail 原则用于控制实现复杂度：先复用现有组件，再采用标准库、平台能力和已引入的依赖；新增抽象必须有实际需求。输入校验、安全边界、持久化错误处理和验收证据必须完整保留。

每次只关闭一个可验证的边界。公开 Rust API、持久化格式、协议声明、安全边界或兼容保证发生变化时，按 RFC 流程处理。性能优化由测量结果驱动；暂不预设新增缓存、索引、分区或 crate。

## 接手时的代码与发布状态

以下状态包含截至 2026-10-19 的限定源码与验收记录；各历史增量保留原时间和边界。新会话必须先核对实际分支、工作区和 GitHub 状态。

| 项目 | 当前状态 |
| --- | --- |
| 仓库 | `https://github.com/StateKnot/StateKnot` |
| 当前工作目录 | `/Users/jiawy/Documents/RustAgentFramework` |
| R0 验收的 main | `5f156b94516d2eb9ed96e2a648e0a13e66debc14`，2026-10-08 合并 JWT/JWKS #146；此前 #141/#145 已合并 |
| 当前开发分支 | `codex/r1-nested-frame-contract` |
| 工作区 | R0 已合并；R1 #147/#148/#150/#151/#152/#153/#155/#156/#157/#158/#159/#160 已合并。#161 仍为实验性草稿。`343b244` 的 [G1 已发布 scoped Join 恢复记录](qualification/experimental-scoped-child-join-resume-2026-10-19.zh-CN.md)补充真实消费、Return/Root Active handoff，并通过准确源码的完整 21-job CI；fresh scoped Join/G2、完整故障矩阵、stdio 生命周期及 R1/R6/R7 仍开放。该 CI 不覆盖后续 G2 或本次文档采用候选 |
| 已发布 crate 版本 | `0.1.0-alpha.1`，预览版；源码新增能力不都包含在该发布包中 |
| 官网 | `https://stknot.com`，中英双语文档；当前 release `aa11b4f44a94` 的四个关键页面已核对构建字节 |
| 依赖 PR | 16 个依赖升级 PR 已由 #141/#145 收口；#146 已合并，后续以 GitHub 实时状态为准 |
| 新用户需求 | [Issue 140 本地 MCP stdio](https://github.com/StateKnot/StateKnot/issues/140)，来自 JiaClaw 接入需求 |

### 已合并的能力基础

- PostgreSQL 16/17 持久化 Run、Journal、Checkpoint、模型/工具/节点调用记录、租约与 fencing、Outbox、迁移和多租户公平调度。
- 确定性 Graph、可执行注册表、非初始状态重放、审批与定时等待、取消、预算、子 Run 和 Join 的实现及多项故障恢复验证。
- Typed Agent、provider-native Agent Graph、OpenAI-compatible 与 Anthropic 两个第一方模型适配家族，以及受限 DeepSeek Responses 接入。
- 已认证 HTTP JSON、可恢复活动 SSE、在线身份核验、独立资源策略、拥有明确生命周期的 Worker、维护角色、同进程 Host 和受保护只读运维接口。
- 有明确版本和能力边界的 MCP Client/Server、静态 MCP Skills 和 A2A Client/Server 适配，以及 S3 兼容 Artifact 存储。
- 协议符合性门禁、跨平台检查及缩减 Host 验证工具。缩减 Host 报告不构成生产容量或 SLO 认证。

上述能力各自仍有范围限制。尤其 A2A Server 的现有符合性 fixture 使用进程内状态，不能作为生产持久化任务与 push 后端。

### 已完成的 R0 JWT/JWKS 工作

主要入口为 `crates/stateknot/src/agent_http/jwt_jwks.rs`，安全测试位于其 `jwt_jwks/tests.rs` 子模块，数据库组合测试位于 `crates/stateknot/tests/agent_http/jwt_jwks_identity.rs`。

当前实现限定为 RFC 9068 RS256 access token 和受信运维方提供的 JWKS：固定 issuer/audience、严格有界解析、有限公钥有效期、原子轮换、受限签名任务、共享默认拒绝的租户映射和独立资源授权。公钥来源认证与刷新由部署方负责；自动发现、任意 issuer 信任和逐 token 在线撤销不属于这一实现的支持声明。

最终提交 `8c57db8cbff754428a2e876b98f7c2b6c3ef8edd` 通过 13 项 CI 后由 #146
合并，合并后的 main 保留同一 tree。Rust 1.88 的 11 个 JWT 专项、本地 PostgreSQL
16/17 各 19 个 Agent HTTP 测试、两套真实 TLS Keycloak 验证、全工作区 Clippy、
Rustdoc、协议符合性、发布源包与官网门禁通过。RFC-0018 已接受限定源码契约。

评审将草稿的 JWT/RustCrypto RSA 依赖链替换为已有 `aws-lc-rs` 1.18.1，没有新增
advisory 例外或数据库迁移。一次性 PostgreSQL/Keycloak 容器已经清理。
完整来源、依赖处置、测试边界、CI 和官网结果见
[R0 验收记录](qualification/r0-jwt-jwks-2026-10-08.zh-CN.md)及其机器可读证据清单。

## 里程碑总览

R0 至 R7 是本轮收尾编号，不自动改变旧路线图中 M0 至 M4 的完成状态。

| 阶段 | 交付目标 | 退出条件 |
| --- | --- | --- |
| R0 | 当前 JWT 工作与仓库维护收尾 | 回归、评审、依赖 PR 处理和版本描述一致性完成 |
| R1 | 核心契约和开发者接入收尾 | 剩余语义边界关闭，MCP stdio 有可靠生命周期和外部使用证据 |
| R2 | 持久数据生命周期 | 保留、归档、压缩、删除和 GC 不破坏执行、恢复、审计与租户隔离 |
| R3 | 可观测与审计 | 请求到结果可追踪，审计持久可靠，普通遥测符合脱敏要求 |
| R4 | A2A 持久化服务 | 任务、取消、流重放和 push 在重启、丢确认及重复请求下可靠 |
| R5 | 可部署运行时 | Linux 多架构 OCI 和各角色完成真实身份、策略及跨进程验证 |
| R6 | 生产拓扑与容量验证 | 灾难恢复、升级、三个规范场景、完整故障矩阵与 24 小时稳定性通过 |
| R7 | 生产候选版和正式发布 | 安全评审、可验证发布物、支持政策与两个不同生产试点完成 |

## R0 当前工作与仓库维护收尾

状态：已完成（2026-10-08）。[验收记录](qualification/r0-jwt-jwks-2026-10-08.zh-CN.md)
绑定不可变提交、全部 13 项门禁、依赖处置和官网部署；未发布新 crate，未关闭 R6/R7。

### 交付任务

1. 读取当前分支全部 diff 和未跟踪文件，保留现有实现，核对 JWT/JWKS 的公开类型、错误分类、租户策略复用和密钥轮换语义。
2. 完成前述未运行的回归。数据库测试必须实际使用 PostgreSQL 16/17；真实身份提供方测试按已有 CI 配置执行。
3. 评审 RFC-0018 并处理发现的问题。保留本地 JWKS 的支持边界，不以此宣布一般 OIDC 部署验证完成。
4. 逐项处理依赖升级 PR。协议 SDK、schema validator 等升级须重跑受影响的兼容门禁，不仅检查编译。适用时合并；被替代或不适用的更新记录理由后关闭。
5. 通过 CI 后合并 JWT 工作，按既有流程更新中英文官网。核对 README、官网状态和 crate 版本，不把源码能力误写成旧发布包已支持。
6. 记录下一次预览发布所需内容，执行发布时遵循 `RELEASING.md` 的版本和受保护环境门禁。

### 验收证据

- PR、不可变 commit、相关 RFC 结论和通过的 CI 链接。
- JWT 专项及完整回归结果，数据库版本和身份提供方配置。
- 依赖 PR 的最终处理清单。
- 官网上线版本及中英文关键页面验证结果。

### 下一次预览发布入口（尚未发布）

- 下一个预览包必须包含 DeepSeek/PostgreSQL 可执行示例与 JWT/JWKS 限定接入；旧 `0.1.0-alpha.1` 不包含这些源码增量。
- 统一提升七个产品 crate、所有内部精确依赖、发布 CI 检查和版本文档，补齐 Changelog；消费者示例精确固定新版本。
- 在干净的不可变提交上通过完整 CI、PostgreSQL 16/17、真实身份、协议符合性和 `scripts/verify-release.sh <新版本>`。
- 合并后从 main 创建不可变 Tag，通过既有 crates-io 受保护环境和 OIDC 发布；不绕过人工发布门禁、不复用旧版本或旧 Tag。
- 依照 `RELEASING.md` 逐包核对下载字节、docs.rs 和全新 registry-only 消费者，随后同步中英文官网版本。
- 本轮 R0 收口不自动发布 crate，也不改变框架整体生产支持声明。

## R1 核心契约与开发者接入

2026-10-16 的 [A2A 订阅夹具修复](qualification/experimental-a2a-subscription-zero-delay-fixture-2026-10-16.zh-CN.md)
保留全部原预算和矩阵，用真实请求证明零延迟回调首次 poll 的 red→green；组合源码
六门禁与双版 PostgreSQL Wait 定向验证通过。原 Windows CI 失败的根因及完整 CI
仍须实际确认，不能由本机结果关闭。

2026-10-16 增量：[scoped Wait 进程故障记录](qualification/experimental-scoped-wait-process-faults-2026-10-16.zh-CN.md)
覆盖真实 COMMIT 请求/响应丢失、writer 终止、双条件授权恢复和冷 Driver 继续。
双版 PostgreSQL 定向执行与本机六门禁通过；完整 Native/CI、G4 和 R1 仍未关闭。

2026-10-16 增量：[Return 进程故障资格记录](qualification/experimental-frame-return-process-faults-2026-10-16.zh-CN.md)
保存双版 PostgreSQL 的真实提交请求/响应丢失、杀死 writer 与冷 Driver 接管结果；
仅四个测试路径变化，不关闭完整故障矩阵、CI或R1。下一步继续完成原预算内完整 CI
及剩余契约；阶段退出条件保持不变。

状态：进行中。RFC-0001 至 RFC-0004 的每条验收项、已有证据和后续阶段依赖已经
记录在 [R1 缺口清单](r1-contract-gap-ledger.zh-CN.md)。当前 C5 增量覆盖 18 个第一方
临时 context/key/credential/carrier 的序列化拒绝与正向对照、typed Tool 输入/输出
缺少 JsonSchema 的编译拒绝及真实 schema/descriptor 注册拒绝。方向性 Serde 输出的
启动 pin 修正见 [RFC-0019](rfcs/0019-typed-tool-schema-directions.md)。SDK OAuth
存储记录仍限于受信加密凭据后端。C2/C3 的值类型增量已映射 38 个公开类型的
正/负规范往返，补齐全部 18 种 UUIDv7 标识符、44 个有界属性模型和可复现 CI
种子；另有 67 个执行/持久化类型的 104 个完整 wire 映射及负向 reader 验证，
原有八个构造族保留旧摘要断言。完整映射见中英 Core guide。全部当前根导出项
已合并基线另有封闭清单：307 个 reader 的规范 wire 和 308 个生成 schema pin、两个仅输出
生产者及 246 个没有序列化接口的代表实例；序列化 profile 另有 308 个固定 pin。
当前三个 ASan/libFuzzer 入口拥有固定工具、逐种子重放、有限变异、源与锁
快照检查以及失败保留；#160 最终提交已通过全部 14 项 CI，本地和 CI 都完成
2,241 个种子重放及三个目标各 10,000 次变异，合并 tree 保持一致。
嵌套 JSON/扩展另有六维独立资源与规范树模型，剩余变体组合、其他复合属性、
历史迁移、嵌套 namespace、协议安全 RFC 与 stdio 生命周期继续开放。
当前枚举替代分支新增独立封闭矩阵：71 类、298 个 case、73 项检查，
原 43 份文档及双向 pin 保持一致，目录仅加入第 44 份文档。每个分支纳入
实际 reader/input/output oracle 与固定种子重放；#158 已通过最终源码完整验收。
当前复合预算增量补齐七个独立模型与逐维边界矩阵，核对全部用量字段、
限制/币种交集、direct + child 预留和剩余容量；保持产品 API/wire/pin 及
全部 44 份 fixture 精确一致；#159 已通过完整本地和 14 项最终 CI 验收。
Graph 的两个独立模型补齐节点插入/结果输入顺序、状态和 route 并集、规范字节
与状态/意图/记录摘要，并核对一至十三代 Unicode 状态 checkpoint 链。仅比较
固定已提交事实，不能替代同 Run 嵌套恢复；#160 已通过完整本地及 14 项最终 CI，
验收/合并 tree 一致，官网四个关键页面与构建字节一致。
同 Run 嵌套由 [RFC-0022 草案](rfcs/0022-namespaced-graph-frames.md) 固定有界
身份、状态隔离、父续接、等待恢复、复合事务 journal 绑定及迁移要求。
[#161](https://github.com/StateKnot/StateKnot/pull/161) 保持草稿并持续开发。除五项
私有身份原型外，实验性 Core 帧身份/检查点/head 已有严格 reader、scope/pin/journal
校验、九项确定性检查和两个各 256 样例的独立模型，七层激活由真实 scoped
checkpoint 派生。复合入栈 plan 另绑定预事件意图、框架 start、scoped
checkpoint、同一精确事件前驱及总投影；九项 Core 检查和生产离线 schema 检查
覆盖替换拒绝。它仍不产生 SQL 入栈/dispatch 权限。六个实验性 reader、四个 Rust-only 错误类型、两个 plan 及入栈复合记录纳入当前清单：583 个根导出、
313 个 reader、两组各 314 个 schema pin；RFC-0023 后共 48 份数据文档。调用声明进入
编译图摘要，serial caller、固定返回 route、schema/owner、实际闭包 pin/depth/bytes
及应用 executor 冲突有编译器/注册表检查；静态组合不能丢弃帧声明。
`CompiledGraph` 与 `ChildRunAdmissionIntent` 的两个 schema profile 显式更新，
其余原有 pin、根图 wire 与定义摘要保持一致。scoped recovery/屏障共享既有有界 history、schema/reducer/control 校验，
根屏障继续拒绝非根结果；四项恢复、五项屏障检查与一个独立 256 样例模型
覆盖这一纯规划路径。调用/返回准备新增精确 caller/target/base、隔离快照、
terminal output 与固定 route 校验，调用 profile 共十一项构造器检查。
迁移 27 实现 scoped position/parent/frame identity 与 activation/Join 外键、
生成式根指针及显式根查询，21 项新约束、8 列和 7 个唯一索引进入精确 catalog。
PostgreSQL 16/17 的非空源码 schema 26→27 与 scope 外键检查已执行；
其手工 scoped 行仅证明关系约束，不证明帧准入或复合 journal 事务。
新增帧入口事件在普通 append、initial checkpoint 与 node-start 路径被明确拒绝，
数据库检查核对没有遗留事件、checkpoint 或 attempt claim。此前迁移 27 导致四个
旧源码 schema 夹具的版本重建失败；现已先保留兼容事实，再撤销夹具中的新迁移，
并核对当前 reader 拒绝旧 schema。PostgreSQL 16/17 各 140 项完整 runtime
测试均已实际通过。这些是源码重建夹具，不能替代真实历史二进制兼容性验收。
迁移 28 新增实验性专用 Store 入栈事务，锁定实际 Root 准入、目标闭包、活动叶、
祖先累计上限、真实子账户与共享用量，将事件、框架 claim/start、隔离 checkpoint、
不可变 entry、帧 head/stack 和 Run journal 原子提交。重试先验证完整原始事实，
再考虑新校验器或租约；普通 scoped checkpoint、伪造 head 和旧等待路径有 SQL
完整性守卫，全部新列、约束、索引、函数、触发器进入精确 catalog。源码升级夹具
先撤销迁移 28，受信任服务端角色配置同步为精确 Schema 28/47 表。帧内普通节点启动及成功/失败事务已接通，重新验证完整准入、叶帧 head、
有界物理历史与 fence；幂等 start 保持 in-flight，普通完成路径拒绝释放框架 caller。
节点完成新增 SQL 作用域守卫，全部延迟组件约束先于最终数据库时钟的租约/deadline
复核；stack CHECK 表达式在逻辑备份恢复后保持相同的精确 catalog。
数据库原生回归及受限账号下的并发验收继续执行，不能用构造器或缩减配置替代。
完整 registry/driver、框架接管绑定、返回/作用域等待/全帧关闭和
进程/丢确认故障矩阵仍未交付；当前草稿没有嵌套执行支持，也没有真实历史
N-1/N-2 兼容性结论。
后续 fuzz 时间戳反例已保留，数字校验先于算术；全部 ASCII 非数字位置、
固定长度 Unicode 与嵌套 reader 有确定性回归。最终提交继续以完整 CI 验收。
CI 后续发现 `MediaType` 已支持的大小写规范化输入被输入 schema 拒绝；
[RFC-0023 草案](rfcs/0023-media-type-input-schema.md) 保留精确反例并修正方向性
输入 pattern。受影响的嵌套输入/default pin 显式变化，全部输出 pin、规范 wire
与无关输入 pin 保持一致；注册表须使用新输入 schema/Tool 版本并保留原 executable。
媒体类型修复提交 `41bf0b8c` 已通过全部 14 项 CI/依赖检查、本机 1,853 项
工作区检查与 331 项网站检查；本机/CI 的 2,297 种子和三目标各 10,000 次
ASan 变异证据已核对精确源码、树/父提交、清单及日志。RFC-0023 接受仍待完成。

迁移 29 增加作用域内继续/终结屏障的完整原子事实：结果集及消费、事件、
隔离 successor、不可变 witness 与活动 head。实际 schema/reducer 预检在锁外完成，
事务重复验证叶帧、原 base、journal、fence/deadline、未决副作用和共享用量。
历史读取有界正向验证整个屏障链，继续节点与新嵌套调用绑定实际 parent successor。
精确 48 表角色白名单与 catalog 同步；九项 PostgreSQL 16 原生检查覆盖 24 路竞争、
所有组件故障回滚、晚租约、预算回退、重写 witness、父续接与非空源码 28→29
升级。最终源码全量 PostgreSQL 16/17、受限账号、恢复与 CI 验收仍须收齐；
作用域等待、框架接管/返回、全帧关闭与完整 driver 尚未交付。

迁移 30 的 caller 接管提交 377ec99d 已完成本地完整工作区、PostgreSQL
16/17、真实受限账号、健康业务恢复、精确 Schema-only 恢复和本机/CI 有界 ASan。
最终 head 的九项 CI 已通过，四项 PostgreSQL/PITR 和依赖门禁经三次执行仍受
Docker Hub 匿名拉取限流/超时阻断，不能计为通过。此前 cc75c971 的十四项
门禁证据只属于其不可变源码。

迁移 31 新增实验性完整返回：已有 terminal 证明与当前物理 caller 完成、精确
父结果、stack 弹出和 journal 在专用事务中原子结算。父 checkpoint 由后续父
屏障推进；返回后共享 DIRECT 用量不重置。事务内精简证明按 journal 顺序验证，
避免重复嵌套历史。九项 PostgreSQL 原生回归覆盖默认栈七层级联、24 路竞争、
各写入组件回滚、晚租约、新 fence 接管、损坏记录、绕过拒绝与非空源码 30→31
升级；独立受限 LOGIN 验证完整返回/重试/重读。Schema 31 的精确 catalog 与
50 表权限白名单同步。最终不可变源码的全量验收继续执行，作用域等待、全帧
关闭、实际 driver 及完整进程/丢确认故障矩阵仍待交付，R1 未关闭。

### 交付任务

1. 按 RFC-0001 至 RFC-0004 的验收项逐条盘点缺口，补齐核心公开类型兼容性、同 Run 嵌套命名空间、子 Run 所有权/预算/取消/Join 的剩余语义和完整资格验证。
2. 固定不确定外部副作用的恢复边界：可查询或具备幂等契约的操作有可验证恢复路径；无法证明结果的操作保留 `unknown` 并提供授权处置流程，不盲目重试。
3. 完成独立的 MCP/A2A 身份与安全映射 RFC。RFC-0004 是子 Run 契约，不能替代协议安全规范。
4. 实现 Issue 140 的有界 MCP stdio 客户端，优先复用现有 MCP 协议、schema 和工具授权组件。宿主拥有进程生命周期，使用可执行文件、字面参数和显式环境白名单启动，不经过 shell。
5. 约束 stdio 帧、输出、工具目录、握手期限和请求关联。取消、超时、启动失败及关闭后释放完整子进程树；不继承宿主凭据，不自动安装软件，不自动重试不确定写入。
6. 完善外部 crate 使用示例、错误诊断和常用路径。样板代码精简伴随显式版本变更，保留已发布错误类型的兼容处理。

[RFC-0025 身份映射草案](rfcs/0025-protocol-identity-and-authority.zh-CN.md)独立记录
MCP/A2A 的外部身份、本地租户权限、远端路由租户、凭据 audience、参数数据释放
及当前恢复授权。A2A 现已提供实际 prepared method/URL/body 的策略事实接口，
并通过真实网络和双版 PostgreSQL 的限定验证，见
[请求事实采用记录](qualification/experimental-a2a-request-facts-2026-10-15.zh-CN.md)。
可信宿主策略、MCP 可信映射的部署资格、真实 verifier/backend 与完整部署资格
仍须补齐；事实访问器本身不执行这些授权，也不接受完整身份 profile。另有
[MCP绑定状态数值修复候选](mcp-server.zh-CN.md#实验性宿主绑定状态候选)已有本机限定组件证据，
[新限定记录](qualification/experimental-mcp-lossless-bound-state-2026-10-16.zh-CN.md)绑定928文件
`69af3a0f…`/536编译输入`ded1a866…`，原opt0/default stack六门禁2098项/6个原ignored/
48doc通过；fresh default-feature opt0双PG16.15/17.11各完整串行15/0/0/0和唯一marker通过。三种ADv3、cursorv2、envelope1独立，旧v2合法
token不fallback，Tool真实数值反例与Prompt字符串schema边界明确；旧eedd14项绿灯不认证
精确参数绑定，历史证据保留。完整tuple/generation/scopes指纹与十owned入口仍不替代
宿主当前映射核验，不扩大显式Public内容保密或stdio支持；完整CI/部署/R1/RFC继续开放。

2026-12-30，[RFC-0024](rfcs/0024-owned-bounded-mcp-stdio.zh-CN.md) 已接受
[实验性 Linux systemd 会话](mcp-stdio-linux-owner.zh-CN.md)的限定设计。
单个在途调用、完整 Tool 结果和按代际回收经[固定 SDK 消费者及原生测试](https://github.com/StateKnot/StateKnot/actions/runs/52691782043)
验证。并发、交互续接、其他平台、持久化对账和部署容量另行验收。
[RFC-0026](rfcs/0026-a2a-timestamp.md) 仅接受下一预览版的时间类型迁移。
两项设计均按项目负责人授权由维护者换位自审，不计作发布所需的独立评审。
[R1 缺口清单](r1-contract-gap-ledger.zh-CN.md)继续跟踪身份映射、嵌套恢复和子任务会计。

### 退出条件

- 剩余语义决策及对应 RFC 评审完成；稳定支持声明仅覆盖已接受且已验证的契约。
- 核心兼容性和重放证据覆盖新增边界，子任务会计和终结语义在进程替换后保持一致。
- stdio 测试包含畸形/超大帧、交错通知、握手阻塞、协议不匹配、进程后代、取消和退出。
- 外部消费者示例使用精确版本或 revision pin，验证发现与调用。只声明实际验证过的平台。

迁移 32 正在接通完整叶帧等待：版本 2 Store 屏障原子保存 successor、结果消费、
全部条件及原生命周期版本，并释放 Run 租约；旧非等待字节与 Core pin 保持不变。
恢复验证完整解析/触发/放弃事实，最后条件完成后用新 fence 续接原 scope，
继续 terminal、caller 接管和完整返回。24 路竞争、七处组件回滚、策略篡改及
晚租约路径有 PostgreSQL 17 原生回归；独立非超级用户 LOGIN 验证等待/恢复。
精确 Schema 32/50 表角色配置已同步。最终不可变源码全量、两版升级/恢复、
全帧关闭和真实嵌套 Driver 继续开放，不据此关闭 R1 或宣布 Supported。

恢复快照开发新增 `load_active_graph_frame`：单次有界快照认证真实活动叶与最多
七层入口/检查点/当前物理 caller，先按 journal 顺序验证完整返回，再核对悬停父链、
生命周期计数及等待终态。默认线程栈七层入栈/逐层返回快照、物理接管、Root
伪别名/虚增计数拒绝及等待取消后保留开放栈有真实 PostgreSQL 回归。返回的 DIRECT
仅为结构下界，读取不授予执行权限。整栈关闭及嵌套 Driver 继续实施，当前源码的
完整双数据库、工作区及 CI 资格证据须独立收齐。


恢复快照提交 `b0bbee8` 已完成全部 14 项 CI/依赖检查、1,888 项本机工作区检查、严格 Clippy/Rustdoc 及 PostgreSQL 16/17 各 161 项 Store 原生和 140 项 Runtime 检查；PG16 首次协议错误与同源重跑分别保留。本机 ASan 三目标实际次数为 4,824/3,124/175，CI 各 10,000，均按原执行/时间上限与完整源码/语料/锁核对。当前 Schema 33 的整栈关闭增量保留实际旧 fence、原始取消/封存失败和冻结完整 DIRECT，原子保存所有关闭 caller 并回到 Root；根终态不能绕过打开的帧。真实竞争、逐组件/延迟故障、七层混合 fence、等待放弃、篡改拒绝、过期/预算耗尽清理和非空源码 32→33 升级已有原生回归；作用域 Tool/Model 准入/推进/历史正在补齐，未知效果不能当作已结算。精确 catalog 与 Schema 33/52 表角色配置同步。冻结 `f05d473` 的 whole-frame 限定资格，以及 `8285f25` 的 claimed scoped planning/精确 namespace 拒绝和私有 return 解码增量已分别完成完整门禁；[claimed 增量报告](qualification/experimental-claimed-frame-recovery-2026-10-10.zh-CN.md)记录 1,909 项工作区检查、双版 Store 各 182 项原生/Runtime 各 140 项、全部 14 项 CI/依赖检查、默认栈 Linux 七层级联及本机/CI ASan 原始源码证明。七个真实旧 return 的当前 reader 只读备份兼容不替代历史 N-1/N-2 程序或 ACL 恢复。scoped retry、多图完整应用 replay、Root Wait/Terminal 完整 disposition 持久化、实际 Driver 与 scoped child Join 仍开放；后续增量不得继承本轮源码资格。

## R2 持久数据生命周期

2026-12-10，R2 仍在进行。退役 Run 的逻辑备份、归档回执和有界 Artifact 扫描已进入候选分支。
精确版本字节核验通过 [#229 的完整 CI](https://github.com/StateKnot/StateKnot/actions/runs/48504533333)。
法律保全覆盖每个原始版本。新租户策略可在提交时生效，历史删除结果未知时须继续核对。
[schema 47 与角色验收](https://github.com/StateKnot/StateKnot/pull/230)及
[同租户挂起 Run 恢复演练](https://github.com/StateKnot/StateKnot/pull/231)分别跟踪这两项交付。
原生 S3 物理清理保持停用，启用前须取得存储端拦截在途删除的实证；[真实 AWS 验收](https://github.com/StateKnot/StateKnot/issues/214)、容量增长边界及合并仍待完成。

2026-12-12，schema 47 的 PostgreSQL 16.15 和 17.11 隔离实测中，写入 2,048 条保留策略修订后，
两版的 StateKnot 关系均增长 385,024 字节。逐条重放后，修订行数和关系占用均保持稳定。
[数据库增长验收](postgresql-configuration.zh-CN.md#验证保留工作负载的数据库增长)和
[S3 每日增长验收](artifact-storage.zh-CN.md)说明如何按预先批准的工作负载、窗口和预算取证。生产数据库、WAL、备份和真实桶仍需各自的测量记录。
增长工具已通过 [#235 的完整 CI](https://github.com/StateKnot/StateKnot/actions/runs/48982393715) 并合入恢复演练分支。
在 PostgreSQL 16.15 和 17.11 本地备份恢复演练中，同一租户发布图 2.0.0 后，等待审批的 1.0.0 Run
仍按原 Checkpoint 执行旧版后继一次，新版执行器调用为零。

2026-12-29，#231 已通过 [22 项 CI](https://github.com/StateKnot/StateKnot/actions/runs/48985565824)
并合入 #230。[同租户恢复演练](child-join-backup-restore-qualification.zh-CN.md)进一步覆盖
已获批且尚无租约的活动 Run。PostgreSQL 16.15 和 17.11 本地实测均拒绝退役挂起和活动
Run。恢复后活动 Run 沿用原审批决定，挂起 Run 仍须审批，两者各自只执行一次原图后继。
该演练不覆盖持有未到期租约的工作进程切换或生产容量验收。

同日，[WAL 目录预算检查](postgresql-configuration.zh-CN.md#同时采集本机-wal-目录大小)
在隔离 PostgreSQL 16.15 和 17.11 上验证。各写入 2,048 次策略修订并主动切换三次 WAL 段，
目录的采样值均从 16 MiB 增至 64 MiB，逐次与普通文件大小之和一致。总量和增量预算分别
低于实测值 1 字节时均拒绝通过。主动切段用于检验计量，不能由此推算每次修订的成本。
生产负载下的卷剩余空间、归档、备份和真实对象存储增长仍待验收。

### 交付任务

- 定义并实现租户保留策略、法律保留、逻辑删除标记、归档及物理清理顺序。
- 协调 Run、Journal、Checkpoint、调用记录、审批、Outbox 和 Artifact 引用；清理不丢失重放、审计或跨版本恢复所需证据。
- 实现可续跑、有限批次的清理和 Artifact GC，处理上传失败、孤立对象、共享引用和并发发布。
- 给出备份保留、租户删除、审计导出与清理之间的明确规则。新增迁移先验证非空旧数据库升级。

### 退出条件

- 并发执行、清理、法律保留和策略变更有真实数据库测试；不存在跨租户删除。
- 清理中进程终止后安全续跑，重复处理不误删、不破坏引用。
- 挂起任务、活动任务和仍受支持的旧图版本保持可恢复；不可恢复的数据范围有明确支持政策。
- 完成运维手册及可验证的磁盘/对象增长边界。

## R3 可观测与持久审计

### 交付任务

- 接入 OpenTelemetry traces/metrics，贯穿 HTTP、调度、Graph、模型、工具、协议和存储。
- 输出预算、队列、公平性、重试、未知结果、租约拒绝、SSE、push 和清理积压等必要指标，限制指标标签数量。
- 持久化认证/授权、审批、恢复处置和数据生命周期审计，提供有授权、可续传的导出路径。
- 定义默认脱敏和明确开启的内容记录策略，以及遥测/导出故障的处理和告警。

### 退出条件

- 真实执行可从请求追踪到最终 Artifact 与版本、策略和用量证据。
- 审计在重启和提交丢确认后不丢失，导出遵守租户和资源授权。
- 普通日志、trace、metric、错误和诊断输出不包含密钥、审批凭证或默认隐藏的业务内容。
- 遥测后端变慢或不可用时，任务、连接和缓冲区保持有界。

## R4 A2A 持久化任务与可靠 push

### 交付任务

- 基于现有 PostgreSQL Run、Journal 和 Outbox 实现生产 `A2aTaskService`，维护不暴露内部标识的 task/context 映射。
- 持久化 message 幂等、任务投影、分页、取消意图和终态竞态，并从已提交数据提供流与重连。
- 实现 push 配置凭据保护、目的地址策略、鉴权、有限重试、到期和死信处理。
- 完成 A2A Client 的真实对端及恢复证明验证，覆盖支持声明涉及的 REST 和 JSON-RPC；每个声明的绑定至少验证两个独立官方 SDK 实现。

### 退出条件

- 重启或丢确认不创建第二个已提交业务动作；取消与完成保留正确终态。
- 流中断不丢已提交更新、不产生事件序列分叉。
- push 使用至少一次投递，不丢已提交通知；只对实际携带且对端遵守去重契约的绑定声明接收方效果去重。
- URL、DNS、redirect、token、租户、超大输入和协议混淆测试通过；官方符合性及跨 SDK 证据对应最终持久化实现。

## R5 Linux OCI 与分角色部署

### 交付任务

- 交付 Linux x86_64/arm64 OCI 和 `api`、`worker`、`scheduler`、`all-in-one` 入口，复用现有角色和维护逻辑。
- 统一显式配置、启动校验、就绪检测、受保护运维接口、信号处理、优雅退出及失败监督。
- 验证真实 issuer、密钥供给/刷新、在线撤销适用范围、独立资源策略和多副本一致的租户/准入边界。
- 配置非超级用户数据库角色、凭据与网络边界，验证支持的可信服务部署；不将此声明扩大为任意不可信代码沙箱。
- 提供部署、滚动替换、配置轮换和故障排查手册。

### 退出条件

- 同进程和分角色部署使用同一数据库语义；跨进程 Worker 替换后不重复已提交调用。
- 每个角色的身份、策略、依赖失效、恢复和 drain 经过组合验证。
- 旧凭据及过期策略的拒绝行为可观测；上线镜像对应可验证源码和配置。

## R6 生产拓扑与完整资格验证

### 交付任务

1. 在规定参考环境运行 GS-001 内部工具 Agent、GS-002 长任务审批恢复和 GS-003 跨组织 A2A。
2. 执行同步备库 failover，验证已确认记录；协调 PostgreSQL 与对象存储备份、隔离恢复和一致性检查。
3. 验证支持窗口内 N-1/N-2 升级、升级中断及文档规定的回退限制。当前政策不支持数据库降级，恢复备份按独立部署操作。
4. 覆盖每个模型、工具、审批、节点、Checkpoint、事件和终态提交边界的故障；完整执行租约竞态、网络分区和角色替换矩阵。
5. 测量饱和度、租户公平性、延迟、吞吐、挂起任务内存、恢复时间和 24 小时资源曲线；按结果优化实际瓶颈。

### 参考环境与门槛

完整环境和测量规则以 [场景索引](scenarios/README.md)为准：三个应用节点，各 8 vCPU/16 GiB；三个 API、三个 scheduler 和至少六个 Worker；PostgreSQL 16/17 的 8 vCPU/32 GiB primary 与同步 standby；TLS 对象存储；应用至数据库 RTT 中位数不超过 2 ms。完整验证需要独立测试资源。

性能轮次使用 10 分钟预热、30 分钟测量、5 分钟 drain。以下阈值适用于参考环境低于 70% 的已测饱和度：

| 信号 | 门槛 |
| --- | --- |
| 接受请求至持久化入队 | p95 ≤ 150 ms，p99 ≤ 300 ms |
| 已提交可运行任务至有效 Worker claim | p95 ≤ 500 ms，p99 ≤ 2 s |
| 已提交事件至在线 SSE 订阅者 | p95 ≤ 250 ms，p99 ≤ 1 s |
| 有效事件游标重连 | p95 ≤ 1 s |
| 非预期框架错误率 | < 0.1% |
| 已确认事件/Checkpoint 丢失、过期 Worker 写入成功、跨租户泄露 | 均为 0 |

另须满足各场景全部要求，包括正常任务预期结果成功率至少 99.9%、100,000 挂起任务额外 scheduler 常驻内存不超过 1 GiB、10,000 次强制租约竞态无过期写入，以及 24 小时稳定性检查。

RPO 0 只适用于通过同步复制配置确认的记录。数据库服务恢复后，可运行任务须在 60 秒内恢复；完整应用重启后的 API/scheduler 服务级 RTO 不超过五分钟。完整恢复窗口按参考数据集实际测量并记录。

### 退出条件

- 三个场景的所有必须项通过，不用 `CiReduced` 结果替代 `ReleaseCandidate` 结果。
- 报告绑定 commit/tree、lockfile、配置、数据集、硬件、数据库和真实单调时间测量。
- 保存机器可读结果、可读报告及可信运行来源；完整场景、RPO/RTO、升级和资源稳定性证据可复现。

## R7 生产候选版与正式发布

### 交付任务

- 对最终支持范围进行独立安全评审，关闭阻断问题并验证修复。
- 将通过验收的核心、协议、安全和运行契约完成 RFC 接受流程，发布清晰的兼容、支持、弃用和漏洞响应政策。
- 验证 crates、源码包和 OCI 的 SBOM、签名、来源证明、Apache-2.0 LICENSE/NOTICE 及第三方归属。
- 发布完整的安装、迁移、备份恢复、清理、密钥轮换、未知副作用处置和故障操作手册。
- 完成两个不同生产试点，在受控支持范围内验证真实业务、运行监控和运维反馈，再决定正式版本。

### 退出条件

- R0 至 R6 相关门槛全部关闭，发布 commit、tag、包和镜像一致且可验证。
- 独立评审与两次试点有真实结果，没有用模拟场景冒充生产试点。
- 中英文官网、README、docs.rs 和发布说明准确描述同一支持版本及限制。
- 此后才能对验收通过的版本声明整体生产可用。版本号不预先承诺 `1.0.0`，按实际兼容政策决定。

## 执行与交接规则

每阶段完成时记录状态、commit/PR、实际执行的测试、报告路径、支持限制和下一入口。跳过的集成测试、未保留的输出和缺少外部环境的验证均不能记作通过。发现会影响后续实现的契约问题时，先完成该决策及验证，再推进依赖它的阶段。

项目负责人已在前序会话授权日常仓库维护、适用的 PR 合并及官网部署。遵守现有仓库、保护环境和发布门禁，不重复询问已授权的常规操作。新增收费基础设施、外部组织协调和生产试点所需资源按实际授权处理；不能因为验收计划存在就假定这些资源已具备。

官网仍使用 `stknot.com`，既有服务器为 `ubuntu@49.232.33.76`。部署遵循 [website/README.md](../website/README.md) 的不可变 release、原子切换、回滚和 TLS 验证。官网服务器不能据此视为已具备完整参考验证集群。

所有公开功能与教程继续提供中英双语。凭据只通过受控配置提供，不把历史聊天中的 API key、服务器密码或私钥写入代码、文档、日志和 PR。

v1 继续延后内置 RAG/向量库、time-travel/fork、多持久化后端、可视化编排、插件市场、第三个第一方 provider、A2A gRPC/SLIM 及额外 UI/支付协议。现有静态 MCP Skills 的支持边界保留；动态扩展按具体需求和版本化契约另行立项。

## 新会话启动步骤

1. 读取本文件、实际生效的 `AGENTS.md`、规范依据和当前工作区 diff，确认代码尚处于哪一阶段。
2. 核对 `git status --short --branch`、main revision、开放 PR 和 Issue 140。若存在未提交工作，先保留并检查，再决定提交与同步顺序；禁止用 reset 或 checkout 覆盖现有修改。
3. R0 已有不可变来源和验收记录，从尚未关闭的 R1 缺口继续。受新修改影响的回归重新执行；无需把旧 R0 全面测试当作未完成工作重做。
4. 完成当前 PR 和必要维护后再推进依赖它的增量。正常推进不需要在每个小步骤重新请求授权；每个阶段更新验收证据再进入下一阶段。

后续修改的基础 Rust 检查如下，均从仓库根目录执行：

```sh
cargo fmt --all --check
cargo clippy --workspace --all-targets --all-features --locked -- -D warnings
cargo test --workspace --all-targets --all-features --locked
cargo test --workspace --all-features --doc --locked
RUSTDOCFLAGS="-D warnings" cargo doc --workspace --all-features --no-deps --locked
./scripts/verify-release.sh 0.1.0-alpha.1
```

上述 `cargo test` 不会自动创建数据库和真实身份环境。在隔离 PostgreSQL 16、17 上分别按 CI 设置 `STATEKNOT_REQUIRE_POSTGRES_TESTS=1` 与 `STATEKNOT_TEST_DATABASE_URL`，实际运行包括以下 Agent HTTP 回归；真实身份门禁使用 CI 中已有的专用配置：

```sh
cargo test -p stateknot --test agent_http --locked -- --nocapture --test-threads=1
```

网站完整检查从 `website` 目录执行；所需 Node、npm 和浏览器版本以该目录配置及 CI 为准：

```sh
npm ci
npx playwright install chromium
npm run verify
```

发布检查中的版本号须与实际 workspace 版本相符；上面的 `0.1.0-alpha.1` 是交接时版本，后续版本变化时同步调整。

### 可复制到新会话的执行请求

> 请先完整读取 `docs/production-milestones-2026-10-08.zh-CN.md`，按 R0 至 R7 接续维护 StateKnot。要求所有实现以生产可用为目标，并按 Ponytail 原则复用现有组件、控制复杂度。先核对当前分支、未提交工作与 R0 验收记录，保留现有修改，从 R1 缺口清单的首个开放边界继续开发。R0 的 JWT/JWKS、依赖处理、合并和中英文官网同步已完成，不要把旧交接状态重新当作未完成工作。每阶段必须有真实验收证据；跳过的测试、缩减 CI、未执行的生产试点不能算通过。凭据不得写入仓库或日志；需要额外基础设施或外部协调时说明具体资源缺口。


2026-10-10 的嵌套帧开发记录（不提升 R1 或 RFC-0022 状态）：

- 提交 cc75c971 的作用域屏障全量验收完成：全部 14 项 CI/依赖检查、98 个 suite / 1,862 项工作区检查、严格 Clippy/Rustdoc、331 项网站检查通过。PostgreSQL 16.15/17.11 各 135 项 Store 原生与 140 项 Runtime 检查通过，包含独立 runtime LOGIN 的作用域屏障提交/重试/重读和隔离健康 Join 备份恢复；两版 schema-only 恢复的精确 catalog 一致。本机与不可变 CI fuzz 产物均重放 2,297 份种子、三个目标各 10,000 次实际变异，源码/语料/锁/日志摘要及合并树核对一致。
- 迁移 30 正在实现框架调用方物理接管：新尝试绑定原子帧与当前检查点，不新增逻辑 child；保留原 Run 预算、截止时间、DIRECT 下界和既有重试/64 次硬上限。完整源码验收、返回事务、作用域等待、全帧关闭和完整 driver 继续开放。

2026-10-11 的续接记录（R1 与 RFC-0022 仍开放）：

- 冻结提交 `85c039cea9c6960daadcd94480f962399cf169c2` 的十一项帧内独立子 Run 回归在 PostgreSQL 16.15、17.11 上实际全部通过，保留默认线程栈和原租约、截止时间。覆盖原帧归属/Root 共享账户、原 Join 发布的新 fence 消费与 Return 后 spawn 恢复、真实普通 sibling 阻塞、伪 namespace 拒绝、三个 Root 上限，以及延迟约束期间的子截止时间和原 Worker/Join 租约到期回滚。
- 同一冻结源码实际验证了帧内子 Run 的父取消队列、租户隔离、持久投递、真实零外部调用子级取消终态，以及终态后旧 journal/新候选事件的原回执恢复；双方日志、原帧、Root checkpoint 与共享预留不变。这不替代实际外部调用排空、结算或进程/COMMIT 丢确认故障矩阵。
- 提交 `f3824eda240c2158cb4019b12fa1b8daaf91945d` 的完整静态验收通过：严格 workspace/all-targets/all-features Clippy、98 个 suite 的 1,987 项工作区测试（3 项原有 ignored）、45 项文档测试及严格 Rustdoc。未配置数据库时提前返回的原生测试入口不构成数据库验收；这些证据也不转授后续组合源码。
- 实际嵌套 Driver、完整重放适配和祖先拓扑回归继续分别冻结与审查。独立候选的完整原生验收仍保留 Root 历史、七层重试和角色默认栈的真实失败，尚不能作为完整资格或 Supported 证据；最终组合源码、Linux/固定 nightly、故障矩阵、真实历史 N-1/N-2、CI 及 R6/R7 门禁继续执行。
- [恢复增量报告](qualification/experimental-recovery-increment-2026-10-11.zh-CN.md)分别记录 `3236208` 的 1,995 项工作区测试、`a21534c` 双版各 14 项 scoped 子回归、`a1bc43c` 双版各十项 MCP reconciliation 检查、`01beba98` 双版各七项应用重放探针与 1,996 项工作区测试，以及 `bb8a606` 双版各两项真实 Root Driver 重新接管回归。完整只读探针核对全部 53 张业务表与迁移记录；旧 Wait 原回执、更高 fence 与节点只执行一次均有真实证明。
- `01beba98` 固定 nightly 的原 Driver future 失败、首次 Root 对照共用 target 误用旧二进制的无效候选结论均保留。Root 对照已用空任务缓存重新编译，两版原生通过并核对提交/源码一致。最终组合门禁、普通 Root 正向来源兼容、过期绝对 Wait 与实际 Driver 的 scoped 子 Join 继续开放，不继承其他源码结果或关闭阶段。
- [冻结嵌套 Driver 组合报告](qualification/experimental-nested-driver-combination-2026-10-11.zh-CN.md)记录 `f9cae2d` 的严格工作区静态门禁、98 个 suite / 2,020 项测试、45 项独立文档测试和固定 nightly 实际通过。本机与核对到同一完整源码树的 CI ASan 都重放 2,304 份种子、三个目标各完成 10,000 次实际变异，原资源上限不变。双版完整角色原测试在 schema 34、默认栈实际通过，原栈溢出在该组合解决。
- 同一 f9 CI 的十一项 job 通过；必须执行的 PostgreSQL 16、17 Store 检查各 240 项通过、十项失败，Runtime Native 后续步骤未到达。原始 INITIAL 来源、损坏记录断言和七层完整重放租约失败保留，继续逐项修复；不能据静态、fuzz 或角色子范围关闭完整 Native/R1，也不转授后续源码。

2026-10-12 的续接记录（R1 与 RFC-0022 仍开放）：

- [Driver 监护确认报告](qualification/experimental-driver-guardian-acks-2026-10-12.zh-CN.md)绑定 `32c1301` 的完整 884 个源码文件：外层 recovery/Start/quarantine 与内层续租确认的六项真实故障回归在 PostgreSQL 16.15/17.11 各全部通过。到原执行期限停止应用，随后读完原 ACK；节点完成与外部 shutdown 的原方法对照均保留真实失败。严格工作区 Clippy、98 个 suite / 2,036 项测试、45 项文档测试、严格 Rustdoc 和固定 nightly 实际通过。同一原源码完整 Runtime 后续结束：PostgreSQL 16 为 152 项通过、23 项失败；PostgreSQL 17 在更高 fence 嵌套回归默认栈溢出终止，未获得完整 Native 资格。
- 普通 Root 的正向创建来源、完整 Terminal 输入、迁移 35 及私有完整 Future 边界已完成独立 Standards/Spec 评审并整合；[采用与组件证据](qualification/experimental-trusted-root-dispositions-2026-10-12.zh-CN.md)保留原完整 Native 与期限失败。嵌套 Driver 保持原 inactive-scope、取消优先契约，并绑定 Root checkpoint 与原 journal；最终 schema-35/schema-36/scoped Child Join 组合需另冻、另编、另验。
- 七层、多 namespace Child Join 与完整 AgentLoop 仍有真实默认栈和租约失败。继续按实际崩溃链拆分完整私有读取阶段，保留全部 owning 校验、查询/事务顺序和原资源上限；读写成本与完整故障矩阵仍开放。
- [已确认释放结果报告](qualification/experimental-driver-release-acks-2026-10-12.zh-CN.md)绑定 DCO `ff08161` 与完整 896 个实际输入：原完整 ACK 后保留已释放 Join/Wait/重试/所有权结果，外部 shutdown 与监护内部清理明确区分。两版 PostgreSQL 各七项监护故障全部通过，两个独立评审者完成两轴及仅夹具变化复核；全工作区 98 个 suite / 2,047 项测试、45 项文档测试和全部严格静态门禁通过。十三项普通 Root Runtime 在两版均十一项通过、两个原五秒并行用例超时；准备完整阶段测量并继续修复，不据局部通过提升 R1。

2026-10-15 的续接记录（R1 与 RFC-0022 仍开放）：

- [MCP数值修复限定记录](qualification/experimental-mcp-lossless-bound-state-2026-10-16.zh-CN.md)记录：928文件`69af3a0f…`/536输入`ded1a866…`的六门禁2098/0/6及48doc通过，fresh default-feature opt0双PG16.15/17.11各完整串行15/0/0/0和唯一marker通过。新TCP family核真实业务数字字节、合法同值/变值正控及旧token改值零business；ADv3/cursorv2/envelope1与legacy分立。旧eedd六门禁/双版14项成功、实际2^53相邻整数反例和原红回执均保留，旧候选不能按精确参数绑定采用。两fixture账本不冒充全部表/backend，workspace条件项/旧916不转授；完整CI/宿主部署/stdio/R1继续开放。

- [完整私有阶段报告](qualification/experimental-driver-private-phases-2026-10-15.zh-CN.md)绑定 902 个实际输入与同一最终二进制。保留全部 owning 校验、SQL/锁序与原资源上限的堆布局在 PostgreSQL 16.15、17.11 各通过原两层更高 fence、完整 SQL 角色回归；全工作区 98 个 suite / 2,047 项测试、45 项独立文档测试与严格 Clippy/Rustdoc/固定 nightly 通过。原七层两版均以 `LeaseExpired` 失败，分别耗时 1,115.07/1,042.00 秒，不能算深层恢复通过或容量数据。继续测量单次完整认证的重复展开；完整 Native、最终 schema36/scoped ChildJoin 组合与后续里程碑门禁未关闭。
- [同次公开读取的完整 base 证明报告](qualification/experimental-scoped-attempt-base-proof-2026-10-15.zh-CN.md)绑定 899 个最终输入：仅普通非 Root scoped attempt 的公开 repeatable-read 读取复用已完成的完整认证，保留实际 completion/result/owner/bindings 校验；mutation、post-guard 和框架路径继续完整旧校验。原候选完整工作区 `E0275` 已通过完整私有 Start helper 的 `BoxFuture` 修复，原 body、默认资源与全部认证保持不变。严格六项门禁全部通过，包含 98 个 suite / 2,048 项工作区测试、45 项独立文档测试。采用提交 `83559f7` 的相同冻结源码已在 macOS aarch64、PostgreSQL 16.15/17.11 各通过原四组 Native：Store 252、Runtime 185、integrations 2、example 1，0 failed/ignored；原 higher-fence、真实七层、serial 与 shared quantum 均通过。185 入口含 15 个条件 worker、两个独立资源分支及四个 harness 自测，不能把总数当作完整故障/容量资格；强制本机逻辑恢复和同完整 tree 的 Linux CI 命名 PITR 各双版 exact 1/marker 1 独立通过。原始日志、源码/构建绑定与条件覆盖可复核。旧诊断的 93→53 SQL 不转授最终二进制的时延或容量；Linux 完整深层恢复、全部专用 CI、最终组合与生产门禁仍开放。
- 较早 `1fccf18` 的 [CI](https://github.com/StateKnot/StateKnot/actions/runs/38700608003)实际因两项 PostgreSQL job 达到原 30 分钟总时限终止，结论为 cancelled；Store Native 各 251/251，其他 11 项 job 成功，但 Runtime 与后续门禁没有完成。该源码的未完成 CI 不构成本次证明候选或 R1 通过。
- 采用 head `83559f7` 的 [CI 38709873198](https://github.com/StateKnot/StateKnot/actions/runs/38709873198)终态为 11 项成功、两项普通 PostgreSQL job cancelled；两份原始 annotation 均明确原 30 分钟总时限耗尽。Store 各 252/0/0，harness 耗时 1,231.22/1,243.15 秒；Runtime 均 running 185 后无终态摘要、未观察到显式 failed-test 行，后续 provider/example 与专用资格步骤 skipped。完整日志和缺 artifact annotations 原样保留；不能算完整 CI 通过、代码断言失败或吞吐/容量结论，双版本机四组通过与独立 PITR 证据各有自己的适用范围。
- [原绝对 Graph Wait 采用记录](qualification/experimental-original-graph-waits-2026-10-15.zh-CN.md)绑定最终 922 文件源码及四个新编译二进制。schema36 保留原成功 Pending、Wait 身份与绝对 due，按实际事件时钟分类 future/elapsed；完整库存、原来源认证及 deferred guards 后实际组件重读仍保留。全 elapsed 时的 Ready 不授予派发权限；Root `ReadyReleased` 释放原 fence，scoped Driver 在原 shared quantum 内重新取得 claimed plan。六项严格门禁通过：98 个 suite / 2,064 项工作区测试（6 项原有 ignored）、45 项独立文档测试。PostgreSQL 16.15/17.11 各 Store 264、Runtime 189、provider integrations 2、example 1 全部实际通过，原默认栈七层、higher fence 和完整角色回归均通过；条件 worker/资源入口不冒充独立场景。强制逻辑恢复及单列 named-PITR 双版 exact 1/marker 1 也实际通过；PITR 使用固定 Linux arm64 PostgreSQL 16.14/17.11 镜像与 macOS aarch64 harness，不能称完整 Linux Runtime 已通过。
- 同一 schema36 记录保留最初 Store 三项/两项失败与两处测试夹具修复：Timer oracle 使用原 due 和实际提交时钟；source32 兼容夹具由真实 schema35 writer 重建，完整字节和原 migration checksums 保留。2 秒租约/2.1 秒 deferred delay 用例没有改动，最终全套双版通过。PITR 恢复断言通过后的资源核对发现 PG16 遗留一个本测试 WAL 卷，原 Drop 忽略删除失败；该卷和事实保留，清理确认修复及复验仍开放，不称完整资源生命周期已通过。真实发布 alpha.1/schema26 的单个非初始重放升级用例通过，160 个生产输入与最终源码精确绑定；不存在的 N−2 未被制造，完整历史窗口仍开放。前一 `c7d8768` 的 CI 同样因两项原 30 分钟 PostgreSQL job 时限终止，11 项其他 job 成功；最终 schema36 的完整 CI 尚待执行。scoped Child Join、stdio owner/外部消费者与后续里程碑继续开发，PR #161、RFC-0022 和 R1 保持开放。
- [A2A 请求事实采用记录](qualification/experimental-a2a-request-facts-2026-10-15.zh-CN.md)绑定最终 923 文件源码及 531 个编译输入。原 token provider 可检查实际 method、完整 URL/query 与有界序列化 body，随后发送使用同一不可变请求；没有新增隐式策略、重试、依赖或资源上限。严格六门禁通过 2,073 项工作区测试（6 项原有 ignored）、45 项文档测试；完整 26 项真实网络用例与 PostgreSQL 16.15/17.11 各 6 项 mandatory durable 用例均通过。两种 binding 的各十一操作、unary/SSE、实际目的地/数据拒绝和 pending callback 的 deadline/drop 有 wire 证明；durable 策略内验证真实 Start、完整原 input/attempt/fence，拒绝零发送、丢响应保留 Unknown，同一已提交回执不重复策略或发送。新的 attested HTTP replay 仍重新执行当前策略，JSON-RPC replay 不据此获得资格。原 sandbox 和精确 tenant 路由夹具失败保留；Anonymous/旧 provider 行为不变，Debug 原身份字段及 Clone 的 payload 保留责任明确。此记录不转授旧 916 次 Native、完整 CI、生产策略后端或 RFC-0025/R1 接受。
- [PITR 清理确认记录](qualification/experimental-pitr-cleanup-confirmation-2026-10-15.zh-CN.md)绑定独立922文件单测试候选 `82fc93f1…`，相对原922仅改 `child_join_pitr.rs`，生产源码/SQL未变。定向Runtime严格Clippy、fresh189项库存和保存binary `994be9d0…` 有实证；只实际执行固定PostgreSQL16.14/17.11各exact1，唯一完整marker含 `resource_cleanup_verified=true`，两个新UUID各两容器/三卷均不存在。旧PG16 WAL卷与旧清理异常保留，原预算/断言/default stack及best-effort Drop不变，全部失败路径仍开放；macOS harness配Linux容器不称Linux宿主资格。A2A与该test-only修复组成的531输入main已通过[后续原opt0六门禁](qualification/experimental-composed-request-facts-pitr-2026-10-15.zh-CN.md)：98个suite/2073 passed/0 failed/6个原ignored、45个独立doc，全部2182个当时非ignored文件前后相同；PITR原封签中的待执行语境保留，不转授完整189/四套Native、全CI或R1。

- [测试 profile 限定执行记录](qualification/experimental-postgres-test-profile-2026-10-15.zh-CN.md)保留组合923源码/main531输入的本机test opt1实验：六门禁、双版原Store264/Runtime189/provider2/example1及单列facts6命令全部exit0；默认栈七层与原marker保留。runner因最终两缓存缺TAG而exit1，原红回执不改，独立只读资源审计通过但不授缓存清理资格。原head686 CI为11success/2cancelled，两普通PG job均原30m耗尽、Store264通过而Runtime189无终态；同tree Linux PITR双版各exact1单列通过。本机workspace feature union不转授CI默认features；拟议仅9行CI job env保留原53steps/31run/30m及全部资源，完整CI终态、容量、Supported与R1继续开放。

- 已采用opt1的后续head85f CI [38752172054](https://github.com/StateKnot/StateKnot/actions/runs/38752172054)终态11success/2cancelled，两普通PG job均原30m耗尽；双版Store264/Runtime189均真实终态通过，后续完整链未完成，没有显式FAILED测试判定。它尚不含新MCP候选，不能认证本组合；新增MCP Ubuntu/test-opt1步骤与完整CI仍未执行。

- 2026-10-18：[选中 scoped Join owner-stop Store 增量](qualification/experimental-scoped-join-owner-stop-2026-10-18.zh-CN.md)描述 schema37 的取消专用 closure-v2：唯一最新当前叶普通 owner 精确对应已注册未发布 Join，整个子账户中的子级均已终态/结算，保留原 Executing 历史并冻结完整已定价 DIRECT；不写普通完成/结果或 Join 消费。原 v1 字节与54表 ACL 保留，新增 v2 public schema getter。实际源码/二进制、双版执行与迁移/冷读结果以该独立记录为准，不转授历史资格；Root ConfirmCancellation、scoped Driver Join、其余反例/故障/兼容/完整 CI、RFC-0022 与 R1 继续开放。

- 2026-10-19：[G1 已发布 scoped ChildJoin 恢复验收](qualification/experimental-scoped-child-join-resume-2026-10-19.zh-CN.md)绑定 `343b244`/实际 checkout `4a05c35` 同 tree；本机六门禁 2144 passed/6 原 ignored、48 doc、20 次双 PG 定向，以及 run39228803615 的 21/21 job 和两版 Store267/Runtime210 完整 Native 已核对。正向 child 为零 I/O failure 前置，同进程重连不称 OS-kill；父终点仍为 Active handoff。旧 C9dd 失败 CI 与原37 portable bundle 保留，G2 与未来文档提交不继承该准确 head 的资格，R1/R6/R7 不关闭。


2026-10-19 G2 开发候选（未验收、未关闭 R1/R6/R7）：

- [fresh scoped ChildJoin 采用与待验收记录](qualification/experimental-scoped-child-join-fresh-2026-10-19.zh-CN.md)说明稳定 slot/initial_state/descriptor/request/authority/budget 与新 candidate IDs 的边界、父 cold retry headroom，以及真实 child 用量只累计一次的父 Succeeded 路径。最终 complete-source-v1 为959/560，CI pin272/216，最终门禁/完整Native/发布与新CI仍待绑定。
- 已有双版8次Store、2次partial、2次consumption和2次父Succeeded通过各保留原source；旧admission双失败及其25+1预算原因保留。同959/560基准的Store构建/完整库存272及新增并发双版各1次通过已绑定；v5仍待本文绑定，原Clippy101与后续style组合另验。不能把中间14个不同source的通过拼成最终资格。G1 head343/run39228803615原文与限定事实不变；后续文档overlay另行核对，不反授该旧CI。


2026-10-20 G2 final-v1 实测与待验修复追加：

- [fresh scoped ChildJoin 新诊断](qualification/experimental-scoped-child-join-fresh-2026-10-19.zh-CN.md)保留原959/560截点；另绑定旧冻结final-v1的962/560：六门禁v2全部exit0，workspace2155 passed/6原ignored、doc48。完整Native-v2 Store16/17各272通过，Runtime17=216通过，Runtime16=215通过/1个partial原90秒冷进程readiness超时；本轮稳定clock、无旧sleep干扰，不是完整双版Native通过。
- 同保存Runtime binary955d35d2…的PG16单例47.081秒、1pass/215filtered不覆盖原全套失败。失败journal到seq22 Root节点succeeded与guardian续租，不足以区分首次cold drive末段和1316行重复drive。拟议仅同usage_at内复用已完整读取记录，保留每事件唯一匹配/settlement及全部原守卫；无跨call缓存、预算/90秒扩张、唯一根因或性能断言。包含新文档/修复的六门禁、完整双PG Native、发布与新CI仍待Root；不转授G1，不关闭RFC Draft或R1/R6/R7。


2026-10-21 published scoped Join 公开 Loop 定向追加（R1/RFC-0022/R6/R7 仍开放）：

- [公开 Loop COMMIT 丢确认记录](qualification/experimental-published-join-public-loop-commit-loss-2026-10-21.zh-CN.md)分开绑定两组证据：已发布 `53b0d83` 的969/563、source `fbc2dc9c…`/compiled `3c6dd428…` 已通过完整 CI39444455774（22/22 job、20 checkout、56 artifact、15组件/111负控；双版各 Store275/Runtime227）；新 minimal-v2 的 source `1424fc42…`/compiled `54c23f83…` 仅实际通过 macOS aarch64、PostgreSQL16.15/17.11 各1项/227filtered 的四个 COMMIT 切点。Writer 是公开 `DurableAgentLoop::run` 的 lifecycle mutation，Driver handoff 已观察，独立 Driver mutation 未中断。冷 Before 由原身份/graph pins 重建并等原30秒租约自然到期，冷 After 优先原 closure ACK；完整 tenant/租约、原 owner/binding 与 child usage once 均保持。新库存275/228不等于新全套通过；两测试路径之外生产/API不变，首轮 json 宏编译101原样保留且非功能RED。新组合六门禁、完整Native/新CI及R1/stdio/发布资格继续待验，不继承53的CI。


2026-10-21 D3 generic failure-close 冻结DIRECT修复（限定双PG定向GREEN，全组合待验）：

- [真实Tool Unknown与冻结DIRECT记录](qualification/experimental-failure-close-real-tool-unknown-2026-10-21.zh-CN.md)绑定实际生产false rejection：verified parent frozenDIRECT costs[]、settledchild USD11时，total正确但减法保留USD0，parentfinalizer精确IncompleteChildAccounting；RED420a34aa…的A已完成、两版B未完成，DB/原Coreunit证据齐全。仅Store failure_closes.rs/child_runs.rs两私有路径改为先验证原DIRECT+实际delegated的完整total，再返回原DIRECT；Corezero/公开API/SQL不变，普通frame/noFailure/Rootbarrier同类fallback仍开放。原Runtime2730整字节不变，fixed972source dcf0a544…/563compiled88e00f75…/prep6dc564b3…由Root523ca62e…确认PG16/17各exact1pass/228filtered、4A/Bprofiles/116checks全true，A成本11+11=22、B[]+11=11（USDmicro_units），完整DIRECT/child累计一次、拓扑不继承、原ACK和wholetenant重建重放不写。范围仅macOSaarch64+PGcontainers、同进程Store/Runtime重建，不称OSkill或外网exactly-once。同源严格Clippy101仅两新helpers101/105行；style/CI6/docs组合须重新六门禁/完整275229×双PG/新CI，未来hash不预填。v2静态oracle、编译101及真实RED全保留，90/1800/30min不变；6ec旧六门/1006与未获fullCI的39464102714不转授，不关闭R1/RFC/stdio/发布。


2026-10-21 D4 closed-frame 冻结 DIRECT限定追加：

- [双语资格记录](qualification/experimental-closed-frame-direct-costs-2026-10-21.zh-CN.md)绑定已证 closure-only空DIRECT/真实child USD11的双版RED与同测试minimalGREEN。仅三条私有Store生产路径认证原冻结DIRECT并正向校验完整total，Core零币种/API/SQL/schema与原预算不变。当前974source16863bd8…/563compiled48eccc16…的D4双版各1pass/275filtered、D3回归双版各1pass/228filtered（116true），另五个旧case双版十次exact通过；七case×双版14次仅限定定向范围。同源严格Clippy101为三项测试helper过长，wrong-total稿未运行；旧D3 source6baea426…四套1800秒watchdog负例仍保留，不能转授当前源。最终source/六门禁/完整Native/发布新CI均待真实记录，R1/R6/R7、RFC-0022与stdio不关闭。


2026-10-27 真实 Unknown 对账后父 finalizer 进程故障限定追加：[双语记录](qualification/experimental-real-tool-unknown-finalizer-commit-loss-2026-10-27.zh-CN.md)绑定既有隔离 ce3b2c6c…/564编译输入9b485402…：macOS aarch64 的 PostgreSQL16/17各exact1pass/230filtered，两个父finalizer COMMIT切点共4次真实writer SIGKILL/reap、72项前置检查true，随后身份限定新进程public tick与完整owning reads。Unknown已在kill前显式授权对账且child已结算；After空tick不是ACK，原完整event/account.observe_direct与全租户无写另有断言。生产源码不变；现行库存276/231及真实本机fixture不改写c9历史229或冒称Linux CI。b514基础上的新组合source/六门禁/完整Native/准确head CI待验；未解析Unknown跨进程、provider backend durability、Store Existing replay、跨OS kill、独立Driver mutation及R1/R6/R7/RFC/stdio/发布仍开放。


2026-10-27 后续验收：`6bf504e` 的真实 Unknown 对账后父 finalizer 测试组合已通过[完整 22 项 CI](https://github.com/StateKnot/StateKnot/actions/runs/40479323883)，包含当前 276/231 库存的双版本 Native 作业；此限定结果不关闭仍待补齐的故障矩阵。同日[私有 MCP Tool 结果解码](qualification/experimental-mcp-tool-outcome-boundary-2026-10-27.zh-CN.md)由真实 HTTP 采用，最终六门禁、双版各6项强制DB回归和冻结协议 required 门禁通过。新 MCP 交付仍须准确提交 CI；RFC-0024 的 owner、stdio 和外部消费者及 R1/R6/R7 继续开放。


2026-10-27 未解析 Unknown writer-loss 补充：[限定记录](qualification/experimental-unresolved-tool-unknown-writer-loss-2026-10-27.zh-CN.md)绑定真实 writer execute_tool 后 Unknown/reconcile-first、kill/reap、ID-only cold 进程自然租约到期后的更高 fence Driver handoff、显式 release 与之后明确 consent 恢复；完整账户、原 ACK、terminal delta 与分段无写窗口均有实际断言。992source f2089d5a…/565compiled7964eb40…六门禁及双PG各exact1pass/232filtered通过；真实库存276/233，CI同步保留历史229/231和原预算。新组合及准确head CI继续待验；Unknown事务COMMIT歧义、独立provider持久化、完整矩阵、R1/R6/R7与stdio仍开放。


2026-10-27 Tool Unknown 转换 COMMIT 限定补证：[记录](qualification/experimental-tool-unknown-transition-commit-loss-2026-10-27.zh-CN.md)分别证明 Before 的原 Executing1 与 After 的原 Unknown2，真实 writer/cold kill-reap、自然租约及空 provider 的原 attempt 恢复/新 attempt 拒绝，After 才显式 consent 对账与原 ACK。996source ccf157dc…/566compiled a2b025e7… 六门禁和双PG各exact1pass/234filtered通过，实际库存276/235；新CI动态118/117保留旧库存/原预算。该切片 child 仍 Active/unsettled，不声明 scoped-leaf、自动 Executing 授权处置或完整矩阵；补CI/文档新组合和准确tree CI待验，R1/R6/R7/RFC/stdio/发布不关闭。旧0d0d的22项CI成功与1018个case只属于其tree。
