<!--
Copyright 2026 StateKnot contributors
SPDX-License-Identifier: Apache-2.0
-->

# RFC-0024：拥有生命周期且有界的 MCP stdio session

- 状态：Accepted
- 接受日期：2026-12-30（仅限实验性 Linux 配置）
- 作者：StateKnot contributors
- 创建日期：2026-10-15
- 跟踪 Issue：[#140](https://github.com/StateKnot/StateKnot/issues/140)
- 替代：无
- 被替代：无
- [英文对照](0024-owned-bounded-mcp-stdio.md)

## 摘要

按需启用的 Linux MCP stdio Session 启动显式配置的可执行文件，负责核实目标进程树已清退。
会话在完整审核有界工具目录后开放调用。可克隆的 Client 使用当前代际的
授权，每次处理一个请求，失败时报告发送阶段。首个协议范围是 MCP 2026-07-28 的完整
Tool 结果。

## 动机

JiaClaw 需要使用字面参数和显式环境发现并调用本地已安装的 Tool。宿主负责在启动失败、
超时、取消和关闭后停止接收请求，并确认进程树已经清理。HTTP MCP 继续负责自己的路由、
授权、重试和交互结果。两条路径复用适用的协议解析和结果校验。
[Issue #140](https://github.com/StateKnot/StateKnot/issues/140)

## 面向调用者的设计

此配置在 Linux feature `experimental-mcp-stdio-linux-owner` 下导出 `McpStdioSession`、
`McpStdioClient`、`McpStdioOwnerProfile`、`McpStdioCommand`、`McpStdioConfig`、
`McpStdioToolPin` 和类型化错误。宿主配置 owner 启动器、新代际、绝对可执行文件及工作
目录、字面 Unix 参数、显式环境、预期服务端名称与版本、本地 schema registry 和已审核的
Tool pin。配置在启动前校验。`McpStdioError` 单独报告错误种类和发送阶段，
默认诊断不携带原始数据。

控制端创建 Session 并等待 `start()`。整个目录准入成功后，才通过 `client()` 获取接口，
选择已准入的 `McpTool` 并使用 `call_tool()` 调用。成功返回完整的
`McpToolCallResponse`。控制端用 `begin_shutdown()` 关闭准入，用 `shutdown()` 启动并
等待清理，或用 `wait()` 等待关闭结果。可编译的配置、发现、调用和关闭流程见独立测试。
[固定版本的消费者](https://github.com/StateKnot/StateKnot/blob/b3e8519469709b0c284e539dfd33c044c19c1c90/examples/mcp-stdio-consumer/tests/mcp_stdio_session.rs)

### 所有权与状态

一个代际依次经历已配置、启动中、就绪、停止中和关闭。启动失败进入停止流程。尚未
轮询的启动 Future 被丢弃时不启动进程。轮询后丢弃未完成的启动 Future 会关闭准入并
请求停止。就绪需要完成启动和全部准入。Client 的克隆不持有 OS 控制句柄或独立管道。
代际停止或 Session 被丢弃时，所有克隆失去发送权限。

Session 在发送和收取结果期间独占一个调用位置。并发调用直接得到 `Busy` 和
`NotSent`，不进入队列。已发送调用被取消或丢弃、交换超时、部分写入或致命协议违规
时，启动代际清理。 `begin_shutdown()` 同步关闭准入，停止流程无需占用调用位置。
丢弃清理等待仍保留所有权。重新开始必须使用新代际、新配置和新准入。

启动检查前同时锁定控制目录和代际目录。进程替换后仍由持久化启动意图保留代际。
预检被拒绝或创建进程失败时没有启动子进程，此时清理成功仅涉及本次会话。
启动后，自动恢复要求当前控制连接核实过的精确 invocation，缺少证据时保持待清理。

控制端在启动前就开始计算 35 秒，早于命名空间 init。续租只延长 5 秒控制租约。
剩余时间不足或等于 10 秒时清退会话，新调用返回 `Deadline` 和 `NotSent`。
达到调用期限后，完整结果或远端 RPC 错误均不能使会话继续开放，须保留发送阶段。

代际已启动时，在线关闭成功要求确认原代际退役、回收启动器并观察 stdout 和 stderr
的 EOF。期限到达或缺少证明时返回 `CleanupPending`。宿主分别保留调用和清理结果，再
走恢复流程。丢弃 Session 会请求清理，由 owner 后续核验。

### 发现、分帧与固定目录

Client 通过 `server/discover` 发送协议、Client 身份及能力元数据，并确认
MCP 2026-07-28、Tools 能力与配置的服务端身份。名称和版本由服务端自述，可执行文件的
信任来自启动器和部署。此 profile 不包含旧版协商、服务端请求、订阅、MRTR 续接或 Task
执行。

读取整个有界 `tools/list` 目录后才发布 Tool。所有页面和声明的条目均计入限制，包括
被过滤的条目。批准名称重复、cursor 循环、缺少 pin、描述符变化、本地 schema 不符，
或批准项声明了 `x-mcp-header` 或非 forbidden Task 执行时，拒绝准入。每个 pin 绑定远端
名称、完整已审核的描述符摘要以及离线 input schema。可选 output schema 是显式策略，
其有无和规范化字节必须与描述符一致。发送前本地验证输入，返回前验证成功结果中要求的
结构化内容。绑定 ID 区分不同代际和 HTTP Client 的 Tool。

按有界数据块读取 LF 分隔的 JSON。可以有单个末尾 CR。拒绝嵌入的 CR、畸形 JSON、重复
键、非法 UTF-8、批处理、空帧以及 EOF 半帧。采用 Core JSON 的各项限制和有界写入。
接收的所有 stdout 字节均计入预算，包括分隔符和丢弃的消息。单独 drain stderr，不保留
原文。

每个代际串行交换消息，使用单调递增的数字 JSON-RPC ID。响应要匹配当前数字 ID。
终态响应后若读缓冲已预读其他字节，此次交换失败。仅把与本请求 token 精确关联、已校验
且进度单调增加的通知交给调用者。未关联通知仍计入通知和输出预算。

### 参考限额

以下为本配置的固定限额。容量等级与其他部署 profile 需要各自的证据。

| 资源 | 当前上限 |
|---|---:|
| 启动与发现 | 10 秒 |
| Tool 调用 | 10 秒 |
| 停止后的在线清理等待 | 15 秒 |
| 并发与队列 | 1 个活跃调用，无队列 |
| JSON 帧，包含可选 CR，排除 LF | 256 KiB |
| 每代际 stdout 总量 | 8 MiB |
| 每次交换的通知量，包含丢弃项 | 32 条、256 KiB |
| 触发停止的 stderr 总量 | 256 KiB |
| 目录页数、声明 Tool 数、审核 pin 数 | 16 / 1,024 / 64 |
| 启动前导编码，排除 4 字节长度 | 32 KiB |
| 命令参数和环境项 | 各 128 项，原始命令数据合计 8 KiB |
| systemd watchdog、代际时长和任务数 | 5 秒 / 35 秒 / 16 |
| systemd 内存与 CPU | 128 MiB / 单核 100% |

启动和调用期限覆盖对应的整个交换，各帧不会重置期限。在线清理期限从观察到停止后
开始，本次等待中的 owner 和管道回收共享这个期限。字节预算覆盖 Session 自有数据。
已交给调用者的完整结果及其副本由调用者负责。
[Session 常量](https://github.com/StateKnot/StateKnot/blob/2e12060f46b6cbcecfbf6cb2daa59688b7a3035c/crates/stateknot-integrations/src/mcp_client/stdio.rs) · [线协议限额](https://github.com/StateKnot/StateKnot/blob/2e12060f46b6cbcecfbf6cb2daa59688b7a3035c/crates/stateknot-integrations/src/mcp_client/stdio/wire.rs) · [systemd 配置](https://github.com/StateKnot/StateKnot/blob/2e12060f46b6cbcecfbf6cb2daa59688b7a3035c/crates/stateknot-integrations/src/bin/mcp_stdio_owner/linux/broker.rs)

### 发送与不确定效果

在首次可能写入字节前标记 `MayHaveBeenSent`。`NotSent` 表示请求不可能到达目标的
stdin。完整的 `isError` 仍为 Tool 结果。合法 JSON-RPC 错误返回 `Remote` 与
`MayHaveBeenSent`。这两种结果都允许 Session 接收下一次显式授权的调用。请求可能已
发送后，运输中断或结果无法核验会触发代际清理。进程清理、JSON-RPC 错误和业务错误
均不能证明外部写入已回滚。

未来将 Session 接入持久执行的宿主，必须在调用前提交 attempt 并授权发送。可能已发
出的写入缺少可信结果时，持久化 `Unknown`、`AmbiguousExternalOutcome` 和
`ReconcileFirst`。对原 attempt 走已授权的成功结果或已知效果错误对账。包括恢复 owner
或创建新代际在内，均禁止自动重发不确定写入。当前 Session 提供发送阶段和完整结果，
供未来的持久适配器执行这条规则。
[结果对账](0006-authenticated-tool-result-reconciliation.md) · [已知效果错误对账](0007-authenticated-known-error-reconciliation.md)

## Linux 约束与恢复

参考部署由 cgroup v2 宿主的 root systemd manager 管理，控制端位于其宿主 PID namespace。
运维在 root 控制的路径安装审核过的 owner 和固定系统工具。systemd 在目标执行前建立私有
PID namespace，负责目标之外的 cgroup 整体终止和 watchdog。采用固定 unit 配置，包括
`Restart=no`、`KillMode=control-group`、cgroup 保护和 namespace 限制。独立 owner 控制
通道在收到停止、控制丢失或租约过期时停止代际。namespace init 停止工作时由外层 manager
watchdog 处理。在线控制端持有启动器句柄，并分别 drain 管道。
[Linux 接入指南](https://github.com/StateKnot/StateKnot/blob/b3e8519469709b0c284e539dfd33c044c19c1c90/docs/mcp-stdio-linux-owner.zh-CN.md)

预先提供 root 所有的 0700 控制和恢复目录，以及 0600 配置文件。恢复目录位于独立的持久
路径 `/var/lib/stateknot/mcp-stdio/<generation>`。Broker 在请求 unit 前原子发布并同步
`launch-intent.json`，为本代际保留唯一一次启动。放行目标前原子发布并同步
`generation.json`，再发布 ready 标记。记录绑定 boot、代际、精确 systemd invocation、
namespace init 的 PID 和起始时间、PID namespace，以及 cgroup device/inode。放行必须
同时具备匹配的持久记录、就绪及受控 GO 握手。只有 intent 时保留该代际，不能据此发信号
或宣告退役。对于已获 systemd 准入的 unit，由 GO 前的期限和 watchdog 限制生命周期。
换一个控制目录也不能复用原代际。

同一次 boot 中，运维在 manager 的 PID namespace 内，对保留的代际目录运行
`recover-generation`。核验记录和当前 manager 的身份。原 namespace init 仍存活且
身份匹配时，可通过其 pidfd 发信号。恢复成功需要原 systemd invocation 的退出证据、原
init 已回收，以及原 cgroup 为空或被移除。保留不可变记录和验证故障 unit 所需的证据。
boot 变化、身份不符、证据缺失或只有 intent 时安全失败。无法确认退役时由运维检查原
代际。新工作只允许进入经过授权的新代际。恢复不会恢复原 Session 或结算未明的 Tool
效果。

Owner 记录持久化代际身份。应用 Tool 状态走独立账本，本 RFC 无数据库迁移或 journal
编码变更。更换 owner 二进制前，按原代际匹配流程排空或恢复，并保留未决写入证据。

## 安全与隐私

切换到配置的非 root UID/GID 后，用字面 `execve` 启动目标。只传显式的有界环境和规定的
标准管道，不向目标传递 owner 控制句柄。要求运维审核目标与系统工具路径，固定描述符
pin，并使用离线 schema 校验。禁止 shell 展开、PATH 查找、继承环境、自动安装与隐式
profile 回退。

宿主为每个代际绑定一个可信本地安全范围，授权可执行文件、环境数据释放和文件及网络
访问。进程约束覆盖 owner 所拥有的目标树，还需要 OS 配额与权限防止迁移和干预 owner。
限制目标访问外部启动服务与凭据存储。委托给目标树之外的工作需要各自的授权和生命周期
管理。Tool 准入前须核验可执行文件身份及租户授权。

显式填入环境的内容在 exec 时即交付目标，早于 Tool 准入。按安全范围隔离凭据，授权
到期或撤销时关闭代际。拒绝调用能阻止本次发送，已经被目标复制的环境值无法撤回。
缺少授权时拒绝相应的启动或调用。错误及默认诊断不得在日志记录可执行参数、凭据、
Tool 参数、stderr 或远端错误原文。显式返回的 Tool 内容仍是不可信输入。参考限额不
构成吞吐、崩溃恢复时限或分配器内存承诺。

## 兼容性与替代方案

Linux feature 使用 Rust 1.88，以及固定的可选依赖 `nix` 0.31.3 和 `rustix` 1.1.6。
HTTP 有独立的接口和失败映射，包括已有的交互续接。新增平台、并发、MRTR、凭据重新
绑定、重启或自动重放之前，需要独立审查对应的 profile。仓库已发布的版本为
`0.1.0-alpha.1`。此处的 stdio API 与独立的 A2A 时间戳提案均在固定 Git revision 上验收。

单用 SDK 子进程 transport 会把进程树归属和恢复交给每个宿主。进程组可能丢失后代，
递归扫描 PID 会和进程重新归属竞争。本方案在目标执行前建立约束。未来 Windows owner
须验证 resume 前的 Job 成员关系、句柄和替代父进程限制、完整回收及崩溃路径。macOS
原生方案或 VM/container 方案须先定义各自的执行与凭据边界，并独立验证后才能启用。

## 验证与推出

[#240 的 Ubuntu 26.04 原生验收](https://github.com/StateKnot/StateKnot/actions/runs/52459251371)
在提交 `7c656e2` 上验证了十个 owner 场景与八个独立消费者场景。消费者固定 SDK
`6468559ecda2420468dfe34af510df6682ff0294`，逐请求检查元数据。收到合法的
`input_required` 时，会话返回 `Protocol` 和 `MayHaveBeenSent`，关闭准入并回收进程树。
验收核实了全部 55 个原始进程的退出。后续版本须在实际提交上重跑。
[Linux 接入指南](../mcp-stdio-linux-owner.zh-CN.md)

#203 集成候选 `b3e8519` 将独立消费者固定在 SDK
`2e12060f46b6cbcecfbf6cb2daa59688b7a3035c`。Ubuntu 26.04 上的十个原生 owner 场景覆盖
准入拒绝、显式停止、控制端丢失、租约到期、manager watchdog、namespace init 终止、
无效恢复证据、过期 invocation 拒绝、匹配代际的冷恢复，以及托管启动和重复代际拒绝。
验收独立核验了 31 个原 owner 进程。
[原生 CI](https://github.com/StateKnot/StateKnot/actions/runs/45927193981) · [已验归档](https://github.com/StateKnot/StateKnot/actions/runs/45927193981/artifacts/15166972267)

独立消费者的七个场景覆盖发现和授权调用、握手阻塞、畸形帧和超大帧、协议版本不符、
响应 ID 不符和取消。成功用例还核对交错通知的进度关联、业务与 JSON-RPC 错误区分及
可验证关闭。独立核验了 21 个原消费者进程。同一候选的 13 项标准 CI、工作区及 fuzz
依赖策略全部通过。
[消费者验收](https://github.com/StateKnot/StateKnot/pull/203) · [标准 CI](https://github.com/StateKnot/StateKnot/actions/runs/45927194040) · [依赖策略](https://github.com/StateKnot/StateKnot/actions/runs/45927193997)

## 实验性配置的维护者决策

项目负责人授权本草案的 R1 决策采用维护者换位自审，取代草案原拟的外部评审。
维护者参与了实现，本次自审不计作独立批准、部署验收或发布许可。

- **接入方**只需发现工具并完成调用。保留单个在途请求和完整结果，交互续接沿用
  HTTP。暂不增加第二套续接逻辑、自动安装或通用传输接口。
- **运维方**需要在调用者退出后回收后代。为此接受 root 预配、非 root 目标和
  systemd 对可部署平台的限制。缺少回收证据时保留待清理状态，新代际不能判定原写入结果。
- **限额**作为短会话的资源上限保留。为避免硬截止打断临近到期的写入，客户端先核对
  完整调用窗口。这些上限不构成生产容量承诺。

[#254](https://github.com/StateKnot/StateKnot/pull/254) 修正启动竞争、启动前清理误报和
期限判断。[Ubuntu 26.04 原生测试](https://github.com/StateKnot/StateKnot/actions/runs/52691782043)
覆盖 10 个所有者和 16 个外部消费者场景，包含拒绝重复启动后原会话继续完成四次调用。
核实 79 个原进程已回收。[固定 SDK](https://github.com/StateKnot/StateKnot/commit/3557b8d423967a7bd2e7aa5f7c9b8ebe70d2d75c)
与[本次 CI](https://github.com/StateKnot/StateKnot/actions/runs/52691782170)的产品源码一致。
[早期一次启动失败](https://github.com/StateKnot/StateKnot/actions/runs/52630638531/job/162867827656)
在本次验收中未复现，根因尚未确定。

## 未决问题

- 持久化 stdio 适配器需要单独的 Unknown 和对账验证。实际部署须另验目标权限与恢复。
- 最终发布集成。[#191](https://github.com/StateKnot/StateKnot/pull/191) 提供实现。
  [#203](https://github.com/StateKnot/StateKnot/pull/203) 集成独立的
  [RFC-0026](https://github.com/StateKnot/StateKnot/pull/200)，验证了依赖门禁修正。
- 其他平台 profile，以及后续并发、交互续接、持久发送或生产容量声明，须独立决策。

审查历史和更广泛的设计问题见
[原 RFC-0024 草稿](https://github.com/StateKnot/StateKnot/blob/d9deb09cdb1aad4bd503757b96f7355a7595b0cc/docs/rfcs/0024-owned-bounded-mcp-stdio.zh-CN.md)。
