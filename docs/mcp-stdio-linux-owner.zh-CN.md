<!--
Copyright 2026 StateKnot contributors
SPDX-License-Identifier: Apache-2.0
-->

# 实验性 MCP stdio Linux 所有者

该实验性运维组件在宿主 systemd 下启动和恢复单个 MCP stdio 进程代际。
[Linux 验收控制器](../.github/scripts/qualify-stdio-linux-owner.py)覆盖启动、控制和恢复路径。

```console
cargo +1.88.0 build --locked -p stateknot-integrations \
  --bin stateknot-mcp-stdio-owner \
  --features experimental-mcp-stdio-linux-owner
```

## 启动代际

将所有者和固定的 `/usr/bin/systemd-run`、`/usr/bin/systemctl`、`/usr/bin/setpriv`
安装为由 root 拥有的 ELF 程序，路径只允许 root 修改。控制器在使用 cgroup v2 的宿主上，
以 root 身份运行于 systemd 管理器的 PID 命名空间。

为每个新代际准备独立的私有控制目录和固定恢复目录
`/var/lib/stateknot/mcp-stdio/<generation>`。两个目录都由 root 拥有，权限为 0700。
使用规范化的绝对路径，各级父目录由 root 拥有且只允许 root 写入。控制目录路径使用
UTF-8，并满足 Unix socket 地址长度限制。恢复目录须位于控制目录树之外的持久存储上。
恢复日志拒绝 tmpfs 和 ramfs。

在控制目录写入由 root 拥有且权限为 0600 的 `config.json`。字段包括 `generation`
（32 个小写十六进制字符）、`boot_id`（取自 `/proc/sys/kernel/random/boot_id`）、
`host_namespace`（`/proc/1/ns/pid` 的设备号和 inode）、非 root 的 `target_uid` 和
`target_gid`，以及 `recovery_directory`（上述固定代际路径）。使用未留有 socket 或就绪
标记的新控制目录。

控制器用三个各自独立的 FIFO 管道启动以下子进程。子进程获得 stdin 的读端和 stdout、
stderr 的写端。控制器保留自己的管道端和子进程句柄，并分别读取 stdout 和 stderr。
stderr 可能包含启动诊断。

```console
stateknot-mcp-stdio-owner launch-generation "$control_directory"
```

在请求创建单元前，代理在恢复目录原子发布并同步由 root 拥有、权限为 0600 的
`launch-intent.json`。这份意图为代际保留一次启动资格。代理使用固定的 systemd 配置，
包括私有 PID 1、发送 `SIGKILL` 的 5 秒看门狗、`Restart=no` 和 `CollectMode=inactive`，
并用 `systemd-run --wait --pipe` 传递三个标准流。

代理核验运行中的单元及其 `InvocationID`、命名空间 init 的精确可执行文件和命令行，
以及 systemd 为本次启动记录的单调时钟启动时间。随后发布并同步带版本的
`generation.json`。文件由 root 拥有，权限为 0600，将 boot 和代际绑定到真实单元、
invocation、宿主 PID 和进程启动时间、PID 命名空间及 cgroup 的设备号和 inode。
最后在控制目录发布 `broker-ready.json`，并继续等待 `systemd-run` 退出。

看到 `broker-ready.json` 后，控制器连接一次私有 Unix `SOCK_SEQPACKET` socket
`control.sock`。每个 JSON 数据包包含 `op` 和 `generation`。先发送一次 `go`，目标
运行期间用 `renew` 续约，结束时发送 `stop`。命名空间 init 在放行目标前核验就绪标记
和已同步的记录，并复查截止时间。证据缺失或不匹配时，目标无法启动。

子进程启动器先降权，再从 stdin 读取 4 字节大端长度及最多 32 KiB 的 JSON。其中以
Unix 字节表示可执行文件、工作目录、参数和显式环境。后续 stdin 字节归应用读取。
启动器用 `execve` 原样执行，启动数据不会写入代际记录。

## 恢复已有记录的代际

在同一次宿主启动期间，于系统管理器的 PID 命名空间中以 root 身份执行以下命令。

```console
stateknot-mcp-stdio-owner recover-generation "$recovery_directory"
```

命令结合持久记录和当前 systemd 证据。若记录中的命名空间 init 仍存活且身份匹配，
命令通过该进程的 pidfd 发送 `SIGKILL`。只有取得同一 invocation 的退出证据、确认
原 init 已被回收且原 cgroup 已清空或移除，命令才成功。核实恢复前保留失败的单元和
记录。命令会保留不可变记录。boot 变化、身份变化或管理器证据缺失时，命令失败。

如果只有启动意图而没有 `generation.json`，该代际已被保留，但意图无法授权发送
信号或证明进程已清退。恢复命令失败。同一代际即使用全新的控制目录也无法重新启动，
应保留意图。如果 systemd 已接收启动请求，GO 前的启动截止时间和看门狗会限制单元
的存活时间。缺少记录或就绪标记时，目标无法启动。

辅助程序可通过终止记录报告停止原因。运行中的控制器仍须单独观测管道 EOF 并等待
其启动子进程退出。恢复处理进程退场，Tool 结果以实时调用结果为准。

## 使用实验性 Rust Session

在 Linux 上为 `stateknot-integrations` 启用 `experimental-mcp-stdio-linux-owner`。
[公开 API 用例](../examples/mcp-stdio-consumer/tests/mcp_stdio_session.rs) 使用已安装的
launcher 和上述预配代际。通过显式命令、预期服务端身份、审查过的 Tool 描述符 pin
和本地 schema registry 构造 `McpStdioConfig`。创建 `McpStdioSession` 并等待 `start()`，
再通过 `client()` 访问已准入的目录并调用 Tool。等待 `shutdown()` 核实进程回收和 EOF。

此配置采用 MCP 2026-07-28，每次只运行一个调用，并接收完整 Tool 结果。每个受信本地
安全范围使用独立 Session。调用失败会标记是否尝试过写入。在再次发起写操作前先核实
不确定的外部结果。若关闭返回待核验，保留原代际并按上节流程恢复。

此配置适合短会话。**代际最长 35 秒**，续租只延长 5 秒控制租约。
客户端从启动前开始保守计时，剩余时间不足或等于 10 秒时，
新调用返回 `Deadline` 和 `NotSent`，会话开始清退。
新工作需等待关闭后重新准入新代际。达到调用期限时，完整响应和
JSON-RPC 错误均不能使会话继续接收请求。已尝试派发时仍保留 `MayHaveBeenSent`。

客户端同时锁定控制目录和恢复目录。预检被拒绝或创建进程失败时，
本会话没有待回收的进程，关闭成功只涉及本次尝试。启动后，只有通过
本会话控制连接核实的 invocation 才能自动恢复。缺少证据时保留记录，
按原代际核查 `CleanupPending`，不可仅凭共享目录里存在记录就认定归属。

Tool 拒绝业务操作时，调用可返回 `Ok`，完整结果的 `is_error()` 为真，可从
`content()` 读取工具给出的诊断。对端为当前调用返回合法 JSON-RPC 错误时，调用返回
`McpStdioFailure::Remote`，发送阶段为 `MayHaveBeenSent`。两种情况下，会话均可接收
调用方主动发起的下一次请求。

会话不声明交互能力。收到 `input_required` 响应时，调用返回
`McpStdioFailure::Protocol`，发送阶段为 `MayHaveBeenSent`。会话拒绝后续请求并开始
清理。调用方应等待 `wait()` 核实回收，在重试外部写操作前核对原调用的实际结果。

### 复现独立 Cargo 消费者

[消费者清单](../examples/mcp-stdio-consumer/Cargo.toml) 将 StateKnot 固定到 Git 提交
`3557b8d423967a7bd2e7aa5f7c9b8ebe70d2d75c`。
独立的[锁文件](../examples/mcp-stdio-consumer/Cargo.lock)固定解析后的依赖。在 Linux 上，
以普通用户身份从仓库根目录编译测试。

```console
cargo +1.88.0 test --locked --manifest-path examples/mcp-stdio-consumer/Cargo.toml --no-run
```

这条命令构建消费者测试。[Linux 验收工作流](../.github/workflows/stdio-linux-owner-qualification.yml)
把清单、锁文件和测试复制到 StateKnot 工作区之外，以普通权限编译。它核对并暂存所得测试
二进制和所有者启动程序，再按上述要求配备私有目录及 root 拥有的 systemd 验收环境。
提权步骤直接运行这份已暂存的测试二进制，验证发现、
已固定的 Tool 调用和可核验的关闭。原生运行结果以工作流记录为准。

Rust 宿主收到一个仅供父进程使用的测试变量。服务端检查该变量没有传入，
带空格及 shell 特殊字符的参数保持原样，末尾的空参数也完整保留。
正常调用用例还会尝试重复启动同一代际。第二个会话被拒绝并关闭后，
原会话仍须完成四次调用并回收进程树。
`startup-exit` 用例显式传入一个变量，服务端核实其值后在
`server/discover` 阶段退出，后代仍持有管道。客户端不得暴露工具目录，
Tool 派发阶段必须为 `NotSent`，核实回收后须拒绝再次启动。同样的退出发生在
派发后的 `target-exit` 用例时，必须返回 `MayHaveBeenSent`。
失败记录可在兜底前标明五个启动及控制文件是否存在，仅用于定位问题，
不能据此认定回收成功。

工作流还要求验证握手阻塞、协议版本不匹配、畸形和超大响应、响应 ID 不匹配、
合法的 `input_required` 响应和取消已发送的调用。测试逐请求核验元数据，
成功用例还核对交错的进度通知是否关联到正确请求。每个用例使用独立代际，
并核实观测到的原进程树已回收。

同一公开消费者还要验证四种派发故障。测试应用在一次管道写入中对同一 ID
回复两次，或只读取大于管道容量的请求前缀就停止读取，或向标准错误输出写入
超过 256 KiB 上限 1 字节的数据，或在后代仍持有管道时提前退出。四种情况下，
原调用均须返回 `MayHaveBeenSent` 并核实进程树回收。保留的客户端再次调用时
须返回 `Closed` 和 `NotSent`。宿主必须先核对原调用的外部结果，再决定是否再次写入。

另有三个用例区分准入关闭的时机。只改变 Tool 描述也须在启动时返回
`Admission` 和 `NotSent`。调用过程中 stdout 出现普通日志行须返回
`Protocol` 和 `MayHaveBeenSent`。宿主调用 `begin_shutdown()` 后可继续轮询在途
调用。服务端已观测到请求时，该调用须返回 `Closed` 和 `MayHaveBeenSent`。
调用方仍须等待 `wait()` 核实回收。直接丢弃调用的情况由独立用例验证。

## 独立验收

`record-generation <控制目录>` 用于独立启动的验收单元，要求恢复目录位于
`/var/lib/stateknot/mcp-stdio` 之外。托管启动由成功写入意图的进程发布代际记录。
