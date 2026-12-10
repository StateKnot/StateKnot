<!-- Copyright 2026 StateKnot contributors; SPDX-License-Identifier: Apache-2.0 -->

# PostgreSQL 受信任服务端角色隔离

[English](postgresql-roles.md)

`trusted-server-roles-v1` 是适用于 PostgreSQL 16/17、schema 47 的可执行最小权限
部署配置，分离迁移、服务端运行时和公平调度预留记录清理账号。它**不构成不可信
Worker 或租户的 SQL 安全边界**：运行时仍能跨租户读取并更新控制面投影。不得向
用户、Tool、插件或远程 Worker 分发数据库凭证。RFC-0003 的 Worker 专用过程/服务
边界和 RFC-0004 的完整子任务验收仍未完成。
迁移38为完整帧关闭 guard 增加独立版本的 published、未消费 Join 停止证明。
迁移39记录失败 Node attempt 已计费的 Tool 终态版本，并将计费明细绑定到失败事件。
schema40 新增 3 张 Run 保留元数据表，精确清单共 57 张表。运行时和调度预留清理账号
的表授权范围仍为原有 54 张执行表。schema41 增加布尔函数，运行时在读取 Run 的
同一快照内通过它检查退役状态。schema 42 新增不可变归档回执账本和两个专用写入例程。
schema 43 新增受保护的 Artifact 发布账本。运行时可执行预约函数，受所有者控制的触发器
负责验证和确认受管登记。受限账号对发布账本无直接数据权限。可为独立备份账号授予
无转授权权利的只读访问。

schema 44 将类型化 Artifact 引用与来源记录一起持久化。运行时可调用
`stateknot.record_artifact_references`，回执表不授予运行时直接访问权限。独立的整库
备份 LOGIN 须对两张回执表具备不含授权选项的 SELECT。见
[Artifact 运维指南](artifact-storage.zh-CN.md#类型化-artifact-引用)。

纯远端计算可以使用单独的 [MCP 计算 Worker](mcp-compute-worker.zh-CN.md)：
不传数据库凭证，Driver 仍留在受信任宿主，不改变上述 SQL 角色边界。

## 三类账号的权限

| 账号 | 允许 | 禁止 |
|---|---|---|
| 迁移所有者 | 拥有专用数据库、Schema、表和函数；显式迁移及权限配置/审计 | 在本配置中使用超级用户、角色管理、复制或绕过 RLS；凭证进入运行时进程 |
| 运行时 | CONNECT、Schema USAGE、读取迁移元数据；精确 54 张执行表的 SELECT/INSERT；仅指定投影列的 UPDATE；执行 UUID 校验和 Run 退役查询 | DDL、临时对象、DELETE/TRUNCATE、修改不可变证据或身份列、修改迁移元数据、转授权、切换所有者、禁用触发器 |
| 清理 | 读取迁移元数据；预留记录表的 SELECT/DELETE；仅该表 `reservation_id` 列的 UPDATE | 运行时写入、读取或修改日志/Checkpoint、修改调度策略或游标、DDL、迁移 |

清理账号是**受信任的破坏性维护账号**。PostgreSQL 的 `FOR UPDATE SKIP LOCKED`
要求至少一列 UPDATE 权限，该列权限也允许真正更新 ID；此账号还能直接删除预留
记录。保留时间下限一小时、数据库时钟和批次数量限制由现有
`prune_scheduler_fairness_reservations` API 执行，并非 SQL 账号自身强制。因此清理
进程不得接受租户 SQL，也不能宣称数据库权限强制保留窗口。其他不可变账本没有
这样的 UPDATE/DELETE 授权。

本阶段同时修复了最小权限下无法运行的问题：节点尝试读取原先对不可变表加行锁，
从而意外要求 UPDATE。调用方已经持有 Run 行锁来串行化开始、完成和 Join 注册，
因此移除两个多余的不可变记录锁；提交键读取同样保留原有事务级键 advisory lock
和 Run 锁，不再锁不可变映射记录。Fence、日志 CAS、唯一约束和锁顺序不变，并有
真实受限连接的 24 路提交/节点完成竞争验证。

## 部署步骤

必须使用**专用数据库和迁移所有者**，不能直接套用到其他应用共享的数据库。
脚本会撤销该数据库 PUBLIC 的 CREATE/TEMPORARY，以及 `public`/`stateknot` 和
框架表、函数的 PUBLIC 权限，并调整当前数据库中该所有者的默认权限。它不修改
`pg_hba.conf`、网络规则、角色密码、全局角色属性或对象所有权。

1. 由 DBA 创建三个独立 LOGIN 身份，均使用 NOSUPERUSER、NOCREATEDB、NOCREATEROLE、
   NOREPLICATION、NOBYPASSRLS。数据库归迁移角色所有，框架对象也必须由它迁移创建。
   运行时与清理角色双向都不能有角色成员关系，包括 SET-only/管理成员关系；
   NOINHERIT 不足以隔离。角色组配置不属于此验收范围。若托管数据库强制附加成员
   关系，需要单独审核配置，本脚本会明确拒绝。
2. 通过密钥管理系统或交互式 `psql \password` 配置认证，不在版本库 SQL、命令行
   URL 或日志中写密码。由固定版本的 `PostgresStore::migrate_database` 执行迁移；
   它验证迁移校验和并关闭临时 DDL 连接池。
3. 配置 libpq service `stateknot_migration`，明确数据库、迁移用户、CA 与
   `sslmode=verify-full`；密码使用受限 passfile 或密钥托管。审核
   [权限白名单 SQL](../crates/stateknot-store-postgres/ops/trusted-role-profile.sql)，从仓库根目录执行：

```sh
PGSERVICE=stateknot_migration psql -X --no-password \
  --set=runtime_role=sk_runtime --set=retention_role=sk_retention --set=apply=true \
  --file=crates/stateknot-store-postgres/ops/trusted-role-profile.psql
```

替换为实际创建的角色名。包装脚本对变量使用 SQL 字面量引用，动态标识符使用
`%I`；必须以**非超级用户迁移所有者**执行。角色缺失、所有权不符、额外表、版本
不符、角色提权或成员关系都会失败关闭。旧库需要调整所有者时应另行审核迁移，
脚本不会执行全局 REASSIGN OWNED 或擅自修复集群权限。

应用模式会显式撤销遗留的表级和**列级**授权，再授予白名单，最后审计有效权限。
审计失败则整个事务回滚。运行时可调用由迁移所有者控制的
`stateknot.run_is_retired(text, uuid)`，按租户和 Run 读取布尔值。保留元数据和
写入例程只对保留操作账号开放。
事务配置 5 秒锁超时、30 秒语句超时，超时后应调查争用，再重试完整步骤。

4. 将同一命令改为 `--set=apply=false` 执行不改变 ACL 的审计。它检查有效的
   表/列/函数/Schema/数据库权限、转授权、危险复制参数、成员关系，以及全局和
   Schema 局部默认权限。非零退出必须阻止发布。
5. 应用只使用运行时凭证调用 `PostgresStore::connect`，保留默认 VerifyFull TLS。
   清理任务使用独立进程和连接池。注意：`connect` 验证精确 Schema，**不会自动执行
   此权限审计**；部署前及每次管理员改动权限后都应执行审计。

## 升级、轮换与故障处理

- 新表、函数不会自动得到运行时授权；已有表新增列会继承表级 SELECT/INSERT，但
  不会自动得到 UPDATE。新迁移必须配套审核版本化白名单，再依次
  迁移、应用、审计、功能冒烟，最后启动应用。本脚本检查 schema 47，迁移校验和
  由固定版本的 provider 验证。
- 重复应用幂等，并在已有持久化历史的数据上验证。只读审计只报告漂移，修复必须显式
  应用；其他 Schema 的异常创建权限会让操作回滚，不会被广泛撤销。
- 密码/证书按身份独立轮换，排空并重建相应池。蓝绿身份需要单独审核授权及旧身份
  下线；脚本不会自动发现或撤销历史账号。
- DBA/所有者可以绕过或修改权限与数据。ACL 不是抵御被攻陷管理员的防篡改证明。
  仍需审计特权会话、限制网络、加密备份、验证恢复/故障切换并保存源码绑定证据。
  不应通过给运行时 GRANT ALL 来绕开审计。

## Run 保留操作账号

为 Run 保留操作配置第五个独立 LOGIN。先应用原信任角色配置，然后以同一迁移所有者
应用并审计操作角色。

```sh
psql 'service=stateknot-migration' \
  --set=runtime_role=stateknot_runtime \
  --set=retention_role=stateknot_retention \
  --set=operator_role=stateknot_run_retention \
  --set=apply=true \
  --file=crates/stateknot-store-postgres/ops/run-retention-operator.psql
```

用 `apply=false` 审计已配置的授权。操作账号可以读取三张保留元数据表并调用四个
受权例程。保留元数据只通过例程写入。部署方先在认证后的运维流程中选择租户和 Run，
再分配并留存 UUIDv7 操作 ID。例程要求策略版本时，使用该租户当前版本。

```sql
SELECT revision, terminal_age_seconds
FROM stateknot.run_retention_policies WHERE tenant_id = :'tenant'
ORDER BY revision DESC LIMIT 1;

SELECT * FROM stateknot.put_run_retention_policy(:'tenant', :'operation'::uuid, 0, 2592000);
SELECT * FROM stateknot.place_run_legal_hold(:'tenant', :'run'::uuid, :'hold'::uuid);
SELECT * FROM stateknot.release_run_legal_hold(:'tenant', :'run'::uuid, :'hold'::uuid, :'release'::uuid);
SELECT * FROM stateknot.retire_run(:'tenant', :'run'::uuid, :'retirement'::uuid, 1);
```

示例策略以终态后 30 天为保留期并创建版本 1。通过已认证的操作账号连接，使用
`psql --set` 传入示例变量。使用 READ COMMITTED，每个显式事务只处理一个租户。
重试原操作时沿用原操作 ID 和全部输入。退役资格、冲突返回、回执恢复与归档及删除的
前置条件见 [RFC-0028](rfcs/0028-run-retention-and-legal-hold.md)。

## Run 归档回执账号

为受信归档任务配置独立的 `NOINHERIT` LOGIN。先应用基础角色配置，再以迁移所有者
应用归档回执配置。已配置保留操作账号时，传入它的角色名一并审计。

```sh
PGSERVICE=stateknot_migration psql -X --no-password \
  --set=runtime_role=stateknot_runtime --set=retention_role=stateknot_retention \
  --set=operator_role=stateknot_run_retention \
  --set=archive_writer_role=stateknot_run_archive --set=apply=true \
  --file=crates/stateknot-store-postgres/ops/run-archive-writer.psql
```

应用后用 `apply=false` 审计有效权限。归档回执账号可连接数据库、使用 `stateknot`
Schema，并执行 `record_run_archive`、`get_run_archive_receipt`、
`record_run_archive_artifacts` 和 `get_run_archive_artifact_receipt`。权限限定在这四个函数。
备份读取与隔离恢复分别配置凭证。完成归档校验和隔离恢复后，用归档写入账号的受限
libpq 服务登记证明。 [Artifact 归档证明流程](artifact-storage.zh-CN.md#写入-artifact-归档证明)

## Artifact 发布巡检账号

为发布巡检配置独立的 `NOINHERIT` LOGIN。先应用基础角色配置，并按部署需要
应用保留操作和归档回执配置。使用迁移账号应用巡检配置。

```sh
PGSERVICE=stateknot_migration psql -X --no-password \
  --set=runtime_role=stateknot_runtime --set=retention_role=stateknot_retention \
  --set=operator_role=stateknot_run_retention --set=archive_writer_role=stateknot_run_archive \
  --set=artifact_sweep_role=stateknot_artifact_sweep --set=apply=true \
  --file=crates/stateknot-store-postgres/ops/artifact-publication-sweep.psql
```

保留操作和归档回执配置已应用时，传入相应的 `operator_role` 和
`archive_writer_role`。随后使用 `apply=false` 审计。应用巡检角色配置后，
重新应用或审计基础、保留操作及归档回执配置时，传入 `artifact_sweep_role`，
使审计能够核对巡检授权的实际接收账号。

巡检账号可连接数据库并使用 `stateknot` Schema。可执行的应用函数限于
`retire_expired_artifact_publications` 和 `list_retired_artifact_publications`。
该角色无表权限、`public` Schema 使用权限或转授权权限。部署方应在每次调用前
授权对应的租户和存储命名空间。用该专用账号执行
[有界发布巡检](artifact-storage.zh-CN.md#扫描已过期的受管发布)。
对象盘点使用独立的只读凭证。

## Artifact 历史未决派发核对账号

使用独立的 `NOINHERIT` LOGIN。该账号的维护函数限于
`get_artifact_publication_delete`、`list_pending_artifact_publication_deletes`
和 `record_artifact_publication_absence`。独立备份账号可授予无转授权选项的表读取
权限。先应用基础配置，再用迁移凭证执行下列命令。

```sh
PGSERVICE=stateknot_migration psql -X --no-password \
  --set=runtime_role=stateknot_runtime --set=retention_role=stateknot_retention \
  --set=artifact_reconcile_role=stateknot_artifact_observer --set=apply=true \
  --file=crates/stateknot-store-postgres/ops/artifact-publication-reconciler.psql
```

传入其他已启用的可选角色名，随后用 `apply=false` 审计。启用核对账号后，每次应用或
审计各角色配置时均传入 `artifact_reconcile_role`。登记缺失前，使用核对账号独立的
只读 S3 会话核验确切版本。[核对操作](artifact-storage.zh-CN.md#核对历史未决清理请求)

## 验证与边界

历史 schema33 角色资格覆盖当时的52表配置，见
[原 whole-frame 记录](qualification/experimental-whole-frames-2026-10-10.zh-CN.md)；
这些结果不转授后续源码或 schema。当前强制 PostgreSQL 16/17 测试创建唯一可丢弃
数据库及六个真实 LOGIN 身份，使用非超级用户迁移，通过各自凭证连接运行时/清理
账号，验证 current_user = session_user。当前测试定义遍历 62 张框架表及其列的有效权限，
并断言禁止操作准确返回 SQLSTATE 42501；覆盖
PUBLIC/列/转授权/默认权限漂移、SET-only 成员关系拒绝、配置整体回滚及未来对象
默认不可访问。业务验证包含原始失败保留、子级取消/结算、Join 发布/消费/非初始
Checkpoint 恢复、Agent Service 提交、模型/Tool 账本恢复及独立有界清理。
Provider 响应来自确定性测试装置，不是在线 Provider 认证。
[选中 schema37 Store 记录](qualification/experimental-scoped-join-owner-stop-2026-10-18.zh-CN.md)
分别列出实际执行的源码/用例与剩余门禁。单个 Store owner-stop 成功或白名单不变，
不能代替实际的当前 LOGIN/ACL 执行，也不授予完整角色/故障/CI/R1 资格。

schema38 测试定义另以真实运行时 LOGIN 创建 scoped Join owner，并通过公开
AgentLoop 运行实际 provider-native child。先结算并发布，再请求取消；核对 v3
closure、未消费的原始 publication/owner、完整且只累计一次的用量、Root 终结确认
和相同凭证下的新 owning read。该路径必须有绑定当前源码的角色实测；历史
schema37 记录不转授此资格。

schema39 角色测试使用运行时 LOGIN 对第一个 Tool 计费，在第二个 Tool 完成协调后中断
Node attempt，再使用相同凭据建立新连接恢复。测试核对两次 Node 计费与终态 Run 用量，
并验证运行时账号直接修改计费明细会被数据库拒绝。

给隔离 loopback 管理员测试库设置 `STATEKNOT_TEST_DATABASE_URL` 后复现：

```sh
STATEKNOT_REQUIRE_POSTGRES_TESTS=1 cargo test -p stateknot-runtime \
  --test postgres --locked -- \
  --exact child_admission::ownership::failure_close::role_profile::trusted_sql_role_profile_enforces_privileges_and_runs_durable_work \
  --nocapture --test-threads=1
```

测试拒绝远程目标，不修改传入数据库的 Schema/ACL，成功后仅移除自身生成的库和
角色；失败后应丢弃隔离测试容器，禁止在生产集群执行。CI 产物
`trusted-role-profile-postgres-<版本>-<运行 ID>` 保留 30 天，必须包含一条通过的
机器可读记录、成功退出以及源码/tree/锁文件/固定镜像/工具链/环境信息。
空测试筛选不能通过。原有 COMMIT/SIGKILL 验收仍独立执行，本阶段不宣称所有故障
矩阵已在这些角色下完成，也不宣称实现 RLS、Worker 专属 SQL 能力、故障切换/恢复
或容量/SLO 验收。

PostgreSQL 官方依据：[GRANT 与列级权限叠加](https://www.postgresql.org/docs/17/sql-grant.html)、
[默认权限](https://www.postgresql.org/docs/17/sql-alterdefaultprivileges.html)、
[有效权限检查](https://www.postgresql.org/docs/17/functions-info.html)。
