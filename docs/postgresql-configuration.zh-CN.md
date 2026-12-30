<!--
Copyright 2026 StateKnot contributors
SPDX-License-Identifier: Apache-2.0
-->

# PostgreSQL 启动配置

`PostgresStoreConfig` 是环境变量、Builder 与显式本地开发配置共用的唯一校验边界；
它不会改变持久化 Schema，也不会削弱现有 PostgreSQL 16/17 资格验证契约。

## 环境变量入口

```rust,ignore
use stateknot_store_postgres::{PostgresStore, PostgresStoreConfig};

let config = PostgresStoreConfig::from_env()?;
let store = PostgresStore::connect_config(config).await?;
store.health_check().await?;
```

环境变量契约是封闭的：

| 变量 | 生产语义 |
| --- | --- |
| `DATABASE_URL` | 必填的 Runtime Role 连接 URL。 |
| `STATEKNOT_MIGRATION_DATABASE_URL` | 独立 Migration Role URL；生产环境启用自动迁移时必填。 |
| `STATEKNOT_AUTO_MIGRATE` | 可选且只能是 `true`/`false`；生产默认 `false`。 |
| `STATEKNOT_DEV_MODE` | 可选且只能是 `true`/`false`；默认 `false`。 |

非 Unicode 值、未知布尔值、空 URL、缺少生产迁移凭据，或生产 Runtime/Migration
使用完全相同的 URL，都会在网络 I/O 前 Fail Closed。错误和 `Debug` 输出都不会包含 URL。

生产默认验证 TLS，使用有界的 1–16 连接池，并禁止隐式迁移。如果明确选择启动时迁移，
StateKnot 会先打开并关闭独立迁移连接池，再连接运行时连接池：

```text
DATABASE_URL=postgres://stateknot_runtime:...@db.example/stateknot
STATEKNOT_MIGRATION_DATABASE_URL=postgres://stateknot_migrator:...@db.example/stateknot
STATEKNOT_AUTO_MIGRATE=true
STATEKNOT_DEV_MODE=false
```

两个 URL 必须对应不同权限的 Role。字符串不相等只是一道前置保护；部署时仍必须应用并审计
[可信 Server Role Profile](postgresql-roles.zh-CN.md)。

## 生产 Builder

```rust,ignore
use stateknot_store_postgres::{
    PostgresStore, PostgresStoreConfig, PostgresStoreOptions,
};

let config = PostgresStoreConfig::builder(runtime_url)
    .with_options(PostgresStoreOptions::default().with_pool_size(2, 24))
    .with_migration_database_url(migration_url)
    .with_auto_migrate(true)
    .build()?;
let store = PostgresStore::connect_config(config).await?;
```

`PostgresStore::connect(runtime_url, options)` 与
`PostgresStore::migrate_database(migration_url, options)` 仍是最明确的部署方式。
配置对象用于减少应用样板代码，不会合并权限边界。

数据库下线前，停止接收新任务并排空工作进程，结束所有事务，包括导出备份快照的事务。
对每个独立连接池执行一次
`store.close().await`，同一 Store 的克隆共享关闭结果。客户端关闭连接后，
PostgreSQL 后端进程可能仍在退出。继续操作前，从另一个管理数据库查询
`pg_stat_activity`，确认目标库的剩余会话。

## 升级到 schema 39 并处理中断

PostgreSQL 16 和 17 的离线演练覆盖已发布的 `v0.1.0-alpha.1`（schema 26）
和 schema 38 开发快照。升级前，先把当前部署的备份还原到隔离数据库，用写入这些数据
的版本核对一个已知 Run。

排空所有写入端，创建最终备份，再运行 schema 39 的迁移程序。如果
`PostgresStore::migrate_database` 报错或部署连接断开，
保持停写。迁移程序丢失确认时，PostgreSQL 可能已经提交了迁移 39。

用同一份 schema 39 程序和迁移角色重试 `PostgresStore::migrate_database`。
SQLx 会重新执行已回滚的迁移，或跳过已提交的迁移。随后 Store 校验固定版本的迁移历史
和数据库对象。如果校验失败，继续停写并排查报出的差异。重试成功后，应用并审计配套的
角色权限配置，再用运行时角色通过 `PostgresStore::connect` 打开数据库，验证成功后恢复写入。

如需在维护窗口内回滚，将已验证的备份还原到隔离数据库，用升级前的程序连接，
核对一个已知 Run 的最后一条 journal 记录后再切换流量。一旦 schema 39 恢复写入，
还原旧备份会丢失之后写入的数据，包括工具计费凭据。要保留这些写入，应向前修复。

<a id="部署用于-run-保留与-artifact-的-schema-45"></a>

<a id="部署用于-run-保留与-artifact-的-schema-46"></a>

## 部署用于 Run 保留与 Artifact 的 schema 47

升级前验证包含实际数据的部署备份，并排空所有写入端。使用独立迁移凭证，通过
schema 47 provider 的 `PostgresStore::migrate_database` 应用待执行的迁移，包括
旧库上的 schema 40。应用并审计匹配的运行时角色配置。启用 Run 保留
操作时，同样应用并审计独立的操作角色。需要登记归档回执时，配置专用的
[归档回执账号](postgresql-roles.zh-CN.md#run-归档回执账号)。恢复流量前，使用运行时凭证连接数据库，
验证一个已知可见 Run 的退役查询。后续备份应包含保留元数据和提交键映射。见
[Run 保留操作指南](postgresql-roles.zh-CN.md#run-保留操作账号)和
[退役 RFC](rfcs/0028-run-retention-and-legal-hold.md)。

归档回执保留源快照的迁移证据。恢复旧备份时，先用与源 Schema 匹配的 provider 在
隔离库核验，再进行前向迁移。核验新归档时，也使用源快照 Schema 对应的 provider。

schema 43 新增 Artifact 发布账本并保护受管登记。启用受管发布前核对
[版本化对象存储要求](artifact-storage.zh-CN.md#在已启用版本控制的后端使用受管发布)。
schema 44 新增类型化引用回执和反向查询索引。schema 45 增加持久化 Artifact 归档证明，
并让父对象写入和登记范围的核验共用租户发布锁。先在隔离的非空 schema 44 恢复库验证
当时的升级，核对原迁移摘要和已有 Run、Artifact 及归档回执。schema 46 增加到期与退役
发布代次索引，以及可选的 [发布巡检账号](postgresql-roles.zh-CN.md#artifact-发布巡检账号)。
在隔离的非空 schema 45 恢复库验证升级，核对巡检能按批次退役过期且未提交的代次，
以及受管发布端以符合条件的原请求重试时可登记新代次。schema 47 增加精确版本派发和缺失观察记录。在非空 schema 46 备份上核验升级，恢复时保留所有未结案记录。恢复写入前应用并审计 schema 47 的角色配置。
用新版 Store 验证类型化引用和一份 Artifact 归档证明。将新证明表纳入后续备份。历史记录缺少回执时，覆盖状态未知。

### 租户退场及旧备份恢复

1. 记录获授权的租户、请求和截止点。在部署入口停止该租户的新请求，排空其写入端。
   无法验证租户隔离时，排空全部写入端。挂起和活动 Run 须保持可恢复。使用
   [保留操作账号](postgresql-roles.zh-CN.md#run-保留操作账号)记录当前策略修订、法律保留和退役回执。
   清点保留中的备份、PITR 覆盖范围、共享引用和各存储命名空间的未决派发。证据保存在恢复目标之外。
2. 授权清理前，审计接收方须核验所需导出文件的租户和资源授权范围、截止点、记录数及摘要，
   并确认收件。整库备份包含其他租户的数据，只由备份作业保管。Schema 47 尚无租户级审计导出
   或租户清除命令。所需导出或擦除尚未完成时，保留请求待办。
3. 按下节步骤，使用同主版本客户端和匹配的 Store，在隔离环境中恢复选定备份。保持流量、
   Worker、定时任务和存储后端写入断开。核验备份封装、Run 证据及所需 Artifact 版本。
   重连任何写入端前，依据经过认证的当前记录，逐项核对快照之后的策略修订、法律保留的设置与解除、
   退役回执、访问撤销和未决派发，使恢复环境符合最新状态。重新核验数据库角色及租户入口封禁。
   无法确认期间变更时，恢复环境继续隔离。
4. 核验入口封禁和写入端排空后，可记录访问已关闭。数据擦除单独跟踪。继续保留共享或归属未明的引用、
   法律保留覆盖的全部原始版本，以及仍处于适用保留期或法律保留中的数据库备份、WAL 和对象版本。
   确认擦除前，逐份记录保留副本的可验证处置结果。
   [未决派发核对账号](postgresql-roles.zh-CN.md#artifact-历史未决派发核对账号)可调查历史派发。
   结果未知的请求保持待核对。原生 S3 的物理清理继续停用，直至后端能证明在途删除可被阻止。

### 验证保留工作负载的数据库增长

开始前记录部署、数据库、图版本、观察窗口、准入笔数和负载大小上限、预计重试次数、保全、
备份安排、采样间隔及批准的字节预算。负载中覆盖一次终态退役、幂等重试、未决请求和受保全
Run。将实际发生的笔数、对应回执和采样一并保存，供下次按同一条件复验。

从匹配的源码版本执行下列命令，使用已启用 TLS 身份校验的 libpq 服务连接指定节点。
在负载前、负载期间和写入排空后采样，为每次采样指定证据目录中的新文件。采样只读取
schema 47 迁移台账和系统目录，无需读取业务行。采样账号需有数据库的 CONNECT、
public 和 stateknot schema 的 USAGE，以及 public._sqlx_migrations 表 version 和 success 两列的 SELECT 权限。

```sh
psql -X -w --dbname="service=$pg_service" --set=deployment_id="$deployment_id" \
  --file=crates/stateknot-store-postgres/ops/storage-growth.psql > "$sample_file"
```

按采集顺序传入文件。总量、增长量以及两次采样开始时间的间隔上限（含调度容差）
均取演练前批准的值。下例演示三个采样点的窗口。

```sh
python3 scripts/verify-postgres-growth.py --max-database-bytes "$database_limit" \
  --max-growth-bytes "$growth_limit" --max-gap-seconds "$gap_limit" \
  "$baseline" "$under_load" "$drained"
```

退出码 0 表示所有采样点的数据库总量及相对基线的最大增量都在预算内。退出码 1 表示曾经
超出预算，即使排空后已经回落。退出码 2 表示样本无法比较。另行核对时间戳与计划中的
开始、负载和排空时点。各节点分别留存序列，恢复、主备切换或部署变化后重新建立基线。

#### 同时采集本机 WAL 目录大小

使用已获准执行 [`pg_catalog.pg_ls_waldir()`](https://www.postgresql.org/docs/17/functions-admin.html#FUNCTIONS-ADMIN-GENFILE)
的监测账号。默认的数据库采样无需这项权限。若要同时核对 WAL，在上面的**每次**采样命令中
加入 `--set=include_wal=1`。`psql` 报错时停止并丢弃该次输出。用同版本校验程序核对演练前
批准的两项 WAL 字节预算。

```sh
python3 scripts/verify-postgres-growth.py --max-database-bytes "$database_limit" \
  --max-growth-bytes "$growth_limit" --max-gap-seconds "$gap_limit" \
  --max-wal-directory-bytes "$wal_limit" --max-wal-growth-bytes "$wal_growth_limit" \
  "$baseline" "$under_load" "$drained"
```

`wal_directory_bytes` 汇总整个节点的 `pg_wal` 目录中该函数返回的普通文件大小，
包括回收后复用的段。同一节点上多个数据库共享这部分空间，按节点计一次。
文件大小可能与期间生成的 WAL 字节数、文件系统实际分配量不同。
程序分别核对数据库和 WAL 目录的采样峰值及相对基线的最大增量。任一超限返回 1。
预算缺失、混用两种样本或[服务启动时间](https://www.postgresql.org/docs/17/functions-info.html#FUNCTIONS-INFO-SESSION)
发生变化时返回 2。重启后须重新采集基线。

数据库总量包含整个数据库。StateKnot 关系占用已包含索引和 TOAST，也已计入数据库总量。
另行记录数据、表空间和 WAL 所在卷的最低可用空间、备库空间、保留及归档的 WAL 和备份占用。
采样可能漏过两次观测之间的峰值。持续写入和无限期保全会持续占用容量。将结论限定在实测
工作量与窗口内，并结合对象桶数据验收。[Artifact 存储手册](artifact-storage.zh-CN.md) ·
[PostgreSQL 大小函数](https://www.postgresql.org/docs/17/functions-admin.html#FUNCTIONS-ADMIN-DBSIZE)

## 用退役 Run 验证 PostgreSQL 备份

备份任务在同一个数据库快照中生成指定退役 Run 的证据，并让 PostgreSQL 导出逻辑备份。
备份覆盖该数据库，包含其他租户的记录。备份任务须获得整库权限，并对选定的租户和 Run
单独授权。使用独立的备份 LOGIN，授予所需的 `CONNECT`、
Schema `USAGE`，以及对导出关系、迁移台账和保留元数据的读取权限。备份凭证与运行时、
迁移和保留操作凭证分别管理。使用经过验证的 TLS 和部署方的凭证服务。以下命令使用
libpq 服务配置及[受保护的密码文件](https://www.postgresql.org/docs/16/libpq-pgpass.html)，
也可以接入等效的非交互式认证。

1. 在备份任务中，用备份凭证连接源 Store，为已授权的租户和 Run 启动
   `REPEATABLE READ` 只读快照。Run 的当前终态 head 必须与退役标记一致。此验证器
   覆盖根 Checkpoint 谱系。按任务资源预算设置 `NonZeroU32` 类型的 `max_records`。Journal 与 Checkpoint 链
   记录共用该上限，法律保留记录单独适用同一上限。逻辑备份另设容量与执行时限。

   ```rust,ignore
   let backup = source
       .begin_retired_run_backup(&tenant, run_id, max_records)
       .await?;
   let snapshot_id = backup.snapshot_id();
   ```

2. 在备份任务中使用与源端同一主版本的 PostgreSQL 客户端，连接导出快照所在的同一
   PostgreSQL 服务器和数据库。将 `archive_file` 指向私有加密暂存目录中的新文件，
   将 `lock_wait_timeout` 设置为任务批准的锁等待时限。由客户端直接写入原生备份文件。
   保持句柄存活直到命令退出，并设置有界的维护时限，确保它在导出连接的事务空闲超时内
   完成。通过 `PostgresStoreOptions::with_transaction_timeouts` 为独立备份 Store
   配置该超时。若导出失败或快照未能正常结束，弃用这组未完成的备份和证据，从新快照重试。

   ```bash
   umask 077
   pg_dump --dbname='service=stateknot-backup-source' --no-password --format=custom \
     --no-publications --no-subscriptions --lock-wait-timeout="$lock_wait_timeout" \
     --snapshot="$snapshot_id" --file="$archive_file"
   ```

   `pg_dump` 成功后，序列化 `backup.evidence()`，再调用
   `backup.finish().await?`。使用经过认证和加密的备份封装保存备份及证据，
   将来源身份、PostgreSQL 主版本、备份字节数和 SHA-256、Run 证据与准确的对象版本
   绑定。对象存储使用由部署方管理的凭证。

3. 恢复前验证备份封装的真实性，并核对备份文件的字节数和摘要。将验证后的备份恢复到
   同主版本的全新隔离数据库，使用该目标库的独立所有者账号。完整备份包含 Schema，
   目标库应为空库。恢复期间保持业务写入端和 Worker 断开。恢复命令省略源库的所有权与
   授权记录，因此须应用并审计目标端的角色配置，再开放给其他账号。

   ```bash
   pg_restore --dbname='service=stateknot-restore-target' --no-password --no-owner \
     --no-privileges --single-transaction --exit-on-error \
     "$archive_file"
   ```

4. 使用匹配 Schema 版本的 Store 连接恢复库。从已验证的备份封装反序列化证据，
   用同一记录上限执行核验。

   ```rust,ignore
   use stateknot_store_postgres::RetiredRunBackupEvidence;

   let evidence: RetiredRunBackupEvidence =
       serde_json::from_slice(&validated_evidence_json)?;
   restored
       .verify_retired_run_backup(&evidence, max_records)
       .await?;
   ```

通过核验表示选定租户和 Run 的 Journal 首尾、可选 Checkpoint head、记录计数、
Schema 迁移台账校验和与保留依据摘要均吻合。保留依据摘要绑定退役回执、适用策略、
法律保留以及提交键对应的接入记录和提交映射。完整部署恢复、应用重放、租户级导出和
外部 Artifact 对象需要各自的验收。依据备份执行物理清理前，先验证对象的保留条件和
不可改写性，再检查当前法律保留、策略和共享引用。清理操作还须具备独立授权与可续跑
流程。参见 PostgreSQL 的
[快照同步](https://www.postgresql.org/docs/16/functions-admin.html#FUNCTIONS-SNAPSHOT-SYNCHRONIZATION)、
[`pg_dump`](https://www.postgresql.org/docs/16/app-pgdump.html) 和
[`pg_restore`](https://www.postgresql.org/docs/16/app-pgrestore.html) 文档。

恢复服务前，选取与退役 Run 同租户的[两个专用演练 Run](child-join-backup-restore-qualification.zh-CN.md)。
在隔离恢复库对照源快照核对各自的 Checkpoint、中断历史和 Journal head。

- **等待审批的 Run** 须拒绝工作进程领取租约。使用获该 Run 授权的测试身份处理原审批。
- **已获批、尚无租约的活动 Run** 须保留原审批决定和完整 Journal，并处于可调度状态。不要再次提交审批。

加载各自记录的图版本、摘要以及部署为该版本保留的执行器。若备份还包含同一图的较新版本，
同时加载两个版本。为每个 Run 领取代次更高的新租约，核对只有原图后继执行一次，
待提交的 Checkpoint 仍引用原图。若缺少所绑定的图或执行器，或任何核验失败，恢复库继续隔离。

### 读取备份快照中的 Artifact 注册清单

导出退役 Run 快照后，在释放句柄前从同一快照读取 Artifact 清单。对象数上限须为
正数，最多 4,096 项，按该 Run 创建的 Artifact 及所有同租户父级去重计数。
父级可以来自其他 Run。将清单和归档对象映射一同保存在经过认证的备份清单中。

```rust,ignore
let mut backup = store.begin_retired_run_backup(&tenant, run, max_records).await?;
let inventory = backup.artifact_inventory(max_objects).await?;
// 使用 backup.snapshot_id() 完成原生导出后，再调用 backup.finish()。
```

隔离恢复完成后认证备份清单并读取其中的 Artifact 清单。Store 在同一个可重复读
事务内核对 Run 和 Artifact 注册表，验证内容长度及摘要、规范化引用、父级关系，
以及绑定注册信息和存储定位信息的摘要。序列化清单省去私有定位值。

```rust,ignore
use stateknot_store_postgres::RetiredRunArtifactInventory;

let inventory: RetiredRunArtifactInventory =
    serde_json::from_slice(&authenticated_inventory_bytes)?;
restored
    .verify_retired_run_artifact_inventory(&inventory, max_records, max_objects)
    .await?;
```

快照导出后才提交的注册记录归入后续清单。清理前还需要核对应用自定义引用和其他
Run 对这些对象的使用情况。恢复任务还要核验归档对象本身。 [核验 Artifact 对象版本](artifact-storage.zh-CN.md#核验恢复清单中的-artifact)

## 显式本地开发模式

可信本机上的 PostgreSQL 可以使用：

```text
DATABASE_URL=postgres://postgres:postgres@127.0.0.1:5432/stateknot
STATEKNOT_DEV_MODE=true
```

Development Profile 会启用内嵌迁移、复用该 URL、关闭 TLS，并把连接池限制为最多四个连接。
它不适用于不可信网络，也绝不会因缺少配置而被自动选择。

等价的程序化入口是：

```rust,ignore
let store = PostgresStore::connect_development(
    "postgres://postgres:postgres@127.0.0.1:5432/stateknot",
)
.await?;
```

设置 `STATEKNOT_AUTO_MIGRATE=false` 可以保留开发环境的传输/连接池默认值，
同时要求外部先完成迁移。启动仍会校验所有内嵌 Migration 版本、Checksum 与必需 Schema 对象。

## CI 与 Secret 处理

- 通过 CI Secret Store 注入 URL，禁止提交 `.env` 文件；
- 每个 Job 使用独立数据库，仅在隔离 Job 网络上设置 `STATEKNOT_DEV_MODE=true`；
- 不要通过通用序列化器输出配置；StateKnot 只提供脱敏 `Debug`，且没有 URL Getter；
- Joined Shutdown 时关闭 `PostgresStore`，避免连接池超过所属进程角色的生命周期。

## 并发 Journal 资格验证

在 PostgreSQL 16 和 17 的独立一次性测试数据库上分别执行同一个强制 profile。
测试会应用迁移，因此须使用专用测试数据库：

```console
STATEKNOT_TEST_DATABASE_URL=postgres://postgres:test-password@127.0.0.1:5432/stateknot_test \
STATEKNOT_REQUIRE_POSTGRES_TESTS=1 \
cargo test -p stateknot-store-postgres --test postgres \
  concurrent_appenders_converge_to_one_contiguous_history --locked -- --exact
```

Profile 让同一 Run 的 100 个应用 appender 同步开始，在竞争前固定每个事件 intent
及 lifecycle projection。其中一个写入者提交 Pending → Active，另外 99 个保留
当前 lifecycle。每个写入者最多重试 1,024 次 exact head，整个并发 join 阶段的
测试期限为 60 秒。`JoinSet` 拥有所有测试 task，失败时会中止未完成的 task。

断言逐一对照 100 条返回记录与存储中的 event ID、原始 intent、tenant/Run、连续
sequence 及完整前序摘要链。Run 的投影 head 必须等于最后事件，完整 lifecycle
必须等于独立计算的 Active 状态。竞争期间及全部提交后分别重放原请求，均须返回
同一事件且不追加记录。替换 Start 事件的 projection 必须返回
`ProjectionIntentConflict`，最终历史与 lifecycle 保持一致。

这提供 RFC-0003 P4 的有界 Journal 并发证据。测试使用最多 48 个连接的 fixture
pool；100 个并发应用 appender 不等于 100 个同时持有锁的数据库事务。参考拓扑
吞吐、fencing 竞态、failover 和 soak 仍归 R6 验收。设置
`STATEKNOT_REQUIRE_POSTGRES_TESTS=1` 后，缺少测试数据库配置会直接失败。

## 激活事务丢失提交响应后的恢复

将 `STATEKNOT_TEST_DATABASE_URL` 指向隔离的 PostgreSQL 16 或 17 本机回环 TCP
端点。[该测试](../crates/stateknot-runtime/tests/postgres/journal_activation.rs)
复用 Runtime 测试套件的单连接代理。请勿使用生产库或生产凭据。

```sh
STATEKNOT_REQUIRE_POSTGRES_TESTS=1 cargo test --locked -p stateknot-runtime \
  --test postgres -- --exact journal_activation::activation_recovers_the_original_event_after_commit_response_loss \
  --nocapture --test-threads=1
```

应看到一个通过的测试和四条 `JOURNAL_ACTIVATION_RECOVERY` 记录。每个中断点分别测试
普通追加和同一事务内附带两条 Outbox 投递的追加。写入方均收到提交错误。
恢复时新建连接池，复用原事件 ID、空日志头预期、Pending 到 Active 的原始转换与投递意图。

| 中断点 | 重试前的状态 | 必须返回的结果 |
| --- | --- | --- |
| `BeforeCommit` | 代理尚未转发 COMMIT，原 Run 行保留，日志和投递均为空 | `Committed`，序号为 1，投递集合与请求一致 |
| `CommitResponse` | PostgreSQL 已向代理确认提交，原事件和请求的全部投递已存在 | `Idempotent`，返回完整原事件和投递 |

测试核对生命周期字节、日志头、投递 ID 与来源绑定，再重放原请求。全程不发送通知。
通过比较短期测试内的行内容和
`xmin` 检测重复写入。实际恢复仅使用公开 Store API。主库故障切换和跨集群持久性另行验收。

## 写入连接中断时的 Outbox 原子入队

将 `STATEKNOT_TEST_DATABASE_URL` 指向具有迁移和测试 DDL 权限的一次性 PostgreSQL 16
或 17 数据库。[测试](../crates/stateknot-store-postgres/tests/postgres/append_interruption.rs)
会短暂安装只匹配新建 Run 的行触发器，仅终止正在执行测试写入的数据库后端。

```sh
STATEKNOT_REQUIRE_POSTGRES_TESTS=1 cargo test --locked -p stateknot-store-postgres \
  --test postgres -- migrations_admission_projection_idempotency_and_pages \
  outbox_destination_and_atomic_enqueue_are_fail_closed_and_idempotent \
  --exact --nocapture --test-threads=1
```

两项测试都应通过。第一项产生五条 `PROJECTION_WRITER_LOSS` 记录。测试分别在
事件插入前后、更新 Run 行前后及提交时的延迟检查中中断写入。更新必须同时写入
Active 状态、生命周期版本 1、日志序号 1 和原事件 ID 才会触发中断。每次均须
收到对应操作的 `57P01`，并保留原 Pending 行和空日志。使用原 ID 重试及重放后，
核对完整事件、生命周期字节和日志头。此项没有模拟提交成功后丢失网络响应。

第二项产生九条 `OUTBOX_WRITER_LOSS` 记录。中断点分别位于日志插入、
两条投递记录各自插入、Run 头更新的前后，以及提交时的延迟检查。每次中断都须在
预期 Store 操作上返回 SQLSTATE `57P01`，完整 Run 行不变，事件和投递记录均为空。
同一组 ID 重试后只提交一个事件和两条投递记录，再次重放返回完全相同的记录。
此项覆盖本地回滚与幂等性，外部接收方仍须对投递尝试去重。
