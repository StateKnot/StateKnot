<!--
Copyright 2026 StateKnot contributors
SPDX-License-Identifier: Apache-2.0
-->

# Artifact 持久化存储与 A2A Task 完成

> 状态：已实现的 Pre-alpha 切片；Rust API 尚不稳定。<br>
> Metadata：PostgreSQL Migration 18。<br>
> Bytes：私有 S3-compatible Object Storage；测试使用 In-memory Backend。<br>
> 明确排除：公开下载 URL、通用 Retention/GC、签名 Artifact、跨 Region 复制验证，
> 以及稳定 Artifact API。

StateKnot 不再把已完成 A2A Task 的 Artifact Bytes 塞进 Tool Inline JSON。
`A2aRemoteAgent::bind_with_durable_artifacts` 只接受 Task Response，把每个 Terminal
Artifact Part 交给 `StateKnotArtifactStore` 持久化，最终只返回有界完成 Projection
和 Tenant-qualified `ArtifactRef`。

这是同一条证据链，而不是最终一致的便捷 API：

```text
持久化 Executing Event
  -> 一次 A2A Message Send
  -> 与 Endpoint 绑定的 Task Recovery Handle
  -> 直接 GetTask Poll（绝不通过重发业务 Message 轮询）
  -> 有界 Terminal Artifact Parts
  -> 唯一 Staging Object
  -> Conditional-create 确定性 Final Object
  -> 完整 Length + SHA-256 校验
  -> 锚定 Origin Event 的不可变 PostgreSQL Registration
  -> 授权查询 + Conditional Object Read + 完整重校验
```

## Storage 不变量

- Final Object Key 与 Registration Key 由精确 Tenant、Run、Logical Invocation、
  Physical Attempt、Origin Event、Tool、Remote Task/Artifact Identity 和 Part
  Position 确定性生成。完全相同的 Retry 会收敛；同一 Identity 下的不同 Bytes
  会触发完整性失败。
- Final Key 只允许 Destination-create。任何 Retry 都不能覆盖已有 Final Object。
  初始化会真实执行 put/copy-if-absent/read/repeated-copy/delete Probe；Backend
  无法证明该合约时直接拒绝启动。
- PostgreSQL 保存 Canonical `ArtifactRef` Bytes/Digest、Content Length/Digest、
  Cause Run/Event、同 Tenant Direct Parent，以及私有、Provider-neutral Object
  Locator。Locator 不会进入 `ArtifactRef`、公开 Error 或 `Debug`。
- Registration Transaction 内不执行 Object I/O。Object 先完整发布并验证；
  Migration 18 再原子注册不可变 Metadata 与 Lineage。
- Resolve 会在任何 Registry Lookup 前，先授权精确 Principal 与 Tenant-qualified
  Artifact Identity；随后使用已捕获的 Object Version/ETag（若存在），完整读取
  有界 Body，并在返回任何 Byte 前同时校验 Length 与 SHA-256。

## 配置生产边界

先由 Migration Role 应用 Migration 18，再构造 Runtime Store。Object Storage 应
使用 Workload Identity 或短期 Credential Provider；Wrapper 刻意不暴露 Access-key
参数。

```rust,no_run
use std::{net::IpAddr, sync::Arc};
use stateknot_artifact_store::{
    ArtifactStoreOptions, RemoteArtifactOrigin, S3CompatibleBackendBuilder,
    S3ConditionalCopy, StateKnotArtifactStore,
};

let objects = S3CompatibleBackendBuilder::from_env(
    "stateknot-private-artifacts",
    "ap-southeast-1",
)?
.with_https_endpoint("https://s3.example.internal")?
.with_conditional_copy(S3ConditionalCopy::AmazonMultipart)
.with_sha256_checksum()
.with_kms_key_id("alias/stateknot-artifacts")?
.build()?;

let origin = RemoteArtifactOrigin::https(
    "https://artifacts.partner.example",
    ["203.0.113.10".parse::<IpAddr>()?],
)?;
let options = ArtifactStoreOptions::default()
    .with_remote_origins([origin])?
    .with_limits(64 * 1024 * 1024, 64 * 1024 * 1024, 8 * 1024 * 1024, 2)?
    .with_concurrency_limit(8)?;

let artifacts = Arc::new(
    StateKnotArtifactStore::initialize(
        objects,
        Arc::new(postgres_store.clone()),
        Arc::new(artifact_read_authorizer),
        "production-artifacts-v1",
        options,
    )
    .await?,
);

let remote = A2aRemoteAgent::bind_with_durable_artifacts(
    descriptor,
    a2a_client,
    "answer",
    delivery,
    recovery,
    schemas,
    artifacts,
)?;
# Ok::<(), Box<dyn std::error::Error>>(())
```

`AmazonMultipart` 是 AWS S3 Strategy。兼容 Provider 可能需要其文档规定的
Conditional Destination Header 与失败 Status，应使用
`S3ConditionalCopy::header` 或 `header_with_status`。不要猜测：必须针对服务实际
使用的 Endpoint、Bucket Policy、Encryption Policy 和 Identity 运行 Startup Probe。

`from_env` 只导入 AWS Static/Session Credential、Web-identity 设置，以及经过校验的
ECS/EKS Container-credential 设置。环境中的 Endpoint、HTTP Enablement、Metadata
Override、Unsigned Request、Retry Behavior、Bucket/Region Selection 与 Encryption
设置不会被继承。非默认 Web-identity STS 服务必须通过经过校验的
`with_https_sts_endpoint` 显式配置。

Storage Namespace 用于标识一个稳定物理 Backend，但不暴露 Endpoint 或 Bucket。
若在同一 Namespace 下替换 Bucket，必须执行保持完整性的迁移；否则应分配新 Namespace。

## 类型化 Artifact 引用

从 schema 44 起，PostgreSQL Store 在写入 Agent 准入、Model 请求或已提交响应、已提交
Tool 结果、成功 Run 时，同步保存其类型化 Artifact 引用。多个仍在保留期内的 Run 可以
分别引用同一个对象。每条引用保留其声明的目标租户、Artifact ID 和规范化引用摘要，也
覆盖登记前写入的引用。登记表继续使用既有的同租户父对象完整性检查。

零引用回执仅说明该记录覆盖的类型化字段里没有引用。缺少回执时，覆盖状态未知。升级时
不会为历史记录生成回执，应用自定义 JSON 和供应商重放载荷需要各自的引用规则。逻辑
备份须包括两张回执表。物理删除还需分别核验保留中的完整引用集、法律保留、备份保留和
发布中的对象。[R2 保留契约](rfcs/0028-run-retention-and-legal-hold.md#typed-artifact-reference-receipts)

### 回填历史 Run

使用具备明确授权范围的维护任务和受信任的 PostgreSQL 运行时凭证。按授权范围指定确切
租户与 Run。使用与当前部署 schema 一致的备份和角色配置。控制维护任务的并发量，并避开繁忙
Run 的写入高峰。

```rust,ignore
let page = postgres
    .backfill_artifact_reference_receipts(
        &tenant_id,
        run_id,
        saved_cursor.as_ref(),
        std::num::NonZeroU32::MIN,
    )
    .await?;
let next = page.next_cursor().cloned();
// 调用成功返回后，将 next 与租户和 Run 一起保存。
```

首次传入 `None`，后续使用同一 Run 上一次返回的游标。每页最多核验 16 条来源，并额外
查找一个来源键来判断是否还有下一页。Store 核验原始记录及其直接持久证据，再登记
类型化回执。只有未提交修订的页面可返回零条已处理来源。整页原子提交。若响应丢失，重试同一游标，
已提交的回执会按精确内容重放，共享引用不会重复。若 Run 的 Journal 或生命周期版本已变化，从头重新处理该 Run。返回游标表示仍有来源需要核验。已处理数量包含已经登记且
再次核验的回执。

一轮回填完成后，只证明本次观测边界内的类型化记录覆盖情况。原始记录无法解码或回执
冲突时，该 Run 保持待处理。应用自定义载荷与其他仍保留的 Run 需要各自的覆盖证据。
[保留 RFC](rfcs/0028-run-retention-and-legal-hold.md#historical-typed-reference-backfill)

## 在已启用版本控制的后端使用受管发布

使用 `StateKnotArtifactStore::initialize_managed`，传入完成迁移的 `PostgresStore`
和已启用版本控制的后端。每个存储命名空间须绑定到同一物理后端。启动探测会校验
目标端条件写入和能读取的明确版本。接入前检查桶权限、分片上传规则和版本控制配置。
[PostgreSQL 部署步骤](postgresql-configuration.zh-CN.md#部署用于-run-保留与-artifact-的-schema-45)

```rust,ignore
let artifacts = StateKnotArtifactStore::initialize_managed(
    objects, postgres, authorizer, namespace, options,
)
.await?;
```

发布端先暂存并验证内容，再通过 PostgreSQL 预约最终对象键。键位于
`stateknot/artifacts/v2/`，绑定具体发布代次。在数据库设定的一小时时限内精确重试
会沿用同一个键。过期后精确重试需要新键。旧代次的记录会保留，其迟到登记会被拒绝。
登记要求当前代次和由受信写入方核验的明确 VersionId。Artifact 记录、父级关系和
发布结果在同一个事务内提交。

发布中断时重试原请求。若登记已经提交，发布端重新核验已保存对象并返回原 Artifact，
这也包括已登记的 v1 对象。无版本的存储或自定义注册表可使用现有 `initialize` 配置。
两个最终前缀都应禁用自动生命周期删除。已过期的代次仍可能收到迟到写入，版本发现和
独立授权的回收流程需要覆盖这一情况。

### 扫描已过期的受管发布

从 schema 46 起，使用配置了[受管发布扫描权限](postgresql-roles.zh-CN.md#artifact-发布巡检账号)的专用
PostgreSQL 凭据。每次选择一个已授权的租户和存储命名空间，以 `READ COMMITTED`
调用函数。单页上限可设为 1 至 64 条。

```sql
SELECT *
FROM stateknot.retire_expired_artifact_publications('tenant-a', 'artifacts-v2', 16);

SELECT retired_at, artifact_id, generation, object_key
FROM stateknot.list_retired_artifact_publications(
    'tenant-a', 'artifacts-v2', NULL, NULL, NULL, 16
)
ORDER BY retired_at, artifact_id, generation;
```

第一个函数记录并返回已过期且未完成登记的发布代次。按批次提交，每批使用独立事务。
第二个函数读取已退役代次的持久化记录，也可用于恢复退役提交后响应丢失的结果。
处理完一页后保存最后一行的三个游标字段，在同一租户和命名空间下继续。
读到空页时，下一轮使用三个 NULL 游标字段从头开始。定期重新扫描旧键，以便发现迟到写入。

扫描结果用于数据库盘点。授权物理清理前，独立核验当前保留策略、法律保全、归档证据和
共享引用。使用独立的对象存储凭据核验账户、命名空间绑定和精确对象版本，再决定是否删除。
两个最终对象前缀都应禁用自动生命周期删除。
[保留 RFC](rfcs/0028-run-retention-and-legal-hold.md#sweep-expired-managed-artifact-publications) ·
[AWS 精确版本删除](https://docs.aws.amazon.com/AmazonS3/latest/userguide/DeletingObjectVersions.html)

### 在 Amazon S3 核验退役发布的对象版本

在受信维护任务中运行原生 Amazon S3 检查器，使用专用的短期只读 STS 会话。
在获批的桶上授予 ``s3:ListBucketVersions``，并通过 ``s3:prefix`` 条件限制到受管对象
前缀。在对应对象前缀上授予 ``s3:GetObjectVersion``。从受信部署配置读取存储命名
空间、桶、原生 AWS Region 和预期的 12 位桶所有者账号。请求超时最多 60 秒。
[AWS 版本枚举](https://docs.aws.amazon.com/AmazonS3/latest/API/API_ListObjectVersions.html) ·
[AWS 精确版本读取](https://docs.aws.amazon.com/AmazonS3/latest/API/API_GetObject.html)

从 schema 46 扫描结果选择一条已退役记录，使用其中的租户、Artifact ID、发布代次、
存储命名空间和确切对象键构造发布标识。构造器会检查受管对象键是否匹配该标识。
S3 请求应在 PostgreSQL 事务之外执行。

```rust,ignore
use std::time::Duration;
use stateknot_artifact_store::{S3ManagedPublication, S3PublicationInspector};

let inspector = S3PublicationInspector::from_env(
    storage_namespace, bucket, aws_region, expected_bucket_owner, Duration::from_secs(30),
)?;
let publication = S3ManagedPublication::new(
    storage_namespace, &tenant_id, artifact_id, generation, object_key,
)?;
let page = inspector.list_versions(&publication, None).await?;
```

``ListObjectVersions`` 请求将确切的受管对象键用作前缀，并对预期桶所有者签名。
单页最多接收 64 条对象存储记录和 512 KiB 响应 XML。检查器先对键字段进行 URL
解码，再比较确切的对象键，并原样保留版本标识。每页仅返回该键的明确对象版本。
处理完一页后，将返回的游标与发布标识和可信存储配置一并保存。即使读到空页，
下一轮仍应从头扫描，以发现迟到写入生成的版本。
[AWS 版本分页](https://docs.aws.amazon.com/AmazonS3/latest/API/API_ListObjectVersions.html)

对账时用 ``observe_version(&publication, version_id)`` 核验已记录的 VersionId。
检查器先签名查询确切版本的 HEAD。遇到含义不明的 404 时，可对同一版本签名发起
Range GET 并有界读取错误响应。只有 AWS 明确返回 ``NoSuchVersion``，才能记录该
版本在查询时缺失。权限错误、通用 404、删除标记和元数据不一致均保持未确认状态。
归档内容和保留期限由独立归档验证器核验。
[AWS HEAD 错误行为](https://docs.aws.amazon.com/AmazonS3/latest/API/API_HeadObject.html) ·
[AWS 精确版本读取](https://docs.aws.amazon.com/AmazonS3/latest/API/API_GetObject.html)

只在受信任务中处理版本列表和签名 URL。物理删除须经过独立授权，并核验当前保留
策略、法律保全、归档和共享引用。上线前，在获批的 AWS 环境中使用同一受管键的多个
版本和一个不同的当前版本核验只读会话，覆盖桶所有者、分页、明确缺失和拒绝路径。
会话缺少 `s3:ListBucket` 时，S3 可能对缺失对象键返回 403。对 SSE-KMS 加密对象
发起精确版本 Range GET 时，还可能需要 KMS 权限。使用实际部署的角色和加密配置
确认响应行为。
[AWS HEAD 权限](https://docs.aws.amazon.com/AmazonS3/latest/API/API_HeadObject.html) ·
[AWS GET 权限](https://docs.aws.amazon.com/AmazonS3/latest/API/API_GetObject.html)

核验内容完整性时，从受信 Artifact 元数据读取预期字节数和 SHA-256，调用
`verify_version_bytes(&publication, version_id, expected_length, expected_digest)`。
检查器在配置的超时内读完指定版本，核对长度与摘要后才会成功返回。部分响应、缺少
版本标头或摘要不匹配均会导致核验失败。空对象同样需要匹配空字节序列的 SHA-256。

### 核对历史未决清理请求

Run 的法律保全覆盖每个原始对象版本，包括已有相同内容替代版本或已验证归档的
退役代次。只有存储端能阻止在途删除移除受保全版本，才可启用物理清理。
原生 S3 的这项并发保证仍待验收。受管前缀应禁用生命周期自动删除，维护任务仅配置
只读核验身份。AWS 文档说明了 Object Lock 对指定版本的保护行为。
[S3 Object Lock](https://docs.aws.amazon.com/AmazonS3/latest/userguide/object-lock.html)

在 schema 47 中，有执行权限的调用者通过 `authorize_artifact_publication_delete`
申请新派发或重试，都会收到 SQLSTATE `0A000`。即使有历史未决请求，新的租户保留策略
也会在事务提交时生效，包括紧急停用。运维人员可以照常登记法律保全。这两类事务都会
保留已发请求的未知状态。若受保全 Run 有此类请求，须向保全负责人报告确切原始版本，
持续追踪存储端结果。

已知操作 ID 时，用 `get_artifact_publication_delete` 按租户和操作查回原始记录。
进程重启后，调用 `list_pending_artifact_publication_deletes(tenant, after_operation, limit)`
从 NULL 游标起按租户扫描，每页 1 至 64 条。以上一页最后一个操作 ID 继续，即使该操作
已经结案。同一 Run 或同一原始版本可能有多条历史请求，须按各自的操作 ID 核对。
每轮重新从 NULL 开始。

独立观察者按记录中的所有者、区域、桶、命名空间、键和版本核验。只有收到原生
`NoSuchVersion`，才用 `record_artifact_publication_absence` 登记确切坐标及观察时间。
版本仍在、请求超时或通用 404 都保留未决状态。收据证明该版本在观察时缺失。
若缺失的原始版本受保全，应保留收据并调查原因。

### 核验 S3 按日存储增长

选择已批准的通用桶。在施加负载前，记录桶所有者、原生区域、计划工作量、UTC 基准日、
结束日（不含），以及相对基准允许增加的字节数和对象数。观察窗口至少包含两个完整 UTC 日。
根据部署清单列出窗口内全部适用的 `BucketSizeBytes` StorageType 维度，包括历史存储层
及其适用的大小或元数据开销。只用 Standard 的桶可填写 JSON 数组
`["StandardStorage"]`。若桶配置或存储层转换使清单无法确认，桶总量仍待验。
独立核算的备份桶和副本桶分别执行该流程。

使用 Bash、jq 和 AWS CLI v2，在桶所有者账号下运行[计量脚本](../scripts/measure-s3-storage-growth.sh)。
只读计量角色需要 `s3:ListBucket`、`cloudwatch:ListMetrics` 和 `cloudwatch:GetMetricData`。
基准日的 UTC 零时须在查询前 14 天内，结束日的 UTC 零时须至少已过 15 分钟。
CloudWatch 只列出近两周上报的维度，新指标最长需要 15 分钟才能出现在列表里。
[AWS ListMetrics](https://docs.aws.amazon.com/AmazonCloudWatch/latest/APIReference/API_ListMetrics.html)
以下变量取自事先记录的计划。日期格式为 `YYYY-MM-DD`，增长预算均为非负整数。

```bash
OWNER="$bucket_owner" REGION="$bucket_region" BUCKET="$bucket_name" \
STORAGE_TYPES="$storage_types_json" START_DAY="$baseline_day" END_DAY="$exclusive_end_day" \
MAX_BYTE_GROWTH="$byte_budget" MAX_OBJECT_GROWTH="$object_budget" \
EVIDENCE_DIR="$new_report_directory" bash scripts/measure-s3-storage-growth.sh
```

脚本核对调用账号、预期桶所有者和桶返回的区域，分页读取该桶已发布的字节维度并与部署清单核对。
维度须完全相符。脚本还直接查询 AWS 文档列出的通用桶字节维度，任何未申报维度出现日样本都阻止验收。
保存 `published.json` 和 `queries.json` 可复核枚举结果及查询范围。对通过核对的桶，脚本读取各字节维度以及
`StorageType=AllStorageTypes` 的 `NumberOfObjects` 每日 `Average`。该计数涵盖当前
及非当前版本、删除标记和未完成分段上传的各个分段。字节指标也包含对象元数据和未完成分段。
报告将**每个观察日**与基准日比较，能发现期末回落前的超额。每个选定序列在每个 UTC 日
必须恰有一个完整样本。缺失或重复日期、部分响应或超出精确整数范围均无法通过。
日指标延迟发布时，等数据到齐后用新报告目录重跑。将计划、原始返回和 `report.json`
一同保存。超预算时脚本退出非零，并保留每日实测总量。
[AWS 指标维度](https://docs.aws.amazon.com/AmazonS3/latest/userguide/metrics-dimensions.html) · [AWS GetMetricData](https://docs.aws.amazon.com/AmazonCloudWatch/latest/APIReference/API_GetMetricData.html)

整桶日指标无法区分共用桶的各租户，也无法证明日内峰值。持续写入时，受保全的原始版本、
迟到写入和无限期保留的数据可以持续累积。通过本窗口验收不构成全生命周期容量上界。

## Remote URL Policy

目前支持 Text、Structured JSON、Inline Bytes 和 External URL Part。External URL
使用独立 Egress Boundary：

- 生产 Origin 必须是带显式 IP Pin 的精确 HTTPS Origin；
- 每一跳 Redirect 都重新解析并校验 Allowlist；
- 拒绝 URL Credential 与 Fragment；
- 禁用环境 Proxy、自动 Redirect、Retry、Cookie 与透明 Content Decoding；
- `Content-Encoding` 必须缺失或为 `identity`；
- Part 声明的 Media Type 必须与 Response Media Type 一致；
- Registration 前会同时依据 Request 与本地 Ceiling 校验声明和实测 Length。

Literal Loopback HTTP 仅用于测试或受控 Same-host Sidecar，不能作为跨 Host/Trust
Boundary 的生产 Transport。

## Bounds 与 Lifecycle 义务

| Limit | 默认值 | Hard Ceiling |
| --- | ---: | ---: |
| Object Operation Timeout | 60 s | 10 min |
| 完整 Remote Request Timeout | 120 s | 10 min |
| Multipart Part | 8 MiB | 5–64 MiB |
| Remote Object | 64 MiB | 1 GiB |
| Materialized Read | 64 MiB | 1 GiB |
| Redirect | 3 | 3 |
| Concurrent Operation | 8 | 256 |

一个 Process-local Permit 覆盖完整 Ingest 或 Materialized-read 路径，包括
Authorization、Registry、Remote Download 与 Object Operation。A2A Request 还会把这些
配置与 Tool Execution Limit 取交集：Artifact Count、Total
Artifact Bytes、Per-part Bytes 与 Inline Result Bytes。Direct Message、没有可恢复
Handle 的 Non-terminal Task、不支持的 Part、重复 Local Artifact Identity 或任意
超限输入都会 Fail Closed。

必须为 Abandoned Multipart Upload 和 `stateknot/staging/v1/` Prefix 配置 Provider
Lifecycle Rule。Runtime Cleanup 是 Best-effort；无法删除 Staging Data 时会增加
`staging_cleanup_failures()`，每次增长都应告警。

**不要**对 `stateknot/artifacts/v1/` 应用盲目的按年龄删除规则：Final Object 可能
已经完成持久化 Registration。若数据库在 Final Publish 后不可用，也可能留下未注册的
确定性 Object；完全相同的 Retry 会验证并接管它。在通用 Retention 与 Registry-aware
Orphan Collector 完成前，运维方必须盘点 Final Prefix，并在删除疑似 Orphan 前与
PostgreSQL 对账。

## 验证 Amazon S3 中的不可变备份对象

在可信备份任务中运行验证器。使用 AWS 商用分区内已启用 Object Lock 的 S3 通用存储桶，
待验证的归档版本须由批准的客户管理 KMS 密钥加密。通过可信部署配置指定原生 AWS Region、
预期的 12 位存储桶所有者账号以及 SSE-KMS（`aws:kms`）返回的具体密钥 ARN。
对象读取仅连接原生 AWS HTTPS 端点，并禁用代理和重定向。

使用独立、短期有效的验证角色，为其授予归档前缀的 `s3:GetObjectVersion` 和
`s3:GetObjectRetention`，以及读取该密钥加密对象所需的 KMS 权限。上传、修改保留
和删除权限分别交由对应的操作角色。构造验证器前，通过可信工作负载身份取得短期 AWS STS
会话，将 `AWS_ACCESS_KEY_ID`、`AWS_SECRET_ACCESS_KEY` 和 `AWS_SESSION_TOKEN`
注入验证器进程。验证器要求三项齐全，并直接使用这些值。凭证获取由工作负载启动方负责，
验证器无实例元数据或网络凭证回退。每次运行均使用临时会话凭证。参见 [S3 对象锁权限](https://docs.aws.amazon.com/AmazonS3/latest/userguide/object-lock-managing.html)
与 [GetObject](https://docs.aws.amazon.com/AmazonS3/latest/API/API_GetObject.html)。

先验证运维备份清单的真实性，再从清单取得预期的对象键、VersionId、字节数和 SHA-256。
最低保留期限取自部署的保留策略，用 `Timestamp` 表示。使用可移植的 ASCII 对象键和
明确的非空 VersionId。对象大小及字节上限使用 `NonZeroU64`，完整验证使用大于零且
有界的 `Duration` 超时。内部签名请求有效期为 60 秒。保持验证主机 UTC 时钟同步，
以便在下载前后检查保留期限。

```rust,ignore
use stateknot_artifact_store::{S3ArchiveVerifier, S3ArchiveVersion};

let verifier = S3ArchiveVerifier::from_env(
    bucket,
    region,
    expected_bucket_owner,
    expected_kms_key,
    maximum_bytes,
    timeout,
)?;
let version = S3ArchiveVersion::new(object_key, version_id, size, digest)?;
let verified = verifier.verify(&version, retain_at_least_until).await?;
```

验证成功返回 `VerifiedS3ArchiveVersion`，绑定准确的 VersionId 和服务端返回的
`COMPLIANCE` 固定保留截止时间。截止时间须未过期，且达到要求的最低期限。仍处于
Event Hold 的版本无法通过这项固定期限验证。验证器核对存储桶所有者与 SSE-KMS
密钥，并独立统计流式读取的字节数和计算 SHA-256，完成后丢弃字节。结果不包含服务端
URL，验收记录可通过 `retain_until()` 与 `verified_at()` 取得对应时间。

### 恢复已核验的字节

恢复时，将上述最后一次 `verify` 调用换成 `download_for_restore`。S3 对象上传的
字节须为原生 `pg_dump --format=custom` 归档，并由 SSE-KMS 保护。已验证真实性的
清单将确切对象版本、字节数和 SHA-256 与源库的 `RetiredRunBackupEvidence` 绑定。

使用备份任务独占的私有加密暂存目录。除隔离 PostgreSQL 数据库所需空间外，暂存目录
须能容纳一个完整对象。用 `maximum_bytes` 约束单对象，用操作系统配额约束并发任务的
暂存总量。该方法在一次请求内同时下载并校验，
将字节写入独占的匿名文件。完整校验通过且文件回卷后才返回
`VerifiedS3ArchiveRestoreInput`。调用其 `into_parts()` 取得 S3 验证结果及用作标准输入
的已打开文件，恢复程序读取的就是同一批已核验字节。

预先准备与源库同一 PostgreSQL 主版本的全新空库，并保持隔离。使用部署配置中固定的
`pg_restore` 绝对路径、非超级用户恢复所有者，以及配置了 TLS 校验和受保护密码文件的
可信 libpq 服务。libpq 服务与 Store 连接必须指向同一个隔离库。为原生进程单独设置
有限的 `restore_timeout`。运维程序需要启用 Tokio 的 `process` 和 `time` 功能。

```rust,ignore
use std::process::Stdio;
use stateknot_store_postgres::PostgresStore;
use tokio::process::Command;

let input = verifier
    .download_for_restore(&version, retain_at_least_until, staging_dir)
    .await?;
let (verified, stdin) = input.into_parts();

let mut child = Command::new(pg_restore_bin)
    .env_clear()
    .kill_on_drop(true)
    .env("PGSERVICEFILE", restore_service_file)
    .env("PGPASSFILE", restore_passfile)
    .args([
        "--dbname=service=stateknot-restore-target",
        "--no-password",
        "--format=custom",
        "--no-owner",
        "--no-privileges",
        "--single-transaction",
        "--exit-on-error",
    ])
    .stdin(stdin)
    .stdout(Stdio::null())
    .stderr(Stdio::null())
    .spawn()?;
let status = match tokio::time::timeout(restore_timeout, child.wait()).await {
    Ok(status) => status?,
    Err(error) => {
        child.kill().await?;
        return Err(error.into());
    }
};
if !status.success() {
    return Err(std::io::Error::other("pg_restore failed").into());
}

let restored = PostgresStore::connect(restore_url, restore_options).await?;
restored
    .verify_retired_run_backup(&trusted_run_evidence, max_records)
    .await?;
```

完整校验成功后才启动命令。命令通过标准输入读取归档，不接收归档文件名。将
`verified`、隔离 Store 验证成功的记录和已认证的清单摘要一并保存。核对的 Run 与
Journal 边界来自制作备份时的同一份证据。见
[PostgreSQL 备份恢复流程](postgresql-configuration.zh-CN.md#用退役-run-验证-postgresql-备份)。

### 核验恢复清单中的 Artifact

释放导出快照前读取[Artifact 注册清单](postgresql-configuration.zh-CN.md#读取备份快照中的-artifact-注册清单)。
受信备份进程通过带租户范围的注册表查找清单中的每个 ID，按存储策略归档对象字节，
为每个 ID 保留精确的归档键和非空 VersionId。使用同一份经过认证的备份清单绑定
原生导出文件、Artifact 清单和每项归档映射，并保存在受保护的备份记录中。读取和
反序列化前先应用备份任务的清单字节上限。

隔离恢复并核对数据库清单后，把已经认证的归档映射交给独立 S3 读取角色。为整份
清单设置预期所有者、KMS 密钥、总下载字节上限和时限。只读核验要求每个 Artifact ID
恰好对应一项映射，顺序同清单中的 ID 顺序。核验拒绝重复和额外项，并核对锁定版本的
长度和 SHA-256。零字节
Artifact 也要读取并匹配空内容的 SHA-256。空清单要求空映射。数据库导出文件继续
要求正长度。

```rust,ignore
use stateknot_artifact_store::S3ArchivedArtifactBinding;

let bindings = authenticated_artifact_versions
    .iter()
    .map(|entry| S3ArchivedArtifactBinding::new(entry.artifact_id, &entry.key, &entry.version_id))
    .collect::<Result<Vec<_>, _>>()?;
let verified = artifact_reader
    .verify_artifact_inventory(&inventory, &bindings, retain_at_least_until)
    .await?;
```

核验结果证明归档副本可读，并记录观测到的 COMPLIANCE 保留期限。恢复在线服务的对象
位置需要单独执行。将注册表与对象验收证据一起保存，并在授权清理前重新检查当前引用、
发布状态、法律保留和保留策略。

### 写入归档收据

写入 schema 42 收据时，在源库导出的快照上制作备份。源库观察和隔离恢复使用相同
的 Store 构建、确切迁移历史和 PostgreSQL 主版本。在受信工作流启动前分配并持久保存
一个 UUIDv7 操作 ID。将原始清单和其中包含或引用的源库证据字节存入受保护的任务记录。

`pg_restore` 成功消费 `download_for_restore` 交付的标准输入，并在同一恢复库通过
`verify_retired_run_backup` 后，才构造收据证明。分别对已经验真的完整清单原始字节和
恢复时使用的原始 `RetiredRunBackupEvidence` 字节计算 SHA-256。反序列化时保留原始
字节，计算摘要时避免将任一 JSON 文档重新序列化。

```rust,ignore
use std::time::{SystemTime, UNIX_EPOCH};

use stateknot_core::{Digest, Timestamp};

let elapsed = SystemTime::now().duration_since(UNIX_EPOCH)?;
let restored_at = Timestamp::from_unix_micros(i64::try_from(elapsed.as_micros())?)?;
let object = verified.version();
let proof = serde_json::json!({
    "manifest_sha256": Digest::sha256(authenticated_manifest_bytes).to_string(),
    "backup_evidence_sha256": Digest::sha256(authenticated_run_evidence_bytes).to_string(),
    "bucket": verified.bucket(),
    "bucket_owner": verified.expected_bucket_owner(),
    "key": object.key(),
    "version_id": object.version_id(),
    "byte_length": i64::try_from(object.length().get())?,
    "object_sha256": object.digest().to_string(),
    "kms_key_arn": verified.kms_key_arn(),
    "verified_at": verified.verified_at(),
    "restored_at": restored_at,
    "retention_required_until": retain_at_least_until,
    "retain_until": verified.retain_until(),
});
```

证明仅含上述字段。`byte_length` 是 PostgreSQL `bigint` 范围内的正 JSON 整数。
时间均为有六位小数、以 `Z` 结尾的 UTC 字符串。保持 S3 验证进程、恢复任务和数据库
的时钟同步。

用 [`ops/run-archive-writer.psql`](../crates/stateknot-store-postgres/ops/run-archive-writer.psql)
将专用 `archive_writer` 登录角色作为 `archive_writer_role` 配置，再用此角色连接
备份对应的源库写入或读取收据。备份读取、
隔离库恢复所有者和 S3 访问使用独立凭证。租户及 Run 取自同一份源库证据。以
`RetiredRunBackupEvidence::retirement_operation_id()` 取得退休 UUID，以
`RetiredRunBackupEvidence::authority_digest().as_bytes()` 取得原始 32 字节授权摘要。
使用 `psql` 时，把这 32 字节编码为无前缀的 64 位十六进制字符，赋给
`source_authority_hex`。`max_hold_records` 取源库 hold 观察所用的正
PostgreSQL `integer` 上限，`proof_json` 取紧凑的 JSON 证明。

```sql
SELECT * FROM stateknot.record_run_archive(
    :'tenant',
    :'run_id'::uuid,
    :'operation_id'::uuid,
    :'retirement_operation_id'::uuid,
    pg_catalog.decode(:'source_authority_hex', 'hex'),
    :'max_hold_records'::integer,
    :'proof_json'::jsonb
);

SELECT * FROM stateknot.get_run_archive_receipt(:'tenant', :'operation_id'::uuid);
```

第一条语句使用 READ COMMITTED。数据库在保留操作锁内重新核对确切退休标记、
Journal 边界、源授权摘要、最新策略、hold 和未决依赖，并按数据库时钟检查验证时间、
恢复时间及剩余保留期限。将原始请求和收据存入受保护的工作流记录。若提交确认丢失，
先按原租户和操作 ID 查询。若尚无记录且仍符合条件，用相同参数重试。相同请求返回
原收据，冲突的复用请求失败。收据记录该 Run 的归档和恢复证据。物理删除需要单独
授权及验收。

### 写入 Artifact 归档证明

使用父归档回执绑定的同一份已认证清单。清单须绑定原始 PostgreSQL dump、Run 证据、
同一导出快照中的 Artifact 清单、每个对象的准确 S3 版本及保留期限。保存参与认证的
原始字节。

```rust,ignore
let restored_inventory = restored
    .verify_retired_run_artifact_inventory_evidence(&inventory, max_records, max_objects)
    .await?;
let proof = verified_artifacts.archive_receipt_proof(
    &restored_inventory,
    authenticated_manifest_bytes,
    authenticated_run_evidence_bytes,
)?;
```

父回执提交后，在权威源库使用同一归档写入凭证和操作 ID。将序列化后的证明传给
`artifact_proof_json`。

```sql
SELECT * FROM stateknot.record_run_archive_artifacts(
    :'tenant', :'run_id'::uuid, :'operation_id'::uuid, :'artifact_proof_json'::jsonb
);
SELECT * FROM stateknot.get_run_archive_artifact_receipt(
    :'tenant', :'operation_id'::uuid
);
```

源库事务在发布锁下核对登记表及同租户父对象闭包，并重新核验父归档、保留策略和法律
保留记录。最多核验 4,096 个对象和 64 MiB 的源引用元数据。每个版本须满足父备份的同一
保留期限。空清单有明确的空证明。精确重试返回原回执。登记表或保留依据变化时，重新生成
经核验的归档并使用新操作 ID，旧回执随原清单保存。执行清理前，还需核验保留中的引用和
发布中的对象。 [R2 保留契约](rfcs/0028-run-retention-and-legal-hold.md#durable-artifact-archive-proof)

### 真实 AWS 验收

托管的 S3 测试使用受控 HTTP 响应，PostgreSQL 备份恢复夹具在隔离的 PostgreSQL 16
与 17 上使用原生工具。要验证联合路径，使用已批准 AWS 账号中预先配置的归档版本、
独立验证凭证和同主版本的隔离恢复库。

选取一个有不同当前版本的历史归档版本。依据验真的清单和批准的最低保留期限，依次执行
`download_for_restore`、原生 `pg_restore`、`verify_retired_run_backup` 和
schema 42 回执写入。使用同一清单核验恢复后的 Artifact 清单和锁定版本，再用同一操作 ID
写入并读回 schema 45 回执。随后分别用修改过的预期摘要和晚于对象
实际保留截止时间的最低期限重试验证，两次均须在启动 `pg_restore` 前失败。将构建
版本、执行 UTC 时间、清单摘要和结果保存到受限的验收记录。日志中不得包含凭证或
签名 URL。

## 可执行证据与发布边界

```console
cargo test -p stateknot-artifact-store --locked

STATEKNOT_REQUIRE_POSTGRES_TESTS=1 \
STATEKNOT_TEST_DATABASE_URL='postgres://...' \
cargo test -p stateknot-artifact-store --test artifact_store --locked

STATEKNOT_REQUIRE_POSTGRES_TESTS=1 \
STATEKNOT_TEST_DATABASE_URL='postgres://...' \
cargo test -p stateknot-store-postgres --test postgres \
  artifact_registry_is_exact_tenant_scoped_and_lineage_safe --locked

cargo test -p stateknot-integrations --test a2a_client_contract \
  durable_task_handle --locked
```

测试覆盖 Exact Retry、Substitution 与 Object Tampering、Authorization-before-lookup、
URL Origin/Redirect/Media/Encoding/Size 拒绝、Multipart Ingestion、完整 Resolve、真实
PostgreSQL Registry、Migration 17→18，以及 HTTP+JSON/JSON-RPC 两种 Binding 下不重发
业务 Message 的 Terminal-task Recovery。

这些证据尚未验证 Live S3-compatible Service、Lifecycle Collector、Backup/Restore
Topology 或公开 Download Service；它们仍是明确的生产 Release Gate，而不是隐含声明。
