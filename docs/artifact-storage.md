<!--
Copyright 2026 StateKnot contributors
SPDX-License-Identifier: Apache-2.0
-->

# Durable artifact storage and A2A task completion

> Status: implemented pre-alpha slice; the Rust API is not stable.<br>
> Metadata: PostgreSQL migration 18.<br>
> Bytes: private S3-compatible object storage, with an in-memory backend for tests.<br>
> Explicit exclusions: public download URLs, general retention/garbage collection,
> signed artifacts, cross-region replication qualification, and a stable artifact API.

StateKnot now keeps a completed A2A task's artifact bytes out of inline tool
JSON. `A2aRemoteAgent::bind_with_durable_artifacts` requires a Task response,
persists each terminal artifact part through `StateKnotArtifactStore`, and
returns only a bounded completion projection plus tenant-qualified
`ArtifactRef` values.

This is one evidence pipeline, not an eventually consistent convenience API:

```text
durable Executing event
  -> one A2A message send
  -> endpoint-bound task recovery handle
  -> direct GetTask polling (never a business-message resend)
  -> bounded terminal artifact parts
  -> unique staging object
  -> conditional create of deterministic final object
  -> complete length + SHA-256 verification
  -> immutable PostgreSQL registration anchored to the origin event
  -> authorized lookup + conditional object read + complete re-verification
```

## Storage invariants

- The final object key and registration key are deterministic for the exact
  tenant, run, logical invocation, physical attempt, origin event, tool,
  remote task/artifact identity, and part position. An exact retry converges;
  changed bytes at the same identity fail integrity checks.
- Final keys are published with destination-create semantics. No retry may
  overwrite an existing final object. Initialization performs a real
  put/copy-if-absent/read/repeated-copy/delete probe and refuses a backend that
  does not demonstrate this contract.
- PostgreSQL stores canonical `ArtifactRef` bytes and digest, content length
  and digest, the causing run/event, same-tenant direct parents, and a private
  provider-neutral object locator. The locator never appears in `ArtifactRef`,
  public errors, or `Debug` output.
- Registration performs no object I/O while holding its transaction. The
  object is fully published and verified first; migration 18 then atomically
  registers its immutable metadata and lineage.
- Resolution authorizes the exact principal and tenant-qualified artifact
  identity before any registry lookup. It uses the captured object
  version/entity tag when available, then reads the complete bounded body and
  verifies both byte length and SHA-256 before returning a byte.

## Configure the production boundary

Use a migration role to apply migration 18 before constructing the runtime
store. Use workload identity or a short-lived credential provider for object
storage; the wrapper deliberately exposes no access-key arguments.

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

`AmazonMultipart` is the AWS S3 strategy. A compatible provider may instead
require its documented conditional destination header and failure status via
`S3ConditionalCopy::header` or `header_with_status`. Do not guess: run the
startup probe against the exact endpoint, bucket policy, encryption policy,
and identity used by the service.

`from_env` imports only AWS static/session credentials, web-identity settings,
and validated ECS/EKS container-credential settings. It deliberately ignores
environment-provided endpoints, HTTP enablement, metadata overrides, unsigned
requests, retry behavior, bucket/region selection, and encryption settings.
Configure a non-default web-identity STS service explicitly with the validated
`with_https_sts_endpoint` method.

The storage namespace identifies one stable physical backend without exposing
its endpoint or bucket. Changing the backing bucket under the same namespace
requires an integrity-preserving migration; otherwise allocate a new
namespace.

## Typed Artifact references

Starting at schema 44, the PostgreSQL Store records typed Artifact references
with each new Agent admission, Model request or committed response, committed
Tool result or successful Run. A reference can protect the same object
independently in multiple retained Runs. The target preserves the declared
tenant, Artifact ID and canonical reference digest, including a reference
written before registration. Registry parent links retain their existing
same-tenant integrity checks.

A receipt with zero pins covers only the typed fields of that record. A missing
receipt leaves coverage unknown. Historical records receive no synthetic
receipts during upgrade, and application-defined JSON and provider replay
require their own reference policy. Include both receipt tables in logical
backups. Physical deletion requires separate proof of the complete retained
reference set, legal holds, backup retention and in-flight publications.
[R2 retention contract](rfcs/0028-run-retention-and-legal-hold.md#typed-artifact-reference-receipts)

### Backfill a historical Run

Use an authenticated maintenance job with the trusted PostgreSQL runtime
credential. Select the exact tenant and Run from the authorized maintenance
scope. Use a backup and role profile matching the deployed schema. Keep concurrent
jobs small and avoid backfilling busy Runs during their write peak.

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
// Persist next alongside the tenant and Run after the call returns successfully.
```

Start with `None`, then use the last returned continuation for the same Run.
Each page verifies up to 16 sources and looks up one additional source key
to determine whether to continue. The Store checks the source and its direct
durable anchors before writing a typed receipt. A page containing only
noncommitted revisions can return zero processed owners. It commits the page
atomically. If the response is lost, retry the same cursor. The committed
receipts accept an exact replay without duplicating pins. If the Run's journal or lifecycle revision changes, restart that Run from the
beginning.
A returned continuation means there are more sources to visit. The processed
count includes already verified receipts.

A finished pass covers the typed owners at the observed Run boundary.
Keep a failed Run pending if a source cannot be decoded or the receipt differs.
Application-defined payloads and references from other retained Runs require
their own coverage. [Retention RFC](rfcs/0028-run-retention-and-legal-hold.md#historical-typed-reference-backfill)

## Managed publication on a versioned backend

Use `StateKnotArtifactStore::initialize_managed` with a migrated
`PostgresStore` and a versioned backend. Keep each storage namespace bound to
one physical backend. The startup probe requires conditional destination writes
and a readable concrete version. Review the bucket permissions, multipart
rules, and versioning before admitting traffic. [PostgreSQL deployment](postgresql-configuration.md#applying-schema-45-for-run-retention-and-artifacts)

```rust,ignore
let artifacts = StateKnotArtifactStore::initialize_managed(
    objects, postgres, authorizer, namespace, options,
)
.await?;
```

The producer stages and validates the bytes, then reserves a final key in
PostgreSQL before writing it. The key is under `stateknot/artifacts/v2/` and
names a specific publication generation. An exact pending retry uses the same
key until the one-hour database deadline. A retry after expiry uses a fresh
key. PostgreSQL retains the earlier generation and refuses its later
registration. Registration requires the current generation and the concrete
provider VersionId verified by the trusted writer. The Artifact row, its
lineage and the publication outcome commit together.

When publication is interrupted, retry the exact request. If its registration
committed, the producer verifies the saved object and returns the existing
Artifact. This includes previously registered v1 objects. Versionless storage
and custom registries can use the existing `initialize` profile. Keep automated
lifecycle deletion off both final prefixes. An expired generation can still
receive a delayed provider write. Version discovery and separately authorized
cleanup must account for that outcome.

### Sweep expired managed publications

With schema 46, use a dedicated PostgreSQL sweep credential with the
[Artifact publication sweep grants](postgresql-roles.md#artifact-publication-sweep). Select one authorized
tenant and storage namespace. Call both functions in READ COMMITTED and set
each page limit between 1 and 64.

```sql
SELECT *
FROM stateknot.retire_expired_artifact_publications('tenant-a', 'artifacts-v2', 16);

SELECT retired_at, artifact_id, generation, object_key
FROM stateknot.list_retired_artifact_publications(
    'tenant-a', 'artifacts-v2', NULL, NULL, NULL, 16
)
ORDER BY retired_at, artifact_id, generation;
```

The first function records and returns generations that expired without a
committed registration. Run it in bounded transactions. The second reads
durable retired generations and recovers them after a lost retirement response.
Save the three cursor fields from the last processed row and pass them to the
next page for the same tenant and namespace. On an empty page, start the next
sweep with three NULL cursor fields. Continue sweeping old keys to discover
late writes.

Use the sweep output for database inventory. Physical object cleanup requires
independent retention policy, legal hold, archive, and shared-reference checks.
Qualify the storage account and namespace binding and the exact object version
under a separate provider credential before authorizing a deletion. Keep
automated lifecycle deletion disabled on both final object prefixes.
[Retention RFC](rfcs/0028-run-retention-and-legal-hold.md#sweep-expired-managed-artifact-publications) ·
[AWS exact-version deletion](https://docs.aws.amazon.com/AmazonS3/latest/userguide/DeletingObjectVersions.html)

### Inspect retired publication versions on Amazon S3

Use the native Amazon S3 inspector from a trusted maintenance job. Give it a
short-lived STS session dedicated to read-only inspection. Grant
``s3:ListBucketVersions`` on the approved bucket with an ``s3:prefix`` condition for
the managed object prefix, and ``s3:GetObjectVersion`` on the scoped managed
objects. Obtain the storage namespace, bucket, native AWS region and expected
12-digit bucket owner from trusted deployment configuration. Use a request
timeout of at most 60 seconds.
[AWS version listing](https://docs.aws.amazon.com/AmazonS3/latest/API/API_ListObjectVersions.html) ·
[AWS exact-version reads](https://docs.aws.amazon.com/AmazonS3/latest/API/API_GetObject.html)

Construct a publication from the tenant, Artifact ID, generation, namespace
and exact object key of one retired row returned by the schema 46 sweep query.
The constructor checks that the managed key matches that identity. Keep S3
requests outside the PostgreSQL transaction.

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

A request signs the exact managed key as the ``ListObjectVersions`` prefix and
binds the expected bucket owner. Each page accepts at most 64 provider rows
and 512 KiB of response XML. The inspector decodes URL-encoded key fields
before matching the exact key and keeps version identifiers opaque. The page
contains concrete object versions for that key. Keep any returned continuation
with the associated publication and trusted storage configuration. Save it
after the page is processed. Start a later sweep from the beginning, including
after an empty page, to discover versions created by delayed writes.
[AWS version pagination](https://docs.aws.amazon.com/AmazonS3/latest/API/API_ListObjectVersions.html)

When reconciling a previously recorded VersionId, call
``observe_version(&publication, version_id)``. The inspector signs an exact
version HEAD request. After an ambiguous 404 it can issue a signed Range GET
for that same version to read a bounded error body. An explicit native
``NoSuchVersion`` is required for an absence observation. Permission errors,
generic 404s, delete markers and inconsistent metadata leave the result
unresolved. Treat an observation as evidence about that one version at the
time of the request. The separate archive verifier checks backup bytes and
retention.
[AWS HEAD error behavior](https://docs.aws.amazon.com/AmazonS3/latest/API/API_HeadObject.html) ·
[AWS exact-version reads](https://docs.aws.amazon.com/AmazonS3/latest/API/API_GetObject.html)

Keep listings and signed URLs inside the trusted job. Physical cleanup
requires independent authorization and current retention policy, legal hold,
archive and shared-reference checks. Before production adoption, qualify the
read-only STS session against an approved AWS fixture with several versions of
one managed key and a separate current version. Verify the exact owner,
pagination, explicit missing-version response and denial paths.
S3 can return 403 for a missing key when the session lacks `s3:ListBucket`.
An exact Range GET on an SSE-KMS object can also require KMS permissions.
Confirm the behavior with the deployed role and encryption configuration.
[AWS HEAD permissions](https://docs.aws.amazon.com/AmazonS3/latest/API/API_HeadObject.html) ·
[AWS GET permissions](https://docs.aws.amazon.com/AmazonS3/latest/API/API_GetObject.html)

To check content integrity, supply the expected byte length and SHA-256 from
trusted Artifact metadata to `verify_version_bytes(&publication, version_id,
expected_length, expected_digest)`. The inspector reads the entire exact
version under the configured timeout and verifies its length and digest before
returning success. A partial response, missing version header, or digest
mismatch fails verification. Empty objects are checked against the SHA-256
of an empty byte sequence as well.

### Reconcile an outstanding cleanup operation

A Run legal hold covers every original object version, including retired
generations with byte-identical replacements or verified archives. Physical
cleanup may be enabled only after the provider can prevent an already in-flight
delete from removing a covered version. Native S3 qualification for this race
is outstanding. Keep managed-prefix lifecycle deletion disabled and provision
only the read-only inspection role. S3 documents protection for an exact
version with Object Lock. [S3 Object Lock](https://docs.aws.amazon.com/AmazonS3/latest/userguide/object-lock.html)

Schema 47 refuses new dispatch and replay through
`authorize_artifact_publication_delete` with SQLSTATE `0A000` for a caller
with execute access. A new tenant retention revision, including emergency
disable, takes effect on commit even with an outstanding operation. Place a
hold through the usual operator function. An outstanding provider request
retains its unresolved status across either transaction. Escalate any such
request on a held Run to the retention operator and track the affected original
version until the provider can account for it.

Recover an operation by tenant and operation ID with
`get_artifact_publication_delete`. After a restart, use
`list_pending_artifact_publication_deletes(tenant, after_operation, limit)` with a
NULL initial cursor and a limit of 1–64. Continue after the last operation ID on each page, even if that
operation has since settled. A Run or an original version may have several
historical requests. Reconcile each by its own operation ID. Start each new
sweep from NULL.

The independent observer checks the stored owner, region, bucket, namespace,
key and exact version. Record native `NoSuchVersion` with
`record_artifact_publication_absence`, the original coordinates and the
observation time. Presence, a timeout or an ambiguous 404 leaves the operation
open. The receipt establishes absence at observation time. If the original
was under hold, retain the receipt and investigate the missing version.

### Measure daily S3 storage growth

Choose an approved general purpose bucket. Before the workload starts, record
the bucket owner and native region, the planned workload, the UTC baseline day,
the exclusive end day, and the maximum allowed increase in bytes and object
count above baseline. Include at least two completed UTC days. Supply the full
deployment inventory of applicable `BucketSizeBytes` StorageType dimensions
for the window, including historical tiers and their applicable size or
metadata overhead. For a Standard-only bucket this JSON list is
`["StandardStorage"]`. If bucket configuration or transitions make the list
uncertain, the total remains unverified. Use the same procedure for each
separately budgeted backup or replica bucket.

Run the [measurement script](../scripts/measure-s3-storage-growth.sh) with
Bash, jq and AWS CLI v2 in the bucket owner's account. Use a read-only
measurement role with `s3:ListBucket`, `cloudwatch:ListMetrics` and
`cloudwatch:GetMetricData`. The baseline UTC midnight must be within the last
14 days. Wait at least 15 minutes after the exclusive end midnight. CloudWatch
lists metrics active in the last two weeks, and new metrics can take 15 minutes
to appear. [AWS ListMetrics](https://docs.aws.amazon.com/AmazonCloudWatch/latest/APIReference/API_ListMetrics.html)

Set the shell variables below from the recorded
plan. Use dates in `YYYY-MM-DD` format and nonnegative integer budgets.

```bash
OWNER="$bucket_owner" REGION="$bucket_region" BUCKET="$bucket_name" \
STORAGE_TYPES="$storage_types_json" START_DAY="$baseline_day" END_DAY="$exclusive_end_day" \
MAX_BYTE_GROWTH="$byte_budget" MAX_OBJECT_GROWTH="$object_budget" \
EVIDENCE_DIR="$new_report_directory" bash scripts/measure-s3-storage-growth.sh
```

The script checks the caller account, expected bucket owner and returned bucket
region. It enumerates all pages of published bucket byte dimensions and
requires an exact match with the declared inventory. It also queries the
documented general purpose bucket byte dimensions directly. Any sample for
an undeclared type prevents a pass. Keep `published.json` and `queries.json`
for the list and query scope. It reads the daily `Average` of each byte series and of
`NumberOfObjects` with `StorageType=AllStorageTypes`. That count includes
current and noncurrent objects, delete markers and parts of incomplete
multipart uploads. The byte metric includes object metadata and unfinished
parts. The report compares **every observed day** with the baseline, including
days before a later drop. Each selected series must have one complete sample
for each UTC day. Missing or duplicate days, a partial response and totals
outside the exact integer range prevent a pass. Allow for publication lag
before rerunning with a new report directory. Keep the plan, raw results and
`report.json` together. A failed budget check exits nonzero and retains the
observed totals. [AWS metric dimensions](https://docs.aws.amazon.com/AmazonS3/latest/userguide/metrics-dimensions.html) · [AWS GetMetricData](https://docs.aws.amazon.com/AmazonCloudWatch/latest/APIReference/API_GetMetricData.html)

These are bucket-wide daily observations. They cannot isolate a tenant in a
shared bucket or establish an intraday peak. Retained originals, delayed writes
and indefinite holds can accumulate for as long as writes continue. A passing
window establishes no lifetime storage bound.

## Remote URL policy

Text, structured JSON, inline bytes, and external URL parts are supported.
External URLs have a separate egress boundary:

- production origins must be exact HTTPS origins with explicit IP pins;
- each redirect hop is resolved and checked against the allowlist;
- credentials and fragments in URLs are rejected;
- environment proxies, automatic redirects, retries, cookies, and transparent
  content decoding are disabled;
- `Content-Encoding` must be absent or `identity`;
- a declared part media type must match the response media type; and
- declared and observed lengths are checked against the request and local
  ceilings before registration.

Literal loopback HTTP exists only for tests or a managed same-host sidecar. It
is not a production cross-host transport.

## Bounds and lifecycle obligations

| Limit | Default | Hard ceiling |
| --- | ---: | ---: |
| Object operation timeout | 60 s | 10 min |
| Complete remote request timeout | 120 s | 10 min |
| Multipart part | 8 MiB | 5–64 MiB |
| Remote object | 64 MiB | 1 GiB |
| Materialized read | 64 MiB | 1 GiB |
| Redirects | 3 | 3 |
| Concurrent operations | 8 | 256 |

One process-local permit covers the complete ingest or materialized-read path,
including authorization, registry, remote download, and object operations. The
A2A request also intersects these settings with the Tool execution limits:
maximum artifact count, total artifact bytes, per-part bytes, and inline result
bytes. A direct Message, a non-terminal Task without a recoverable handle, an
unsupported part, duplicate local artifact identity, or any overrun fails
closed.

Configure provider lifecycle rules for abandoned multipart uploads and the
`stateknot/staging/v1/` prefix. Runtime cleanup is best effort and increments
`staging_cleanup_failures()` when it cannot delete staging data. Alert on every
increase.

Do **not** apply a blind age rule to `stateknot/artifacts/v1/`: final objects may
already be durably registered. A database outage after final publication can
also leave an unregistered deterministic object; an exact retry will adopt and
verify it. Until general retention and a registry-aware orphan collector ship,
operators must inventory that final prefix and reconcile suspected orphans
against PostgreSQL before deletion.

## Verify an immutable backup object on Amazon S3

Run the verifier from a trusted backup job. Use a general-purpose S3 bucket in the
commercial AWS partition with Object Lock enabled and an existing archive version encrypted with
the approved customer-managed KMS key. Supply the native AWS region, the
12-digit expected bucket owner, and the exact KMS key ARN from trusted
deployment configuration. Use the concrete key ARN returned by SSE-KMS
(`aws:kms`). Object reads use native AWS HTTPS endpoints, with proxies and
redirects disabled.

Use an independent, short-lived verifier role. Give it `s3:GetObjectVersion`
and `s3:GetObjectRetention` on the archive prefix and the KMS permissions
required to read the object with that key. Keep upload, retention-change, and
delete permissions with their respective operator roles. Obtain a short-lived
AWS STS session through the trusted workload identity before constructing the
verifier. Inject its `AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY`, and
`AWS_SESSION_TOKEN` into the verifier process. The verifier requires all three
values and uses them directly. Credential acquisition stays in the workload
launcher, without a metadata or credential-network fallback in the verifier.
Use temporary session credentials for every invocation. See [S3 Object Lock permissions](https://docs.aws.amazon.com/AmazonS3/latest/userguide/object-lock-managing.html)
and [GetObject](https://docs.aws.amazon.com/AmazonS3/latest/API/API_GetObject.html).

Authenticate the operator's backup manifest before taking the expected object
key, VersionId, byte length, and SHA-256 from it. Use a minimum retain-until
timestamp from the deployment's retention policy as a `Timestamp`. Use a
portable ASCII object key and an explicit non-null VersionId. Size and maximum
bytes use `NonZeroU64`. Set a positive, bounded `Duration` for the entire
verification. The internal signed request has a 60-second lifetime. Keep the
verification host's UTC clock synchronized for the retention checks before and
after download.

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

A successful `VerifiedS3ArchiveVersion` binds the exact VersionId and the
provider-observed fixed `COMPLIANCE` retention deadline. The deadline must be
in the future and meet the requested minimum. An active event hold fails this
fixed-retention check. Verification checks the bucket owner and SSE-KMS key,
then independently counts and hashes the streamed bytes with SHA-256 before
discarding them. The result carries no provider URL. It provides
`retain_until()` and `verified_at()` for the evidence record.

### Restore the verified bytes

For recovery, use `download_for_restore` in place of the final `verify` call
above. The S3 object's uploaded bytes must be a native
`pg_dump --format=custom` archive protected by SSE-KMS. The authenticated
manifest binds its exact object version, byte length, and SHA-256 to the
source `RetiredRunBackupEvidence`.

Supply a trusted private, encrypted staging directory owned by the backup job.
Allow enough disk space for the complete object within `maximum_bytes`, in
addition to the isolated PostgreSQL database's capacity. Enforce an OS quota
on total staging space across concurrent jobs. The method downloads
and verifies the object in one request. It writes to an exclusive anonymous
file and returns only after the complete download passes verification and the
file is rewound. Call `into_parts()` on the returned
`VerifiedS3ArchiveRestoreInput` to obtain the observed S3 evidence and the open
file as standard input. The restore therefore reads the same checked bytes.

Provision a fresh empty isolated database on the source PostgreSQL major
version. Use the deployment's fixed absolute `pg_restore` path, a
non-superuser restore owner, and a trusted libpq service with verified TLS and a
protected password file. Configure the libpq service and the Store connection
for the same isolated database. Set a separate finite `restore_timeout` for
the native process. Enable Tokio’s `process` and `time` features in the operator application.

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

The command starts after verification succeeds and uses standard input with
no archive filename. Retain `verified` and the successful isolated Store
verification with the authenticated manifest digest. The checked Run and
journal boundary come from the same evidence used to create the backup.
See the [PostgreSQL backup and restore procedure](postgresql-configuration.md#verify-a-postgresql-backup-against-a-retired-run).

### Verify Artifacts from the restored inventory

Collect the [registered Artifact inventory](postgresql-configuration.md#inventory-registered-artifacts-in-the-backup-snapshot)
before releasing the export snapshot. The trusted backup writer resolves each
inventory ID through the tenant-qualified registry and archives the object bytes
according to the storage policy. Keep the exact retained key and non-null
VersionId for each ID. Authenticate one manifest that binds the native dump,
the inventory, and every Artifact-to-archive mapping. Keep it in the protected
backup record. Apply the backup job’s manifest byte limit before reading and
deserializing it.

After isolated database restore and inventory verification, pass the authenticated
bindings to an independent S3 reader. Configure its expected owner, KMS key,
total download byte ceiling, and duration for the full set. The read-only call
requires one binding for every Artifact ID in the inventory’s ID order, rejects
extra or duplicate mappings,
and verifies the length and SHA-256 of each exact locked version. A zero-byte
Artifact is read and must match the SHA-256 of an empty body. An empty inventory
requires an empty mapping. The database dump keeps its positive-length contract.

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

The result attests to the availability and observed COMPLIANCE deadline of the
archived copies. Restoring serving locations requires separate operator action.
Keep registry and object evidence together, and apply the current reference,
publication, legal-hold, and policy checks before authorizing any purge.

### Record the archive receipt

For a schema 42 receipt, take the backup from the source database at its
exported snapshot. Use the matching Store build and exact migration history
for source observation and isolated recovery on the same PostgreSQL major.
Keep a UUIDv7 operation ID in the authenticated workflow before it starts.
Keep the original manifest and its embedded or referenced source evidence
bytes in the protected job record.

Construct the proof only after `pg_restore` has consumed the standard input
from `download_for_restore` successfully and `verify_retired_run_backup` has
succeeded in the same restored database. Hash the exact complete manifest
bytes whose authenticity was verified. Separately hash the original
authenticated `RetiredRunBackupEvidence` bytes used for recovery. Preserve
those bytes through deserialization and avoid reserializing either JSON
document for its hash.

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

The proof has exactly the keys above. `byte_length` is a positive JSON integer
within PostgreSQL `bigint` range. Each timestamp is a UTC string with six
fractional digits and a final `Z`. Use synchronized clocks for the verifier,
restore job and database.

Connect to the original source database as the dedicated `archive_writer`
LOGIN supplied as `archive_writer_role` to [`ops/run-archive-writer.psql`](../crates/stateknot-store-postgres/ops/run-archive-writer.psql).
This credential can record and retrieve receipts. Keep the backup reader,
restore target owner and S3 role separate. Pass the tenant and Run from the
same source evidence. Use `RetiredRunBackupEvidence::retirement_operation_id()`
as the retirement UUID and `RetiredRunBackupEvidence::authority_digest().as_bytes()`
as the raw 32-byte source authority digest. For `psql`, encode those bytes as
64 hex characters with no prefix in `source_authority_hex`. Set
`max_hold_records` to the positive PostgreSQL `integer` bound used for the source
hold observation and `proof_json` to the compact JSON proof.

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

Issue the first statement in READ COMMITTED. The database rechecks the exact
retirement and Journal boundary, source authority digest, latest policy,
holds and unresolved dependencies under the retention locks. It also checks
verification and recovery timestamps and the remaining retention deadline
against its clock. Save the original request and receipt in the protected
workflow record. If the acknowledgement is lost, look up the same tenant and
operation first. If the row is absent, retry the same request while it still
qualifies. Exact replay returns the original row. Conflicting reuse fails.
The receipt records archive and restore evidence for this Run. Physical
deletion requires a separate authorization and qualification.

### Record the Artifact archive proof

Use the same authenticated manifest that the parent archive receipt records.
It must bind the original PostgreSQL dump, the Run evidence, the Artifact
inventory from the same export snapshot, every exact S3 binding and the
retention deadline. Keep the original authenticated bytes.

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

After the parent receipt commits, use the same dedicated archive writer
and operation ID against the authoritative source database. Pass the
serialized proof as `artifact_proof_json`.

```sql
SELECT * FROM stateknot.record_run_archive_artifacts(
    :'tenant', :'run_id'::uuid, :'operation_id'::uuid, :'artifact_proof_json'::jsonb
);
SELECT * FROM stateknot.get_run_archive_artifact_receipt(
    :'tenant', :'operation_id'::uuid
);
```

The source transaction compares the live registry and its same-tenant parent
closure under the publication lock. It also rechecks the parent archive,
retention policy, and legal-hold history. Maximum scope is 4,096 objects and
64 MiB of source reference metadata. Each version must meet the same deadline
as the parent backup. An empty inventory records an explicit empty proof.
An exact retry returns the original receipt. When the registry or retention
authority changes, create a new verified archive and operation. Preserve the
original receipt with the previous manifest. Cleanup still requires
independent coverage for retained references and in-flight publications.
[R2 retention contract](rfcs/0028-run-retention-and-legal-hold.md#durable-artifact-archive-proof)

### Live AWS qualification

Hosted S3 tests use controlled HTTP responses. The PostgreSQL backup and
restore fixture uses native tools on isolated PostgreSQL 16 and 17. Verify
the combined path on AWS using a preprovisioned archive in an approved
account, an independent verifier credential, and a same-major isolated
restore target.

Choose a historical archive version whose key also has a different current
version. Use the authenticated manifest and approved minimum deadline to pass
that version through `download_for_restore`, native `pg_restore`,
`verify_retired_run_backup` and the schema 42 receipt write. For the same
manifest, verify the restored Artifact inventory and its exact locked versions,
then write and read the schema 45 Artifact receipt with the same operation ID. Repeat verification with a modified
expected digest and a minimum deadline later than the object's retention.
Each must fail before `pg_restore` starts. Keep the build revision, UTC
execution time, manifest digest and outcomes in restricted evidence. Keep
credentials and signed URLs out of logs.

## Executable evidence and release boundary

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

The tests cover exact retry, substitution and object tampering, authorization
before lookup, URL origin/redirect/media/encoding/size rejection, multipart
ingestion, full resolution, the real PostgreSQL registry, migration 17→18, and
terminal-task recovery without resend over both HTTP+JSON and JSON-RPC.

This evidence does not yet qualify a live S3-compatible service, lifecycle
collector, backup/restore topology, or public download service. Those remain
production release gates rather than implicit claims.
