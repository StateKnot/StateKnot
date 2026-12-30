<!--
Copyright 2026 StateKnot contributors
SPDX-License-Identifier: Apache-2.0
-->

# PostgreSQL startup configuration

`PostgresStoreConfig` is the single validated startup boundary for environment,
builder, and explicit local-development setup. It does not change the durable
schema or weaken the existing PostgreSQL 16/17 qualification contract.

## Environment entry point

```rust,ignore
use stateknot_store_postgres::{PostgresStore, PostgresStoreConfig};

let config = PostgresStoreConfig::from_env()?;
let store = PostgresStore::connect_config(config).await?;
store.health_check().await?;
```

The environment contract is closed:

| Variable | Production meaning |
| --- | --- |
| `DATABASE_URL` | Required runtime-role connection URL. |
| `STATEKNOT_MIGRATION_DATABASE_URL` | Dedicated migration-role URL; required when production auto-migration is enabled. |
| `STATEKNOT_AUTO_MIGRATE` | Optional exact `true`/`false`; defaults to `false` in production. |
| `STATEKNOT_DEV_MODE` | Optional exact `true`/`false`; defaults to `false`. |

Non-Unicode values, unknown boolean spellings, empty URLs, missing production
migration credentials, and an exactly shared production runtime/migration URL
fail before network I/O. Error and `Debug` output never contains either URL.

Production uses verified TLS, a bounded 1–16 connection pool, and no implicit
migration by default. If startup migration is intentionally enabled, StateKnot
opens and closes a dedicated migration pool before connecting the runtime pool:

```text
DATABASE_URL=postgres://stateknot_runtime:...@db.example/stateknot
STATEKNOT_MIGRATION_DATABASE_URL=postgres://stateknot_migrator:...@db.example/stateknot
STATEKNOT_AUTO_MIGRATE=true
STATEKNOT_DEV_MODE=false
```

The two URLs must name separately privileged roles. The string inequality check
is only an early guard; deployment must still apply and audit the
[trusted-server role profile](postgresql-roles.md).

## Production builder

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

`PostgresStore::connect(runtime_url, options)` and
`PostgresStore::migrate_database(migration_url, options)` remain the preferred
fully explicit deployment sequence. The configuration object exists to remove
application boilerplate, not to merge privilege boundaries.

Before taking a database offline, stop new work, drain the workers and
finish all transactions, including exported backup snapshots.
Call `store.close().await` once per independent Store pool. Cloned handles
share that shutdown. Check `pg_stat_activity` from a separate administration
database for remaining sessions on the target before proceeding. PostgreSQL
can finish backend shutdown after the client has closed the connection.

## Upgrading to schema 39 and recovering from interruption

The offline rehearsal covered the released `v0.1.0-alpha.1` (schema 26) and the
schema 38 development snapshot on PostgreSQL 16 and 17. Before changing a
deployment, restore its own backup to an isolated database and check a known
Run with the binary that wrote its data.

Drain all writers and take a final backup before running the schema 39
migrator. Keep writers drained if
`PostgresStore::migrate_database` returns an error or the deployment loses its
connection. PostgreSQL may already have committed migration 39 when the
migration process loses its acknowledgement.

Retry `PostgresStore::migrate_database` with the same schema 39 binary and
migration role. SQLx reapplies a rolled-back migration or skips an already
committed one. The Store then checks the pinned migration history and catalog.
Leave the deployment stopped if these checks fail and investigate the reported
mismatch. After a successful retry, apply and audit the matching role profile
and open the database through `PostgresStore::connect` with the runtime role
before resuming writers.

To roll back during the maintenance window, restore the verified backup to an
isolated database, connect with the pre-upgrade binary and check a known Run's
journal head before switching traffic. Once schema 39 writers have resumed,
restoring that backup would lose subsequent writes, including Tool charge
receipts. Use a forward repair to preserve those writes.

<a id="applying-schema-45-for-run-retention-and-artifacts"></a>

<a id="applying-schema-46-for-run-retention-and-artifacts"></a>

## Applying schema 47 for Run retention and Artifacts

Validate a populated deployment backup and drain all writers before upgrading.
With the schema 47 provider, run `PostgresStore::migrate_database` using
the dedicated migration credential. This applies pending migrations, including
40 on older databases. Apply and audit the matching runtime role profile. If Run retention
operations are enabled, apply and audit the separate operator profile as well.
Configure the dedicated [archive writer](postgresql-roles.md#run-archive-writer)
where the archive job records receipts.
Schema 43 adds an Artifact publication ledger and protects managed registry
writes. Review the [versioned object-store requirements](artifact-storage.md#managed-publication-on-a-versioned-backend)
before enabling the managed writer. Include the ledger in subsequent backups.
Schema 44 adds the typed reference receipts and their reverse lookup index.
Schema 45 adds durable Artifact archive proof and serializes lineage writes
with the registry check. First verify on an isolated populated schema 44
restore. Compare migration checksums and existing Run, Artifact and archive
records. Schema 46 indexes due and retired publication generations and adds
the optional [publication sweep profile](postgresql-roles.md#artifact-publication-sweep).
First qualify that migration on a populated schema 45 restore. Check that the
sweep retires expired, uncommitted generations in bounded batches and that the
managed writer can register a fresh generation after an eligible retry.
Schema 47 adds exact-version dispatch and absence records. Verify the upgrade on a populated schema 46 backup and preserve all pending records across a restore. Apply and audit the schema 47 role profiles before resuming writers.
Verify a typed reference and one Artifact archive proof with the upgraded
Store. Include the new evidence table in subsequent backups. A historical record without a receipt has unknown coverage.
Before resuming traffic, connect with the runtime credential and verify the
retirement check for a known visible Run. Include the retention tables and
submission mappings in subsequent backups. See the
[Run retention operator guide](postgresql-roles.md#run-retention-operator) and
[retirement RFC](rfcs/0028-run-retention-and-legal-hold.md).

Archive receipts record the source snapshot's migration evidence. Verify each
older backup in an isolated database using a provider that matches its exact
schema. Perform any forward migration after that verification. Use the same
source schema and matching provider to verify a newly recorded archive.

### Offboard a tenant and recover an older backup

1. Record the authorized tenant, request and cutoff. Stop that tenant's new
   admissions and drain its writers through the deployment. If tenant isolation
   cannot be verified, drain all writers. Keep waiting and active Runs recoverable.
   Use the [retention operator](postgresql-roles.md#run-retention-operator) to
   record the current policy revision, holds and retirement receipts. Inventory
   retained backups, PITR coverage, shared references and outstanding dispatches
   for every storage namespace. Preserve the evidence outside the restore target.
2. Before authorizing cleanup, the audit recipient must verify the authorized
   tenant and resource scope, cutoff, record count and digest of the required
   export and acknowledge receipt. A full-database dump contains other tenants'
   data. Keep it with the backup job. Schema 47 has no tenant-scoped audit
   exporter or tenant purge command. Keep unmet export or erasure requests open.
3. Restore each backup selected for recovery in isolation with the same-major
   clients and matching Store using the procedure below. Keep traffic, workers,
   scheduled jobs and provider writes disconnected. Verify the authenticated
   backup, Run evidence and required Artifact versions. Before reconnecting any
   writer, bring the target up to date by reconciling later policy revisions, hold placements and releases,
   retirement receipts, access revocations and pending dispatches against
   authenticated current records. Recheck roles and the tenant admission block.
   If the intervening history cannot be established, keep the restore isolated.
4. Record access closure after checking the admission block and writer drain.
   Track data erasure separately. Preserve shared or unresolved references, all
   originals under hold, and database backups, WAL and object versions through
   their applicable retention periods and holds. Record each copy's verified
   disposition before confirming erasure. The
   [deletion observer](postgresql-roles.md#outstanding-artifact-deletion-observer)
   can investigate historical dispatches. Unknown outcomes remain open. Native S3
   physical cleanup stays disabled pending proof that an in-flight delete can
   be fenced.

### Measure database growth during a retention workload

Before admitting work, record the deployment and database, graph versions, test window,
maximum admissions and payload sizes, expected retries, holds, backup schedule, sampling
interval and approved byte budgets. Include a terminal retirement, an idempotent retry,
an unresolved request and a held Run in the workload. Keep their authoritative receipts
and actual counts with the samples so the next drill can repeat the same work.

Using a libpq service with verified TLS to the designated node, collect a baseline,
samples throughout the load, and a final sample after writers drain. Run from the matching
checkout. Give each sample a new path in the drill's private evidence directory. The
sampler uses the schema 47 migration ledger and catalogs without reading business rows.
The measurement LOGIN needs database CONNECT, USAGE on the public and stateknot schemas,
and SELECT on the version and success columns of public._sqlx_migrations.

```sh
psql -X -w --dbname="service=$pg_service" --set=deployment_id="$deployment_id" \
  --file=crates/stateknot-store-postgres/ops/storage-growth.psql > "$sample_file"
```

Supply the sample files in collection order. Use the byte ceilings and maximum
start-to-start interval (including timing tolerance) agreed before the drill. For example,
a three-sample window can be checked with the following command.

```sh
python3 scripts/verify-postgres-growth.py --max-database-bytes "$database_limit" \
  --max-growth-bytes "$growth_limit" --max-gap-seconds "$gap_limit" \
  "$baseline" "$under_load" "$drained"
```

Exit 0 means both the highest sampled database size and its increase from the baseline
fit the budgets. Exit 1 means a budget was exceeded, including a peak followed by a
smaller final sample. Exit 2 means the samples cannot be compared. Check the timestamps
against the planned start, workload and drain boundaries. Keep separate series for
each node. Start a new baseline after a restore, failover or deployment change.

#### Include the local WAL directory

Use a monitoring login already authorized to execute
[`pg_catalog.pg_ls_waldir()`](https://www.postgresql.org/docs/17/functions-admin.html#FUNCTIONS-ADMIN-GENFILE).
The default database sample needs no such permission. For the combined check,
add `--set=include_wal=1` to **every** sampling command above. Stop on any
`psql` error and discard the failed sample. Use the matching verifier with
both additional byte budgets approved before the drill.

```sh
python3 scripts/verify-postgres-growth.py --max-database-bytes "$database_limit" \
  --max-growth-bytes "$growth_limit" --max-gap-seconds "$gap_limit" \
  --max-wal-directory-bytes "$wal_limit" --max-wal-growth-bytes "$wal_growth_limit" \
  "$baseline" "$under_load" "$drained"
```

`wal_directory_bytes` sums the sizes of ordinary files reported for the
whole node's `pg_wal`, including recycled segments. Count it once per node,
even when several databases share the server. It measures file sizes, which
can differ from bytes generated or filesystem blocks in use. The report
checks the peak and growth from baseline separately for each series.
Either failure gives exit 1. Missing budgets, mixed samples or a changed
[server start time](https://www.postgresql.org/docs/17/functions-info.html#FUNCTIONS-INFO-SESSION)
give exit 2. Restart sampling from a new baseline after a server restart.

Database bytes cover the whole database. StateKnot relation bytes include indexes and
TOAST and are already part of that total. Record the free-space low-water mark on the
actual data, tablespace and WAL volumes, standby space, retained and archived WAL, and backup storage
independently. Sampling can miss peaks between observations. Continued writes and
indefinite holds require capacity to keep growing. Use this result only for the measured
workload and window. Pair it with the bucket observations in the
[Artifact storage guide](artifact-storage.md). [PostgreSQL size functions](https://www.postgresql.org/docs/17/functions-admin.html#FUNCTIONS-ADMIN-DBSIZE)

## Verify a PostgreSQL backup against a retired Run

Use the backup job to bind evidence for one retired Run to the same database
snapshot that PostgreSQL exports. The logical dump contains the database,
including other tenants' records. Authorize the job for the complete database
and authorize the selected tenant and Run. Use a backup-only LOGIN with
`CONNECT`, schema `USAGE`, and read access to the dumped relations, the
migration ledger, and the retention metadata. Keep this credential separate
from the runtime, migration, and retention operator accounts. Use verified TLS
and the deployment's secret provider. The commands below use libpq service
entries and a [protected password file](https://www.postgresql.org/docs/16/libpq-pgpass.html)
or equivalent non-interactive authentication.

1. In the backup job, open the source Store with the backup credential and start
   a read-only repeatable-read snapshot for the authorized tenant and Run.
   The Run's current terminal head must match the retirement marker. This
   verifier supports root Checkpoint lineage. Supply a
   `NonZeroU32` as `max_records` based on the job's resource budget. It caps
   Journal and Checkpoint lineage records combined and legal hold records
   separately. Set independent archive size and duration limits for the dump.

   ```rust,ignore
   let backup = source
       .begin_retired_run_backup(&tenant, run_id, max_records)
       .await?;
   let snapshot_id = backup.snapshot_id();
   ```

2. Run the PostgreSQL client for the source major version from the backup job,
   using the same PostgreSQL server and database as the open snapshot. Set
   `archive_file` to a new file in a private encrypted staging directory and
   `lock_wait_timeout` to the job's approved lock wait. Stream the native archive
   directly to the file. Keep the handle alive until the command exits, using a
   bounded maintenance deadline that also fits the exporting connection's
   idle-in-transaction timeout. Configure that timeout for the dedicated backup
   Store through `PostgresStoreOptions::with_transaction_timeouts`. If dump or
   snapshot completion fails, discard the incomplete pair and start again with
   a fresh snapshot.

   ```bash
   umask 077
   pg_dump --dbname='service=stateknot-backup-source' --no-password --format=custom \
     --no-publications --no-subscriptions --lock-wait-timeout="$lock_wait_timeout" \
     --snapshot="$snapshot_id" --file="$archive_file"
   ```

   After `pg_dump` succeeds, serialize `backup.evidence()` and call
   `backup.finish().await?`. Preserve the evidence alongside the archive in an
   authenticated, encrypted backup envelope. Bind the source identity,
   PostgreSQL major, archive byte count and SHA-256, and the evidence to the
   exact stored object version. Use deployment-managed object credentials.

3. Before restore, authenticate the envelope and verify the archive length and
   digest against it. Use the dedicated owner of a fresh isolated database on
   the same PostgreSQL major. The dump includes the schema, so start with an
   empty database. Keep application writers and workers
   disconnected. Apply and audit the target roles before granting access to
   other accounts, since the command omits source ownership and grants.

   ```bash
   pg_restore --dbname='service=stateknot-restore-target' --no-password --no-owner \
     --no-privileges --single-transaction --exit-on-error \
     "$archive_file"
   ```

4. Connect a Store to the restored database with the matching schema version.
   Deserialize the evidence from the validated envelope and verify it with the
   same record limit.

   ```rust,ignore
   use stateknot_store_postgres::RetiredRunBackupEvidence;

   let evidence: RetiredRunBackupEvidence =
       serde_json::from_slice(&validated_evidence_json)?;
   restored
       .verify_retired_run_backup(&evidence, max_records)
       .await?;
   ```

A pass covers the selected tenant and Run, Journal endpoints, optional Checkpoint
head, record counts, schema ledger checksum, and the authority digest. That
digest binds the retirement receipt, applied policy, legal holds, and keyed
admission and submission mappings. Use separate qualification for complete
deployment recovery, application replay, tenant-scoped exports, and external
Artifact objects. Before relying on a backup for destructive cleanup, verify
the object's retention policy and immutability and recheck the current holds,
policy, and shared references. Purge requires its own authorization and
resumable procedure. See the PostgreSQL
[snapshot synchronization](https://www.postgresql.org/docs/16/functions-admin.html#FUNCTIONS-SNAPSHOT-SYNCHRONIZATION),
[`pg_dump`](https://www.postgresql.org/docs/16/app-pgdump.html), and
[`pg_restore`](https://www.postgresql.org/docs/16/app-pgrestore.html) documentation.

Before restoring service, [exercise two test Runs](child-join-backup-restore-qualification.md)
in the retired Run's tenant. Compare their restored Checkpoints, interrupt
histories and Journal heads with the source snapshot.

- **Waiting for approval**. Verify that the worker cannot claim a lease.
  Resolve the original approval with a test identity authorized for that Run.
- **Active after approval, without a lease**. Verify the original resolution,
  the complete Journal and scheduler readiness. Do not submit a second approval.

For both Runs, load the recorded graph version and digest and its retained
executors. If a newer graph version is present, load both. Claim a new lease
with a higher fencing epoch. Check that only the original successor runs once
and the proposed Checkpoint references the original graph. Keep the restore
isolated if a pinned executor or graph is unavailable or any check fails.

### Inventory registered Artifacts in the backup snapshot

After exporting the retired Run snapshot and before releasing it, collect the
Artifact inventory from that same handle. Set a positive object limit up to
4,096. The limit counts unique artifacts produced by that Run plus their
same-tenant parents, including parents produced by other Runs. Keep the
inventory with the authenticated dump manifest and its archived object mappings.

```rust,ignore
let mut backup = store.begin_retired_run_backup(&tenant, run, max_records).await?;
let inventory = backup.artifact_inventory(max_objects).await?;
// Complete the native dump with backup.snapshot_id() before backup.finish().
```

After isolated native restore, authenticate the manifest and deserialize the
inventory. The Store verifies the Run and its Artifact registry in one
repeatable-read transaction. It checks the content length and digest, canonical
reference and parent edges, and a digest binding registration and storage
locator data. The serialized inventory omits private locator values.

```rust,ignore
use stateknot_store_postgres::RetiredRunArtifactInventory;

let inventory: RetiredRunArtifactInventory =
    serde_json::from_slice(&authenticated_inventory_bytes)?;
restored
    .verify_retired_run_artifact_inventory(&inventory, max_records, max_objects)
    .await?;
```

A registration committed after the exported snapshot belongs to a later
inventory. Application-defined references and other Runs' use of these objects
require separate evidence before cleanup. Verify the archived object bodies as
part of the same restore job. [Artifact version verification](artifact-storage.md#verify-artifacts-from-the-restored-inventory)

## Explicit local development

For a local PostgreSQL instance on a trusted machine:

```text
DATABASE_URL=postgres://postgres:postgres@127.0.0.1:5432/stateknot
STATEKNOT_DEV_MODE=true
```

Development mode enables embedded migrations, reuses that one URL, disables
TLS, and limits the pool to four connections. It is deliberately unsafe for an
untrusted network and is never selected by omission.

The equivalent programmatic helper is:

```rust,ignore
let store = PostgresStore::connect_development(
    "postgres://postgres:postgres@127.0.0.1:5432/stateknot",
)
.await?;
```

Set `STATEKNOT_AUTO_MIGRATE=false` to retain development transport/pool defaults
while requiring an externally migrated schema. Startup still verifies every
embedded migration version/checksum and every required schema object.

## CI and secret handling

- inject URLs through the CI secret store; never commit `.env` files;
- use a disposable database per job and `STATEKNOT_DEV_MODE=true` only on the
  isolated job network;
- do not log the configuration with a generic serializer; StateKnot provides a
  redacted `Debug` implementation and no public URL accessor;
- close `PostgresStore` during joined shutdown so the pool cannot outlive the
  process role that owns it.

## Concurrent journal qualification

Run the same mandatory profile against separate disposable PostgreSQL 16 and
17 databases. The test applies migrations, so use dedicated test databases:

```console
STATEKNOT_TEST_DATABASE_URL=postgres://postgres:test-password@127.0.0.1:5432/stateknot_test \
STATEKNOT_REQUIRE_POSTGRES_TESTS=1 \
cargo test -p stateknot-store-postgres --test postgres \
  concurrent_appenders_converge_to_one_contiguous_history --locked -- --exact
```

The profile synchronizes 100 application appenders on one Run. It freezes each
event intent and lifecycle projection before contention; one writer commits
Pending → Active while the other 99 preserve the current lifecycle. Every
writer has at most 1,024 exact-head retries, and the joined concurrent phase has
a 60-second test bound. The test owns its tasks through `JoinSet`, which aborts
unfinished tasks on failure.

Assertions match all 100 returned records to their stored event IDs, original
intents, tenant/Run, contiguous sequences and complete predecessor digest chain.
The projected Run head must equal the final event, and its complete lifecycle
must equal the independently computed Active state. Original requests are
retried during contention and after all commits; all return the identical event
without appending again. Substituting the Start event's projection fails with
`ProjectionIntentConflict`, and the final history and lifecycle remain unchanged.

This supplies the bounded RFC-0003 P4 journal concurrency evidence. The test
uses the bounded 48-connection fixture pool; 100 concurrent application
appenders do not mean 100 concurrent locked database transactions. It does not
qualify reference-topology throughput, fencing trials, failover or soak; those
remain R6 requirements. Missing test database configuration is a hard failure
when `STATEKNOT_REQUIRE_POSTGRES_TESTS=1`.

## Activation when the commit response is lost

Use an isolated PostgreSQL 16 or 17 database. Set `STATEKNOT_TEST_DATABASE_URL`
to its loopback TCP endpoint. This [test](../crates/stateknot-runtime/tests/postgres/journal_activation.rs)
uses the Runtime suite's existing single-connection test proxy. Do not
use a production database or production credentials.

```sh
STATEKNOT_REQUIRE_POSTGRES_TESTS=1 cargo test --locked -p stateknot-runtime \
  --test postgres -- --exact journal_activation::activation_recovers_the_original_event_after_commit_response_loss \
  --nocapture --test-threads=1
```

Expect one passing test and four `JOURNAL_ACTIVATION_RECOVERY` records.
Each cut runs once with a plain append and once with two Outbox deliveries.
The writer sees a commit error in every case. Recovery opens a new pool
and reuses the same event ID, empty head expectation, Pending to Active
transition and delivery intents.

| Cut | State before retry | Required outcome |
| --- | --- | --- |
| `BeforeCommit` | The proxy never forwards COMMIT. Only the original Run row remains. The journal and delivery set are empty. | `Committed` with sequence 1 and the exact delivery set |
| `CommitResponse` | PostgreSQL confirmed COMMIT to the proxy. The original event and all requested deliveries are present. | `Idempotent` with the complete original event and deliveries |

The test compares the lifecycle bytes, head, delivery IDs and origin
bindings, then replays the request. It never dispatches a notification.
It checks the stored rows and their `xmin` values during this short test
to detect redundant writes. Recovery uses the public Store API. The test
does not establish failover or cross-cluster durability.

## Atomic outbox enqueue under writer loss

Use a disposable PostgreSQL 16 or 17 database with migration and test DDL
permissions. Set `STATEKNOT_TEST_DATABASE_URL` to that database. This
[test](../crates/stateknot-store-postgres/tests/postgres/append_interruption.rs)
installs short-lived row triggers scoped to a fresh Run. Each trigger terminates
only the database backend executing the test append.

```sh
STATEKNOT_REQUIRE_POSTGRES_TESTS=1 cargo test --locked -p stateknot-store-postgres \
  --test postgres -- migrations_admission_projection_idempotency_and_pages \
  outbox_destination_and_atomic_enqueue_are_fail_closed_and_idempotent \
  --exact --nocapture --test-threads=1
```

Expect both tests to pass. The first emits five `PROJECTION_WRITER_LOSS`
records, before and after inserting the event, before and after updating
the Run and during deferred commit checks. The update triggers fire only for
Active revision 1 with sequence 1 and the original event ID in the same row.
Each interruption must report `57P01` at the expected operation and preserve
the entire Pending row and empty journal. Retry and replay with the original
ID check the full event, lifecycle bytes and journal head. This test does
not drop a network reply after a successful commit.

The second emits nine `OUTBOX_WRITER_LOSS` records. Interruptions
occur before and after the journal insert, each of two delivery inserts and
the Run head update, then once during deferred commit checks. Each must report
SQLSTATE `57P01` at the expected Store operation and preserve the entire Run
row with no events or deliveries. Retrying the same IDs must commit one event
and two deliveries. Replaying the request must return the identical records.
This covers rollback and local idempotency. A receiver still needs to deduplicate
external delivery attempts.
