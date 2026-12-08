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

## Applying schema 41 for Run retention

Validate a populated deployment backup and drain all writers before upgrading.
With the schema 41 provider, run `PostgresStore::migrate_database` using
the dedicated migration credential. This applies pending migrations, including
40 on older databases. Apply and audit the matching runtime role profile. If Run retention
operations are enabled, apply and audit the separate operator profile as well.
Before resuming traffic, connect with the runtime credential and verify the
retirement check for a known visible Run. Include the retention tables and
submission mappings in subsequent backups. See the
[Run retention operator guide](postgresql-roles.md#run-retention-operator) and
[retirement RFC](rfcs/0028-run-retention-and-legal-hold.md).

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
