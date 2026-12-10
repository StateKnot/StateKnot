<!-- Copyright 2026 StateKnot contributors; SPDX-License-Identifier: Apache-2.0 -->

# Trusted PostgreSQL server roles

[简体中文](postgresql-roles.zh-CN.md)

`trusted-server-roles-v1` is an executable least-privilege deployment profile for
the **trusted server-side** PostgreSQL 16/17 provider at schema 47. It separates
migration, application runtime and fairness-reservation retention credentials.
Migration38 extends the complete frame-closure guard with the separately versioned
published, unconsumed Join stop proof. Migration39 records which terminal Tool
revisions a failed Node attempt charged and binds those charges to the failure
event. Schema 40 adds three Run retention metadata tables to the exact inventory of
57 relations. The original Runtime and reservation-retention credentials keep
their existing scope on the 54 execution relations. Schema 41 lets the runtime
check a Run's retirement via a Boolean function within its read snapshot.
Schema 42 adds the immutable archive receipt ledger and two functions for a
dedicated archive writer. Schema 43 adds a protected Artifact publication ledger.
The runtime can execute the reservation function. The owner-controlled triggers
validate and finalize managed registrations. The profile denies all direct
ledger privileges to restricted credentials. An independent backup LOGIN can
receive read-only access without a grant option. Schema 44 records typed
Artifact references with their retained sources. The runtime can invoke
`stateknot.record_artifact_references` and has no direct receipt-table grants.
The independent database backup LOGIN needs SELECT on both receipt tables
without a grant option. See the [Artifact guide](artifact-storage.md#typed-artifact-references).
For effect-free remote computation, the separate
[MCP compute Worker profile](mcp-compute-worker.md) transmits no database
credentials and retains the Driver in the trusted host.

It is not an untrusted-worker or tenant SQL security boundary: runtime still
has cross-tenant reads and control-plane projection writes. Do not distribute
any of these credentials to users, Tools, plugins or remote workers. RFC-0003's
worker-only procedure/service boundary and RFC-0004's full child qualification
remain release gates.

## Privilege contract

| Principal | Allowed | Not allowed |
|---|---|---|
| Migration owner | Own the dedicated database, schema, tables and functions; explicit migrations and transactional profile apply/audit | Superuser, role administration, replication or RLS bypass in this profile; credentials in the runtime process |
| Runtime | CONNECT; schema USAGE; read migration metadata; SELECT/INSERT on the exact 54 execution tables; UPDATE only enumerated mutable projection columns; execute the UUID and Run retirement checks | DDL, temporary objects, DELETE/TRUNCATE, updating immutable evidence/identity columns, migration metadata writes, grant options, owner membership, disabling triggers |
| Retention | Read migration metadata; SELECT/DELETE on fairness reservations; UPDATE on that table's `reservation_id` only, required by PostgreSQL's row-lock permission check | Runtime writes, journal/checkpoint reads or mutation, shard-policy/cursor mutation, DDL or migration |

The retention identity is a **trusted destructive-maintenance account**.
PostgreSQL requires UPDATE privilege on at least one column for `FOR UPDATE
SKIP LOCKED`; that column grant can also be used for an actual ID update. This
principal can issue raw reservation deletes/ID updates, not just age-bounded
deletes. Only the existing `prune_scheduler_fairness_reservations` API enforces
the database-clock cutoff, one-hour minimum and bounded batch. Never expose its
credentials or raw SQL to tenants, and do not advertise SQL-enforced retention
windows. Other immutable ledgers receive no such UPDATE/DELETE grant.

Two redundant immutable-record locks were removed from node-attempt reads:
their callers already serialize starts, completions and Join registration with
the Run row lock. Submission mappings likewise use their existing transaction
advisory key lock, followed by the Run lock; no mapping UPDATE privilege is
needed. Fencing, journal compare-and-swap, unique constraints and lock order are
unchanged. The profile tests actual 24-way completion and submission races.

## Provision and apply

Use a **dedicated database and migration owner**, not a shared application's
database. The profile revokes PUBLIC CREATE/TEMPORARY on that database and
PUBLIC access to `public`/`stateknot`, their framework tables and functions. It
also changes this owner's default privileges in the current database. Other
applications must not depend on those grants. It does not change `pg_hba.conf`,
network rules, role passwords, global role attributes or object ownership.

Have your database administrator provision three distinct standalone LOGIN
roles, with NOSUPERUSER, NOCREATEDB, NOCREATEROLE, NOREPLICATION and NOBYPASSRLS.
The runtime/retention roles must have **no role memberships in either direction**,
including SET-only or administrative membership; NOINHERIT alone is not enough.
Role-group deployments do not qualify. Assign the database to the migration
role, create all framework objects through that same role, and provision
authentication through your secret manager or interactive `psql \password`.
Do not put passwords in versioned SQL, command-line URLs or logs. Managed
database products with mandatory role memberships must supply a separately
reviewed profile; this one rejects them rather than guessing their trust model.

1. Run the pinned binary's `PostgresStore::migrate_database` with the migration
   credential. It performs checksum-pinned migration and closes its DDL pool.
2. Configure libpq service `stateknot_migration` with the correct database,
   migration user, CA and `sslmode=verify-full`; use a restricted passfile or
   secret-managed authentication. Review the [SQL allowlist](../crates/stateknot-store-postgres/ops/trusted-role-profile.sql).
3. From the repository root, apply the reviewed profile:

```sh
PGSERVICE=stateknot_migration psql -X --no-password \
  --set=runtime_role=sk_runtime --set=retention_role=sk_retention --set=apply=true \
  --file=crates/stateknot-store-postgres/ops/trusted-role-profile.psql
```

Replace the role names with your provisioned identities. The wrapper quotes
them as SQL literals; dynamic identifiers in the profile use `%I`. Run it as
the **non-superuser migration owner**, not as a bootstrap administrator. Wrong
ownership, missing roles, unexpected tables/schema versions, elevated role
attributes, memberships and grant drift fail closed. An existing database
owned by another identity requires a separately reviewed ownership transition;
the script does not perform REASSIGN OWNED or broad cluster repair.

Apply explicitly revokes stale table **and column** grants, restores the exact
allowlist, then checks effective privileges before COMMIT. A post-grant failure
rolls everything back. The runtime role can call the owner-controlled
`stateknot.run_is_retired(text, uuid)` function, which reads a Boolean for the
exact tenant and Run. Only the operator profile grants access to retention
metadata and mutation routines. The transaction has a 5-second lock and 30-second statement
timeout: investigate contention and retry the whole deployment step if it fails.

4. Audit without changing ACLs using the same command with `--set=apply=false`.
   This checks effective table/column/function/schema/database privileges,
   grant options, dangerous replication settings, memberships and both global
   and schema-local defaults. Treat nonzero exit as a rollout blocker.
5. Connect the application via `PostgresStore::connect` using only the runtime
   credential and default VerifyFull transport. Run the retention job in a
   separate process/pool with only its credential. `connect` verifies the exact
   schema, **not this ACL profile**: invoke the deployment audit before rollout
   and after every administrative privilege change.

## Upgrades, rotation and incident handling

- New tables/functions receive no automatic runtime privilege. Additional columns
  on existing tables inherit table-level SELECT/INSERT, but never UPDATE. New
  migrations require a reviewed version-specific allowlist, migration, apply,
  audit and functional smoke tests before the new application starts. This
  profile checks schema 47; migration checksums are checked by the pinned provider.
- Reapplication is idempotent and is tested against populated durable histories.
  A read-only audit detects drift without silently fixing it; apply is a
  deliberate administrative change. Unrelated schema privilege drift is rejected
  and rolled back, not broadly revoked.
- Rotate passwords/certificates for each identity independently through the
  secret manager and drain/recreate its pools. For blue/green identities, review
  a dedicated grant/retirement change; the script does not discover or revoke
  forgotten historical identities automatically.
- A database owner/admin can bypass or change ACLs and data. ACL checks are not
  tamper-proof protection against a compromised DBA. Audit privileged sessions,
  restrict network access, encrypt backups, test restore/failover, and retain
  source-bound evidence. Do not repair drift by granting ALL to the runtime.

## Run retention operator

Provision a fourth standalone LOGIN for tenant retention operations. Run the
regular trusted role apply first. Then apply and audit the operator profile as
the same migration owner.

```sh
psql 'service=stateknot-migration' \
  --set=runtime_role=stateknot_runtime \
  --set=retention_role=stateknot_retention \
  --set=operator_role=stateknot_run_retention \
  --set=apply=true \
  --file=crates/stateknot-store-postgres/ops/run-retention-operator.psql
```

Use `apply=false` to audit the configured grants. The operator can read the three
retention metadata tables and call the four authorized routines. Only the
routines can write the metadata. The deployment's authenticated operator
workflow selects the tenant and Run. Use UUIDv7 operation IDs minted and retained
by that workflow. Interlock each operation against the latest tenant revision
where the routine accepts it.

```sql
SELECT revision, terminal_age_seconds
FROM stateknot.run_retention_policies WHERE tenant_id = :'tenant'
ORDER BY revision DESC LIMIT 1;

SELECT * FROM stateknot.put_run_retention_policy(:'tenant', :'operation'::uuid, 0, 2592000);
SELECT * FROM stateknot.place_run_legal_hold(:'tenant', :'run'::uuid, :'hold'::uuid);
SELECT * FROM stateknot.release_run_legal_hold(:'tenant', :'run'::uuid, :'hold'::uuid, :'release'::uuid);
SELECT * FROM stateknot.retire_run(:'tenant', :'run'::uuid, :'retirement'::uuid, 1);
```

The policy example creates revision 1 with a 30-day terminal age. Supply each
placeholder with `psql --set` through the operator's authenticated connection.
Use READ COMMITTED, and limit explicit transactions to one tenant. Exact
retries reuse the original input and operation ID. See
[RFC-0028](rfcs/0028-run-retention-and-legal-hold.md) for eligibility, conflict
responses, receipt recovery, and the boundary before archival and deletion.

## Run archive writer

Provision a standalone `NOINHERIT` LOGIN for the trusted archive job. After
applying the base profile, use the migration owner to apply the writer profile.
Include the retention operator name when that role has been provisioned.

```sh
PGSERVICE=stateknot_migration psql -X --no-password \
  --set=runtime_role=stateknot_runtime --set=retention_role=stateknot_retention \
  --set=operator_role=stateknot_run_retention \
  --set=archive_writer_role=stateknot_run_archive --set=apply=true \
  --file=crates/stateknot-store-postgres/ops/run-archive-writer.psql
```

Apply the profile and repeat with `apply=false` to audit the effective grants.
The writer can connect and resolve the `stateknot` schema. It can execute
`record_run_archive`, `get_run_archive_receipt`, `record_run_archive_artifacts`
and `get_run_archive_artifact_receipt`. The grant is limited to those
functions. Provision separate credentials for backup reads and the isolated
restore. Use the writer's protected libpq service after completing the
[archive verification and restore procedure](artifact-storage.md#record-the-artifact-archive-proof).

## Artifact publication sweep

Provision a dedicated standalone `NOINHERIT` LOGIN for the sweep. Apply the
base profile first, followed by any optional Run retention and archive writer
profiles. Apply the sweep profile with the migration credential.

```sh
PGSERVICE=stateknot_migration psql -X --no-password \
  --set=runtime_role=stateknot_runtime --set=retention_role=stateknot_retention \
  --set=operator_role=stateknot_run_retention --set=archive_writer_role=stateknot_run_archive \
  --set=artifact_sweep_role=stateknot_artifact_sweep --set=apply=true \
  --file=crates/stateknot-store-postgres/ops/artifact-publication-sweep.psql
```

Supply `operator_role` and `archive_writer_role` only for profiles already
configured. Repeat with `apply=false`. Once the sweep role is configured,
pass its name as `artifact_sweep_role` when applying or auditing the base,
retention operator, or archive writer profile. The sweep audit resolves the
grant against that explicit identity.

The sweep login can connect, use the `stateknot` schema, and execute only
`retire_expired_artifact_publications` and `list_retired_artifact_publications`
among application routines. It receives no table privileges, no usage of the
`public` schema, and no grant options. The trusted deployment must authorize
the tenant and storage namespace for each call. Use the dedicated credential
in the [bounded publication sweep](artifact-storage.md#sweep-expired-managed-publications).
Provider inventory uses its own read-only credential.

## Outstanding Artifact deletion observer

Use a standalone `NOINHERIT` LOGIN whose only maintenance routines are
`get_artifact_publication_delete`, `list_pending_artifact_publication_deletes` and
`record_artifact_publication_absence`. A backup LOGIN may receive read-only
table access without a grant option. To provision the observer with the migration
credential, run the following after the base profile.

```sh
PGSERVICE=stateknot_migration psql -X --no-password \
  --set=runtime_role=stateknot_runtime --set=retention_role=stateknot_retention \
  --set=artifact_reconcile_role=stateknot_artifact_observer --set=apply=true \
  --file=crates/stateknot-store-postgres/ops/artifact-publication-reconciler.psql
```

Pass the names of all other configured optional roles. Repeat with
`apply=false`. Once configured, supply `artifact_reconcile_role` on every
profile application and audit. Use the observer's separate read-only S3 session
to qualify the observation before recording absence.
[Reconciliation procedure](artifact-storage.md#reconcile-an-outstanding-cleanup-operation)

## Executable evidence and limits

The historical schema33 role qualification covered its 52-table profile; see the
[original whole-frame record](qualification/experimental-whole-frames-2026-10-10.md).
Those results do not qualify a later source or schema. The current mandatory
PostgreSQL 16/17 test creates a unique disposable database and six real LOGIN
principals, migrates through the non-superuser owner and connects runtime/retention
with their own credentials (current_user = session_user). Its current definition
checks exact effective ACLs across all 62 framework tables and their columns, SQLSTATE 42501
for forbidden operations, PUBLIC/column/grant-option/default drift, SET-only
membership rejection, atomic apply rollback and denied access to future objects.
It runs original-failure/child cancellation/settlement accounting, Join
publication/consumption/noninitial checkpoint recovery, Agent Service submission,
provider-native model/Tool ledger recovery and isolated bounded retention.
Provider responses are deterministic test fixtures, not live-provider attestations.
The [selected schema37 Store record](qualification/experimental-scoped-join-owner-stop-2026-10-18.md)
identifies its own executed source/cases and remaining gates. A successful Store
owner-stop case or unchanged allowlist does not substitute for an actual current
LOGIN/ACL run or confer complete role/fault/CI/R1 qualification.

The schema38 test definition additionally creates an actual scoped Join owner and
runs a provider-native child through its public AgentLoop using the standalone
runtime LOGIN. It settles and publishes before requesting cancellation, then
checks the v3 closure, original unconsumed publication/owner, complete once-only
usage, terminal confirmation and a fresh owning read under the same credential.
Its current-source role execution is required; the historical schema37 record
does not qualify this new path.

The schema39 role test also uses the runtime LOGIN to charge one Tool, interrupt
a Node attempt after its second Tool reconciles, and recover through a fresh
connection with the same credentials. It checks both Node charges, final Run
usage and denial of direct updates to the persisted charges.

With an isolated loopback administrator URL in `STATEKNOT_TEST_DATABASE_URL`:

```sh
STATEKNOT_REQUIRE_POSTGRES_TESTS=1 cargo test -p stateknot-runtime \
  --test postgres --locked -- \
  --exact child_admission::ownership::failure_close::role_profile::trusted_sql_role_profile_enforces_privileges_and_runs_durable_work \
  --nocapture --test-threads=1
```

The test refuses remote targets, does not change the supplied database's schema
or ACLs, and removes only its generated database/roles on success. On failure,
discard the isolated test container; never run it against a production cluster.
CI retains `trusted-role-profile-postgres-<version>-<run>` for 30 days with one
machine-readable passing record, successful test exit, exact checkout/tree,
Cargo.lock checksum and pinned image/toolchain/environment metadata. Missing
filters/evidence cannot qualify. Existing COMMIT/SIGKILL tests still run separately;
this is not the entire failure matrix under these roles, an RLS boundary, a
worker-only SQL capability, a failover/restore result or a capacity/SLO claim.

PostgreSQL references: [GRANT and additive column privileges](https://www.postgresql.org/docs/17/sql-grant.html),
[default privileges](https://www.postgresql.org/docs/17/sql-alterdefaultprivileges.html),
[effective privilege inspection](https://www.postgresql.org/docs/17/functions-info.html).
