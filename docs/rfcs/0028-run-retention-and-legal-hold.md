<!--
Copyright 2026 StateKnot contributors
SPDX-License-Identifier: Apache-2.0
-->

# RFC-0028 — Run retention policy, legal hold and logical retirement

- Status: Draft
- Authors: StateKnot contributors
- Created: 2026-12-08
- Related: [RFC-0003](0003-postgresql-durability-recovery-and-migration.md), [RFC-0004](0004-durable-child-runs.md), [R2](../production-milestones-2026-10-08.zh-CN.md#r2-持久数据生命周期)

## Decision

Schema 40 adds a tenant Run retention policy, individually releasable Run legal
holds, and an immutable Run retirement marker. Trusted operators use four
PostgreSQL functions. The marker records eligibility against the original Run,
terminal lifecycle revision, exact journal head and applied policy revision.
The Run, its Agent submission mapping, and all replay and audit evidence remain
authoritative. Schema 42 adds an immutable receipt for an archive whose exact
object bytes were verified and restored against the retired Run's source
snapshot.

## Operator contract

Provision a dedicated trusted LOGIN with the exact function grants in the
[role profile](../postgresql-roles.md). This credential authorizes retention
operations across the tenants governed by that deployment. Use the deployment's
authenticated operator workflow to select the tenant and Run before invoking
SQL. In the records, actor identity is the database session's authenticated
`session_user` and time comes from PostgreSQL.

| Function | Inputs in order | Durable outcome |
| --- | --- | --- |
| `put_run_retention_policy` | Tenant, operation UUID, expected revision, minimum terminal age in seconds | Appends the next policy revision. Revision zero expects no prior policy. A SQL `NULL` age disables eligibility |
| `place_run_legal_hold` | Tenant, Run, hold UUID | Records a distinct hold for that Run |
| `release_run_legal_hold` | Tenant, Run, hold UUID, release UUID | Releases only that named hold |
| `retire_run` | Tenant, Run, operation UUID, expected policy revision | Records the exact eligible terminal boundary once |

These functions use the database's READ COMMITTED isolation level. A stronger
fixed snapshot can predate a hold or policy revision even after waiting for the
tenant lock. Operations acquire the tenant mutation lock and then the exact
tenant/Run row lock when Run evidence is required. The original Run owns its
terminal data. A prior hold committed under the same authority prevents marking
until every active hold is released. A new hold on a marked, retained Run still
protects the data against later destructive operations.

An enabled policy measures age from the verified terminal lifecycle change using
the database clock. Only eligible standalone terminal Runs enter this first
retirement path. The transaction checks the journal anchor, lease and quarantine
state, unresolved effects, undelivered outbox work, and live ownership
dependencies before writing the marker. The result records the conditions at
that transaction boundary. A later trusted append or change in a hold is relevant
to any future decision to archive or remove data.

The same operation and same inputs recover the original committed row after a
lost acknowledgement. Operation UUIDv7 values are scoped to the tenant across the retention and
archive receipt ledgers. A conflicting reuse fails. A stale policy revision fails before a new
marker or policy revision can be committed. The exact replay path returns the
committed receipt even after a policy change. SQL state `22023` identifies invalid
inputs or isolation, `40001` a stale policy comparison, `23505` conflicting
operation reuse, `55000` an unmet eligibility or hold precondition, and
`P0002` missing Run authority.

## Visibility and archival

Schema 41 exposes a Boolean retirement check to the trusted runtime. The
application authorizes access first. Run status, recovery by submission key
and activity pages check the marker in the same database snapshot as their
reads. New stream connections and periodic polling use the same activity
read. A read whose snapshot predates retirement may return that snapshot.

After retirement, requests through the Agent service for the Run, its activity
or its original submission key receive the standard not-found response. A
submission retry resolves its original mapping before interpreting the request
intent. An existing retired mapping stays reserved and cannot create a second
Run. Trusted replay, archival verification and audit use the retained original
facts.

The trusted backup job can observe a retired Run at its original marker
and export that same PostgreSQL snapshot for logical backup. A separate Store
can verify the source evidence on a same-major isolated restore. This profile
checks root Checkpoint lineage and the database records needed to validate
the Run's exact Journal and retention state. Whole-database archives require
operator authorization, integrity protection, and a storage policy for the
entire database. [Backup and restore procedure](../postgresql-configuration.md#verify-a-postgresql-backup-against-a-retired-run)

The initial immutable storage profile uses a general-purpose S3 bucket in the
commercial AWS partition, a configured bucket owner, and a concrete regional
SSE-KMS key ARN. An authenticated manifest supplies the exact key, non-null
VersionId, length, and SHA-256. An independent read-only STS session signs a GET
for that version and binds the bucket owner. Verification requires the full
response and exact metadata, independently hashes the bounded byte stream, and
checks the fixed COMPLIANCE retention deadline against the configured minimum
and synchronized UTC. Invalid metadata, content, an active event hold, or
inadequate retention fails verification. Signed URLs and credentials stay
inside the verifier. Qualify this profile on an existing locked historical
version in AWS whose key has a different current version, with positive and
negative checks under the independent role.
[Archive verification procedure](../artifact-storage.md#verify-an-immutable-backup-object-on-amazon-s3)

The recovery path stages the archive body in a private temporary file during
the same versioned read. It exposes the rewound file handle only after
successful full verification. Send that handle to native `pg_restore` as
standard input in a fresh same-major isolated database. The authenticated
manifest binds the native custom-format dump and the source
`RetiredRunBackupEvidence`. Verify that evidence in the same target database
after `pg_restore` succeeds. The PostgreSQL 16/17 CI fixture uses a controlled
HTTP response and native dump/restore clients. Live qualification must
exercise the same flow from an existing locked AWS object.

A separate archive-writer LOGIN attests to the successful verification and
same-major, exact-schema restore. The receipt binds separate SHA-256 hashes of
the authenticated original manifest and source evidence bytes to the observed
S3 version and timestamps. The source authority digest is the original 32-byte
digest carried by the verified backup evidence. The writer uses
`record_run_archive` in READ COMMITTED after successful native restore and Store
verification. The transaction locks the tenant and then the Run. It recomputes
the source authority digest under those locks, including the bounded legal hold
history, compares the exact retirement and Journal head, and checks the latest
policy, active holds and unresolved dependencies. The database clock checks
the retained object's minimum deadline again at receipt time. The receipt
records the policy revision used for that decision and the database actor.

Retain the UUIDv7 operation ID and submitted proof for the authenticated job.
After a lost acknowledgement, `get_run_archive_receipt` returns the original
row by tenant and operation ID. Exact replay of a recorded request also returns
that row. Conflicting reuse fails. A receipt records a completed archival
observation for the Run. Any future purge requires independent authorization.
[Receipt procedure](../artifact-storage.md#record-the-archive-receipt)

The optional Artifact recovery profile records the retired Run's registered
provenance and transitive same-tenant parent set in the same snapshot as the
native dump. One limit covers unique artifacts across the roots and parents.
The restored Store rechecks the Run and registry in one read transaction. The authenticated
manifest binds the dump and inventory to exact retained S3 object versions. An
independent reader checks all bindings and their total budget before issuing
versioned reads. The initial profile covers zero-length bodies and deduplicates
shared parents. Registry records added after the snapshot are outside this
observation. Application-level references, other Runs' uses, and live deletion
eligibility require separate evidence. This profile adds no SQL migration.
[Artifact recovery procedure](../artifact-storage.md#verify-artifacts-from-the-restored-inventory)

## Managed Artifact publication

Schema 43 reserves a publication on the versioned backend before writing its
final object. The reservation binds the tenant, logical Artifact, causative Run
and Journal event, registration and canonical reference digests, namespace and
a UUIDv7 generation. The final key is unique to that generation. PostgreSQL
serializes reservations and registry writes on the same tenant lock. Sample
the database clock under that lock. An exact pending retry reuses the reserved
key until its one-hour deadline, and an exact committed retry verifies the
stored locator. An expired generation is retired when an exact replacement is
reserved. Its key remains in the ledger.

The trusted producer issues a conditional create outside the transaction and
verifies the returned physical version and the complete bytes. PostgreSQL
rejects unmanaged or stale v2 registrations and legacy registrations that
conflict with a managed claim. It records the observed VersionId only after a
successful registry insert in the same transaction as lineage. Runtime has
permission to reserve through its function. Registry triggers own ledger
updates. Deployments opting into managed publication require a versioned
backend that supports exact reads.

A delayed provider write can create an object for a retired generation. A
collector must enumerate exact versions against the durable generation and
independently verify legal holds, references, provider identity, and deletion
authority. The publication deadline controls registration eligibility.
[AWS conditional write behavior](https://docs.aws.amazon.com/AmazonS3/latest/userguide/conditional-writes.html) ·
[AWS exact-version deletion](https://docs.aws.amazon.com/AmazonS3/latest/userguide/DeletingObjectVersions.html)

Before any physical deletion, verify an immutable archive and the retained
journal boundary, drain the dependent outbox, confirm referenced objects and
check the latest policy and holds under the same authority. A purge requires a
separate bounded, resumable, idempotent transaction contract. Artifact GC must
also validate shared references and in-flight object publication. Any destructive operation must verify all of those conditions independently.

## Typed Artifact reference receipts

Migration 44 records the typed Artifact references alongside their exact
retained owner in the same PostgreSQL transaction. Covered owners are Agent
admission instructions, a Model request including its transcript and successful
prior Tool outcomes, a committed Model response, a committed or reconciled Tool
result, and the Agent result of a successful Run. Copies of a successful Run's
terminal payload share the Run's lifecycle receipt. Artifact registry lineage
keeps its existing same-tenant foreign keys and reverse index.

The owner key records its tenant, Run, kind, identity and revision. PostgreSQL
checks its digest against the source record. Each pin stores the declared target
tenant and Artifact ID plus the SHA-256 of the complete canonical reference.
Duplicate exact references collapse within one owner. Independent owners retain
their own pins, and distinct reference digests remain separate. Typed Model
inputs and results can preserve references with no registry row and references
whose declared tenant differs from the owner. Registration and resolution still
require their existing storage and authorization checks. The trusted runtime
supplies the typed projection and can invoke the recorder. The exact same
receipt can be retried. A conflicting digest or pin set fails the transaction.

A zero-pin receipt proves only that its covered typed fields contain no Artifact
reference. SQL writes that bypass the Store and pre-upgrade rows without a
receipt remain uncovered. Journal, Checkpoint and application-defined JSON
payloads, extensions and provider replay remain opaque. A future collector must
account for every retained owner and lineage link, establish how opaque
payloads and historical records are covered, and serialize eligibility with
new reference and publication writes. Before deleting a target, resolve each
relevant pin against the registry and verify its lineage. An unregistered
target or a mismatched reference digest leaves that lineage unverified. A
receipt grants no purging authority.
[Scope and acceptance](https://github.com/StateKnot/StateKnot/issues/218)

### Historical typed reference backfill

A trusted maintenance job can reconstruct schema 44 receipts for any authorized
retained Run using the same canonical decoders and recorder as normal Store
writes. Each transaction takes the existing Run row lock, verifies at most
16 sources and looks up one additional key to determine whether to continue.
The durable bytes, direct anchors and redundant metadata must match. An invalid source or conflicting receipt aborts
the page. Exact retries reuse the complete existing receipt.

The continuation identifies the tenant, Run, journal boundary and visited
source. A stale or crossed continuation is refused. Persist it after the page
commits and restart from the beginning when the journal moves. Normal schema 44
writes still record source and receipt together. Neither page completion nor a
caller-supplied cursor is a tenant-wide completeness certificate. Any future
collector must independently account for all retained owners, application
payloads, legal holds and storage authority.
[Scope and validation](https://github.com/StateKnot/StateKnot/issues/220)

## Durable Artifact archive proof

Schema 45 adds one immutable receipt for the Artifact portion of a verified Run
archive. It binds the parent archive operation and the same authenticated
manifest and backup evidence. The isolated restore must verify the inventory
before the archive writer can submit the independent evidence from exact locked
S3 versions. The receipt stores the exact version bindings, content and
registration digests, and the earliest observed Artifact retention deadline.
An explicitly empty inventory has no Artifact deadline of its own.

The recorder runs in one read-committed transaction. It locks retention for
the tenant, then publication, then the Run. Registry registrations and direct
parent inserts share the publication lock. The recorder checks that the source
still matches the exact retired Run, archive policy, legal-hold history and
registry closure. It bounds the check to 4,096 Artifacts, 32 parents per Artifact,
64 MiB of source reference metadata and 4,096 hold records. A late root or a
changed registration or lineage fails the write. Exact replay returns the
original historical proof, including after a later change. Any use during
physical cleanup must independently recheck the current authority and retention.
[Scope and acceptance](https://github.com/StateKnot/StateKnot/issues/222)

## Sweep expired managed Artifact publications

Schema 46 lets a dedicated PostgreSQL sweep credential retire expired,
uncommitted publication generations even when no producer retries. Use
`retire_expired_artifact_publications(tenant, namespace, limit)` in READ
COMMITTED. Under the publication tenant lock it samples the database clock
and marks at most 64 eligible rows at the requested scope. It returns only
the rows marked by that call. Current reservations before expiry and committed
generations remain available to the producer.

An exact retry reuses an unexpired current reservation. After retirement the
same logical identity, registration key and intent reserve a fresh generation
and physical key. History protects these bindings against conflicting managed
or legacy writes. The saved key of a retired generation stays in the ledger
and cannot be used to register that generation.

Use `list_retired_artifact_publications(tenant, namespace, after_retired_at,
after_artifact, after_generation, limit)` in READ COMMITTED to read a bounded
page in ascending order of `(retired_at, artifact_id, generation)`. Supply
three NULL cursor arguments to start. A continuation must match an existing
row in the same tenant and storage namespace. Save the last processed tuple
after processing the page. On an empty page, schedule a new sweep from the
start. After a lost retirement acknowledgement, enumerate durable retired rows
to recover the observed state.

The sweep credential authorizes these database operations. A delayed provider
write can create another version at a retired key, so a listing or an empty
sweep records only what was observed at that time. Before authorizing physical
cleanup, independently check current retention policy, legal holds, references,
archive evidence, and provider identity and deletion permissions. Bind any
authorized action to its exact provider version.
[Operator procedure](../artifact-storage.md#sweep-expired-managed-publications) ·
[Scope and acceptance](https://github.com/StateKnot/StateKnot/issues/224)

### Observe versions of a retired publication

Use a separate native AWS STS session to inspect the configured bucket for one
retired schema 46 generation. Bind the storage namespace, exact managed key,
native region and expected bucket owner. The managed key embeds the tenant
digest, logical Artifact ID and generation. The inspector checks all three
against the selected PostgreSQL row before sending a request.

``ListObjectVersions`` uses the managed key as a signed prefix. Each response
page accepts at most 64 provider rows and 512 KiB of XML. The returned entries
are concrete object versions whose decoded keys match the exact managed key.
A continuation carries both S3 markers and is scoped to the publication and
its configured storage binding. Complete each bounded sweep by saving the next
cursor after processing the preceding page. Restart later from the beginning
to find a delayed write.

An exact-version observation uses signed HEAD and, on an ambiguous 404, a
bounded Range GET for the same VersionId. Treat only an explicit native
``NoSuchVersion`` as evidence of absence for that version at the observation
time. Permission failures, malformed responses, delete markers and ambiguous
errors leave the observation unresolved. A separate authorization rechecks
retention and references before any physical cleanup.
[Inspector procedure](../artifact-storage.md#inspect-retired-publication-versions-on-amazon-s3) ·
[AWS version listing](https://docs.aws.amazon.com/AmazonS3/latest/API/API_ListObjectVersions.html) ·
[AWS exact-version reads](https://docs.aws.amazon.com/AmazonS3/latest/API/API_GetObject.html)
[Scope and acceptance](https://github.com/StateKnot/StateKnot/issues/226)

### Original versions under a legal hold

A legal hold covers every original version within the Run, including retired
publications whose verified bytes exist in the archive or the replacement.
Physical cleanup requires a provider-enforced guarantee that even an in-flight
delete cannot subsequently remove a covered version. Native S3 physical
cleanup is disabled pending that qualification. Database authorization, a
client timeout and checksums alone cannot establish that guarantee.

A new tenant policy revision, including emergency disable, applies at commit.
Any previously dispatched request with an unknown outcome remains independently
reconcilable. An old revision cannot authorize a resend. Legal hold placement
records the operator's protection requirement. A pending historical dispatch
must be disclosed and investigated before confirming physical preservation.
[Reconciliation procedure](../artifact-storage.md#reconcile-an-outstanding-cleanup-operation)

## Migration and validation

Migration 40 adds the retention tables and operator functions. Migration 41
adds the runtime visibility function. Migration 42 adds the receipt table,
recorder and exact receipt lookup. Migration 43 adds the Artifact publication
ledger, reservation function and registry triggers. Migration 44 adds the
protected owner and pin tables with their source-checking recorder. Migration
45 adds the durable Artifact archive receipt and the lineage write fence.
Migration 46 adds the bounded retirement and discovery functions for managed
publication generations. Migration 47 preserves historical exact-version dispatch
records and independent absence observations. Restore and validate a populated backup before the
maintenance window, drain all earlier writers,
then apply the migrations and matching ACL profiles with the dedicated schema
owner. Keep schema 39 backups and binaries for pre-write rollback. After schema
40 writes begin, use a forward repair or a restore procedure that preserves those
new decisions. Do not roll back by editing the migration ledger.

Qualify PostgreSQL 16 and 17 against the immutable source. Exercise a populated
schema 39 upgrade, exact policy and hold races, multiple overlapping holds,
cross-tenant key mismatch, an active Run refusal, and a lost-ack replay with the
same operation ID. Verify the runtime and reservation cleanup credentials
cannot use these commands. Verify that the dedicated operator can invoke the
four functions and has no direct retention-table or core-ledger mutation
grants. Qualify application visibility against the same migration and role
profile, including submission retry and activity streaming. Qualify the
schema 42 receipt on a populated schema 41 upgrade and the PostgreSQL 16 and 17
restore path, including a stale source rejection and exact receipt recovery.
Qualify managed Artifact publication on a populated schema 42 upgrade with
concurrent exact reservations, expiry and generation replacement, old writer
refusal, legacy replay and exact-version object verification.
Qualify migration 44 against a populated schema 43 upgrade. Verify positive and
empty typed projections through the Store, exact replay, rejection of conflicting
receipts and atomic rollback. Audit runtime execution and independent backup
reads while rejecting direct writes to the receipt tables.
Qualify migration 45 on a populated schema 44 upgrade. Verify same-manifest
binding, independent archived version reads, exact receipt replay, source
drift refusal and the archive writer's effective grants on both server majors.
Qualify migration 46 on a populated schema 45 upgrade on both server majors.
Test expired, still-current and committed generations, producer and sweep
interleavings, historical identity conflicts, exact cursor scope, bounded
pages, lost-ack discovery and the sweep credential's effective permissions.
Qualify migration 47 on both server majors with a populated schema 46 upgrade.
Restore outstanding requests, including several operations on the same version.
Verify that a hold and a new policy revision can commit during an unresolved
request, that new dispatch and replay are refused, and that an independent
observer can resume after a settled cursor and record exact-version absence.
Qualify native S3 publication inspection against an approved live bucket.
Verify a paginated retired key, explicit old-version reads when a different
version is current, a late write after an empty sweep, and missing-version,
owner-mismatch and permission-denial responses.
Qualify the complete archive and receipt path on live AWS with the approved
locked object and independent reader. R2 exit also requires reference-aware
bounded GC, crash recovery, backup compatibility and growth evidence.
