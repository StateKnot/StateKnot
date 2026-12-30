<!--
Copyright 2026 StateKnot contributors
SPDX-License-Identifier: Apache-2.0
-->

# Public core contract examples

Status: implemented source evidence for validation gate 1 of
[RFC-0001](rfcs/0001-core-domain-and-capability-model.md). The RFC remains
Draft and the public API is not stable. The published `0.1.0-alpha.1` remains a
preview; this guide tracks current source evidence rather than release contents.

The four `stateknot-core` examples compile and run without a model-provider SDK,
Tokio, a database, an HTTP server, or a protocol SDK. They exercise the real
bounded constructors and fail-closed validation paths instead of pseudocode.

## Run the evidence

`JournalPayload.data` and `AgentResult.output` decode with the same
`JsonLimits::MAXIMUM` accepted by their constructors. The complete journal
envelope still must fit its 2 MiB ceiling; result provenance and usage checks
still apply. Large accepted values round-trip without a hidden 256 KiB reader
cap. Standalone `BoundedJson` keeps its default 256 KiB profile. The regression
tests also reject oversized complete envelopes and stop on an oversized decoded
string before reading a later malformed field. Canonical bytes and schema pins
are unchanged.

```console
cargo check -p stateknot-core --examples --locked
cargo run -p stateknot-core --example first_agent --locked
cargo run -p stateknot-core --example typed_tool --locked
cargo run -p stateknot-core --example model_stream --locked
cargo run -p stateknot-core --example protocol_adapter --locked
cargo test -p stateknot-core --test dependency_boundary --locked
cargo test -p stateknot-core --test fixture_catalog --locked
cargo test -p stateknot-core --test child_account_upgrade --locked
cargo test -p stateknot-core --test public_type_inventory --locked
cargo test -p stateknot-core --test public_enum_variants --locked
cargo test -p stateknot-core --test canonical_execution_wires --locked
cargo test -p stateknot-core --test canonical_time --locked
PROPTEST_RNG_SEED=20261008 cargo test -p stateknot-core --test canonical_values --test value_properties --test nested_json_properties --test budget_composite_properties --test graph_state_properties --locked
cargo test -p stateknot-core -p stateknot-integrations -p stateknot --doc --locked
cargo test -p stateknot-runtime --test tool_registration --locked
```

CI has a named example-compilation step. The dependency-boundary integration
test also reads locked Cargo metadata and compares every direct normal and
development dependency with a reviewed allowlist. Adding or renaming a direct
dependency, including a target-specific dependency, fails the gate until the
core runtime-neutrality review is updated deliberately.

## Sealed compatibility fixture corpus

The versioned `catalog-v1.json` closes the inventory around all 50 currently
committed Core compatibility fixture documents. Every entry binds the exact file
bytes with SHA-256, including negative vectors that deliberately cannot be RFC
8785 canonicalized. The catalog root separately binds the ordered path, schema,
and content-digest records through a domain-separated RFC 8785 preimage.

The authorization slice freezes complete Tool receipts both with and without a
Skill acting-window binding, plus complete Skill approval, open-request,
acting-window, and revocation records. Executable vectors verify every retained
digest, payload redaction, closed schemas, strict source/duration decoding, and
fail-closed behavior after identity, input, expiry, reason, or digest tampering.

The integration gate rejects an unregistered, missing, reordered, duplicate,
oversized, duplicate-key, path-escaping, schema-conflicting, changed, or
unreferenced fixture. Every catalogued document must still be consumed by an
executable Rust compatibility test; a digest alone is not test coverage.

This makes the existing evidence corpus reviewable and tamper-evident. It
now includes the typed root-export audit below. The catalog count itself is
not a coverage metric; variant combinations, property/fuzz and historical
qualification remain separate gates.

[Draft RFC-0023](rfcs/0023-media-type-input-schema.md) corrects the `MediaType`
input/default schema for the case-insensitive names already accepted and
normalized by the reader. The exact CI reproducer and actual prior-source
artifact schema are retained. The 35 affected nested input pins change
explicitly; all 314 prior output pins and canonical wires remain exact. Use new
immutable input schema/Tool versions and retain the matching old executable
and registry for admitted work and rollback. Final-source qualification and
acceptance remain pending.

### Reading a child budget account across an upgrade

The [upgrade test](../crates/stateknot-core/tests/child_account_upgrade.rs)
reads a reservation and its settlement written by the published
[`stateknot-core 0.1.0-alpha.1`](https://github.com/StateKnot/StateKnot/tree/9f697735b8a0164197bd06697d07d8c63d169b68/crates/stateknot-core).
It pins both canonical byte streams. The reservation already matches
`/children/accounts/1` in `core-admission-transcript-wires-v1.json`.
The [settled snapshot](../crates/stateknot-core/tests/fixtures/core-child-account-alpha-v1.json)
records a failed child. Applying the receipt before or after a restart charges
seven input tokens and 11 micro-USD once. The child's peak fan-out stays local.
Later parent usage can exhaust the remaining USD budget. Even one micro-USD
over the limit stays recorded and blocks admission. The reader rejects
conflicting receipts, unknown account versions and changed usage.

To reproduce the snapshots, extract the published crate into an empty directory
outside any workspace. Check the archive SHA-256 against
`2c262ff26419879425dd7435107c128513e45f6ba763df5ce453605c35b3ac7e`.
Append the [test-only exporter](qualification/child-account-alpha-writer.rs)
to the extracted `src/child_run_budget_tests.rs`. In that copy run
`cargo +1.88.0 test --locked --lib export_account_for_upgrade`.
Compare the SHA-256 of `reserved.json` and `settled.json` with the two constants
in the upgrade test. Both snapshots use account format v1. Database upgrades,
process replacement and other release versions need their own evidence.

### Value-level fixture and property coverage

[`canonical_values.rs`](../crates/stateknot-core/tests/canonical_values.rs) maps
38 public value types to positive and negative frozen vectors. Each positive
vector is decoded, serialized without changing its wire value, canonicalized,
and decoded again from the same RFC 8785 bytes; the digest must remain identical.
The tests use the actual public types, including all 18 macro-generated UUIDv7
identifiers. A source inventory guard fails if a generated identifier is added
without the corresponding typed fixture and property test.

| Public types | Frozen fixture section |
| --- | --- |
| `RunId`, `ThreadId`, `EventId`, `FailureId`, `MessageId`, `ArtifactId`, `AuthorizationReceiptId`, `SkillActivationApprovalId`, `SkillActingWindowId`, `InvocationId`, `InterruptId`, `TimerId`, `DeliveryId`, `DestinationId`, `CheckpointId`, `QuarantineId`, `AttemptId`, `SchedulerReservationId` | `core-identifiers-v1.json`: `uuid_v7` |
| `TenantId`, `SchedulerShardId`, `AgentSubmissionKey` | `core-identifiers-v1.json`: `tenants`, `shards`, `submission_keys` |
| `Version`, `Digest` | `core-scalars-v1.json`: `versions`, `digests` |
| `Timestamp`, `DurationMillis` | `core-time-v2.json`: `timestamps`, `durations_millis` |
| `TokenCount`, `ByteCount`, `ExecutionCount`, `CurrencyCode`, `Money` | `core-accounting-v1.json`: `counts`, `currencies`, `money` |
| `IssuerId`, `SubjectId`, `PrincipalIdentity` | `core-identity-v1.json`: `issuers`, `subjects`, `principal_identities` |
| `SchemaId`, `SchemaReference` | `core-schema-v1.json`: `ids`, `references` |
| `CapabilityName`, `Scope`, `ScopeSet` | `core-authorization-v1.json`: `capability_names`, `scopes`, `scope_sets` |

[`value_properties.rs`](../crates/stateknot-core/tests/value_properties.rs),
[`nested_json_properties.rs`](../crates/stateknot-core/tests/nested_json_properties.rs),
[`budget_composite_properties.rs`](../crates/stateknot-core/tests/budget_composite_properties.rs) and
[`graph_state_properties.rs`](../crates/stateknot-core/tests/graph_state_properties.rs)
supply independent models for the following RFC-0001 item 3 requirements.
Together with the 18 identifier properties, these 44 property tests each run
256 bounded generated cases. CI runs a fixed seed for reproduction; the full
workspace tests also execute the ordinary random-seed run.

| Requirement | Executable model and retained coverage |
| --- | --- |
| Constructor bounds | Identity ASCII/length grammars agree with constructors and Serde; UUID bits retain exact identity and reject every other version and variant class; versions/digests retain all integer/byte values; timestamps retain their full range and reject out-of-range values; durations reject numeric wire forms, overflow and precision loss; currencies require uppercase ASCII. Schema IDs require normalized HTTPS, while issuer identity deliberately preserves exact case. Existing content, descriptor and invocation-limit properties remain in their Core modules. |
| Canonicalization stability | Every listed value preserves wire bytes and digest through canonical decoding. Arbitrary Unicode object keys match an independent UTF-16 sort model, with a fixed supplementary-plane/private-use counterexample to Rust string ordering. Nested arrays/objects with Unicode keys/values and safe integer leaves match a separate recursive canonical-byte model and SHA-256. Existing JSON, graph, checkpoint, barrier and recovery-order properties remain required. |
| Budget arithmetic | All three count types and Money match checked `u64` addition, subtraction and multiplication; cross-currency operations fail. Duration arithmetic matches nonnegative `i64`. Seven composite models independently check all 20 usage fields, 19 finite scalar ceilings, three topology peaks, partial-layer intersections and 16 currency ceilings with `u128` arithmetic and currency maps. They verify accumulation, valid/invalid cumulative residuals, narrowing, deadline equality, direct-plus-child reservations and remaining-capacity deductions. Every generated capacity case also exercises a successful path; a deterministic matrix rejects overflow in each cumulative field/currency and a seventeenth currency. Existing `budget.rs`, `budget_reservation_tests.rs` and `child_run_budget_tests.rs` retain their narrower properties and settlement checks. |
| Delegation intersection | Caller, grant and policy scopes match the three-way bit-set intersection, remain associative and cannot widen any participant. The existing two-party commutativity/idempotence model remains required. |
| Extension limits | Complete-map bytes, per-key bytes and entry count accept the exact boundary and reject a one-unit narrowing; duplicate entries fail. Independent nested-tree accounting checks compact bytes, depth, container entries, value nodes excluding keys, decoded string bytes and decoded key bytes. Both raw/materialized constructors agree with narrowed profiles; exact limits pass, one-unit tightenings fail, and trailing whitespace hits the raw byte gate. Opaque/schema-bound extension construction and restriction enforce the same per-value limits on previously wider values. The existing insertion-order/accounting property and deterministic hard-limit tests remain required. |

### Child settlement and recovery

The additional [child account model](../crates/stateknot-core/src/child_run_budget_tests.rs)
checks zero, one and two settlements. Each sibling reserves a quarter of capacity.
After each canonical reload, independent counters check direct usage, terminal
charges, input tokens and remaining USD and CNY capacity in the generated
settlement order. Pending reservations consume capacity. Only actual charges
count as spend. Known overruns survive and replay cannot double-charge.
Database transactions and process recovery require separate tests.

This model lives in the Core library test suite. The Quality job runs it
separately with the seed below and checks that the named test actually passed.
The full workspace run also exercises it with a random seed.

```sh
PROPTEST_RNG_SEED=20261008 cargo test --locked -p stateknot-core --lib -- \
  child_run_admission::tests::budget_account::sibling_account_recovers_spend_and_capacity_at_each_settlement --exact
```

### Domain values in the three qualification scenarios

This maps RFC-0001 item 8 to the [scenario workflows](scenarios/README.md).
Each application payload needs a pinned `SchemaReference` and a bounded value.
A successful decode alone grants no authority.

| Workflow | Domain values and binding | What remains outside Core |
| --- | --- | --- |
| GS-001 submission and SSE | `TenantId`, `AgentSubmissionKey` and `AgentAdmissionIntent` identify the request. `AgentAdmissionAuthority` records the principal, scopes, policy identity, digest and evidence. `JournalHead` binds event position and digest to a Run. | The host verifies the issuer, isolates tenants and authorizes each operation, including replay. The SSE cursor belongs to the transport. |
| GS-001 investigation and report | Use `AgentRequest` for the incident, `Message` with `ContentMetadata` for untrusted content, and `ModelInvocation` and `ToolInvocation` for attempts and outcomes. `AgentResult` carries the typed report, artifacts, provenance and usage. | The report schema must bound references, actions and remaining risks. Only the application supplies trusted `Instruction` values. |
| GS-001 write and GS-002 approvals | `InterruptRequestIntent` binds tenant, Run, interrupt ID, action digest, principal requirement, scopes and expiry. `InterruptResolutionIntent` binds the resolver and decision to the original request head. `ToolAuthorizationReceipt` binds descriptor, input, policy and physical attempt. | The host must bind the tool version, canonical arguments, risk, approver, policy, nonce and expiry when issuing and checking an approval token. A receipt cannot authorize changed arguments. For idempotent tools derive the `ToolIdempotencyKey` from the original `InvocationId`. Resolve credentials outside persisted payloads. |
| GS-001/002 limits and failures | `ResolvedBudget` covers turns, tokens, calls, writes, deadline, concurrency, bytes and currency ceilings. Compare `BudgetUsage` and `ChildRunBudgetAccount` against them. `RunFailure`, `RunCancellationRequest` and `RunLifecycle` retain the outcome. | Pricing and approval policy come from the pinned deployment. An unproven write stays `Unknown` until the original `ToolInvocation` can be reconciled. Persisted `JournalEvent` values supply audit facts for R3 export. |
| GS-002 plan, suspension and canary | Pin the rollout target in the request, the plan in an `ArtifactRef`, and the graph and state schema in the `Checkpoint`. `InterruptRecord` and `DurableTimerRecord` retain waits. `RunLease` and `RunFence` control replacement. `PendingNodeResult` and `CheckpointBarrier` bind completed work to the next route. | The graph declares distinct approver scopes and canary, second approval and rollback routes. The Store enforces fencing and retention. Legal holds and archive evidence remain separate from `RetentionClass`. |
| GS-003 discovery and delegation | The adapter checks `A2aAgentCard`, `A2aAgentInterface` and `A2aSecurityScheme`. Keep remote context, task and message IDs separate from local `RunId` and `InvocationId`. Bind local authority, a narrowed `ScopeSet`, deadline, budget and allowed representations before sending. | The host controls destinations, credential audience, extension negotiation and data release. Remote metadata cannot expand local permissions. |
| GS-003 replies, updates and cancellation | `A2aMessage`, `A2aTask`, `A2aSendMessageResponse`, `A2aTaskStatus` and `A2aStreamEvent` are adapter values. Additional input requires a bound `RunInterruptKind::Input` and an authorized resolution. A local cancellation request cannot prove remote termination. | R4 must persist the ID mapping, event cursor and cancellation outcome. `OutboxDeliveryIntent` and `DeliveryFence` supply local delivery facts. Destination authentication, retry expiry and receiver deduplication need separate evidence. |
| GS-001/002/003 artifact handoff | `ArtifactIdentity` scopes the ID. `ArtifactRepresentation` binds media type, length, digest and optional schema. `ArtifactProvenance` links principal, Run and event. `ContentMetadata` records trust, security label and redaction. `ArtifactParents` and `RetentionClass` preserve lineage and class. | Verify actual bytes and the exact stored version before publication. Remote URLs are inputs to the ingestion policy. Object lifecycle qualification belongs to R2. |

These bindings describe the required values. A complete approval service, persistent
A2A projections and the three measured scenario runs still need independent evidence.

### Graph state and checkpoint models

Two models cover the current root-barrier and checkpoint integrity contract in
[RFC-0002](rfcs/0002-deterministic-graph-and-scheduler.md). Generated node-definition
insertion order and result input order are compared using the same already
committed facts, including unchanged journal anchors. An order-sensitive reducer
must match an independently assembled state; explicit routes must match a
separate set-union model. Both committed successors must retain identical
canonical bytes and digests.

Unicode map states form one to thirteen checkpoint generations. An independent
UTF-16 canonical-byte model checks the state, intent and record checksum
preimages, including domain separators, exact schema/graph references, parent
heads and journal anchors. Every record round-trips from those bytes; retaining
the digests after changing state data is rejected. The barrier uses exact schema
pins and strict typed application validators, rather than accepting every value.

These are pure Core models. They do not qualify runtime schema registration,
database transactions, physically different journal histories, same-Run nested
execution or production capacity. Existing graph/barrier/recovery and real
PostgreSQL tests remain required; RFC-0002 remains Draft.

The value-family evidence remains required. The root-export inventory below
adds every current serializable public type; variant combinations, nested
properties and historical migrations remain open acceptance work. These
tests do not establish production capacity, a fuzz qualification or a new release.

[`canonical_time.rs`](../crates/stateknot-core/tests/canonical_time.rs) also checks
all 2,360 ASCII non-digit substitutions across the timestamp's 20 digit positions
and Unicode replacements that preserve its byte length and separators. Direct
parsing, JSON text/value readers and the retained nested Run transition reject
malformed timestamps. Digit validation precedes arithmetic in every build
profile; valid wire bytes, ranges and schema pins remain fixed.

### Complete execution wire coverage

[`canonical_execution_wires.rs`](../crates/stateknot-core/tests/canonical_execution_wires.rs)
provides a typed matrix for 67 more public types: 62 closed objects/tagged
variants and five identity collections. Its explicit JSON pointers map 104
positive vectors in `core-execution-wires-v1.json` to the actual public readers.
Every vector preserves its wire value, RFC 8785 bytes and digest on canonical
round-trip. Object vectors reject wrong shapes, unknown authority fields and
raw duplicate keys; 32 explicitly selected checked digest fields also reject
substitution and omission. Collection vectors reject wrong shapes and duplicate
identities, and freeze whether an empty batch is allowed.

| Public types | Complete fixture family |
| --- | --- |
| `CompiledGraph`, `GraphExecutionLimits`, `GraphNode`, `GraphReducerReference`, `GraphRoute`, `GraphRoutes`, `ReadyNodes` | `graph` |
| `CheckpointHead`, `CheckpointState`, `CheckpointWrite`, `GraphReference`, `CheckpointBarrier`, `BarrierResultHeads` | `barrier` |
| `NodeActivation`, `RunFence`, `JournalHead`, `NodeAttempt`, `NodeAttemptStart`, `NodeAttemptStartHead`, `NodeAttemptCompletion`, `NodeAttemptOutcome` | `node_attempt`, `node_result` |
| `NodeControl`, `NodeStateChange`, `NodeStateUpdate`, `NodeTerminalOutput`, `NodeWait`, `NodeWaits`, `NodeInvocationBinding`, `NodeInvocationBindings`, `PendingNodeResult`, `PendingNodeResultHead`, `PendingNodeResultIntent` | `node_result`, `durable_wait`, `model_invocation` |
| `DeliveryFence`, `OutboxDestinationRef`, `OutboxDelivery`, `OutboxDeliveryIntent`, `OutboxDeliveryHead`, `OutboxAttempt`, `OutboxAttemptStart`, `OutboxAttemptStartHead`, `OutboxAttemptCompletion`, `OutboxAttemptOutcome` | `outbox` |
| `InterruptRecord`, `InterruptRequest`, `InterruptRequestHead`, `InterruptRequestIntent`, `InterruptResolution`, `InterruptResolutionIntent`, `InterruptResolver`, `DurableTimer`, `DurableTimerHead`, `DurableTimerRecord`, `TimerFiring`, `TimerFiringIntent`, `TimerRegistrationIntent`, `WaitRegistrationIntent`, `DurableWait` | `durable_wait` |
| `ModelInvocation`, `ModelInvocationIntent`, `ModelInvocationHead`, `ModelInvocationState`, `ModelInvocationTransition` | `model_invocation` |
| `ToolInvocation`, `ToolInvocationIntent`, `ToolInvocationHead`, `ToolInvocationState`, `ToolInvocationTransition` | `tool_invocation` |

Empty tagged unit variants now reject additional fields through a shared
closed-object reader. This repairs the declared fail-closed contract for node
control/state changes, prepared model/tool states, journal source/expectation
and the pending Run state. Valid wire bytes, Rust variants and generated schema
pins remain unchanged. Previously swallowed extra fields are invalid input;
this change does not rewrite persisted records or bless them as historical
compatibility vectors. Strict RetryAdvice decoding remains a regression control.

The eight original family suites compare their constructors and complete
histories with this new document while retaining their earlier frozen digest
checks. Those 39 earlier documents retain their exact bytes. The vectors include
unfinished/succeeded/failed node and outbox attempts, unresolved/resolved
interrupts, unfired/fired timers, all four node control alternatives, both
model/tool bindings, and model retry and committed-tool histories.

A reference-only digest cannot always be verified from that type alone: schema
pins, external destination snapshots and some invocation heads need trusted
registry/history context. The matrix only demands local checksum rejection for
the explicitly selected fields; it preserves the existing context-bound
integrity and dispatch tests. This is current-source fixture evidence, not an
N-1/N-2 migration corpus or a production load result. Remaining public families,
variant combinations and the complete C2/C3 audit stay open.

### Closed public type and schema inventory

[`public_type_inventory.rs`](../crates/stateknot-core/tests/public_type_inventory.rs)
checks all 584 named root exports against a
[machine-readable inventory](../crates/stateknot-core/tests/fixtures/core-public-type-inventory-v1.json):
569 types, 11 traits and four constants. The compiler verifies 314 types with
`Serialize` and `DeserializeOwned`, two output-only types, and 253 reviewed
Rust-only instantiations without `Serialize` or `DeserializeOwned`. Each reader has an explicit fixture
file/JSON pointer, a canonical wire digest and a generated JSON Schema digest;
`BudgetRemaining` supplies the 315th schema pin. A separate output inventory
pins all 315 serialization profiles with explicit review of changed pins. The 319-test matrix rejects
unsupported scalar/collection shapes, unknown fields on 189 closed object
vectors, and raw duplicate known keys. Bounded JSON and extension maps retain
open-key semantics. New exports, missing typed evidence, and accidental Serde
implementations fail CI until explicitly reviewed.

### Nested fields and optional language

The [field traversal](../crates/stateknot-core/tests/support/wire_members.rs)
records the encoded location of each object member, including objects inside
arrays. The type inventory covers 5,988 positions across 315 vectors, including
5,199 nested positions. The enum inventory covers 1,116 across 298 alternatives,
including 897 nested positions. The two corpora overlap. At each position the
typed reader rejects an exact duplicate even when a permissive parser would
preserve the original value. The [schema tests](../fuzz/src/lib.rs) separately
omit the member and replace its value with null. Every accepted input must
match the input schema and round-trip through the output profile.

[RFC-0029](rfcs/0029-text-content-language-input.md) corrects a mismatch found
by these tests. An absent or null `TextContent.language` decodes to `None`.
The producer omits the field in both cases. [Twenty input schemas](../crates/stateknot-core/tests/fixtures/core-text-language-input-schemas-v1.json)
change, including 19 enclosing types. All 315 output pins remain unchanged.
Use a new immutable input schema URI, schema version and Tool version.
Keep the original registry and executable for admitted work and rollback.
The [registration test](../crates/stateknot-runtime/tests/tool_registration.rs)
verifies that a stale input pin fails before a Tool call.

The unreleased `AgentTerminalValidationInputs` captures the original trusted
descriptor identity/input/output schemas, complete `AgentRequest` and
`ResolvedBudget`. `AgentResult::validate_for_terminal_inputs` runs the same
predicate and error order as `validate_for`; the expected provenance must still
come from the authenticated original Run. Construction or decoding grants no
admission or execution authority. The closed reader preserves the existing
maximum request-input profile and redacts input content in Debug. A sealed typed
fixture and regressions cover original error order, costs, maximum fields,
round trips, early oversized-input rejection and positional/unknown fields.
Ordinary Root persistence and its rollout remain in development under
[Draft RFC-0022](rfcs/0022-namespaced-graph-frames.md).

[Draft RFC-0022](rfcs/0022-namespaced-graph-frames.md) currently adds six
experimental frame readers, four Rust-only error types, two Rust-only plans and a compound entry record. Current-source frame
and call fixtures, nine frame checks, two independent 256-case models and
compiler rejection checks cover these data boundaries. Optional `frame_calls`
enter the compiled definition checksum, explicitly changing both generated
schema profiles for `CompiledGraph` and its containing `ChildRunAdmissionIntent`.
All other prior schema pins, root graph canonical wires and definition digests
remain exact. These types do not enable nested execution; registry closure,
driver/SQL integration and fault qualification remain work in the draft PR.
Scoped recovery retains the full frame, rejects sibling/root evidence and reuses
committed results across takeover. The new frame barrier checks exact ready
activations and bounded canonical results; it shares root schema/reducer/control
validation while keeping the root barrier closed. Four recovery checks, five
barrier checks and another independent 256-case sum/checksum model cover these
pure paths. No active-leaf, fence or parent-return authority is inferred from data.
Call preparation verifies the exact declaration/target/caller and creates an
isolated initial snapshot. Return preparation requires the exact child base and
terminal plan, producing only the fixed-route parent result; eleven constructor
checks cover the call profile. These Rust-only methods reuse existing data and
do not add wire/schema pins or authorize persistence/dispatch. PostgreSQL
migration 27 adds scoped relational guards and explicit root queries; atomic
frame entry/return, wait ownership and fault qualification remain pending.
`GraphFrameEntryPlan` now binds the exact caller/target, isolated checkpoint
intent, distinct framework attempt and worker fence before an event exists.
Its compact, versioned local event schema contains identities/digests, not child
state. Materialization checks the exact observed predecessor and entire event,
then derives the framework start, scoped checkpoint and one compound projection
digest. `verify_committed` recomputes and checks every component; independently
valid substituted starts/checkpoints and arbitrary component projection digests
are rejected. Nine Core checks and a production offline-registry check cover
this data boundary. The Rust-only plan/record/error add no public Serde reader
or change to existing public type schema pins. Atomic store admission, inherited
limits and active-leaf/live-fence authority still require implementation.



Experimental Store schemas 28–31 now provide whole admission, ordinary scoped
node execution, scoped barriers, framework caller rebinding and whole return.
Return settles an already saved terminal proof with the current physical caller,
exact parent result, completion, stack pop and journal in one transaction; the
parent advances only through its own barrier. Recovery authenticates every
component before fresh callbacks or authority. Run-wide DIRECT floors and
bounded transaction-owned replay proofs survive nested returns. Source upgrades,
seven-level default-stack cascades and real restricted LOGIN paths have native
tests. All-frame closure, actual nested driver and complete fault
qualification remain independent Draft gates; no published alpha.1 support is
implied.

The 181 object readers and 308 pins in the RFC-0021 account below describe its
original adoption baseline; the six additions use the same map-only guard.

[RFC-0021](rfcs/0021-core-object-readers.md) requires the published object shape
at all 181 closed object readers. A streaming map guard preserves their owned
field readers, duplicate/unknown-field checks and constructors without an extra
JSON tree. The matrix rejects declaration-ordered positional arrays, including
empty, truncated and extended forms, through both text and Value readers.
Nested schema references in Tool, Agent, journal, checkpoint, child admission
and Join records have direct regressions. The actual Tool registry rejects
positional nested input before an application call and still dispatches valid
objects with exact output pins.

Use the object form specified by the immutable schema. Previously accepted
positional JSON is rejected; there is no data backfill or pin rewrite. These
objects support their canonical JSON contract, not sequence-based binary-format
decoding. Scalar, typed collection, BoundedJson and open extension shapes retain
their existing contracts. All 43 previous fixture documents, canonical wire digests and
both sets of 308 schema pins stay exact. This correction is source-only and does
not modify the published alpha.1 package.

`core-admission-transcript-wires-v1.json` supplies complete admission, reservation,
child accounting/Join, provider replay/tool outcome, Run lifecycle and composition
source wires. Six existing constructor families reproduce the complete values;
the previous 40 documents retain their exact bytes. `BudgetRemaining` and
`GraphNodeSource` remain output-only: their producers are checked, and compilation
rejects adding an owned reader without review. Generic Rust-only guards use the
explicit representative instantiations recorded in the manifest; they do not
prove the absence of every possible future conditional generic implementation.

This closes the current root-type inventory gap. Selected vectors are not an
exhaustive enumeration of variant combinations or historical versions. C2
optional/nested combination review, C3 composite/property auditing and C6 actual N-1/N-2 qualification
remain separate acceptance work. The bounded C4 gate below runs independently;
RFC-0001 remains Draft.

### Closed public enum alternatives

[`public_enum_variants.rs`](../crates/stateknot-core/tests/public_enum_variants.rs)
adds 73 checks for all 71 public reader/writer enums and their 298 serialized
alternatives. Its typed list must match the root-export inventory; each type's
fixed cases must match its generated schema alternatives with no duplicates.
Every case preserves producer bytes, canonical round trips and its frozen digest.
Object cases reject declaration-ordered arrays, unknown fields and every raw
duplicate known key. The existing root matrix retains its shape and pin checks.

[`core-public-enum-variants-v1.json`](../crates/stateknot-core/tests/fixtures/core-public-enum-variants-v1.json)
reuses independently valid sub-values from the current corpus and adds 28
public-constructor cases for missing alternatives, including lifecycle,
reconciliation, model capability and outbox branches. A source audit confirms
298 Rust enum variants and 298 schema alternatives. Optional fields are stored
in the actual producer form; an enclosing negative fixture does not make every
one of its nested values invalid. The previous 43 documents remain byte-exact;
only the catalog metadata adds this 44th document and binds its reviewed bytes.

The fuzz regression and seed generator exercise every alternative through the
actual input and output schema oracles. These are current-source vectors, not
historical releases or exhaustive combinations of optional and nested values.
Remaining composite properties, history and scenario qualification keep their
separate gates.

## Bounded fuzz and output-schema qualification

[`fuzz/qualify.py`](../fuzz/qualify.py) runs three ASan/libFuzzer targets: strict
bounded JSON/JCS, all 314 typed readers, and the actual offline runtime schema
registry. Accepted reader inputs are checked against their offline input schema
after actual deserialization, so an alternate accepted representation cannot be
masked by validating first. Producers retain their output-schema oracle.
It explicitly replays every seed before fixed-seed mutation, preserves
failure bytes and coverage cases, and records source/dependency/compiler hashes.
Every target has a 128 KiB input bound, 10-second per-input deadline, 2,048 MiB
RSS ceiling, and a mutation limit of 10,000 executions or 60 seconds. The runner
owns process groups, isolates each run's corpus, and rejects lock/source changes.
The nightly/compiler and dev-only engine are pinned separately from product
Rust 1.88 and dependencies. No integrity checks are disabled via `cfg(fuzzing)`.

Reproduction, retained malformed Unicode/duplicate/deep/oversized inputs and
artifact handling are documented in the [fuzz guide](../fuzz/README.md). The
`Core bounded fuzz` CI gate must pass on the final immutable source. This finite
profile does not establish exhaustive coverage, historical migration, production
capacity or independent security acceptance.

[RFC-0020](rfcs/0020-core-optional-output-schemas.md) corrects optional producer
schemas for `Failure`, `ToolError` and Capability lifecycle variants, reusing
actual borrowed serializer wires. Existing input schema/wire pins stay exact;
all 308 output pins are separately frozen. Actual parent-source output schemas
prove stale-pin startup rejection with zero calls through the real Tool adapter.
Changed output bytes require new schema/Tool versions and the old executable
registry for previously admitted work; durable pins are never rewritten.

## What each example proves

| Example | Compiled contract | Explicit non-claim |
| --- | --- | --- |
| [`first_agent`](../crates/stateknot-core/examples/first_agent.rs) | Constructs immutable Agent and Model descriptors, schema-bound bounded input, restrictive request limits, and a complete finite resolved budget. | It does not admit a Run, contact a provider, or execute a Graph. |
| [`typed_tool`](../crates/stateknot-core/examples/typed_tool.rs) | Derives typed input/output schemas, canonicalizes and pins their digests, verifies the generated Rust schemas through an offline registry, and constructs the framework-owned `ToolAdapter`. | It does not execute a Tool attempt or authorize an external effect. The compact registry is example-local; production integrations use the immutable JSON Schema 2020-12 registry. |
| [`model_stream`](../crates/stateknot-core/examples/model_stream.rs) | Builds a finite streaming request and attempt context, checks model capabilities, then validates a contiguous Started → Output → Completed event sequence into a bounded `ModelResponse`. It also compiles the object-safe `Model::stream` entry. | It supplies no provider, executor, transport, credential, or durable attempt ledger. |
| [`protocol_adapter`](../crates/stateknot-core/examples/protocol_adapter.rs) | Parses a closed external request, assigns trusted schema identity locally, bounds caller-selected output bytes, resolves the Agent contract, and rejects injected authority fields. | It is not an HTTP, MCP, or A2A transport and creates no durable admission. |

## Compile-time privacy regression

The Core crate documentation has separate compile-fail checks for
`CancellationSignal`, `ModelContext`, `ToolContext`, and
`ToolReconciliationContext`: none may satisfy `serde::Serialize`. A passing
control checks all four public type names and their existing `Clone` contract,
and proves that a durable `BudgetUsage` record does satisfy the same Serde bound.
The Agent HTTP credential documentation separately checks that
`AgentHttpCredential` can be constructed and redacts Debug, while rejecting the
serialization bound. Removing an import or accidentally adding a serialization
implementation therefore cannot leave the evidence green.

The remaining guards cover `ToolIdempotencyKey`, all five first-party zeroizing
credential wrappers (`AgentHttpCredential`, `ClientSecret`, `ApiKey`, `A2aSecret`,
`McpServerBearerCredential`), and their static provider, MCP authorization, OAuth
registration and A2A security/push carriers. Construction controls exercise the
public imports and redacted Debug. The SDK's `McpOAuthStoredCredentials` and
`McpOAuthStoredAuthorizationState` intentionally remain serializable for
caller-owned encrypted storage; they must never enter ordinary run state or
audit payloads. See the [OAuth storage boundary](mcp-oauth.md).

Two complete Tool compile-fail implementations omit `JsonSchema` on input and
output separately; a successful implementation restores both derives. The
[production registry tests](../crates/stateknot-runtime/tests/tool_registration.rs)
exercise real directional Serde output, invalid meta-schema, non-object input,
missing/substituted pins and changed descriptors. Rejected dispatch paths assert
zero application calls. The adapter now generates the actual deserialization
input and serialization output contracts; the additive output registration
helper and compatibility rules are documented in
[RFC-0019](rfcs/0019-typed-tool-schema-directions.md) and the
[local Tool guide](local-tools.md).

CI has an explicit workspace Rustdoc-test step on Rust 1.88; `--all-targets`
tests and `cargo doc` alone do not execute these examples. These scoped checks
provide C5 evidence for the current listed types and typed adapter; they do not
prove arbitrary custom Serde implementations or complete every RFC acceptance
item. See the [R1 acceptance ledger](r1-contract-gap-ledger.zh-CN.md) (简体中文).

## Production integration boundary

These examples deliberately stop at core contract construction. A production
host must still authenticate and authorize the caller, resolve immutable
tenant-owned descriptors and schemas, commit durable admission, execute external
attempts through the invocation ledger, drive checkpoints under lease/fencing,
and revalidate terminal evidence before exposing a result. Use the
[typed Agent guide](typed-agent.md), [durable admission guide](durable-agent-admission.md),
and [durable Agent Loop guide](durable-agent-loop.md) for those implemented
boundaries.

Passing the four examples closes only RFC-0001 validation item 1. The sealed
fixture catalog is infrastructure toward item 2, not completion of its required
type-level coverage. Fuzzing, historical migrations, scenario mapping, and the complete security review also
remain acceptance gates. StateKnot remains a preview and RFC-0001 remains Draft.


Experimental Schema 32 leaf waits use a version-2 whole Store barrier, retaining
exact version-1 non-wait bytes and Core schema pins. The suspension atomically
binds the original lifecycle revision, complete scoped successor/result set,
all policy-bearing registrations and Run waiting projection. It releases the
lease, authenticates complete terminal wait facts, and resumes the saved leaf
under a new fence only after all conditions are discharged. Default-stack native
and standalone runtime LOGIN tests cover recovery and whole return. Final source
qualification, all-frame closure and the nested Driver remain pending.


`PostgresStore::load_active_graph_frame` provides one bounded, authenticated
repeatable-read recovery snapshot. It returns the whole active leaf and at most
seven compact root-to-leaf checkpoint/entry/current-caller bindings, preserving
physical takeover history and the Run-wide structural DIRECT floor. It rejects
missing stacks, hidden open scopes, invented lifetime progress and substituted
wait terminal facts. A cancellation snapshot keeps the stack open for the future
whole-close transaction. The read grants no execution authority and the floor is
not complete ordinary node/provider accounting. Schema 32, Core pins and existing
wire bytes are unchanged; nested Driver and whole-close support remain pending.
