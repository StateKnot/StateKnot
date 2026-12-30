<!--
Copyright 2026 StateKnot contributors
SPDX-License-Identifier: Apache-2.0
-->

# RFC-0024: Owned, bounded MCP stdio sessions

- Status: Accepted
- Accepted: 2026-12-30 (experimental Linux profile only)
- Authors: StateKnot contributors
- Created: 2026-10-15
- Tracking issue: [#140](https://github.com/StateKnot/StateKnot/issues/140)
- Supersedes: None
- Superseded by: None
- [中文对照](0024-owned-bounded-mcp-stdio.zh-CN.md)

## Summary

The opt-in Linux MCP stdio session starts a configured executable and owns
retirement of its process tree. The session admits a complete,
bounded catalog of reviewed Tools before publication. A cloneable client
borrows the generation's authority to dispatch one request at a time and
receives an explicit send phase on failure. The initial protocol scope is
MCP 2026-07-28 with complete Tool results.

## Motivation

JiaClaw needs discovery and calls for locally installed Tools with literal
arguments and an explicit environment. The host must close admission and
verify retirement after startup failure, timeout, cancellation and shutdown.
The existing HTTP MCP interface continues to own HTTP routing, authorization,
retry and interactive results. Reuse its protocol and result validation
where the stdio contract agrees. [Issue #140](https://github.com/StateKnot/StateKnot/issues/140)

## User-facing design

The Linux profile exports `McpStdioSession`, `McpStdioClient`,
`McpStdioOwnerProfile`, `McpStdioCommand`, `McpStdioConfig`,
`McpStdioToolPin` and the typed errors behind the Linux feature
`experimental-mcp-stdio-linux-owner`. The host configures the owner launcher,
a fresh generation, absolute executable and working directory, literal Unix
arguments, explicit environment, the expected server name and version, a
local schema registry and reviewed Tool pins. Configuration validates these
inputs before spawn. The API uses its own payload-free
`McpStdioError` with a failure kind and independent send phase.

The controller constructs the session and awaits `start()`. Once admission
succeeds, it obtains `client()`, selects an admitted `McpTool`, and calls
`call_tool()`. A call returns a complete `McpToolCallResponse` on success.
The controller closes admission with `begin_shutdown()`, initiates and joins
shutdown with `shutdown()`, or observes cleanup with `wait()`. Use the
standalone test for compilable configuration, discovery, invocation and
shutdown. [Pinned consumer](https://github.com/StateKnot/StateKnot/blob/b3e8519469709b0c284e539dfd33c044c19c1c90/examples/mcp-stdio-consumer/tests/mcp_stdio_session.rs)

### Ownership and state

A generation advances from configured through starting, ready and stopping to
closed. Starting failure takes the stopping path. An unpolled start future
starts nothing. Dropping an unfinished start after its first poll closes
admission and requests stop. Publication consumes the complete startup and
admission result. Client clones have no OS control handles or independent
pipes. They lose dispatch authority when the generation stops or the session
is dropped.

During each dispatched call the session holds a single slot. A competing call
returns `Busy` with `NotSent`, without entering a queue. A cancellation,
timed-out exchange, abandoned dispatched future, partial write or fatal
protocol violation initiates generation retirement. `begin_shutdown()`
closes admission synchronously so that an existing stop does not need an
available request slot. Dropping a cleanup wait leaves ownership intact.
Reopening requires a new generation, fresh configuration and fresh admission.

Lock the control and generation directories before the launch checks. Keep
the launch intent as the durable reservation across process replacement.
Preflight or spawn refusal starts no process. Successful cleanup in that
case covers only the refused session. After spawn, automatic recovery
requires the exact invocation observed through this session's control
connection. Missing evidence leaves cleanup pending.

The controller counts 35 seconds from before launch, conservatively ahead
of namespace init. A renewal extends the five-second control lease only.
With ten seconds or less remaining, retire and refuse the call with
`Deadline` and `NotSent`. A complete result or remote RPC error at or after
the deadline cannot keep the session open. Preserve the send phase.

If a generation launched, successful live shutdown requires the original
owner's retirement evidence, reaping the launcher, and stdout and stderr
EOF. A deadline or failed proof returns `CleanupPending`. The host preserves
both the call outcome and the cleanup result, then follows the recovery
procedure below. Drop requests cleanup and leaves verification to the owner.

### Discovery, framing and pinning

The client sends `server/discover` with protocol, client identity and
capability metadata. It requires MCP 2026-07-28, the Tools capability and the
configured server identity. The server reports its name and version. The
launcher and deployment govern executable trust. This profile has no
legacy negotiation, server requests, subscriptions, MRTR continuation or
Task execution.

Read the entire bounded `tools/list` catalog before publishing any Tool.
Count all pages and all advertised entries, including filtered entries.
Reject cursor cycles, duplicate approved names, missing pins, descriptor
drift, schema mismatch and `x-mcp-header` or non-forbidden Task execution
on an approved Tool. Each pin binds the remote name, the complete reviewed
descriptor digest and an offline input schema. An optional output schema
is an explicit policy. Its presence and canonical bytes must match the
descriptor. Validate input locally before dispatch and the required structured
content of a successful result before return. Binding IDs distinguish
Tools from other generations and HTTP clients.

Read LF-delimited JSON in bounded chunks, allowing one terminal CR and
rejecting embedded CR, malformed JSON, duplicate keys, invalid UTF-8, batch
values, empty frames and partial EOF. Use the Core JSON dimensions and a
bounded writer. The byte budget includes every received stdout byte,
including delimiters and discarded traffic. Drain stderr independently
without retaining payload text.

The generation has one serialized exchange and monotonic numeric JSON-RPC
IDs. A reply must match the current numeric ID, and bytes already prefetched
past its terminal reply fail the exchange. Only validated monotonically
increasing progress for its exact request token is returned to the caller.
Unassociated notifications still consume the notification and output budgets.

### Reference limits

These are the constants in the reviewed profile. Capacity and alternate
deployment profiles require separate evidence.

| Resource | Profile limit |
|---|---:|
| Startup and discovery | 10 s |
| Tool call | 10 s |
| Live cleanup wait after stop | 15 s |
| Concurrent Tool calls and queue | 1 active, no queue |
| JSON frame including optional CR, excluding LF | 256 KiB |
| Total stdout per generation | 8 MiB |
| Notifications per exchange, including discarded notifications | 32 notifications and 256 KiB |
| Total stderr before requesting stop | 256 KiB |
| Catalog pages, advertised Tools and pins | 16 / 1,024 / 64 |
| Encoded launch prelude, excluding its 4-byte length | 32 KiB |
| Command arguments and environment entries | 128 each and 8 KiB total raw command data |
| systemd watchdog, generation lifetime and tasks | 5 s / 35 s / 16 |
| systemd memory and CPU | 128 MiB / 100% of one CPU |

Startup and call deadlines span the corresponding exchange instead of resetting
per frame. The live cleanup deadline applies after stop and spans the owner
and pipe joins in that wait. The wire budget covers session-owned data and
cannot bound completed values or additional copies retained by callers.
[Session constants](https://github.com/StateKnot/StateKnot/blob/2e12060f46b6cbcecfbf6cb2daa59688b7a3035c/crates/stateknot-integrations/src/mcp_client/stdio.rs) · [Wire limits](https://github.com/StateKnot/StateKnot/blob/2e12060f46b6cbcecfbf6cb2daa59688b7a3035c/crates/stateknot-integrations/src/mcp_client/stdio/wire.rs) · [systemd profile](https://github.com/StateKnot/StateKnot/blob/2e12060f46b6cbcecfbf6cb2daa59688b7a3035c/crates/stateknot-integrations/src/bin/mcp_stdio_owner/linux/broker.rs)

### Dispatch and uncertain effects

Set `MayHaveBeenSent` immediately before the first possible byte write.
`NotSent` means the request could not reach application stdin.
A complete `isError` Tool response remains a Tool result. A valid JSON-RPC
error becomes `Remote` with `MayHaveBeenSent`. Both permit the session's next
explicit authorized call. A transport loss or unverifiable result after
possible dispatch retires the generation. Process retirement, JSON-RPC error
and Tool business error do not supply evidence that a write was rolled back.

A durable host integrating this session must record its attempt and authorize
dispatch before calling. If a possibly sent write lacks authenticated outcome
evidence, the host must persist `Unknown` with `AmbiguousExternalOutcome`
and `ReconcileFirst`. Recover the original attempt through an authorized
result or known-effect failure reconciliation path. Never automatically
redeliver that write, including after owner recovery or a new generation.
This is a requirement on future durable stdio integration. The qualified
session provides the send phase and complete results.
[Result reconciliation](0006-authenticated-tool-result-reconciliation.md) · [Known-effect failure reconciliation](0007-authenticated-known-error-reconciliation.md)

## Linux containment and recovery

The reference deployment uses the root systemd manager in its host PID
namespace on cgroup v2. The operator installs the owner and the reviewed
fixed system helpers under root-controlled paths. systemd creates the private
PID namespace before target execution and retains cgroup-wide termination and
watchdog authority outside the target. Use the fixed unit policy, including
`Restart=no`, `KillMode=control-group`, protected cgroups and restricted
namespaces. The independent owner control path stops on a stop request,
control loss or lease expiry. The outer manager watchdog handles a stopped
namespace init. The live controller owns the launcher handle and drains its
pipes. [Linux adoption guide](https://github.com/StateKnot/StateKnot/blob/b3e8519469709b0c284e539dfd33c044c19c1c90/docs/mcp-stdio-linux-owner.md)

Provision root-owned mode 0700 control and recovery directories and a mode
0600 configuration. The recovery directory is the separate persistent path
`/var/lib/stateknot/mcp-stdio/<generation>`. Before requesting the unit, the
broker atomically publishes and syncs `launch-intent.json`, reserving the
generation for one launch. Before releasing the target, it publishes and
syncs `generation.json`, then publishes the ready marker. The record binds
the boot and generation to the exact systemd invocation, namespace init PID
and start time, PID namespace and cgroup device/inode. Release requires the
matching durable record, fresh readiness, and the controlled GO handshake.
An intent alone reserves the generation and conveys no signal or retirement
authority. Keep it and let the pre-GO deadline and watchdog bound any admitted
unit. A new control directory cannot reuse the reservation.

On the same boot, an operator can run `recover-generation` against the
retained generation directory from the manager's PID namespace. Verify the
record and current manager identity. A matching live original namespace
init can be signaled through its pidfd. Recovery requires exit evidence for
the recorded systemd invocation, reaping of the original init and its empty
or removed cgroup. Retain the immutable record and any evidence needed to
verify the failed unit. The command fails closed on changed boot, identity
mismatch, missing evidence and intent-only state. After an unverified
retirement, investigate the retained generation with the operator. Only a
fresh authorized generation can serve new work. Recovery restores neither
the previous session nor its unresolved Tool effects.

The owner record contains generation identity, independent of application
Tool state. This RFC adds no database migration or journal encoding. Before
replacing the owner binary, drain or recover earlier generations with their
matching procedure and preserve any unsettled write evidence.

## Security and privacy

Launch with literal `execve` after dropping to the configured non-root UID
and GID. Pass only the explicit bounded environment and intended standard
pipes to the executable. Close owner-control handles to the target. Require
operator-reviewed executable and helper paths, immutable descriptor pins
and offline schema validation. No shell expansion, PATH lookup, environment
inheritance, automatic installation or implicit profile fallback is allowed.

The host must bind one trusted local security scope per generation and
authorize the executable, environment release, filesystem and network access.
Process containment bounds the owned tree. OS quotas and privilege policy
must also prevent migration and interference with the owner. Scope the
target's access to external launch services and secret stores. Work delegated
outside the owned tree requires its own authorization and lifecycle control.
Establish executable identity and tenant authorization before Tool admission.

An explicitly passed environment value is available to the target at exec,
before Tool admission. Isolate credentials by scope and stop the generation
when its authority expires or is revoked. Refusing a call prevents its
dispatch. It cannot revoke an environment value the process already copied.
If authorization is missing, refuse launch or dispatch as appropriate.
Errors and default diagnostics must keep raw executable arguments, credentials,
Tool arguments, stderr and remote error text out of logs. Any explicit Tool
content stays untrusted. No throughput, crash-time objective or allocator
memory guarantee follows from the reference limits.

## Compatibility and alternatives

The Linux feature uses Rust 1.88 and the pinned optional
`nix` 0.31.3 and `rustix` 1.1.6 dependencies. Keep the HTTP interface and
failure mapping independent, including its interactive result continuation.
A separately reviewed profile is required before adding another platform,
concurrent calls, MRTR, credential rebinding, restart or automatic replay.
The repository's published preview is `0.1.0-alpha.1`. The reviewed stdio API
and the A2A timestamp migration are exercised at Git revisions.

SDK child transport alone leaves process-tree ownership and recovery to each
host. A process group can lose descendants and a recursive PID scan races
with reparenting. The owner binds containment before execution.
Future Windows ownership requires verified Job membership before resume,
handle and alternate-parent restrictions, complete reaping and crash evidence.
A macOS native or VM/container design requires its own execution and
credential boundary and validation before enabling launch.

## Validation and rollout

[Ubuntu 26.04 qualification for #240](https://github.com/StateKnot/StateKnot/actions/runs/52459251371)
covered ten owner and eight standalone consumer cases at `7c656e2`. The consumer
pinned SDK `6468559ecda2420468dfe34af510df6682ff0294` and checked metadata on
every request. A valid `input_required` reply produced `Protocol` with
`MayHaveBeenSent`, closed admission and retired the generation. All 55
original processes were accounted for. Requalify later revisions separately.
[Linux setup guide](../mcp-stdio-linux-owner.md)

The #203 integration candidate `b3e8519` pins the standalone consumer to
SDK `2e12060f46b6cbcecfbf6cb2daa59688b7a3035c`. On Ubuntu 26.04, its ten
native owner cases cover admission refusal, explicit stop, controller loss,
lease expiry, manager watchdog, namespace init death, invalid recovery
evidence, stale invocation refusal, matching cold recovery and one managed
launch with duplicate-generation refusal. The verifier checked 31 original
owner processes.
[Native CI run](https://github.com/StateKnot/StateKnot/actions/runs/45927193981) · [Verified archive](https://github.com/StateKnot/StateKnot/actions/runs/45927193981/artifacts/15166972267)

The seven standalone cases cover discovery and authorized call, blocked
handshake, malformed and oversized frames, version mismatch, response-ID
mismatch and cancellation. The success test verifies progress correlation
amid interleaved notifications, business versus JSON-RPC errors, and verified
shutdown. All 21 original consumer processes were accounted for. On the same
candidate all 13 standard CI jobs and the workspace and fuzz dependency
gates passed. [Standalone qualification](https://github.com/StateKnot/StateKnot/pull/203) · [Standard CI](https://github.com/StateKnot/StateKnot/actions/runs/45927194040) · [Dependency policy](https://github.com/StateKnot/StateKnot/actions/runs/45927193997)

## Maintainer decision for the experimental profile

The project owner authorized maintainer self-review for this draft's R1
decision. The maintainer also worked on the implementation. This decision
uses that disclosed review in place of the draft's proposed outside review.
It grants no independent approval, deployment qualification or release.

- **Integration.** One in-flight Tool and complete results meet the original
  discovery and call requirement. Keep the existing HTTP continuation path.
  Adding a second continuation engine, automatic installation or a generic
  transport interface has no demonstrated benefit for this caller.
- **Operations.** The owner requires root-managed provisioning, a non-root target
  and systemd resource limits. Accept that cost on the verified
  Linux profile because cleanup must cover descendants after the caller exits.
  Unproven cleanup stays pending. A new generation cannot resolve a prior write.
- **Limits.** Keep the fixed catalog and output budgets as ceilings for this
  short session. A hard stop can otherwise interrupt a late dispatch. The
  controller now reserves the full call window before allowing a write.
  These values carry no production capacity guarantee.

[PR #254](https://github.com/StateKnot/StateKnot/pull/254) fixed competing
launches, false pending cleanup before spawn and deadline handling. The
[Ubuntu 26.04 run](https://github.com/StateKnot/StateKnot/actions/runs/52691782043)
covered ten owner and sixteen external consumer scenarios, including the
original four calls after a duplicate was refused. All 79 original processes
were accounted for. The [pinned SDK](https://github.com/StateKnot/StateKnot/commit/3557b8d423967a7bd2e7aa5f7c9b8ebe70d2d75c)
and the [CI tree](https://github.com/StateKnot/StateKnot/actions/runs/52691782170)
have identical product sources. An [earlier initialization failure](https://github.com/StateKnot/StateKnot/actions/runs/52630638531/job/162867827656)
did not recur in the accepted run. Its cause is unknown.

## Open decisions

- Any durable stdio adapter needs separate Unknown and reconciliation
  evidence. Qualify target policy and recovery on the actual deployment.
- Final release integration. [#191](https://github.com/StateKnot/StateKnot/pull/191)
  carries the implementation, with the dependency policy repair exercised
  by [#203](https://github.com/StateKnot/StateKnot/pull/203) through the
  separate [RFC-0026](https://github.com/StateKnot/StateKnot/pull/200).
- New profiles for other platforms and any later concurrency, interactive
  continuation, durable dispatch or production capacity claims.

Review history and general design questions are recorded in the
[original RFC-0024 draft](https://github.com/StateKnot/StateKnot/blob/d9deb09cdb1aad4bd503757b96f7355a7595b0cc/docs/rfcs/0024-owned-bounded-mcp-stdio.md).
