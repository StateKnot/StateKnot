<!--
Copyright 2026 StateKnot contributors
SPDX-License-Identifier: Apache-2.0
-->

# RFC process

RFCs record decisions that create long-lived compatibility, correctness,
security, or operational commitments.

## RFC index

| RFC | Status | Topic |
|---|---|---|
| [0001](0001-core-domain-and-capability-model.md) | Draft | Core domain and capability model |
| [0002](0002-deterministic-graph-and-scheduler.md) | Draft | Deterministic graph execution and scheduling |
| [0003](0003-postgresql-durability-recovery-and-migration.md) | Draft | PostgreSQL durability, recovery, and migration |
| [0004](0004-durable-child-runs.md) | Draft | Isolated durable child runs and structured ownership |
| [0005](0005-mcp-compute-worker-boundary.md) | Draft | Restricted MCP compute Worker without durable authority |
| [0006](0006-authenticated-tool-result-reconciliation.md) | Draft | Authenticated inline Tool result reconciliation and durable receipts |
| [0007](0007-authenticated-known-error-reconciliation.md) | Draft | Separately authorized known-effect Tool failure evidence |
| [0008](0008-agent-http-v1.md) | Draft | Authenticated bounded Agent HTTP v1 ingress and lost-response recovery |
| [0009](0009-agent-sse-replay.md) | Draft | Resumable public Agent activity SSE and bounded connection lifecycle |
| [0010](0010-owned-agent-http-server.md) | Draft | Owned HTTP ingress, dependency readiness and bounded graceful drain |
| [0011](0011-agent-http-introspection.md) | Draft | Online identity verification and tenant binding |
| [0012](0012-agent-resource-policy.md) | Draft | Bounded declarative Agent resource policy |
| [0013](0013-owned-agent-worker.md) | Draft | Owned durable scheduling Worker and joined task lifecycle |
| [0014](0014-owned-agent-maintenance.md) | Draft | Owned Agent maintenance, bounded tenant sweeps and joined shutdown |
| [0015](0015-owned-agent-host.md) | Draft | Owned co-located Agent host, admission gates and ordered role shutdown |
| [0016](0016-protected-agent-host-operations.md) | Draft | Separately authorized read-only host operations and owned listener |
| [0017](0017-host-qualification-harness.md) | Draft | Reproducible host capacity and recovery qualification evidence |
| [0018](0018-agent-http-jwt-jwks.md) | Accepted | Local RFC 9068 access-token verification with operator-managed JWKS |
| [0019](0019-typed-tool-schema-directions.md) | Accepted | Directional typed Tool schema generation and output registration |
| [0020](0020-core-optional-output-schemas.md) | Accepted | Core optional producer schema profiles |
| [0021](0021-core-object-readers.md) | Accepted | Core object reader shapes |
| [0022](0022-namespaced-graph-frames.md) | Draft | Namespaced same-Run graph frames and durable parent continuation |
| [0023](0023-media-type-input-schema.md) | Draft | Case-insensitive media type input schemas |
| [0024](0024-owned-bounded-mcp-stdio.md) / [中文](0024-owned-bounded-mcp-stdio.zh-CN.md) | Accepted | Experimental Linux MCP stdio session and owner |
| [0025](0025-protocol-identity-and-authority.md) / [中文](0025-protocol-identity-and-authority.zh-CN.md) | Draft | MCP/A2A identity, local authority, data release and recovery mapping |
| [0026](0026-a2a-timestamp.md) | Accepted | A2A timestamp migration for the next preview |
| [0027](0027-provider-native-tool-charge-recovery.md) | Draft | Provider Native Tools charge attribution across cold recovery |
| [0028](0028-run-retention-and-legal-hold.md) | Draft | Tenant Run retention policy, legal holds and retirement markers |
| [0029](0029-text-content-language-input.md) | Accepted | Nullable language on TextContent input |

## When an RFC is required

Use an RFC for:

- public API or serialized-domain changes;
- graph, retry, cancellation, interrupt, or side-effect semantics;
- persistence schemas, migration, retention, or recovery guarantees;
- protocol versions and mappings;
- authentication, authorization, tenancy, secret, or sandbox boundaries;
- a new workspace crate or mandatory dependency; and
- release, MSRV, or compatibility policy.

Small bug fixes, internal refactors with unchanged observable behavior, tests,
and documentation corrections normally do not require an RFC.

## Lifecycle

1. Copy `0000-template.md` to the next four-digit number and descriptive slug.
2. Open a draft pull request and link the motivating issue and prototype.
3. Collect design, security, operations, and compatibility review.
4. Mark the RFC `Accepted`, `Rejected`, or `Withdrawn` in the same pull request.
5. Merge accepted text before relying on it as a supported contract.
6. Supersede an accepted RFC only with a new accepted RFC that links both ways.

An accepted RFC authorizes implementation but does not prove completion. The
implementation, tests, migration material, and release evidence remain separate
deliverables.
