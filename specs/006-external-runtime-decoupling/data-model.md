# Data Model: External Runtime Decoupling

This feature does not add a new user table or remote storage format. It formalizes
runtime-owned entities and lifecycle state that already cross the connector seam.

## External Runtime

Owns the dependencies used by external planning and execution.

| Field | Meaning | Scope | Rules |
|---|---|---|---|
| `server identity` | Node/runtime identity used for provider and catalog ownership | server | Stable for the runtime lifetime |
| `catalog registry` | Secret-free catalog descriptors and resolver factory | server/session | Reads are isolated; mutations use version checks |
| `provider factory set` | Connector factories and display metadata | server | No query may observe a partially installed factory |
| `authorization binding` | Principal and Catalog Usage/External Select checks | session/worker | Rechecked when a worker restores context |
| `feature policy` | Lake-enabled and connector policy decisions | server/session | Native behavior is the default when disabled |
| `diagnostic sink` | Redacted scan/join decisions and counters | statement/query | Must not contain endpoints, credentials, or SQL secrets |
| `budget factory` | Query scan, memory, retry, and concurrency limits | server/session/statement | Child scopes cannot exceed the parent budget |

## Pinned External Context

Immutable statement/worker identity for one external table.

- Catalog identity: catalog UUID/name, reversible namespace, table name.
- Stable virtual object identity.
- Schema ID and schema fingerprint.
- Snapshot ID and manifest-list identity.
- Authorization reference (opaque and non-secret).
- Connector/provider identity.

A context is valid only if all identity, authorization, schema, and snapshot fields
match the statement or worker contract. Refreshing a catalog creates a new context
for a later statement; it never mutates an active context.

## Connector Contract

The source-neutral operations exposed to planner/executor:

- Resolve and validate a pinned table context.
- Advertise safe capabilities and supported filter/metadata operations.
- Negotiate projection, filter, limit, metadata count, and bounded join-key requests.
- Plan bounded splits and create readers.
- Deliver row or columnar batches and close on success, cancellation, retry, or error.
- Return redacted, stable fallback/error classes.

Connector-specific endpoints, warehouse paths, credentials, manifest formats, and
object-store clients remain behind the connector adapter.

## Batch Envelope

One logical delivery unit owned by the active reader/controller.

| Field | Meaning | Invariant |
|---|---|---|
| `split identity` | Source split and snapshot identity | Matches pinned context |
| `payload` | Typed row or columnar values | Exactly one representation is active |
| `row count` | Number of valid rows | Never exceeds every column length |
| `byte count` | Redacted accounting value | Non-negative and budget-accounted |
| `state` | `planned`, `delivered`, `materialized`, `released`, or `failed` | Monotonic; terminal states cannot be reused |
| `owner` | Reader/controller responsible for release | Exactly one owner at a time |

Materialization is an explicit transition from columnar to row view. Release is
idempotent at the owner boundary, and no consumer may materialize after release.

## Capability Decision

Records one request/negotiation result:

- requested operations;
- accepted operations;
- complete residual work;
- stable fallback reasons;
- pinned context identity;
- selected source metrics.

The decision is immutable after the source reader opens and is safe to expose in
normalized EXPLAIN and runtime diagnostics.

## External Plan Policy

Planner-facing decision object containing:

- external scan/cost quality (`known`, `unknown`, or `stale`);
- candidate join methods and build/probe sides;
- memory-bound decision;
- key-collection eligibility and budget result;
- rejected alternatives and redacted reasons;
- native no-op behavior when Lake Capability is disabled.

The policy is advisory to generic plan enumeration; it cannot bypass SQL semantics,
pinned identity, connector capabilities, or residual evaluation.
