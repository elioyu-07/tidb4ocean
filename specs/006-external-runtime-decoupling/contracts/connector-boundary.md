# Contract: Connector Boundary

## Provider responsibilities

A connector must provide or explicitly decline:

- pinned table resolution and schema mapping;
- capability advertisement and operation negotiation;
- bounded split planning and reader creation;
- row/columnar batch delivery;
- source metrics and classified failure/fallback reasons.

The connector owns REST/catalog/object-store details. It must not require generic
planner or executor packages to import its concrete package.

## Consumer responsibilities

Planner and executor must:

- send immutable pinned identity and complete residual predicates;
- honor the negotiated decision rather than assuming a capability;
- retain residual SQL evaluation when a source declines a predicate;
- stop and close on LIMIT, cancellation, error, or early consumer termination;
- expose only redacted decisions and metrics.

## Negotiation rules

- Capability claims are opt-in and operation-specific.
- A rejected or invalid request falls back as a whole; no partial key-set or
  source limit is silently applied.
- A source limit is accepted only when residual filtering cannot change the
  requested result count.
- A metadata count is accepted only when the connector proves an exact count for
  the same pinned snapshot.
- Join-key collection requires valid snapshot identity, source-column binding,
  deduplicated bounded keys, and connector support.

## Compatibility

When the Lake capability is disabled, the connector boundary is not required for
native plans. Existing native plans and errors remain authoritative.
