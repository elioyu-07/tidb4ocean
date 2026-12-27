# Contract: External Batch Ownership

## Payload forms

A batch carries one typed payload: row values or columnar values. The payload is
owned by one reader/controller until it is transferred to a consumer or released.
The low-level split controller and the TiDB executor may use adapters, but they
must preserve the same lifecycle rules.

## State machine

```text
planned -> delivered -> (materialized) -> released
planned -> failed
 delivered -> failed
 delivered -> released
```

`released` and `failed` are terminal. A released batch cannot be delivered,
materialized, or reused.

## Invariants

- At most one successful delivery for each batch identity.
- Exactly one release at the owner boundary, with idempotent cleanup when a
  cancellation races terminal EOF.
- Row count is non-negative and valid for every column.
- Conversion from columnar to rows happens at one documented compatibility
  boundary and preserves values, types, NULLs, and order.
- Snapshot, schema, and split identity match the pinned context before delivery.
- A retry creates a fresh reader/batch owner; it never reuses a released payload.

## Negative behavior

Invalid shape, duplicate delivery, identity mismatch, unsupported conversion,
context cancellation, or budget exhaustion returns a classified error and closes
all owned readers/permits. Silent partial success is forbidden.
