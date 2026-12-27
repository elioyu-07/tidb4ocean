# Contract: External Runtime Ownership

## Purpose

Define how external dependencies are owned and resolved without cross-session or
cross-worker mutable state.

## Scopes

1. **Server scope** owns connector factories, catalog profile providers, redacted
   policy defaults, and runtime health state.
2. **Session scope** owns principal, active catalog, authorization binding, and
   session feature overrides.
3. **Statement scope** owns one immutable pinned external context, query budget,
   capability decision, and diagnostic recorder.
4. **Worker scope** restores only the serialized identity/context needed for the
   split; it must re-authorize before source I/O.

## Required behavior

- A child scope inherits only explicitly allowed values from its parent.
- A provider lookup must use the active runtime scope, never a test-only global
  registry as an implicit fallback in production mode.
- Replacing a provider or refreshing a Catalog affects later statements only.
- A worker rejects missing/unknown fields, catalog identity mismatch, schema
  mismatch, snapshot mismatch, or failed authorization before opening a reader.
- Runtime close releases provider/cache/diagnostic resources owned by that scope.

## Errors and cancellation

Errors are classified as unavailable, unauthorized, identity mismatch, schema
mismatch, snapshot mismatch, unsupported capability, cancelled, or budget
exceeded. Cancellation is propagated to provider and controller; no partial batch
may be returned as a successful result.

## Compatibility

Legacy process-level registration APIs may delegate to a default runtime during
migration. They are compatibility adapters only and cannot override an explicit
server/session/statement runtime.
