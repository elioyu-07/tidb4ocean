# Contract: Versioned Page Cache

## Key and reuse

A cache lookup succeeds only when object key, trusted version token, aligned page offset, page size, and isolation scope all match. Missing, weak, or malformed version identity bypasses reuse.

## Capacity and eviction

The cache enforces both entry-count and byte limits. Eviction is deterministic LRU (ties resolved by insertion sequence), increments an eviction counter, and never blocks correctness-critical remote reads.

## Failure behavior

- Cache miss: fetch through the normal ObjectStore retry/budget path.
- Corrupt/truncated entry: discard, count a miss, refetch remotely.
- Version mismatch: miss and leave the old entry unreachable by the new key.
- Cache disabled or full: serve from remote without failing a correct query.

## Isolation and security

Keys and diagnostics contain redacted object identity only. Credentials, signed URLs, authorization headers, and raw provider payloads are never cached or emitted in diagnostics.
