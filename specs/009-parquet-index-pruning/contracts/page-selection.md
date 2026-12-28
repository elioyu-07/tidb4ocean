# Contract: Page Selection and Range Reads

## Purpose

Translate validated page metadata and a source-neutral predicate into safe page
selections and bounded object-store reads.

## Selection rules

- A page is **pruned** only when its validated bounds or a validated negative
  dictionary/Bloom proof excludes every possible matching row.
- A page with unknown bounds, incomplete offsets, NULL-only ambiguity, or a
  predicate type mismatch is **uncertain** and remains eligible.
- Selected pages are returned in physical row order. Adjacent byte ranges may
  be coalesced only when the merged range stays within the configured request
  and memory budgets.
- Projection and residual evaluation may require columns without an index;
  those columns remain selected even when a predicate column prunes pages.

## Read and lifecycle rules

- Every range read is cancellable, retry-bounded, and accounted in remote
  request/byte diagnostics.
- A short read, offset overflow, or page decode error is terminal for the
  optimized attempt; the caller may retry through the existing policy or fall
  back before delivering rows, but must not return a partial successful result.
- Early LIMIT close and cancellation release queued/in-flight ranges and page
  buffers.

## Diagnostics

Each completed scan records selected, pruned, and uncertain page counts; the
index source and fallback reason; remote requests and bytes; and the pinned
snapshot/schema identity. Raw object paths, signed URLs, credentials, and raw
SQL are excluded.
