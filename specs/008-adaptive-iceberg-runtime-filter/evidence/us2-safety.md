# US2 Safety Evidence (2026-12-28)

- Exact collection transitions at either distinct-count or serialized-size
  limits and discards the unbounded value map after transition.
- `max_range_rows` is enforced; overflow publishes `unknown` with
  `dynamic_filter_range_rows_limit`.
- Ineffective min/max envelopes publish `unknown` with
  `dynamic_filter_range_too_broad` instead of claiming useful pruning.
- Missing, malformed, contradictory, or type-incompatible Iceberg/Parquet
  statistics retain the candidate unit. Delete content, snapshot mismatch,
  unsupported format, and unsupported manifest content fail before batches are
  delivered.
- `DynamicFilterAdmission` waits only through a bounded, connector-owned wait;
  late admission is evaluated immediately before queueing and cannot affect a
  split already handed to a worker. Timeout falls back to all candidates;
  cancellation aborts and releases reader/queue/remote permits.

Validation:

```bash
go test -race ./pkg/external/...
```

Result: all packages passed with no race reports.
