# Foundation Contract Evidence (2026-12-28)

Command:

```bash
go test ./pkg/external/... -count=1
```

Result: all `pkg/external`, `pkg/external/iceberg`, `pkg/external/parquet`, and
`pkg/external/scan` packages passed. The slice covers exact-domain limits,
count/size transition, bounded ranges, identity validation, timeout/cancel,
residual-safe pruning, split/row-group capability negotiation, and redacted
diagnostics.
