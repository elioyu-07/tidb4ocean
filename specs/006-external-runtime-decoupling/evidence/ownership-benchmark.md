# Ownership/Conversion Benchmark (2026-12-27)

Command:

```bash
go test ./pkg/external/parquet -run '^$' \
  -bench 'Benchmark.*Columnar|Benchmark.*Material' -benchmem -count=1
```

Observed baseline after the canonical envelope tests and adapter split:

```text
BenchmarkColumnarBatchMaterialization-128  772  1,572,876 ns/op  2,722,950 B/op  4,098 allocs/op
```

This is a conversion/ownership baseline, not a speedup claim. The benchmark is
kept to detect regressions while the batch owner moves from the duplicated row /
columnar representations to one adapter boundary.
