# File Boundary Progress (2026-12-27)

The mechanical split is complete while preserving the public package API:

- `pkg/external/provider.go` owns source-neutral provider/capability contracts;
- `pkg/external/iceberg/provider.go` owns connector factory wiring;
- `pkg/external/iceberg/rest_catalog.go` owns REST transport, metadata, and
  namespace/table discovery;
- `pkg/external/iceberg/scan_reader.go` owns split planning, manifest tasks,
  schema mapping, and bounded split readers;
- `pkg/external/parquet/reader_runtime.go` and `batch_adapter.go` own reader
  orchestration and canonical batch conversion;
- `pkg/external/reader_runtime.go` and `pkg/external/runtime_scope.go` provide
  the compatibility/runtime adapters extracted from the old facade.

`catalog.go`, `reader.go`, and `external.go` remain as compatibility-facing
facades only. Focused Iceberg/Parquet/external tests and the dependency guard
remain green; no connector implementation is imported by generic planner or
executor production code. The ownership tests and real release journey are the
semantic gates for this mechanical split.
