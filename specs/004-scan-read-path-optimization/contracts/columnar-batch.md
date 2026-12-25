# Contract: Optional Columnar Batch

## Inputs and outputs

A decoder may return an `ExternalBatch` with a `ColumnarBatch` payload and no materialized rows. A consumer may request a row view exactly once or continue using the columnar payload if it supports the contract.

## Rules

1. Row-oriented `Rows [][]Datum` remains valid and unchanged.
2. Columnar and row views represent identical row count, projection, values, NULLs, and ordering.
3. Unsupported type/consumer conversion uses the safe row path or a classified error; rows are never silently dropped or duplicated.
4. The batch owner releases columnar buffers on normal completion, cancellation, LIMIT, early close, and error.
5. No background conversion remains after release.

## Compatibility

The first implementation is opt-in at the Parquet decoder seam. No executor-wide default switch is required for this feature.
