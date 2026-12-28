# Data Model: Parquet Vectorized Columnar Scan

## ColumnarBatch

One bounded batch delivered across the external-source seam.

| Field | Meaning | Invariants |
|---|---|---|
| `RowCount` | Number of logical rows in the batch | non-negative; every selected vector covers this count |
| `Columns` / `TypedColumns` | Typed vectors for projected columns; `Columns` remains the explicit Datum compatibility view | column order matches the projection contract |
| `Projection` | Source/consumer column mapping | immutable while delivered |
| `Selection` | Optional row bitmap or compact selected-row ranges | rows remain in original order; no duplicate positions |
| `Nulls` | Per-vector NULL bitmap/validity state | NULL never becomes a zero value |
| `Bytes` | Source/read or materialized byte accounting | diagnostic only; must not be used as a correctness proof |
| ownership state | delivered, materialized or released | release is idempotent; released buffers cannot be read |

The compatibility row view is created only by the explicit materialization
adapter. A columnar consumer may process and release vectors without creating
rows.

## ColumnVector

Logical representation of one primitive projected column. The implementation
may use specialized buffers, but the contract exposes:

- physical/logical type and schema fingerprint;
- value buffer or dictionary codes;
- NULL/validity bitmap;
- row count and byte size;
- optional dictionary/page provenance for diagnostics;
- ownership/release callback or envelope association.

Supported initial types are boolean, signed/unsigned integers, floating point,
binary/string and the existing timestamp/decimal conversion types where the
current decoder already has a safe conversion. Nested/repeated types remain an
explicit fallback until a later spec.

## SelectionVector

An ordered set of row positions retained after a batch filter. It may be a
bitmap for dense selections or compact ranges for sparse selections.

Validation rules:

- positions are within `[0, RowCount)`;
- positions are strictly increasing;
- applying a selection twice is idempotent;
- a selection is tied to one batch identity and cannot cross snapshots.

## BatchReadPlan

The bounded work plan for a batch:

- pinned snapshot and schema fingerprint;
- eager filter columns;
- delayed projection columns;
- selected row-group/page ranges;
- index proof and uncertainty state;
- remote request/byte and memory budgets;
- fallback reason when a batch plan is not admitted.

The plan is advisory for performance but authoritative for resource ownership;
an incomplete plan must retain work rather than silently drop rows.

## BatchAggregateState

Partial state for the initial COUNT, SUM and simple GROUP BY scope:

- aggregate expression identity and input column/vector;
- group key vector or hash state;
- NULL and overflow semantics matching TiDB SQL;
- input row count and snapshot identity;
- partial/final phase marker;
- fallback reason when an expression or type is unsupported.

State may be merged only when schema fingerprint, snapshot identity and
aggregate semantics match.

## ScanDiagnosticExtension

Redacted runtime facts added to the existing diagnostics model:

- batch count and average/max batch rows;
- typed-vector decode rows/bytes;
- selected and materialized columns;
- selection density and late-materialization rows;
- batch aggregate rows/groups;
- batch fallback/admission reasons;
- phase timings and memory/resource-limit events.

No object paths, credentials, raw predicate values or unpinned snapshot data may
be included.
