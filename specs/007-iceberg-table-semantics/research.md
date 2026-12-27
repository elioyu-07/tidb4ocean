# Research: Iceberg Table Semantics for TiDB Planning

**Date:** 2026-12-28  
**Scope:** Iceberg partition transforms, field IDs/schema evolution, manifest metrics and delete/snapshot semantics, compared with the current `tidb4ocean` implementation.  
**Primary source:** Apache Iceberg format specification, <https://iceberg.apache.org/spec/> (accessed 2026-12-28). Section names below are the anchors/headings in that specification.

## Executive findings

1. The current connector already uses an important Iceberg subset: REST Catalog metadata, current schema/snapshot, v1-v3 manifest-list/manifest planning, live data-file selection, record counts, partition values, lower/upper bounds, and Parquet execution.
2. The main semantic gap is not “no Iceberg support”; it is that partition and metric metadata are currently treated as loosely keyed values. Iceberg defines partition fields and manifest metrics by **field ID**, and partition pruning must use an **inclusive projection** derived from the table's partition spec used to write each manifest.
3. Delete manifests are currently detected and skipped as scan inputs, but delete application is not implemented. Returning data rows from a table with active position/equality deletes would be incorrect; the safe current behavior is to fail closed or explicitly reject such tables.
4. Schema field IDs are required for correct projection after column rename/reorder/evolution. The current `Field.ID` is materialized into TiDB columns and included in the schema fingerprint, but the Parquet/Iceberg read path does not yet expose a complete ID-based projection/name-mapping contract.
5. Snapshot pinning is already aligned with Iceberg's reader isolation model: Iceberg readers use the snapshot selected from the table metadata and do not see later commits until refresh. The current `ExternalObjectContext` carries snapshot/manifest/schema identity to scan splits.

## 1. Partition specs and transforms

### Iceberg semantic contract

The specification's **Partitioning** section states that data files carry a tuple of partition values; all records in a data file must have the same tuple. A partition spec contains source column ID(s), a partition field ID, a transform, and a partition name. The source IDs—not names or ordinals—define the relationship to the table schema.

The **Partition Transforms** section defines the standard transforms and result types:

- `identity`: source value unchanged;
- `bucket[N]`: 32-bit Murmur3 x86 hash, seed 0, sign bit discarded, modulo `N`;
- `truncate[W]`: width truncation with positive remainder semantics (including negative integer behavior);
- `year`, `month`, `day`, `hour`: temporal transforms with epoch-based result units;
- `void`: always null, used to effectively drop an existing partition field.

All transforms return null for null input. Unknown transforms are ignored for filtering (inclusive projection is true), rather than guessed.

The **Partition Evolution** section permits adding, removing, renaming, or reordering partition fields by creating a new spec ID. Existing partition field IDs should not change; v1 compatibility has additional restrictions. A table may therefore contain files written under multiple partition specs.

The **Scan Planning** section requires converting a query predicate to an **inclusive projection** using the partition spec that wrote each manifest. Inclusive means every row matching the original predicate must be included by the partition predicate; false positives are allowed, false negatives are not. Example: `ts > X` on `day(ts)` projects to `ts_day >= day(X)`. Unknown transforms must not be used to exclude files.

Sources:

- <https://iceberg.apache.org/spec/#partitioning>
- <https://iceberg.apache.org/spec/#partition-transforms>
- <https://iceberg.apache.org/spec/#bucket-transform-details>
- <https://iceberg.apache.org/spec/#truncate-transform-details>
- <https://iceberg.apache.org/spec/#partition-evolution>
- <https://iceberg.apache.org/spec/#scan-planning>

### Current implementation comparison

Current code:

- `pkg/external/iceberg/scan_reader.go:ScanTask` stores `PartitionValues`, `LowerBounds`, and `UpperBounds` as `map[string]any`.
- `pkg/external/iceberg/manifest_avro.go` copies Avro `partition`, `lower_bounds`, and `upper_bounds` maps without decoding field IDs against the manifest's partition spec/schema.
- `pkg/external/iceberg/pruning.go` evaluates simple predicates against those maps and deliberately retains uncertain metadata.
- `pkg/external/iceberg/catalog.go` parses simple SQL conjuncts into `PartitionPredicate` values.

This is a safe prototype shape for deterministic fixtures, but it does not yet model:

- `partition-spec-id` and the partition spec definitions from table metadata;
- source field IDs and partition field IDs;
- transform parameters (`bucket[N]`, `truncate[W]`) and temporal transform units;
- multiple partition specs in one snapshot;
- binary single-value decoding of manifest partition summaries and bounds;
- inclusive projection rules per transform.

**Recommendation:** introduce an immutable, source-neutral partition-spec model keyed by field ID, preserve the writing `partition-spec-id` on every manifest/task, and only prune when the predicate projection is provably inclusive. Unknown transform or missing spec must retain the file and emit an “uncertain” diagnostic.

## 2. Field IDs, schema evolution, and projection

### Iceberg semantic contract

The **Schema Evolution** section allows adding, deleting, renaming, and reordering struct fields plus defined primitive type promotions. Renaming changes the name but **not the field ID**. New fields receive new IDs. Type promotion has restrictions when a field is used by a partition transform: the promotion must not change the transform result (for example, an `int` bucket source may promote to `long`, but not to `string`).

The **Column Projection** section requires selecting columns in data files by field ID because table names and order may change after files are written. For files without IDs, Iceberg specifies a fallback order involving identity partition metadata, `schema.name-mapping.default`, initial defaults, then null. The **Field IDs** / identifier-field section also makes clear that IDs are stable schema identity, not display names.

Sources:

- <https://iceberg.apache.org/spec/#schema-evolution>
- <https://iceberg.apache.org/spec/#column-projection>
- <https://iceberg.apache.org/spec/#identifier-field-ids>
- <https://iceberg.apache.org/spec/#schemas>

### Current implementation comparison

Current code:

- `pkg/external/iceberg/rest_catalog.go:Field` includes `ID`, `Name`, `Required`, and `Type`.
- `pkg/external/iceberg/provider.go:schemaFingerprint` includes schema ID, field ID, name, required bit, and type.
- `schemaColumnsFromMetadata` maps `Field.ID` to TiDB `ColumnInfo.ID` and maps the current schema to columns.
- `pkg/external/iceberg/scan_reader.go` and Parquet projection currently operate through positional/projection indexes after schema materialization.

The current fingerprint and materialization are useful foundations, but the complete Iceberg projection contract is not yet represented. In particular, the implementation needs an explicit field-ID mapping through manifest metrics, Parquet decoder projection, nested fields, missing/default fields, and rename/reorder tests. A schema fingerprint mismatch correctly fails closed, but a matching fingerprint alone does not prove that an old Parquet file's physical columns were projected by Iceberg field ID.

**Recommendation:** define a `FieldID -> logical/physical projection` contract at the connector boundary. Keep field IDs in scan plans and diagnostics, never resolve manifest metric keys by display name alone, and add evolution tests for rename, reorder, add-with-default, drop, and allowed type promotion.

## 3. Manifest files, data-file metrics, and scan planning

### Iceberg semantic contract

The **Manifest File Format** / **Manifest Schema** sections define live entries and data-file content. In v1-v3, a data-file entry includes content (`DATA`, `POSITION_DELETES`, or `EQUALITY_DELETES`), path, format, partition tuple, record count, file size, and metrics maps. Live entries are `EXISTING` or `ADDED` (and corresponding current live statuses); deleted entries are not scan inputs. Within a snapshot, a content file must appear in at most one live manifest entry.

The **Field-level Metrics and Statistics** section defines metrics keyed by field ID: value counts, null counts, NaN counts, lower bounds, and upper bounds. Bounds must be valid for all non-null/non-NaN values. Missing metrics mean unknown—not proof of exclusion.

The **Manifest Lists** section says manifest-list summaries include file counts and partition summaries and may be used to skip manifests before opening them. The **Scan Planning** section permits filtering manifests/files using counts, partition summaries, and column stats, but requires reading every data file that may match the query.

Sources:

- <https://iceberg.apache.org/spec/#manifest-file-format>
- <https://iceberg.apache.org/spec/#manifest-schema>
- <https://iceberg.apache.org/spec/#field-level-metrics-and-statistics>
- <https://iceberg.apache.org/spec/#field-statistics>
- <https://iceberg.apache.org/spec/#manifest-lists>
- <https://iceberg.apache.org/spec/#scan-planning>

### Current implementation comparison

Current code:

- `pkg/external/iceberg/manifest_avro.go` reads manifest list/content and skips non-data manifests; it skips `status == DELETED` entries.
- It extracts `record_count`, partition values, lower bounds, and upper bounds into `ScanTask`.
- `pkg/external/iceberg/provider.go:RowCount` uses record counts only when all tasks have known counts and no delete files.
- `pkg/external/iceberg/pruning.go` emits selected/pruned/retained-uncertain decisions and preserves residual SQL filtering.

Missing or incomplete for full Iceberg semantics:

- `file_size_in_bytes`, `value_counts`, `null_value_counts`, `nan_value_counts`, and manifest-list partition summaries are not part of `ScanTask`/planner cost input;
- metrics are not decoded by field ID with type-aware Iceberg single-value bound decoding;
- manifest `partition-spec-id`, schema ID, content type, sequence numbers, and file format are not preserved in the task identity;
- duplicate live content-file detection is not explicit;
- partition predicates are parsed from a simple string grammar rather than generated from the actual partition spec.

**Recommendation:** extend the connector-neutral scan metadata with validated file metrics (row count, bytes, null counts, bounds, spec ID, schema ID, content type). Feed row/byte estimates to the planner and EXPLAIN, but keep pruning fail-safe: absent or malformed metrics retain the unit or produce a classified metadata error.

## 4. Delete files

### Iceberg semantic contract

The **Delete Formats**, **Position Delete Files**, **Equality Delete Files**, and **Scan Planning** sections define row-level delete application:

- Position deletes identify `(file_path, pos)` rows; they apply only when file path/sequence/partition scope rules match.
- Equality deletes identify rows by one or more table field IDs (`equality_ids`); null equality values match null data values. Dropped columns referenced by an equality delete must still be honored.
- Delete files have the same metrics model as data files; delete metrics can be used to skip delete files that cannot match the scan predicate.
- A scan must apply matching delete files at read time. Delete manifests are not merely metadata to ignore.

Sources:

- <https://iceberg.apache.org/spec/#delete-formats>
- <https://iceberg.apache.org/spec/#position-delete-files>
- <https://iceberg.apache.org/spec/#equality-delete-files>
- <https://iceberg.apache.org/spec/#delete-file-stats>
- <https://iceberg.apache.org/spec/#scan-planning>

### Current implementation comparison

`AvroManifestLoader.Plan` sets `deleteFilesPresent = true` when a manifest-list record has non-data content, marks every resulting data task with `DeleteFilesPresent`, and then `Provider.RowCount` refuses exact metadata count. However, delete entries are not loaded into a delete index and are not applied to decoded data rows. This is intentionally conservative for COUNT, but ordinary SELECT currently needs an explicit safety policy for tables with active deletes: either implement delete application or fail closed with a classified “delete files unsupported” error. Silently scanning only data files is not Iceberg-correct.

## 5. Snapshots, manifest lists, and time travel

### Iceberg semantic contract

The **Snapshots** section defines a snapshot ID, parent, sequence number, timestamp, manifest list/root manifest, summary, and optional schema ID. A snapshot is the table state; its data/delete files are the union of live manifest entries. The **Manifest Lists** section explains that v1-v3 use a manifest list per snapshot and that readers can plan from it. The specification's optimistic-concurrency text states that readers use the snapshot current when table metadata is loaded and do not see later changes until refresh.

The **Point in Time Reads (Time Travel)** section requires timestamp-based time travel to use `snapshot-log` to find the table state immediately before the requested timestamp; missing snapshot-log metadata should produce an informative error. Snapshot references also support branches/tags.

Sources:

- <https://iceberg.apache.org/spec/#snapshots>
- <https://iceberg.apache.org/spec/#manifest-lists>
- <https://iceberg.apache.org/spec/#point-in-time-reads-time-travel>
- <https://iceberg.apache.org/spec/#snapshot-references>

### Current implementation comparison

Current code loads `current-snapshot-id` and manifest list, then pins snapshot/schema/manifest list in `ExternalObjectContext`; `PlanParallelScan` propagates snapshot ID and manifest list into every `ScanSplit`. This matches the current-snapshot read contract. There is no user-selected snapshot ID, timestamp lookup via snapshot log, branch/tag resolution, or historical metadata selection yet.

## 6. Scope recommendation for feature 007

### P0 (this feature)

- Parse and retain table `format-version`, `partition-specs`, current/default spec ID, manifest `partition-spec-id`, schema ID, content type, and file metrics.
- Build field-ID keyed schema and partition-spec models.
- Implement safe inclusive projection for `identity`, `truncate`, temporal transforms, and bucket where the hash/type semantics are fully tested; unknown transforms remain uncertain.
- Feed selected/pruned files, estimated rows/bytes, and metric provenance into planner/EXPLAIN.
- Add correctness tests for multiple specs, renamed/reordered columns, missing metrics, negative truncate values, timestamp/day transforms, and unknown transforms.

### Explicitly defer

- Position/equality delete application (separate feature because it changes row semantics and requires delete-file planning/indexing).
- User-visible time travel/branch/tag syntax (separate feature because it requires snapshot-log/reference resolution and SQL semantics).
- Iceberg writes/commit and v4 root-manifest/column-file semantics.

### Release gates

- Optimized and complete-read reference results are byte/row/type/NULL equivalent.
- Every pruned unit has a valid inclusive-projection proof bound to the manifest spec ID, schema ID, and pinned snapshot.
- Missing/unknown/malformed metadata never drops rows: retain or fail closed.
- Planner estimates and EXPLAIN show provenance (record count/bytes/bounds) without paths, credentials, or signed URLs.
- Real REST Catalog + object-store journey verifies at least two partition specs and schema rename/reorder fixtures before product acceptance.
