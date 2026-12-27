# Data Model: Iceberg Table Semantics and Metadata-Aware Planning

## IcebergTableMetadata

Statement-start metadata loaded from the REST Catalog and the table metadata
file. It is immutable after validation.

| Field | Type | Rules |
|---|---|---|
| `format_version` | integer | Required; supported values are 1, 2, or 3. Other values fail closed. |
| `metadata_location` | opaque reference | Required for the pinned context; never rendered in ordinary diagnostics. |
| `current_schema_id` | integer | Must resolve to one schema in `schemas`. |
| `schemas` | list of `IcebergSchemaField` groups | Field IDs are unique within one schema and stable across rename/reorder. |
| `default_partition_spec_id` | integer | Must resolve to one `partition_specs` entry. |
| `partition_specs` | list of `IcebergPartitionSpec` | Spec IDs are unique; source IDs must resolve to schema fields. |
| `current_snapshot_id` | integer | Must resolve to one current snapshot with a manifest list. |
| `snapshots` | list of snapshot records | Snapshot ID, schema ID, sequence/timestamp, and manifest-list reference are retained when present. |

The model must retain all partition specs referenced by manifests in the pinned
snapshot, not only the table's default spec.

## IcebergSchemaField / IcebergFieldBinding

`IcebergSchemaField` is the source schema fact. `IcebergFieldBinding` is the
validated mapping used by TiDB planning.

| Field | Type | Rules |
|---|---|---|
| `field_id` | integer | Positive and unique within the schema. This is the identity key. |
| `name` | string | Current display/logical name; may change without changing `field_id`. |
| `type` | Iceberg type | Must have a safe TiDB/Parquet mapping for the requested query. |
| `required` | boolean | Preserved for NULL semantics. |
| `logical_column_id` | integer | TiDB column identity after materialization. |
| `logical_ordinal` | integer | Convenience only; never the source identity. |

A binding lookup by field ID is authoritative. Name/ordinal lookups are only
adapters for SQL expression resolution after the field-ID binding has been
validated.

## IcebergPartitionSpec and IcebergPartitionField

A partition spec is versioned independently from the table schema. A manifest
entry uses the spec that wrote its data file.

| Field | Type | Rules |
|---|---|---|
| `spec_id` | integer | Stable identifier carried by every planned manifest/task. |
| `fields` | list of `IcebergPartitionField` | Field IDs are unique within the spec. |
| `source_field_id` | integer | Must resolve through the pinned schema. |
| `partition_field_id` | integer | Stable identity across partition evolution where the spec permits it. |
| `name` | string | Partition field name; not used as the only identity. |
| `transform` | enum + parameter | `identity`, `bucket[N]`, `truncate[W]`, `year`, `month`, `day`, `hour`, or `void`. Unknown transforms are uncertain. |

Partition transform evaluation is inclusive: a projected partition predicate may
produce false positives, but every row satisfying the original SQL predicate
must remain in an eligible file. `void` and unknown transforms never prove
exclusion.

## IcebergManifestTask

One manifest-derived planning unit before it becomes one or more connector-
neutral `ScanSplit`s.

| Field | Type | Rules |
|---|---|---|
| `snapshot_id` | integer/string | Must equal the pinned statement snapshot. |
| `manifest_path` | opaque reference | Used internally for split identity; never emitted in redacted diagnostics. |
| `partition_spec_id` | integer | Required to select the correct transform for this manifest. |
| `content` | enum | `data`, `position_deletes`, or `equality_deletes`. Only `data` is executable in this feature; delete content fails closed. |
| `schema_id` | integer | Must be compatible with the pinned schema or produce a classified mismatch. |
| `data_files` | list | Each live data file carries metrics and partition tuple. |
| `status` | enum | Only live `ADDED`/`EXISTING` entries are scan inputs; `DELETED` entries are excluded. |

A live data file must not appear twice in the planned content set. Duplicate
identity is a metadata error, not an invitation to return duplicate rows.

## IcebergDataFileMetrics

Normalized, optional metrics for one data file. Metrics are keyed by Iceberg
field ID and preserve unknown state explicitly.

| Field | Type | Rules |
|---|---|---|
| `record_count` | optional int64 | Non-negative when present; unknown is not zero. |
| `file_size_bytes` | optional int64 | Non-negative when present; unknown is not zero. |
| `value_counts` | map[field ID]optional int64 | Non-negative; absent means unknown. |
| `null_value_counts` | map[field ID]optional int64 | Non-negative and no greater than record count when both known. |
| `nan_value_counts` | map[field ID]optional int64 | Non-negative; retained for floating-point safety. |
| `lower_bounds` | map[field ID]typed scalar | Decode with the Iceberg type; malformed bytes are unknown/error by policy. |
| `upper_bounds` | map[field ID]typed scalar | Decode with the Iceberg type; malformed bytes are unknown/error by policy. |
| `provenance` | enum | `manifest`, `manifest_list_summary`, `parquet_footer`, or `unknown`. |

Metrics are never converted to a zero default. A planner may use known row/byte
values; an unknown value triggers conservative cost behavior.

## IcebergMetadataDecision

A redacted proof record for one file or metadata unit.

| Field | Type | Rules |
|---|---|---|
| `unit_id` | stable opaque ID | Stable within the statement; no raw path. |
| `decision` | `selected`, `pruned`, `retained_uncertain` | `pruned` requires an inclusive proof. |
| `metadata_source` | enum | `partition`, `file_bounds`, `manifest_summary`, or `unknown`. |
| `field_ids` | list[int] | IDs used by the proof; no display-name-only proof. |
| `partition_spec_id` | integer | Required for partition decisions. |
| `snapshot_id` | string | Must match pinned context. |
| `schema_fingerprint` | string | Must match pinned context. |
| `reason` | redacted string | Stable classification; no SQL/path/secret. |

## ExternalPlannerStats

Source-neutral facts consumed by existing planner policy and EXPLAIN.

| Field | Type | Rules |
|---|---|---|
| `rows` | optional float64 | Known only when derived from validated metrics; never NaN/Inf. |
| `bytes` | optional int64 | Known only when validated; never negative. |
| `files_selected` | int64 | Non-negative. |
| `files_pruned` | int64 | Non-negative and no greater than planned files. |
| `metric_provenance` | list | Identifies which facts were available. |
| `unknown_reasons` | list | Stable reasons such as `missing_file_size`, `field_id_unmapped`, `unsupported_transform`. |
| `snapshot_id` / `schema_fingerprint` | pinned identity | Must match the plan context. |

The envelope is source-neutral. Generic planner/executor code consumes rows,
bytes, and unknown reasons without importing Iceberg or Parquet packages.

## UnsupportedMetadataError

Stable classes include:

- `unsupported_iceberg_format_version`
- `unsupported_manifest_content`
- `delete_semantics_unsupported`
- `partition_spec_missing`
- `field_id_unmapped`
- `invalid_metric_encoding`
- `snapshot_or_schema_mismatch`

Errors are classified for SQL/EXPLAIN and may include safe identifiers, but never
raw endpoints, object paths, credentials, signed URLs, or SQL text.

## Lifecycle and ownership invariants

1. Metadata is loaded once at statement planning and bound to one snapshot/schema.
2. Manifest tasks and decisions cannot outlive the statement context or replace
   its snapshot with a refresh.
3. A pruned unit must have an inclusive proof; uncertain units remain eligible.
4. Metrics are immutable facts; reader/runtime counters are separate and must
   not overwrite planning provenance.
5. Unsupported delete/v4 metadata fails before rows are delivered.
6. Existing ScanSplit/batch ownership and cancellation contracts remain the sole
   owners of reader resource cleanup.
