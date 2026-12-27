# Real Catalog/S3/TiKV acceptance and performance evidence (2026-12-28)

## Environment

- Compose project: `tiocean-full`.
- Iceberg REST: `28181`; MinIO: `19010`; Lake TiDB: `24000`; Native TiDB:
  `24001`.
- Lake and Native containers were recreated from
  `tidb4ocean/tidb:iceberg-007`; the REST and MinIO volumes were retained.
- The REST Catalog returned `defaults`/`overrides` from `/v1/config`, and the
  Catalog-native path was used (`CREATE EXTERNAL CATALOG` + `SET CATALOG`).

The remote `analytics.feature007_orders` table was created in the retained
Catalog/warehouse with real Parquet data.  Its current snapshot is
`5213707435378026890`, has five live data files and eight rows, and contains:

- snapshot schema 0 with `customer_id` (field ID 2) and snapshot schema 1 with
  the same field ID renamed to `customer_key`;
- writing partition spec 0 (`truncate[10](event_time)`) and spec 1
  (`bucket[16](customer_id)`) in the same table history;
- a complete-read reference and a transform predicate that can be checked
  against the same snapshot.

The existing `analytics.cancel_orders` table (14 files, 10,000,005 rows) was
used only for the long-running cancellation check.

## Release-gate journey

The following command was run with all stages enabled (registration,
discovery, projection, count, transform predicate, hybrid query, EXPLAIN,
metrics, snapshot repeat, classified failures, cancellation, and Native
isolation):

```text
COMPOSE_PROJECT_NAME=tiocean-full MINIO_PORT=19010 ICEBERG_REST_PORT=28181 \
LAKE_TIDB_PORT=24000 NATIVE_TIDB_PORT=24001 \
EXTERNAL_CATALOG_DDL="DROP EXTERNAL CATALOG IF EXISTS lake; CREATE EXTERNAL CATALOG lake WITH (provider='iceberg-rest', credential_profile='lake_s3', owner='root');" \
CATALOG_DISCOVERY_SQL="SET CATALOG = lake; SELECT event_time,customer_key,payload FROM analytics.feature007_orders LIMIT 1;" \
PROJECTION_SQL="SET CATALOG = lake; SELECT event_time,customer_key,payload FROM analytics.feature007_orders WHERE event_time = 2026010101;" \
COUNT_SQL="SET CATALOG = lake; SELECT COUNT(*) FROM analytics.feature007_orders;" \
PARTITION_SQL="SET CATALOG = lake; SELECT COUNT(*) FROM analytics.feature007_orders WHERE event_time = 2026010101;" \
HYBRID_SQL="SET CATALOG = lake; SELECT n.id, e.payload FROM release_gate_native.native_lookup n JOIN analytics.feature007_orders e ON e.customer_key = n.id LIMIT 10;" \
EXPLAIN_SQL="SET CATALOG = lake; EXPLAIN SELECT event_time,customer_key FROM analytics.feature007_orders WHERE event_time = 2026010101;" \
FAILURE_CHECK_CMD="LAKE_TIDB_PORT=24000 tests/release-gate/check-failures.sh" \
CANCELLATION_CHECK_CMD="... tests/release-gate/cancel-long-query.sh" \
ISOLATION_TABLE="analytics.feature007_orders" tests/release-gate/run.sh e2e
```

Result: **`release-gate end-to-end journey passed`**.  The observed values
included `COUNT(*) = 8`, transform predicate count `= 1`, a successful
Catalog-qualified hybrid query, classified missing-Catalog/namespace/provider
errors, cancellation without a partial result, and no external table visible
in Native TiDB.  The cancellation run reported query `2097340` interrupted.

The metadata metrics row for the transform predicate was:

```text
snapshot=5213707435378026890 selected_files=5 pruned_files=0 read_files=1
rows=1 bytes=217 selected_row_groups=1 pruned_row_groups=4
pushed_down="analytics.feature007_orders.event_time = 2026010101"
final_state=succeeded
```

The complete-read reference row was stable at eight rows and 1,160 bytes;
the optimized predicate read one file/row group and returned one row.  The
field-ID rename was verified by querying `customer_key`; querying the old
`customer_id` name failed with `Unknown column`, proving no ordinal fallback.

## Result hashes and timing proxy

Ten repeated host-side client runs were collected after one warm-up.  These
are P50/P95 proxies (they include the MySQL client connection and are not a
server-only benchmark):

| query | rows | result SHA-256 | P50 | P95 |
| --- | ---: | --- | ---: | ---: |
| complete read, ordered | 8 | `3af00ef2df41cfffe37417f15c5bb21b8e245aae801b90387cdcf316c0224316` | 53.4 ms | 55.8 ms |
| `event_time = 2026010101` | 1 | `7e6ad044946a63e8ccd222a3c0ff945eb1b45a0b60255cf72cf293ad0c4b17a6` | 44.0 ms | 45.4 ms |

The optimized result hash was also stable across the five-run repetition used
for the release-gate snapshot.  No fixed percentage improvement is claimed;
the paired numbers are provided only as reproducible evidence for this small
fixture.

## Unsupported content and safety checks

- `go test ./pkg/external/iceberg -run 'Test(IcebergMetadata|Unsupported|Manifest|MetadataMetrics)' -count=1`
  passed.  These tests cover active position/equality deletes, Iceberg v4/root
  manifest content, malformed metrics, duplicate live files, and identity
  mismatches; each fails before a batch is delivered.
- The retained remote table did not contain active delete files or a v4/root
  manifest.  Therefore the real journey does not claim a remote delete/v4
  fixture; the unsupported-content contract is evidenced by the deterministic
  tests above and remains fail-closed for any such remote input.
- A direct Native TiDB query for `analytics.feature007_orders` returned
  `ERROR 1146 (42S02)`, confirming physical Native isolation while Lake
  Capability is enabled only in the Lake instance.

## Remote-fixture limitation

The release warehouse is now a real two-spec/field-rename fixture, but the
Parquet files use the currently supported numeric Iceberg types.  Temporal
transform vectors (year/month/day/hour), null/NaN and malformed metric cases
remain covered by the deterministic Iceberg contract suite rather than this
small operator fixture.  This is an explicit scope note, not a skipped gate.
