# Feature-Scoped Acceptance Evidence (2026-12-27)

## Focused contract/runtime gate

```bash
go test ./pkg/external/...
```

Result: PASS (`external`, `iceberg`, `parquet`, and `scan`).

## Focused race gate

```bash
go test -race -tags=intest ./pkg/external/... ./pkg/executor \
  -run 'Test(BatchEnvelope|ExternalBatchEnvelope|ExternalTableReaderExec|Columnar|MockExternalTable|Parallel)' -count=1

go test -race -tags=intest ./pkg/planner/core \
  -run 'Test(MixedJoinExternalPlanPolicy|ExternalPolicyDecision|FilterStaleExternalIndexJoinCandidates|FilterUnsafeExternalIndexJoinCandidates|MixedJoin|NativeJoin)' -count=1
```

Result: PASS for the selected feature-scoped tests. The first command includes
external packages and executor lifecycle/columnar paths; the second covers the
external planner policy and mixed-join safety paths.

## Dependency boundary gate

```bash
./tests/release-gate/check-external-dependencies.sh
```

Result: PASS. Generic planner/executor production files do not import concrete
Iceberg or Parquet packages.

## Known non-blocking repository baseline failures

A broader executor run still reaches unrelated `TestParallelApply`/DDL ingest
environment failures, and previous project evidence records vector-index, slow-log,
context-cancel, golden, visit-info, skyline, and fine-grained-shuffle baseline
failures. These are not reclassified as failures of the runtime/batch/policy
feature without a focused reproduction.

## Real Catalog/S3/TiKV release journey

Environment used the existing real stack (`tiocean-full`): Lake TiDB on
`127.0.0.1:24000`, independent Native TiDB on `127.0.0.1:24001`, Iceberg REST
Catalog on `127.0.0.1:28181`, and MinIO on `127.0.0.1:19010`. The warehouse
contains the real `analytics.cancel_orders` Iceberg table (14 Parquet files,
10,000,005 rows, snapshot `2937385032606762685`).

```bash
COMPOSE_PROJECT_NAME=tiocean-full \
MINIO_PORT=19010 ICEBERG_REST_PORT=28181 \
LAKE_TIDB_PORT=24000 NATIVE_TIDB_PORT=24001 \
EXTERNAL_CATALOG_DDL="DROP EXTERNAL CATALOG IF EXISTS lake; CREATE EXTERNAL CATALOG lake WITH (provider='iceberg-rest', credential_profile='lake_s3', owner='root');" \
CATALOG_DISCOVERY_SQL="SET CATALOG = lake; SELECT * FROM analytics.cancel_orders LIMIT 1;" \
... tests/release-gate/run.sh e2e
```

Result: **PASS**. The eight stages covered profile/config validation, Catalog
registration and discovery, projection/filter/LIMIT/COUNT, Native/External
hybrid join, EXPLAIN and ScanMetrics, snapshot stability, classified failures,
cancellation with no partial result, and physical isolation. The gate reported
the pinned snapshot/schema fingerprint and no secret-bearing fields.

Additional release checks:

- **Restart/worker restoration:** after restarting the Lake TiDB container, the
  same table returned 10,000,005 rows with the same min/max IDs and EXPLAIN
  snapshot/schema identity. `go test -race ./pkg/external -run
  'TestRuntimeWorker|TestExternalRuntime|TestCatalog' -count=1` passed.
- **Authorization:** a temporary user with no Catalog Usage privilege received
  `external catalog permission denied: usage on lake`; the user was removed.
- **Transient Catalog failure:** stopping the REST Catalog produced the
  classified `iceberg REST Catalog unavailable` error with no result; after
  restart the table again returned 10,000,005 rows.
- **Cancellation/no partial result:** `cancel-long-query.sh` passed and reported
  `query 2097190 interrupted without a result`.

The provider-boundary check was fixed in `cmd/tidb-server/main.go`: Catalog
descriptors with an unsupported provider now return the stable
`external table provider is not registered` error instead of being silently
routed through the Iceberg factory.

## Performance rerun

The canonical selective join, LIMIT 100, and metadata COUNT rerun is recorded in
`evidence/performance.md`; LIMIT/COUNT remained within the T001 envelopes and
the selective path retained correct source metrics. T052 repeated the selective
join with 30 persistent-client runs for baseline/runtime-decoupling A/B: the
P50 delta was +0.8% and the P95-proxy delta +6.1%, restoring the SC-005
5%/10% guardrails. The feature is performance-complete for this gate.

## Repository-wide race attempt

```bash
timeout 120s go test -race -tags=intest ./pkg/external/... ./pkg/planner/core ./pkg/executor
```

Result: timed out after 120 seconds (exit 124) during the broad planner/executor
build/test run. External package race targets completed before the timeout. The
feature-scoped race commands above remain the authoritative green gate; the
repository-wide timeout is recorded rather than reclassified as a feature pass.

## Spec Kit analyze/converge

Analyze checked all 12 FRs, 7 buildable SCs, data-model field citations, plan
boundaries, and Constitution I–VII. It found zero unresolved requirements,
ambiguities, duplications, coverage gaps, or constitutional conflicts; the plan
source tree was refreshed to name the actual completed split files. Converge
initially found no structural gaps; after the strict performance sample, it
appended T052 for the SC-005 guardrail. Product owner acceptance was the final
human gate when this evidence was written; it was subsequently closed by the
project owner's centralized manual-closure instruction in thread message
`746115d807e579b93caf11e6b75674ca` on 2026-12-31.
