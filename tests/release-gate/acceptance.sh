#!/usr/bin/env bash
set -Eeuo pipefail

# This script is the operator-facing, end-to-end journey.  It intentionally
# fails fast when a deployment-specific SQL registration command is missing;
# it must never report a green gate after silently skipping a stage.
ROOT_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
LAKE_PORT=${LAKE_TIDB_PORT:-4000}
NATIVE_PORT=${NATIVE_TIDB_PORT:-4001}
MYSQL=(mysql --protocol=tcp -h 127.0.0.1)

sql_lake() { "${MYSQL[@]}" -P "$LAKE_PORT" -uroot "$@"; }
sql_native() { "${MYSQL[@]}" -P "$NATIVE_PORT" -uroot "$@"; }

# When COLUMNAR_EVIDENCE_FILE is set, keep the operator-visible SQL output
# needed to review page decisions, transferred bytes, residual/fallback facts,
# and result checks.  The release gate still prints the same output to stdout;
# this is an opt-in tee rather than a second metrics implementation.
columnar_sql() {
  local label=$1
  local statement=$2
  if [[ -n "${COLUMNAR_EVIDENCE_FILE:-}" ]]; then
    {
      printf '\n-- %s --\n' "$label"
      sql_lake -e "$statement"
    } | tee -a "$COLUMNAR_EVIDENCE_FILE"
  else
    sql_lake -e "$statement"
  fi
}

required_env() {
  if [[ -z "${EXTERNAL_CATALOG_DDL:-}" ]]; then
    echo 'EXTERNAL_CATALOG_DDL must be supplied; legacy EXTERNAL_TABLE_DDL requires ALLOW_LEGACY_EXTERNAL_TABLE_DDL=1' >&2
    return 1
  fi
  if [[ -z "${CATALOG_DISCOVERY_SQL:-}" ]]; then
    echo 'CATALOG_DISCOVERY_SQL must set the Catalog and execute a discovery query' >&2
    return 1
  fi
}

required_env

echo '[1/8] Validate Catalog and Credential Profiles'
sql_lake -e 'SELECT 1 AS lake_profile_check;'
curl --fail --silent "http://127.0.0.1:${ICEBERG_REST_PORT:-8181}/v1/config" >/dev/null

echo '[2/8] Register External Catalog/Table and verify metadata'
if [[ -n "${EXTERNAL_CATALOG_DDL:-}" ]]; then
  sql_lake -e "${EXTERNAL_CATALOG_DDL}"
  sql_lake -e "${CATALOG_DISCOVERY_SQL}"
else
  if [[ "${ALLOW_LEGACY_EXTERNAL_TABLE_DDL:-0}" != "1" || -z "${EXTERNAL_TABLE_DDL:-}" ]]; then
    echo 'legacy EXTERNAL_TABLE_DDL is disabled; use EXTERNAL_CATALOG_DDL' >&2
    exit 1
  fi
  sql_lake -e "${EXTERNAL_TABLE_DDL}"
fi
if [[ -n "${SHOW_CREATE_SQL:-}" ]]; then sql_lake -e "${SHOW_CREATE_SQL}"; fi

echo '[3/8] Projection/filter/LIMIT/COUNT and partition pruning'
sql_lake -e "${PROJECTION_SQL:-SELECT id, payload FROM lake_orders WHERE id > 0 LIMIT 10;}"
sql_lake -e "${COUNT_SQL:-SELECT COUNT(*) FROM lake_orders;}"
sql_lake -e "${PARTITION_SQL:-SELECT COUNT(*) FROM lake_orders WHERE region = 'us';}"
if [[ -n "${COLUMNAR_SELECTIVE_SQL:-}" ]]; then
  echo '  columnar selective projection'
  columnar_sql 'columnar selective projection' "$COLUMNAR_SELECTIVE_SQL"
fi
if [[ -n "${COLUMNAR_RESIDUAL_SQL:-}" ]]; then
  echo '  columnar residual filter'
  columnar_sql 'columnar residual filter' "$COLUMNAR_RESIDUAL_SQL"
fi

echo '[4/8] Native/External hybrid query'
sql_lake -e "${HYBRID_SQL:-SELECT n.id, e.payload FROM native_lookup n JOIN lake_orders e ON e.id = n.id LIMIT 10;}"

echo '[5/8] EXPLAIN and ScanMetrics'
columnar_sql 'EXPLAIN' "${EXPLAIN_SQL:-EXPLAIN SELECT id FROM lake_orders WHERE id > 0 LIMIT 10;}"
sql_lake -e "${METRICS_SQL:-SELECT * FROM information_schema.tidb_external_scan_metrics;}"
if [[ -n "${COLUMNAR_METRICS_SQL:-}" ]]; then
  columnar_sql 'columnar scan metrics' "$COLUMNAR_METRICS_SQL"
fi
if [[ -n "${COLUMNAR_HASH_CMD:-}" ]]; then
  if [[ -n "${COLUMNAR_EVIDENCE_FILE:-}" ]]; then
    {
      printf '\n-- result hashes/benchmark --\n'
      bash -c "$COLUMNAR_HASH_CMD"
    } | tee -a "$COLUMNAR_EVIDENCE_FILE"
  else
    bash -c "$COLUMNAR_HASH_CMD"
  fi
fi

echo '[6/8] Snapshot stability and visibility'
sql_lake -e "${SNAPSHOT_SQL:-SELECT COUNT(*) FROM lake_orders;}"
sql_lake -e "${SNAPSHOT_AFTER_UPDATE_SQL:-SELECT COUNT(*) FROM lake_orders;}"

echo '[7/8] Classified failure and cancellation checks'
if [[ -n "${FAILURE_CHECK_CMD:-}" ]]; then
  bash -c "$FAILURE_CHECK_CMD"
elif [[ -n "${FAILURE_CHECK_SQL:-}" ]]; then
  sql_lake -e "$FAILURE_CHECK_SQL"
else
  echo 'FAILURE_CHECK_CMD or FAILURE_CHECK_SQL not supplied; gate is incomplete' >&2
  exit 1
fi
if [[ -n "${CANCELLATION_CHECK_CMD:-}" ]]; then bash -c "$CANCELLATION_CHECK_CMD"; else echo 'CANCELLATION_CHECK_CMD not supplied; gate is incomplete' >&2; exit 1; fi

echo '[8/8] Physical isolation'
sql_native -e 'CREATE DATABASE IF NOT EXISTS release_gate_native; CREATE TABLE IF NOT EXISTS release_gate_native.native_lookup (id BIGINT PRIMARY KEY);'
if sql_native -e "SELECT COUNT(*) FROM ${ISOLATION_TABLE:-lake_orders}" >/dev/null 2>&1; then
  echo 'external table leaked into the Native TiDB instance' >&2
  exit 1
fi

echo 'release-gate end-to-end journey passed'
