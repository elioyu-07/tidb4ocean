#!/usr/bin/env bash
set -Eeuo pipefail

# Capture a repeatable same-snapshot reference/indexed comparison for spec 009.
# The script intentionally uses Catalog-qualified SQL and emits only redacted
# metrics.  Deployments that expose page counters can extend the final metrics
# query without changing the scenario set.
: "${INDEX_PRUNING_TABLE:?INDEX_PRUNING_TABLE must be Catalog-qualified, e.g. lake.analytics.cancel_orders}"

PORT=${LAKE_TIDB_PORT:-4000}
OUTPUT=${OUTPUT:-"${TMPDIR:-/tmp}/parquet-index-pruning.tsv"}
SOURCE_TABLE=${INDEX_PRUNING_TABLE##*.}
MYSQL=(mysql --protocol=tcp -h 127.0.0.1 -P "$PORT" -uroot)

sql() { "${MYSQL[@]}" -N -B -e "SET CATALOG = lake; $1"; }

metrics() {
  sql "SELECT SELECTED_FILES,PRUNED_FILES,READ_FILES,\`ROWS\`,\`BYTES\`,SELECTED_ROW_GROUPS,PRUNED_ROW_GROUPS,RETAINED_UNCERTAIN_ROW_GROUPS,PUSHED_DOWN,RESIDUAL,FINAL_STATE,FALLBACKS FROM information_schema.tidb_external_scan_metrics WHERE SOURCE_TABLE = '$SOURCE_TABLE' ORDER BY TABLE_ID DESC LIMIT 1;"
}

hash_result() { sha256sum | awk '{print $1}'; }

run_case() {
  local scenario=$1 mode=$2 query=$3
  sql "$query" >/dev/null # warm-up
  local values=() result='' started ended elapsed
  for _ in 1 2 3; do
    started=$(date +%s%3N)
    result=$(sql "$query")
    ended=$(date +%s%3N)
    elapsed=$((ended-started))
    values+=("$elapsed")
  done
  local sorted p50 p95
  sorted=$(printf '%s\n' "${values[@]}" | sort -n)
  p50=$(printf '%s\n' "$sorted" | sed -n '2p')
  p95=$(printf '%s\n' "$sorted" | tail -1)
  local result_hash metric
  result_hash=$(printf '%s\n' "$result" | hash_result)
  metric=$(metrics | tr '\n' ' ')
  printf '%s\t%s\t1\t3\t%s\t%s\t%s\t%s\n' \
    "$scenario" "$mode" "$p50" "$p95" "$result_hash" "$metric" >>"$OUTPUT"
}

printf 'scenario\tmode\twarmups\trepetitions\tp50_ms\tp95_ms\tresult_sha256\tmetrics\n' >"$OUTPUT"
run_case 'selective_range' 'complete_read' "SELECT COUNT(*),SUM(id) FROM $INDEX_PRUNING_TABLE WHERE ABS(id) >= 1500000;"
run_case 'selective_range' 'indexed' "SELECT COUNT(*),SUM(id) FROM $INDEX_PRUNING_TABLE WHERE id >= 1500000;"
run_case 'equality_miss' 'complete_read' "SELECT COUNT(*),SUM(id) FROM $INDEX_PRUNING_TABLE WHERE ABS(id) = 12345678;"
run_case 'equality_miss' 'indexed' "SELECT COUNT(*),SUM(id) FROM $INDEX_PRUNING_TABLE WHERE id = 12345678;"
run_case 'residual_filter' 'complete_read' "SELECT COUNT(*),SUM(id) FROM $INDEX_PRUNING_TABLE WHERE ABS(id) >= 50000;"
run_case 'limit_100' 'indexed' "SELECT COUNT(*) FROM (SELECT id FROM $INDEX_PRUNING_TABLE WHERE id >= 1500000 LIMIT 100) AS limited;"

echo "wrote $OUTPUT"
