#!/usr/bin/env bash
set -Eeuo pipefail

# Columnar benchmark harness. The caller supplies a command that emits one JSON
# object per scenario; this wrapper adds a stable CSV schema for before/after/
# Spark comparisons without embedding engine-specific credentials or SQL.
OUTPUT=${OUTPUT:-"${TMPDIR:-/tmp}/columnar-benchmark.csv"}
COMMAND=${COLUMNAR_BENCHMARK_COMMAND:-}

printf 'engine,scenario,iteration,p50_ms,p95_ms,rows,result_sha256,source_bytes,materialized_bytes,selected_pages,fallback_reason\n' >"$OUTPUT"
if [[ -z "$COMMAND" ]]; then
  echo "wrote benchmark schema to $OUTPUT (set COLUMNAR_BENCHMARK_COMMAND to collect runs)"
  exit 0
fi

# The command is responsible for using one warm-up plus timed iterations and
# printing CSV rows that match the header. We deliberately avoid eval so the
# benchmark cannot accidentally reinterpret SQL or credentials.
while IFS= read -r row; do
  [[ -z "$row" ]] && continue
  printf '%s\n' "$row" >>"$OUTPUT"
done < <(bash -c "$COMMAND")
echo "wrote benchmark results to $OUTPUT"
