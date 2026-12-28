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

if [[ -n "${COLUMNAR_GUARDRAIL_INPUT:-}" ]]; then
  python3 - "$COLUMNAR_GUARDRAIL_INPUT" <<'PY'
import csv, sys
path = sys.argv[1]
with open(path, newline='') as handle:
    rows = csv.DictReader(handle)
    for row in rows:
        name = row['scenario']
        before_p50 = float(row['before_p50_ms'])
        after_p50 = float(row['after_p50_ms'])
        before_p95 = float(row['before_p95_ms'])
        after_p95 = float(row['after_p95_ms'])
        if name in {'equality_hit', 'equality_miss', 'limit', 'selective_range'}:
            if after_p50 > before_p50 * 1.05 or after_p95 > before_p95 * 1.10:
                raise SystemExit(f'{name}: regression exceeds 5% P50 / 10% P95')
        if name == 'selective_projection':
            before_bytes = float(row['materialized_before_bytes'])
            after_bytes = float(row['materialized_after_bytes'])
            if before_bytes > 0 and after_bytes > before_bytes * 0.50 and not row.get('documented_blocker'):
                raise SystemExit(f'{name}: materialized bytes did not drop by 50%')
print('columnar benchmark guardrails passed')
PY
fi
