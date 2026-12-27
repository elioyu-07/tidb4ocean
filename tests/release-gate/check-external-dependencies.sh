#!/usr/bin/env bash
set -euo pipefail

ROOT=$(CDPATH= cd -- "$(dirname -- "${BASH_SOURCE[0]}")/../.." && pwd)
violations=0
while IFS= read -r file; do
  if grep -Eq 'github\.com/pingcap/tidb/pkg/external/(iceberg|parquet)' "$file"; then
    echo "forbidden concrete connector import in generic code: ${file#$ROOT/}" >&2
    violations=$((violations + 1))
  fi
done < <(find "$ROOT/pkg/planner" "$ROOT/pkg/executor" -type f -name '*.go' -not -name '*_test.go' -print)
if (( violations > 0 )); then
  exit 1
fi
echo "external dependency boundary: PASS"
