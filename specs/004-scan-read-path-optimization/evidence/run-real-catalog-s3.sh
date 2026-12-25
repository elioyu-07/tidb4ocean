#!/usr/bin/env bash
set -euo pipefail

# Release-gate command skeleton. The caller must provide the real isolated
# Catalog/S3 environment and the repository's SQL acceptance runner.
: "${TIDB_LAKE_SQL_RUNNER:?set TIDB_LAKE_SQL_RUNNER to the real acceptance runner}"
: "${TIDB_LAKE_CATALOG_PROFILE:?set TIDB_LAKE_CATALOG_PROFILE to the pinned Catalog profile}"
: "${TIDB_LAKE_OBJECT_STORE_PROFILE:?set TIDB_LAKE_OBJECT_STORE_PROFILE to the S3 profile}"

out="${1:-specs/004-scan-read-path-optimization/evidence/perf-p3-read-path.md}"
mkdir -p "$(dirname "$out")"

# The runner is responsible for executing baseline and optimized modes for the
# eight scenarios in quickstart.md and appending redacted rows to $out.
"$TIDB_LAKE_SQL_RUNNER" \
  --catalog-profile "$TIDB_LAKE_CATALOG_PROFILE" \
  --object-store-profile "$TIDB_LAKE_OBJECT_STORE_PROFILE" \
  --modes baseline,optimized \
  --scenarios equality,range,projection,limit,residual,stable-repeat,version-change,cancel \
  --output "$out"

python3 "$(dirname "$0")/validate.py" "$out"
