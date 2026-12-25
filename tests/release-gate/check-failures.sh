#!/usr/bin/env bash
set -Eeuo pipefail

# Verify that Catalog-native deployment failures are surfaced as classified SQL
# errors rather than empty results or successful queries. The release gate must
# not reintroduce the legacy per-table DDL path as a second public workflow.
MYSQL=(mysql --protocol=tcp -h 127.0.0.1 -P "${LAKE_TIDB_PORT:-4000}" -uroot)
expect_error() {
  local expected=$1
  shift
  local output rc
  set +e
  output=$("${MYSQL[@]}" -e "$*" 2>&1)
  rc=$?
  set -e
  if (( rc == 0 )); then
    echo "expected SQL failure: ${expected}" >&2
    return 1
  fi
  if ! grep -Fq "$expected" <<<"$output"; then
    echo "missing error class ${expected}: ${output}" >&2
    return 1
  fi
}

expect_error 'external catalog not found' \
  "SELECT * FROM missing.analytics.fact_sales LIMIT 1;"
expect_error 'iceberg table not found' \
  "SELECT * FROM lake.missing_namespace.fact_sales LIMIT 1;"

# A Catalog descriptor can be created without contacting the remote source. The
# first query through an unsupported provider must fail closed and the temporary
# descriptor must always be removed so repeated gate runs remain isolated.
bad_catalog=release_gate_bad_provider
"${MYSQL[@]}" -e "DROP EXTERNAL CATALOG IF EXISTS ${bad_catalog};" >/dev/null 2>&1 || true
cleanup() {
  "${MYSQL[@]}" -e "DROP EXTERNAL CATALOG IF EXISTS ${bad_catalog};" >/dev/null 2>&1 || true
}
trap cleanup EXIT
expect_error 'external table provider is not registered' \
  "CREATE EXTERNAL CATALOG ${bad_catalog} WITH (provider='unsupported', credential_profile='lake_s3'); SELECT * FROM ${bad_catalog}.analytics.fact_sales LIMIT 1;"

echo 'Catalog-native failure classification checks passed'
