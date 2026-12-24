#!/usr/bin/env bash
set -Eeuo pipefail

# Verify that deployment failures are surfaced as classified SQL errors rather
# than empty results or successful CREATE EXTERNAL TABLE statements.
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

expect_error 'credential profile not found' \
  "CREATE EXTERNAL TABLE test.release_bad_credential WITH (connector='iceberg', catalog_profile='lake_catalog', namespace='analytics', table='orders', credential_profile='missing_profile');"
expect_error 'iceberg table not found' \
  "CREATE EXTERNAL TABLE test.release_missing_catalog WITH (connector='iceberg', catalog_profile='lake_catalog', namespace='missing_namespace', table='orders', credential_profile='lake_s3');"
expect_error 'unsupported Iceberg type' \
  "CREATE EXTERNAL TABLE test.release_bad_schema WITH (connector='iceberg', catalog_profile='lake_catalog', namespace='analytics', table='bad_schema', credential_profile='lake_s3');"

echo 'failure classification checks passed'
