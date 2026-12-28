#!/usr/bin/env bash
set -Eeuo pipefail
ROOT_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)
cd "$ROOT_DIR"
go test ./pkg/external/scan -run 'TestColumnarResourceBudgetReleasesRemotePermitsAcrossRepeatedRuns' -count=1
go test -race ./pkg/external/scan -run 'TestColumnarResourceBudgetReleasesRemotePermitsAcrossRepeatedRuns' -count=1
echo 'columnar resource safety passed'
