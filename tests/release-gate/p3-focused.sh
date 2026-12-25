#!/usr/bin/env bash
set -euo pipefail

# Focused, deterministic P3 gate. The real Catalog/S3 journey remains a
# separate environment-dependent release step documented in quickstart.md.
go test ./pkg/external/... -count=1
go test ./pkg/external/... -race -count=1
go test -tags=intest ./pkg/executor -run 'TestExternalTableReader' -count=1
