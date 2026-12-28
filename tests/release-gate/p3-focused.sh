#!/usr/bin/env bash
set -euo pipefail

# Focused, deterministic P3 gate. The real Catalog/S3 journey remains a
# separate environment-dependent release step documented in quickstart.md.
go test ./pkg/external/... -count=1
go test ./pkg/external/... -race -count=1
go test ./pkg/external/parquet/... -count=1
go test -race ./pkg/external/parquet/... -count=1
python3 specs/009-parquet-index-pruning/evidence/validate.py
go test -tags=intest ./pkg/executor -run 'TestExternalTableReader' -count=1
