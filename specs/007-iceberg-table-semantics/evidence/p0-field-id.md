# P0-2 Iceberg field-ID file mapping

Owner authorization: architecture thread 1ad9287d9e78b5f28c84aaeeed19d994 (2026-12-30).

Pinned logical field IDs and requiredness travel through statement context and split readers. Each Parquet footer is validated and mapped before projection; reordered and mixed files read by ID, optional missing fields are NULL, required missing/duplicate/unknown IDs fail closed. Predicate pruning is disabled when a mapping is active unless a safe physical translation is available; SQL residual evaluation remains authoritative.

## Evidence

- go test ./pkg/external/parquet -run TestArrowDecoder(Maps|Rejects) -count=1 (pass).
- go test ./pkg/external/... (pass).
- Local audit.py repeated 3 times: reordered, mixed-file and reused-field scenarios match expected rows, filters, counts and sums.
- Release dependency boundary: bash tests/release-gate/check-external-dependencies.sh (PASS).
- Full local matrix reports 0 matrix differences and 19 known P1 assertion differences (native catalog system-table/parser compatibility), not claimed as P0 acceptance or release readiness.
