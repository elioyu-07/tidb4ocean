# P0-2 Iceberg field-ID file mapping

Owner authorization: architecture thread 1ad9287d9e78b5f28c84aaeeed19d994 (2026-12-30).

Pinned logical field IDs and requiredness travel through statement context and split readers. Each Parquet footer is validated and mapped before projection; reordered and mixed files read by ID, optional missing fields are NULL, required missing/duplicate/unknown IDs fail closed. Predicate pruning is disabled when a mapping is active unless a safe physical translation is available; SQL residual evaluation remains authoritative.

## Evidence

- `go test ./pkg/external/parquet -run 'TestArrowDecoder(Maps|Rejects)' -count=1` (pass).
- `go test ./pkg/external/...` and `go test -race ./pkg/external/...` (pass).
- The real Parquet fixture test, physical reorder mapping, optional-column NULL
  materialization, and missing-field-ID rejection are checked in
  `pkg/external/parquet/arrow_decoder_test.go`.
- The same test file now has reproducible mixed physical-layout and
  same-name/new-field-ID cases (`TestArrowDecoderMapsMixedPhysicalLayoutsByFieldID`
  and `TestArrowDecoderDoesNotReuseSameNameWithNewFieldID`).
- `go test -tags=intest ./pkg/executor -run '^TestExternalFieldIDEvolutionSQLAndHybrid$' -count=1`
  (pass) exercises the decoded mixed files through ordinary SQL projection,
  residual filtering, and a Native/External JOIN.
- `bash tests/release-gate/check-external-dependencies.sh` (PASS).
- The previous `audit.py` statement referred to an untracked local artifact and
  has been replaced by the checked-in regression above.
