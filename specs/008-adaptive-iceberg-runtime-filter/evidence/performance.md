# Paired Iceberg Runtime-Filter Performance Evidence (2026-12-28)

The real Catalog/MinIO paired matrix is recorded in
`us1-adaptive-pruning.md` for snapshot `2937385032606762685`: exact 10K keys
read 1/14 files; contiguous 100K keys read 1/14 files and 7,200,000 B (99.0%
less than the 720,000,360 B complete scan); spread 1M keys conservatively read
14/14 files. All result counts matched complete-read references. These numbers
are local paired measurements, not a production percentile claim.

The release-gate hybrid query on the same stack returned 10 rows with
`dynamic_filter` and complete-read-equivalent results; its build-side range was
not selective for the 14-file snapshot (14/14 files), which is an expected
safe no-benefit case. The exact-key sibling in the same run reported
`join_key_collection`, 1/14 files, 1,048,576 rows and 75,497,472 bytes.
