# Columnar release fixtures

The release gate may mount this directory with deterministic fixtures covering:

- primitive/NULL and dictionary/plain Parquet pages;
- Data Page V1/V2 and malformed optional indexes;
- pinned snapshots with delete-file metadata (expected to fail closed until the
  delete semantics adapter is enabled);
- schema/snapshot mismatch and object-store failure cases.

Fixtures are test inputs only. The release gate must still run against the real
REST Catalog and S3-compatible object store before claiming acceptance.
