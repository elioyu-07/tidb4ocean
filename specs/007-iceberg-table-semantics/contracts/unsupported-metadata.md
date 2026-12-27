# Contract: Unsupported Iceberg Metadata and Fail-Closed Behavior

## Unsupported inputs

- Iceberg format version 4 or unknown future versions;
- v4 root manifest/content-file forms not represented by the V1 Avro reader;
- active position-delete or equality-delete files;
- unknown manifest content types;
- field-ID/spec/schema/snapshot mismatch;
- malformed metric encoding, duplicate live data-file identity, or invalid
  counts/transform parameters.

## Required behavior

1. Return a stable classified error before any data batch is delivered when the
   unsupported input can make row visibility or identity incorrect.
2. Do not silently skip delete files and scan only data files.
3. Do not substitute the latest snapshot, default partition spec, or ordinal
   schema mapping after a mismatch.
4. Release metadata readers, permits, and any opened source resources through
   the existing cancellation/close contracts.
5. Redacted diagnostics may include the error class, source identity, snapshot,
   schema fingerprint, and safe spec ID; they must exclude paths, endpoints,
   credentials, signed URLs, and SQL text.

## Compatible uncertainty

Unknown partition transforms or optional missing metrics that cannot affect row
visibility may retain the file as `retained_uncertain` and continue with the
complete residual predicate. This is distinct from an identity/content error,
which must fail closed.

## Rollback

The feature can be disabled behind the existing Lake Capability or connector
policy. Native-only plans must not initialize Iceberg metadata or change Native
planner/executor behavior.
