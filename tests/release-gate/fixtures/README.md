# Release-gate fixtures

Put real Parquet files and the corresponding Iceberg metadata/manifests in this
directory before starting the stack.  The bootstrap container uploads this
directory to the configured S3 bucket without changing object names.

The fixture is deliberately not committed: release-gate data can contain
customer-specific schemas and must be supplied by the operator.  The checked
in `*.parquet` files under `lightning/tests` are useful for local decoder tests,
but are not an Iceberg table by themselves.

Feature 007 additionally requires a metadata fixture with two partition specs,
field-ID rename/reorder, known/missing file metrics, and unsupported delete/v4
content cases. The deterministic copy lives in `pkg/external/iceberg/testdata/`;
the real release journey must provide equivalent remote metadata before claiming
feature acceptance.
