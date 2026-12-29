# tidb4ocean — TiDB for Lake

A fork of TiDB v8.5.8 for read-only Iceberg/Parquet queries and Hybrid Queries
that combine Lake data with Native TiDB tables.

The [North Star](specs/001-tidb-for-lake-north-star/spec.md) defines the product
scope and release boundaries. It is a specification, not a claim that every
planned capability has been accepted. Feature-local tasks and evidence record
implementation and acceptance status.

## Build and focused tests

Use a Go toolchain compatible with [go.mod](go.mod), then run:

```bash
make server
go test ./pkg/external/...
```

The server binary is written to `bin/tidb-server`. These focused tests do not
replace Native regression or real-environment acceptance.

## Real-environment acceptance

Follow the [release-gate guide](tests/release-gate/README.md) for the Lake/Native
TiDB, Iceberg REST Catalog and S3-compatible storage environment. The full gate
requires operator-supplied fixtures and deployment-specific configuration; a
fresh checkout alone is not a complete acceptance environment.

## Project documentation

- [Product scope and roadmap](specs/001-tidb-for-lake-north-star/spec.md)
- [Feature specifications and evidence](specs/)
- [Architecture and implementation references](docs/design/README.md)
- [Architecture decisions](docs/adr/)
- [Domain glossary](GLOSSARY.md)
- [Source research](docs/research/)
- [Contributing](CONTRIBUTING.md) and [agent guidance](AGENTS.md)

Documentation retained in this fork focuses on Lake development and validation.
Unrelated inherited product manuals and historical proposals are not maintained
here. Removing those documents does not remove the corresponding TiDB code or
change its behavior.

## Upstream and license

This project is based on [PingCAP TiDB](https://github.com/pingcap/tidb).
See [CONTRIBUTORS.md](CONTRIBUTORS.md) for upstream contributor attribution and
[LICENSE](LICENSE) and [LICENSES/](LICENSES/) for licensing information.
[SECURITY.md](SECURITY.md) preserves the upstream TiDB disclosure policy; its
contacts and response commitments should not be read as a separate fork SLA.
