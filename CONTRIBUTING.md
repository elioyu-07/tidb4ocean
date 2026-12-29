# Contributing

Changes to this fork are tracked in
[tidb4ocean GitHub Issues](https://github.com/elioyu-07/tidb4ocean/issues).
See the [issue-tracker guidance](docs/agents/issue-tracker.md) for traceability and
issue conventions.

## Development method

[Spec Kit is the project's development method](.specify/memory/constitution.md).
Product changes start from the [North Star](specs/001-tidb-for-lake-north-star/spec.md)
and a bounded feature under [specs/](specs/). Use the existing specification,
plan, task, review and acceptance artifacts rather than creating another
planning process. [AGENTS.md](AGENTS.md) routes agent work to this guidance.

Use the terms in [GLOSSARY.md](GLOSSARY.md) and preserve accepted
[architecture decisions](docs/adr/).

## Validation and review

- Use [Makefile](Makefile) for build and test targets; `make help` lists the
  documented targets. For External code, start with `go test ./pkg/external/...`.
- Follow the affected feature's `quickstart.md` and record the exact commands,
  scope and results. Lake-disabled Native behavior remains a regression gate.
- Use the [release-gate guide](tests/release-gate/README.md) for real Catalog/S3
  acceptance. Mocks and focused tests do not replace that journey.
- Keep each change focused. Review the full diff, add behavior tests for fixes,
  and provide paired measurements for performance changes.
- Distinguish known baseline failures, missing evidence and feature failures;
  do not omit failures or infer product acceptance from a passing test slice.

The existing [self-review checklist](checklist.md) is also printed by Make test
entry points. Upstream contribution practices remain available in the
[PingCAP community guide](https://github.com/pingcap/community/blob/master/contributors/README.md),
but this fork's execution process is defined by the project guidance above.

## Fork maintenance boundary

This fork does not ship PingCAP's private enterprise extension or use its Prow,
private Jenkins/image, or Go 1.20 runtime-patch setup. Their packaging and
automation entry points are removed rather than advertised as supported.
Build the server with `make server`; [Dockerfile](Dockerfile) is the community
server image entry point. The project-owned External Scan workflow remains the
focused GitHub Actions gate; the inherited BR/Lightning and Dumpling workflows
are retired, not substitutes for Lake acceptance.

Native dependencies and regression fixtures remain even when their names are
not Lake-specific. This includes shared BR libraries, parser tooling, SQL
fixtures, and the current Make/Bazel entry points. The legacy manual Git hook
is removed; [.pre-commit-config.yaml](.pre-commit-config.yaml) remains the hook
configuration. Removing an entire build system or test suite requires its own
dependency and acceptance review.
