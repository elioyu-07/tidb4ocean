# Lake architecture and implementation references

This directory keeps project-specific design records and a small set of TiDB
implementation references directly used by current Lake work. It is not a copy
of the upstream TiDB proposal library. Unrelated proposals and their dedicated
assets are removed rather than archived into another local directory.

## Current project design

- [Catalog-native architecture](2026-12-24-catalog-native-iceberg-architecture.md)
- [Accepted Catalog-native decision](../adr/0002-catalog-native-iceberg-access.md)
- [Domain glossary](../../GLOSSARY.md)

Current product scope and feature delivery are owned by the
[North Star](../../specs/001-tidb-for-lake-north-star/spec.md) and the bounded
[feature artifacts](../../specs/), using the
[Spec Kit constitution](../../.specify/memory/constitution.md).

## Project history

These project-specific records remain for traceability, not as another current
roadmap or independent development method:

- [Initial Lake MVP design](2026-12-23-tidb-for-lake-mvp-spec.md)
- [Catalog-native delivery record](2026-12-24-catalog-native-delivery-checklist.md)

Their phase descriptions and progress statements reflect the recorded work;
consult the owning feature and evidence before treating a statement as current.

## Retained TiDB implementation references

| Reference | Direct relevance to Lake work |
| --- | --- |
| [Aggregation framework](2018-07-01-refactor-aggregate-framework.md) | Existing aggregate interfaces used by the columnar/partial aggregation work |
| [Hash Join V2](2024-05-11-hash-join-v2.md) | Build/probe implementation extended by Hybrid Query key collection |
| [Global Kill](2020-06-01-global-kill.md) | Query cancellation and connection identity used by cancellation acceptance |
| [Global memory control](2022-09-22-global-memory-control.md) | Existing instance/query memory controls relevant to bounded scan safety |

These are inherited implementation references, not new feature commitments.
New project features use the existing Spec Kit templates; the old upstream
proposal-submission template and approval process are not maintained here.
