# Contract: External Plan Policy

## Purpose

Keep generic physical-plan enumeration independent of connector implementations
while allowing external scan cost, safety, and capability information to affect
mixed-plan choices.

## Inputs

- logical join and child plans;
- external scan statistics and freshness state;
- session/runtime feature policy;
- memory and scan budgets;
- connector capability summary.

## Outputs

- eligible join methods and build/probe sides;
- memory-bounded recommendation;
- key-collection eligibility and rejection reason;
- stale/unknown statistics marker;
- redacted rejected alternatives for EXPLAIN/metrics.

## Rules

- A nil/no-op policy preserves native behavior exactly.
- Policy cannot force a source operation that capability negotiation rejected.
- Unknown or stale external cost selects the documented conservative path and
  disables unsafe key pushdown.
- Explicit user hints remain valid overrides but are marked in diagnostics.
- Policy output is deterministic for the same logical plan, statistics, and
  runtime context.
