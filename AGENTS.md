## Mandatory first step for every agent

Before starting or resuming **any** task, including reviews and direct fixes,
read the current [development constitution](.specify/memory/constitution.md)
in this checkout. Follow its [Agent Entry Check](.specify/memory/constitution.md#agent-entry-check)
even when invoking a skill directly. If the constitution is unavailable or
conflicts with the requested work, **stop and report the blocker**.

Native-only statements must do no Lake-specific work, even with Lake enabled.
An optimization not selected in the plan must not collect keys, allocate
buffers or introduce waits.

- **Before edits**, state the applicable principles and ADRs, affected Native,
  Lake and Hybrid paths, and why any change to native code is necessary.
  Use the existing plan or task note; for unrelated work, a brief reason why
  query behavior is unaffected is sufficient. Read-only reviews need no edits.
- **Before product implementation**, verify the active `plan.md` Constitution
  Check against the current version, especially VI–VIII. A previous PASS is
  not sufficient if the version or scope changed. If the check, validation
  plan or required human review is missing, stale or failed, **do not code**.
  Report the gap; never approve your own checklist.
- **At convergence and review**, verify the evidence required by
  [Architecture Acceptance](.specify/memory/constitution.md#architecture-acceptance).
  Do not claim acceptance with missing evidence or unexplained exclusions.

## Agent skills

### Development method

Spec Kit is the repository's single development method. Use the Codex skills
in `.agents/skills/` for the full production path:
`$speckit-specify` → `$speckit-clarify` → `$speckit-plan` →
`$speckit-checklist` → `$speckit-tasks` → `$speckit-analyze` →
`$speckit-implement` → `$speckit-converge`.

GitHub Issues remain the execution ledger; the North Star and bounded feature
artifacts under `specs/` remain the specification source. Do not create a
second process from legacy agent documents.

### Issue tracker

GitHub Issues in https://github.com/elioyu-07/tidb4ocean; use the `gh` CLI. PRs are not a triage request surface. See `docs/agents/issue-tracker.md`.

### Triage labels

Use the default labels: `needs-triage`, `needs-info`, `ready-for-agent`, `ready-for-human`, `wontfix`. See `docs/agents/triage-labels.md`.

### Domain docs

Single-context layout: root `GLOSSARY.md` and `docs/adr/`. See `docs/agents/domain.md`.
