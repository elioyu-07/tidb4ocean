## Agent skills

### Development method

Spec Kit is the repository's single development method. Read
`.specify/memory/constitution.md` before planning or changing tracked code, and
use the Codex skills in `.agents/skills/` for the full production path:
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
