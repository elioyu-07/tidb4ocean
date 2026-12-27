# Baseline summary (2026-12-28)

The pre-implementation command transcript is preserved in
`evidence/baseline-run.txt`. At baseline, `main` was nine commits ahead of
`origin/main`; the focused external, planner, executor and dependency-boundary
checks were green.

The repository-wide planner regex has one known unrelated baseline failure:
`TestExternalJoinSafetyFilterGatePreservesHintsAndNativePlans`. It is excluded
from feature-focused gates and was not changed by feature 007. The final
feature-focused and race commands are recorded in `acceptance.md` and
`analyze-report.md`.
