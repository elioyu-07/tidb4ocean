# Agent-only development process

本流程受 [`development-constitution.md`](development-constitution.md) 约束。该
宪法定义产品 Epic、ADR、实现 Issue、垂直切片、PR 和 release gate 的层级与
追溯要求；本文件保留日常执行的快速路径。

This repository is developed by Agents. Keep the default path short and make the
Issue, PR, CI result, and product acceptance the durable record of the work.

## Default fast path

```text
Issue -> same Agent implements -> PR (Fixes #N) -> CI -> product acceptance -> Agent merges and closes
```

The Agent may create the Issue when the request arrives. Do not edit code without
an Issue, but do not split a small change across multiple Agents or documents.

Every Issue needs only:

- a type (`bug`, `feature`, `enhancement`, `performance`, or `refactor`);
- a concrete user or maintainer goal;
- an acceptance statement that can be checked;
- the smallest relevant test or manual evidence.

Every PR must link the Issue with `Fixes #N`, summarize the change, list the
checks that ran, and call out compatibility or performance risk. The Agent
merges the PR and closes the Issue only after the requested acceptance passes.

## Three hard rules

1. **Issue first**: create or claim the Issue before changing tracked code.
2. **Acceptance is explicit**: define what passing means before implementation.
3. **Evidence before done**: run the smallest checks that match the risk and
   record their commands and results in the PR or Issue.

## Skill escalation

Use the default `tdd` skill for ordinary implementation. Add a skill only when
the change needs it:

- `diagnosing-bugs` for a bug, regression, or performance symptom;
- `codebase-design` for a new seam, interface, or cross-module architecture;
- `software-factory` for repeatable deployment or real external-system gates;
- `code-review` and `pr` before merge when the risk or diff warrants review;
- `domain-modeling` when domain terms or invariants are unclear.

A high-risk or real-environment change may add a release gate, but small local
changes should not wait for a multi-Agent handoff or a full end-to-end run.

## Recovery

If an Agent restarts, recover from the Issue, its comments/checkpoints, the PR,
and `git status`; do not rely on chat history as the source of truth.
