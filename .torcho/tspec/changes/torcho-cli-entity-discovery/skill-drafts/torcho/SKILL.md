---
name: torcho
description: "Supervise coding agents through dispatch, runs, children, groups, waiting, and acceptance evidence."
---

# torcho

torcho is the supervised orchestration CLI for dispatch, Run attempts, direct
Children (agents and command shells), Groups, Worktrees, permissions, and
waiting. Use `tspec` for offline specifications, tasks, and criterion-by-
criterion acceptance.

## Start here

Run `torcho --help` to list scopes, `torcho <scope> --help` to list commands,
and `torcho <scope> <command> --help` (or `torcho <command> --help` for a
top-level command) for exact arguments and a short example.

Use `torcho instructions --list` for topics or add a key to list its children.
`torcho instructions <key>` shows the description. Add `--content` to read that page.

## Boundaries

- Act only within the caller's current scope and effective permissions.
- Address entities only by the handles torcho returns.
- Delivery and disposition are facts; `tspec` settles acceptance criteria.

Command names, flags, and per-action rules belong to `torcho --help`,
`torcho <scope> --help`, and `torcho instructions <key> --content`, not to this Skill.
