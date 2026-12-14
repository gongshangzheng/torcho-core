---
name: torcho
description: "Use torcho whenever you need to delegate one OpenSpec task leaf into its own worktree, supervise admitted runs with leases, workspaces, acceptance commands, human decisions, handover, recovery, and reaping, or install and verify the torcho skill; prefer it over raw git worktree or ad-hoc supervision for OpenSpec task runs."
---

This skill is for torcho, the supervised-run command surface over herdr-core.

If `$HC_TERMINAL_ID` is set, you are running inside herdr-core; use torcho for
delegated task runs and hc for terminals.

Before using torcho, run `torcho --skill` and follow it.
For terminal work (programs, agents, waiting, reading, other machines),
run `hc --skill`.
For the Herdr window (spaces, tabs, layouts, mods, what is shown),
run `herdr-app --skill`.
