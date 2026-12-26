---
name: torcho
description: "Use torcho for supervised multi-agent state-machine actions: dispatch tasks into isolated worktrees, track runs with ls/get/read/send/wait/kill, walk static decision trees, and manage groups and group messages."
---

# torcho: model-facing state-machine actions

This skill is for torcho, the supervised state-machine command surface over herdr-core.

Before acting, run `torcho --skill` and follow the model-facing state-machine guide.
Use `hc` for ordinary terminal work; run `hc --skill` for the terminal manual.

Core state-machine actions:

- Task dispatch and runs: `torcho dispatch` (single-task flags, `--items '<json>'`, or `--items-file <path|->`; per-item `to`/`fork`/`cmd` targets; single-task `--harness codex|pi [--model <id>] [--effort <level>]` with codex `-c model_reasoning_effort` and pi `--thinking`, no model catalog check, no mix with `--cmd`/`--to`/`--fork`/explicit program/`--default-program`, batch items set `overrides.program`; exit codes 0/12/13/14), `torcho ls`, `torcho get` (run ids), `torcho get --batch <batch_id>`, `torcho read`, `torcho send` (and `--parent` inside a dispatched terminal), `torcho wait`, `torcho kill`.
- Compact defaults: `torcho ls` lists attention runs (add `--all` for history and `--full` for full records); `torcho read` keeps the last 40 lines and clips at 200 characters (override with `--lines` and `--max-width`). Retired verbs `delegate`, top-level `batch`, and `graph` do not exist; `graph.list` remains an RPC method.
- Child agents: `torcho agent ls --children` (the same scope as plain `torcho agent ls`) lists the caller's direct child agents from `agent.list` with `handle`, `role`, `state`, `commit`, `title` (compact JSON when piped or `--json`). `--all` adds retired direct children only within the caller scope (`failed` and `quarantined` are non-terminal and already listed by default); `role` prefers unambiguous active builtin role grants, reports `null` on ambiguous ones instead of stale values, and otherwise uses admitted `work_role`/batch/label. `--workspace`, `--parent`, `--run` append only those fields. It has no `--full` and no `agent list` alias; `torcho ls` stays the Run list.
- Decisions: `torcho decision tree-put/start/answer/escalate/tick/status`.
- Handoffs: `torcho handoff request ... --mode full_session|compact|portable` and `torcho handoff conversation ...` (agy conversation to a new pi session), plus `torcho handoff launch/get/ls/cancel`.
- Groups: `torcho group create`, `torcho group claim`, `torcho group send`, `torcho group join`, `torcho group roster`, `torcho group state`, `torcho group wait`, `torcho group monitor`. Runs are addressed by `run_uuid`; independent `node_uuid` and `agent_uuid` references are reported in get and wait output.
- Self check: `torcho role self` inside a run terminal reports the grants in effect; `torcho role catalog` lists resolved role templates.

Keep actions inside the recorded role and write scope, keep parent-child links immutable, and use the decision and group state machines rather than side channels.
