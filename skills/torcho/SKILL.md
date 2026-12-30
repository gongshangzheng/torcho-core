---
name: torcho
description: "Use torcho for supervised multi-agent actions: dispatch tasks into isolated worktrees, track Runs and Children with list/show/log/send/interrupt/kill, walk decision trees, and manage groups."
---

# torcho: model-facing state-machine actions

Supervised state-machine command surface over herdr-core. Run `torcho --skill` before acting. For ordinary terminals, see `hc --skill` (herdr-core terminal runtime CLI).

Core actions:

- Runs: `torcho dispatch` (single-task flags, `--items '<json>'`, or `--items-file <path|->`; per-item `to`/`fork`/`cmd`; single-task `--harness codex|pi [--model <id>] [--effort <level>]` with codex `-c model_reasoning_effort` and pi `--thinking`, no model catalog check, no mix with `--cmd`/`--to`/`--fork`/explicit program/`--default-program`, batch sets `overrides.program`; exit 0/12/13/14), `torcho run list`, `torcho get` (run ids), `torcho get --batch <batch_id>`, `torcho get --graph [<node>]` (read-only `node.graph` causal graph), `torcho read`, `torcho wait`, `torcho run cancel`, `torcho run log <run-handle>`.
- Defaults: `torcho run list` lists attention runs (`--all` history, `--full` full records); `torcho read` keeps last 40 lines, 200 chars (`--lines`, `--max-width`). Retired `delegate`, top-level `batch`, and `graph` do not exist; `graph.list` remains an RPC method.
- Children: `torcho child list` lists direct children from `agent.list`: `CHILD TYPE ROLE STATE LATEST` (compact JSON when piped or `--json`). `--all` adds retired direct children in caller scope (`failed`/`quarantined` are non-terminal, already listed); `role` prefers unambiguous active builtin role grants (`null` on ambiguity instead of stale values), else admitted `work_role`/batch/label. `--workspace`, `--parent`, `--run` append only those fields. No `--full`, `--children`, `agent`, or `agent list` alias; `torcho run list` stays Run list.
- Child actions: `torcho child show <child-handle>`, `torcho child send <child-handle> <text>`, `torcho child interrupt <child-handle>`, and `torcho child kill <child-handle...>`.
- Worktrees: `torcho worktree list`, `torcho worktree show <handle>`, `torcho worktree preflight <handle...>`, `torcho worktree merge <handle> [MAIN_CHECKOUT] --target-branch <branch>`, and `torcho worktree remove <handle> <target>`. Creation is `torcho dispatch` or the `workspace.create` RPC; no model `workspace` or `worktree create`, and no `worktree merge --remove`.
- Decisions: `torcho decision tree-put/start/answer/escalate/tick/status`.
- Handoffs: `torcho handoff request ... --mode full_session|compact|portable`, `torcho handoff conversation ...` (agy to new pi session), `torcho handoff list`, `torcho handoff launch/get/cancel`.
- Groups: `torcho group create`, `torcho group claim`, `torcho group send`, `torcho group search <group-handle>`, `torcho group join`, `torcho group roster`, `torcho group state`, `torcho group wait`, `torcho group monitor`. Runs use `run_uuid`; `get`/`wait` report `node_uuid` and `agent_uuid`.
- Worktree files: `torcho file read --worktree <uuid> <path> --caller <agent>`, `torcho file write --worktree <uuid> <path> --caller <agent>` (stdin bytes).
- Self check: `torcho role self` reports effective grants in a run terminal; `torcho role catalog` lists resolved role templates.

Stay within the recorded role and write scope, keep parent-child links immutable, and use decision and group state machines instead of side channels.
