---
name: torcho
description: "Use torcho for supervised multi-agent actions: dispatch tasks into isolated worktrees, track Runs and Children with list/show/log/send/interrupt/kill, walk decision trees, and manage groups."
---

# torcho: model-facing state-machine actions

Supervised state-machine command surface over herdr-core. Run `torcho --skill` before acting. For ordinary terminals, see `hc --skill`.

Core actions:

- Runs: `torcho dispatch` (single-task flags, `--input '<json>'`, `--input-file <path|->`, or `--harness codex|pi [--model <id>] [--effort <level>]`; exit 0/12/13/14), `torcho run list`, `torcho get` (run ids), `torcho get --batch <batch_id>`, `torcho get --graph [<node>]` (read-only `node.graph`), `torcho read`, `torcho wait`, `torcho run cancel`, `torcho run log <run-handle>`.
- Defaults: `torcho run list` shows attention runs (`--all`, `--full`); `torcho read` keeps 40 lines, 200 chars (`--lines`, `--max-width`). Retired `delegate`, top-level `batch`, and `graph` are gone; `graph.list` remains an RPC.
- Children: `torcho child list` queries `agent.list`: `CHILD TYPE ROLE STATE LATEST` (JSON when piped or `--json`). `--all` adds retired direct children; `--workspace`, `--parent`, `--run` append those fields. `role` prefers unambiguous active builtin grants, else admitted `work_role`/batch/label. No `--full`, `--children`, `agent`, or `agent list` alias.
- Child actions: `torcho child show <handle>`, `torcho child send <handle> <text>`, `torcho child interrupt <handle>`, `torcho child kill <handle...>`.
- Worktrees: `torcho worktree list`, `show <handle>`, `preflight <handle...>`, `merge <handle> [MAIN_CHECKOUT] --target-branch <branch>`, `remove <handle> <target>`. Create via `torcho dispatch` or `workspace.create`; no `worktree create` or `merge --remove`.
- Decisions: `torcho decision tree-put/start/answer/escalate/tick/status`.
- Handoffs: `torcho handoff request ... --mode full_session|compact|portable`, `torcho handoff conversation ...` (agy to pi), `list`, `launch/get/cancel`.
- Groups: `torcho group create`, `torcho group claim`, `torcho group send`, `torcho group search <handle>`, `torcho group join`, `torcho group roster`, `torcho group state`, `torcho group wait`, `torcho group monitor`. Runs use `run_uuid`; `get`/`wait` report `node_uuid` and `agent_uuid`.
- Files: `torcho file read|write --worktree <uuid> <path> --caller <agent>`.
- Roles: `torcho role list` (resolved templates); `torcho role show <role>...` (declared permissions and source).

Stay within recorded role and write scope, keep parent-child links immutable, and use decision and group state machines instead of side channels.
