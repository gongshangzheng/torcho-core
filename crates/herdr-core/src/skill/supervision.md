---
name: torcho
description: "Use torcho for supervised multi-agent state-machine actions: delegate tasks into isolated worktrees, track runs with ls/get/read/send/wait/kill, walk static decision trees, and manage groups and group messages."
---

# torcho: model-facing state-machine actions

This guide covers the state-machine actions a model uses to plan, dispatch,
observe, and finish supervised work. Use `torcho <command> --help` for the
full command line. One command sends one API request; `--json` selects machine
output. With `--json`, failures write one JSON line on stderr and keep their
exit code. A missing argument is a usage envelope and exits `2`:
`{"error":{"kind":"usage","message":...,"hint":...}}`. A dispatch input
pre-check is a refusal and exits `12`:
`{"status":"refused","error":{"kind":"invalid_params","message":...,"hint":...}}`.
`--help` and `--version` still print to stdout and exit `0`, and arguments
after `--` stay the program's own rather than torcho's options.
Use `hc --skill` for ordinary terminals and `torcho --skill` for this guide.

## State machine

- A node moves through `pending`, `ready`, `active`, `waiting`,
  `verifying`, `completed`, `failed`, and `cancelled`.
- A node, agent, and run carry independent UUIDs; a run reference names its
  `node_uuid` and `agent_uuid`, while `run_uuid` addresses get, wait, and kill.
  An agent records its role, work role, terminal, workspace, parent link, and
  state (`ready`, `idle`, `active`, `failed`, `retired`).
- A group is a mode-bound collaboration domain: `hierarchical`, `claim_board`,
  or `best_of_n`. `claim_board` and `best_of_n` require an objective
  `--acceptance-gate`, and claiming a `claim_board` leaf checks affinity and
  permission. A group has only the `active` state.
- A decision tree is acyclic and depth at most 3. A pending question keeps the
  node in `Waiting(decision_pending)`; get and wait responses expose
  `decision_pending` with the tree, question, and pending hint, and every
  answer or status response carries one line:
  `decision pending: <tree>/<question> (<depth>/<max>) | <prompt> | options: ... | expires_at=<ms>`.

## Task actions

- `torcho dispatch <checkout> <request-id>` admits one task or a batch through
  one `batch.dispatch` request; the retired `delegate` verb is gone. Its three
  input forms are exclusive: single-task flags (task fields plus `--to`,
  `--fork`, `--cmd <shell>`, `--independent-acceptance`, `--harness <codex|pi>`, `--model`, `--effort`,
  and program argv after `--`), inline `--items '<json>'`, or `--items-file
  <path|->`. Mixing forms, invalid JSON, an empty array, an item without
  task/prompt/cmd, or more than one of `to`/`fork`/`cmd` refuses before RPC
  with exit `12`. Single-task
  `--harness codex|pi` builds `overrides.program`: codex emits
  `-c model_reasoning_effort=<level>` (levels
  `none|minimal|low|medium|high|xhigh|max|ultra|persistent`), pi emits
  `--thinking <level>` (`off|minimal|low|medium|high|xhigh|max`); both emit
  `--model <id>` when given. Example:
  `torcho dispatch <checkout> <req> --task direct:x --harness codex --effort high`.
  Unknown harness/effort or mixing `--harness` with a target/program source
  refuses pre-RPC with exit `12`. Model ids pass through unchecked.
- Every dispatch item selects at most one target: omitted creates a new Agent
  and worktree; `to` (`--to <handle>`) reuses an existing Agent and its
  worktree without creating Agent or worktree, serializing several items for
  one handle through `queue_reservation`; `fork` (`--fork <handle>`) derives
  a new Agent and worktree from an Active or Idle source session (claude, pi;
  others refuse `fork_unsupported`) with an attenuated grant; `cmd`
  (`--cmd <shell>`) runs one deterministic command terminal without an Agent
  and drives the full Node lifecycle. A `cmd` exit code `0` records a
  deterministic receipt and moves the Node from `active` to `verifying` before
  acceptance settles it; nonzero exit, timeout, start failure or terminal loss
  fails without `deterministic_completed`, and cancellation enters
  `cancelled`. The durable result (`ended`, `outcome`, `exit_code`,
  `duration_ms`, bounded redacted `output_summary`, and `failure_reason`)
  stays queryable through `torcho get <id>` and
  `torcho get --batch <batch_id>`. Runtime dispatch items may omit `task`
  when they carry `prompt` or `cmd`, creating runtime Nodes without fake
  Task keys. Exit codes are `0` started, `12` pre-commit refusal,
  `13` post-commit partial or total failure, and `14` in-progress duplicate.
- `torcho handoff request <handoff_id> <source> <target> <node> <worktree>
  --expected-revision <n> --summary <text> --next-steps <text> --reason <text>
  --source-grant <id> --target-grant <id> --mode full_session|compact|portable
  --source-session <JSON>` persists the handoff; Mode A requires a target
  matching the source agent, provider, model, and account home, while Mode B
  compacts the source session privately (falling back to a bounded offline
  summary) before the source exits. Portable mode imports a filtered, redacted
  agy conversation into a fresh pi session and confirms delivery. Successors see
  `TORCHO_HANDOFF_MODE` and, in Mode A only, `TORCHO_HANDOFF_SESSION`. Offline
  `torcho handoff conversation <handoff_id> --source-conversation <agy-id>
  --target-cwd <dir> --target-role <role> --next-steps <text> --reason <text>`
  imports without touching source bindings or grants; `launch` starts it and
  `get` reports its snapshot, session and delivery result.
- `torcho ls` lists attention runs by default (`active`, `waiting`,
  `verifying`, `failed`) as compact one-line rows
  `<handle> · <state> · <work_role> · <title>`; it reports how many hidden
  runs `--all` expands, while `--full` prints the full records.
  `--checkout <repo> --change <change> --leaf-id <leaf>` selects an existing
  structured Task for read-only reuse recommendations. Only the leaf's
  `:FILES:` supplies target patterns; omission disables file matching and the
  deprecated `--path`/`--prompt` inputs never contribute. Attributable
  successful Pi reads take precedence, even if none matches the task. If
  Read evidence is unavailable, Git compares the candidate worktree branch
  against its merge base with the dispatcher's worktree branch. A coordinator
  uses `--checkout` for that worktree; an Agent uses its capability-bound
  worktree. Candidate roles do not filter recommendations. The default output
  gives handles, evidence sources, matched pattern counts, up to three sample
  paths, and a Git file count when applicable. Use `--full` for matched paths.
  Confirm the candidate before dispatching with an explicit `--to <handle>`.
  `--independent-acceptance` excludes every candidate and explicit `--to`
  refuses; reuse always requires an explicit `--to`, and tasks that need
  independent acceptance, blind review, a different repository, an occupied
  or dirty worktree, or a fresh context must open a new agent instead of
  retargeting.
  `torcho get <id...> [--full]` is the sole detail query verb: it reads one id as an object and
  many ids as an array through `run.get_batch`, or reads one persisted batch
  audit record through `torcho get --batch <batch_id> [--store-id <store>]`
  (single `batch.get` call, never mixed with run ids; the retired top-level
  `batch` verb is gone). Unknown batch ids return typed `not_found`.
- `torcho agent ls --children` lists your direct child agents from `AgentRow`
  via `agent.list` (`--children` matches the default scope): `HANDLE`, `ROLE`,
  `STATE`, `COMMIT` and `TITLE` (`-` when the bound worktree has no readable
  HEAD commit; bounded read-only observation decoupled from reuse
  eligibility). Only a verified run capability (token and generation) or the
  coordinator token authorizes the call, never a caller terminal address
  alone: agent scope is that agent's direct
  children and coordinator scope is root agents, never all agents. `--all`
  also includes retired direct children within that caller scope (default
  output reports `<n> hidden (--all)` when hiding any) and never widens caller
  scope. Because `Failed` and `Quarantined` are non-terminal in `AgentState`,
  default output lists them too (only `Retired` counts as hidden). `ROLE`
  prefers the agent's active role grant in the authority table when it maps
  unambiguously to a builtin work role (`Architect`, `Planner`, `Executor`,
  `Researcher`); a `Verifier` preset, custom template, missing preset,
  conflicting active presets or only revoked/expired role-grant history shows
  `-` (`null`) rather than stale role values. With no role grants at all it
  uses `Run.work_role`, batch `effective.role` or terminal `torcho.role` label
  (never `Run.role`). Piped or `--json` output is compact JSON `{agents, hidden?}` with
  `handle`, `role`, `state`, `commit`, `title`. `--workspace`, `--parent` and
  `--run` append only the selected columns and JSON fields using workspace
  name, parent handle and authoritative node handle (never UUID slices).
  `--full` and the alias `agent list` do not exist here, and `hc` has no
  `agent` command. Top-level `torcho ls` keeps its Run-level meaning
  (`run.list` runs and reuse candidates, including its own `--full`).
- `torcho role self` inside a run terminal reports the caller's effective
  grants, work role, role contract, and the exact checkout command for
  re-checking; it resolves only from the run capability, and labels/prompts are
  display data.
- `torcho read <id...> [--tail <bytes>] [--lines <n|all>] [--max-width <n>]`
  reads run terminal tails: it keeps the last 40 lines and clips lines at 200
  characters by default, naming the active limit and expand flag when clipped;
  `--lines all` and `--max-width 0` lift those bounds.
  `torcho send <run_id> <text>` steers an active run. `torcho wait <run_id>` waits for
  `completed`, `failed`, `cancelled`, or `waiting`; `torcho kill <run_id>`
  ends the run terminal.
  Inside a dispatched terminal, `torcho send --parent <text>` returns one final
  message to its recorded direct parent; Core verifies the Run capability,
  caller terminal, and live parent binding before wrapping and delivering the
  text. `torcho config enable pi-result` installs the opt-in Pi result
  extension for the same return path.
- Report disposition is automatic at settle: Core saves non-empty trailing
  output as preserved and records reliably empty output as absent-confirmed;
  unreadable screens stay unknown for operator diagnosis. Workers never run a
  reporting command, and `Conclusion:` / `Evidence:` / `Uncovered:` in the final
  reply stay the report contract.

## Decision and group actions

- `torcho decision tree-put --file <json>`, `torcho decision start --node <node>
  --tree <tree> --owner human:<id>`, `torcho decision answer --node <node>
  --slug <slug>`, `torcho decision escalate --node <node> --owner <owner>
  --reason <text>`, `torcho decision tick`, and `torcho decision status --node
  <node>` drive static decisions.
- Group lifecycle: `torcho group create --group <name> --mode hierarchical|claim_board|best_of_n --owner <agent_uuid>`
  and `torcho group claim ...`.
- Group board: `torcho group send <board> --author <name> --body <text>` posts a
  message, `torcho group join <board> --name <name>` joins,
  `torcho group roster <board>` reads the roster, `torcho group state <board> <name> <state>`
  updates a member, `torcho group wait <board> --member <name>`
  waits for matching messages, and `torcho group monitor <board>` inspects
  stalls.

## Operator commands

- `torcho doctor`, `torcho authority list`, `torcho authority snapshot`, and
  `torcho config list` print anomalies plus a one-line summary by default;
  add `--full` to expand the complete record, and `--all` or explicit filters
  to widen listings. `torcho config sync` and `torcho config skill check` hide
  matching entries unless `--full` is given.

## Rules

- Role gates authorize actions; `deny` returns `permission_denied` and cannot
  be requested, while `ask` suspends with `needs_authority`.
- Delegation and dispatch stay within the recorded role, write scope, and
  worktree ownership; never bypass the state machine with raw worktree changes.
- A run reports through the shared `Conclusion:`, `Evidence:`, and
  `Uncovered:` contract. Long-lived planner rounds keep the same run, terminal,
  workspace, and role; finish all steps before an explicit kill.
- Read `references/` for role profiles, admission, lifecycle, group messages,
  and worktree boundaries when a task needs those details.
