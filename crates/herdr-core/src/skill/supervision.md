---
name: torcho
description: "Use torcho for supervised multi-agent state-machine actions: delegate tasks into isolated worktrees, track runs with ls/get/read/send/wait/kill/report, walk static decision trees, manage groups and group messages, and read graph readiness."
---

# torcho: model-facing state-machine actions

This is the model-facing action guide for torcho. It keeps only the
state-machine actions a model uses to plan, dispatch, observe, and finish
supervised work. Use `torcho <command> --help` for the complete command-line
surface. One command sends one API request; `--json` selects machine output.
For ordinary terminals use `hc` and `hc --skill`; use `torcho --skill` for
this guide.

## State machine

- A node moves through `pending`, `ready`, `active`, `waiting`,
  `verifying`, `completed`, `failed`, and `cancelled`.
- An agent records its role, work role, terminal, workspace, and immutable
  parent link.
- A group is a mode-bound collaboration domain: `hierarchical`, `claim_board`,
  or `best_of_n`. `claim_board` and `best_of_n` require an objective
  `--acceptance-gate`; only the owner may wake a waiting group, and claiming a
  `claim_board` leaf checks affinity and permission.
- A decision tree is acyclic and depth at most 3. A pending question keeps the
  node in `Waiting(decision_pending)` and every answer or status response
  carries one line:
  `decision pending: <tree>/<question> (<depth>/<max>) | <prompt> | options: ... | expires_at=<ms>`.

## Task actions

- `torcho delegate <checkout> <change> <leaf_id> -- <program>` or
  `torcho delegate <checkout> --direct --task-id <key> -- <program>` admits a
  node and agent with a role, workspace, write scope, and acceptance commands.
  `--workspace <workspace_id>` reuses an existing workspace when the caller may
  reuse one. `--fork <source>` forks an Active or Idle source agent with a
  recorded session (claude, pi; others refuse `fork_unsupported`) into a new
  worktree at the source worktree's HEAD, copying the session and naming the
  source as parent; `--fork-through <item>` passes a cut point to the adapter.
  `--prompt <text>` types the first message once the run terminal is ready,
  including for non-template programs such as `pi`.
  `--to <handle> --prompt <text>` retargets an existing Idle subagent (handle
  or UUID): it reuses that agent's worktree, branch and live terminal session,
  binds a new Node attempt with its own acceptance commands, and never creates a
  worktree, branch, terminal or agent; `--to` refuses `--fork`, non-idle
  agents, non-sole write lease holders, any other active write-domain or
  workspace conflict, cross-repository targets and callers outside the final
  resolved role's permission tier, without falling back to a new run. Retarget
  advances the workspace capability generation and delivers the new token
  through a private per-agent lease file under the core state directory
  (`orchestration/leases/<agent_uuid>.json`, mode 0600); a `torcho` process
  started from that session presents the file credential when its environment
  generation is older, and a failure to write the lease file fails closed
  before any node or run state exists.
- `torcho handoff request <handoff_id> <source> <target> <node> <worktree>
  --expected-revision <n> --summary <text> --next-steps <text> --reason <text>
  --source-grant <id> --target-grant <id> --mode full_session|compact
  --source-session <JSON>` persists the handoff; Mode A requires a target
  matching the source agent, provider, model, and account home, while Mode B
  compacts the source session privately (falling back to a bounded offline
  summary) before the source exits. Successors see `TORCHO_HANDOFF_MODE` and,
  in Mode A only, `TORCHO_HANDOFF_SESSION`.
- `torcho ls` lists runs compactly, one line per idle subagent with identity,
  state, latest commit short hash and subject, and git-observed hot directories;
  `--json` or `--full` prints the full structure. `--path <path>` and
  `--prompt <text>` add deterministic reuse candidates ranked by path overlap
  with git-observed recent changes, and `--independent-acceptance` marks every
  candidate must-new; reuse always requires an explicit `--to`, and tasks that
  need independent acceptance, blind review, a different repository or a fresh
  context must open a new agent instead of retargeting. `torcho get <id...>
  [--full]` reads one id as an object and many ids as an array.
- `torcho read <id...> [--tail <bytes>]` reads run terminal tails, and
  `torcho send <run_id> <text>` steers an active run. `torcho wait <run_id>`
  waits for `completed`, `failed`, `cancelled`, or `waiting`;
  `torcho kill <run_id>` ends the run terminal.
- `torcho report <run_id> preserved --location <path>` or
  `torcho report <run_id> absent-confirmed --reason <text>` records the report
  disposition without verifying the run.
- `torcho batch <request-id...> [--store-id <store>]` reads persisted batch
  records. `torcho graph <change...> [--checkout <path>] [--full]` reads
  readiness, conflicts, and waves.
  `torcho dispatch <checkout> <request-id> --task <selector> --default-worktree <id>`
  dispatches explicit tasks against
  registered worktrees; exit codes are `0` started, `12` pre-commit refusal,
  `13` post-commit partial or total failure, and `14` in-progress duplicate.

## Decision and group actions

- `torcho decision tree-put --file <json>`, `torcho decision start --node <node>
  --tree <tree> --owner human:<id>`, `torcho decision answer --node <node>
  --slug <slug>`, `torcho decision escalate --node <node> --owner <owner>
  --reason <text>`, `torcho decision tick`, and `torcho decision status --node
  <node>` drive static decisions.
- Group lifecycle: `torcho group create --group <name> --mode hierarchical|claim_board|best_of_n --owner <agent_uuid>`,
  `torcho group claim ...`, and `torcho group wake --group <name> --actor <agent_uuid>`.
- Group board: `torcho group send <board> --author <name> --body <text>` posts a
  message, `torcho group join <board> --name <name>` joins,
  `torcho group roster <board>` reads the roster, `torcho group state <board> <name> <state>`
  updates a member, `torcho group wait <board> --member <name>`
  waits for matching messages, and `torcho group monitor <board>` inspects
  stalls.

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
