---
name: torcho
description: "Use torcho for supervised multi-agent actions: dispatch tasks into isolated worktrees, track Runs and Children with list/show/log/send/interrupt/kill, walk decision trees, and manage groups."
---

# torcho: model-facing state-machine actions

Use `torcho <command> --help` for options. One command sends one request;
`--json` emits machine output. Missing args exit `2`, pre-RPC refusals
exit `12`, and core unavailable exits `5`; `--help` and `--version` exit
`0`, and arguments after `--` belong to the program. Use `hc --skill` for
terminals.

## State machine

- A node moves through `pending`, `ready`, `active`, `waiting`, `verifying`,
  `completed`, `failed`, and `cancelled`.
- Node, agent, and run carry independent UUIDs (`run_uuid` addresses get, wait,
  and kill; responses include `node_uuid` and `agent_uuid`). An agent tracks
  role, work role, terminal, workspace, parent, and state (`ready`, `idle`,
  `active`, `failed`, `retired`); `parent_agent_uuid` is immutable.
  Subagents are visible by default; `--window none` means headless.
- Semantic handles use `<role>-<seq>` (`worker-1`) and `node-<seq>` (`node-1`).
  Canonical UUID/32-hex IDs (`0123456789abcdef0123456789abcdef`) remain accepted;
  handles are scoped to the current core (`format_version = 6`, no auto-migration).
- Groups are `hierarchical`, `claim_board`, or `best_of_n` (state `active`
  only). The latter two require `--acceptance-gate`; claims check affinity
  and permission.
- The former nine-state `Run::State`, `NeedsHuman`, public lease RPCs, and
  the lease table are retired. Worktree/Agent exclusivity, `Node.attempt`,
  and the Agent queue carry occupancy. Legacy `runs.json`, `leases.json`, and
  `workspaces.json` fail closed.
- Decision trees are acyclic, depth <= 3. Pending questions stay in
  `Waiting(decision_pending)`; responses include:
  `decision pending: <tree>/<question> (<depth>/<max>) | <prompt> | options: ... | expires_at=<ms>`.

## Task actions

- `torcho dispatch <checkout> <request-id>` submits one `batch.dispatch`
  request (retired `delegate` is gone). Exclusive input forms: single-task
  flags (plus `--to`, `--fork`, `--cmd <shell>`, `--independent-acceptance`,
  `--harness <codex|pi>`, `--model`, `--effort`, argv after `--`), `--input
  '<json>'`, or `--input-file <path|->`. Optional `--scope <json>` or
  `--scope-file <path|->` attaches a frozen dispatch scope. Invalid mixes/JSON/empty arrays or
  multiple targets refuse pre-RPC (exit `12`). The retired `--items` and
  `--items-file` spellings are rejected locally as unknown arguments
  (exit `2`, no RPC). `--store-id`, `--batch-id`, `--change`,
  `--default-role`, `--default-accept`, `--default-prompt`/`--prompt`, and
  `--full` are not dispatch flags and fail locally (exit `2`). `--harness codex` emits
  `-c model_reasoning_effort=<level>` (`none|minimal|low|medium|high|xhigh|max|ultra|persistent`);
  `pi` emits `--thinking <level>` (`off|minimal|low|medium|high|xhigh|max`);
  both pass `--model <id>` unchecked.
- Item targets: omitted creates a new Agent and worktree; `to` (`--to <handle>`)
  reuses an Agent/worktree via `queue_reservation`; `fork` (`--fork <handle>`)
  derives a new Agent/worktree from an Active/Idle claude or pi session
  (`fork_unsupported` otherwise) with an attenuated grant; `cmd`
  (`--cmd <shell>`) runs a deterministic command terminal through the Node
  lifecycle. Exit `0` moves `active` to `verifying` with a receipt; nonzero,
  timeout, or loss fails without `deterministic_completed`. Durable results
  (`ended`, `outcome`, `exit_code`, `duration_ms`, redacted `output_summary`,
  `failure_reason`) stay on `torcho get`. Runtime items may omit `task` with
  `prompt` or `cmd`. Exit codes: `0` started, `12` pre-commit refusal,
  `13` post-commit partial or total failure, `14` in-progress duplicate.
- `torcho handoff request <handoff_id> <source> <target> <node> <worktree>
  --expected-revision <n> --summary <text> --next-steps <text> --reason <text>
  --source-grant <id> --target-grant <id> --mode full_session|compact|portable
  --source-session <JSON>` persists takeover: `full_session` matches agent,
  provider, model, and account home; `compact` compacts privately; `portable`
  imports a redacted agy conversation into pi. Offline `torcho handoff
  conversation` imports without source grants; `launch` starts it and `get`
  inspects it.
- `torcho run list` lists attention runs (`active`, `waiting`, `verifying`, `failed`)
  as `<handle> · <state> · <work_role> · <title>`; `--all` expands hidden runs
  and `--full` prints full records. Passing `--checkout <repo> --change <change>
  --leaf-id <leaf>` recommends idle reuse candidates using the leaf's `:FILES:`
  (never deprecated `--path`/`--prompt`): successful Pi reads win, else Git
  compares against the merge base with the dispatcher's worktree branch.
  Candidate roles do not filter. Confirm before dispatching with `--to
  <handle>`; `--independent-acceptance` excludes all candidates. Use a new
  agent for independent acceptance, blind review, dirty/occupied worktrees, or
  fresh context.
- `torcho get <id...> [--full]` reads run ids via `run.get_batch`, or reads
  batch records via `torcho get --batch <batch_id> [--store-id <store>]`
  (repeatable `--batch`; `batch.get`; unknown ids return `not_found`). `torcho get --graph [<node>]`
  reads the read-only `node.graph` runtime causal graph, optionally rooted at
  one node id or handle.
- `torcho run log <run-handle>` reads bounded settled result logs (default
  tail 20 lines, 64 KiB; no `--full`; `--tail`, `--head`, and `--lines`).
- `torcho child list` lists direct child agents via `agent.list`:
  `CHILD`, `TYPE`, `ROLE`, `STATE`, `LATEST`. Only a verified run capability
  or coordinator token authorizes it (never caller address alone). `--all` adds
  retired children (default hides only `Retired`; `Failed`/`Quarantined` stay
  listed). `ROLE` prefers unambiguous builtin active role grants (`Architect`,
  `Planner`, `Executor`, `Researcher`), shows `-` (`null`) on ambiguous/stale/
  `Verifier`/custom grants, else uses `Run.work_role`, batch `effective.role`,
  or `torcho.role`. Piped/`--json` returns compact `{agents, hidden?}`.
  `--workspace`, `--parent`, and `--run` append only those fields using
  handles/names. No `--full`, `--children`, `agent`, or `agent list` alias; use `torcho child list` (the `hc` transport has no `child` command).
- `torcho child show <child-handle>` reads one direct child from the same
  projection. `torcho child send <child-handle> <text>` steers its active Run;
  `torcho child interrupt <child-handle>` interrupts its current turn or
  command. `torcho child kill <child-handle...>` retires idle direct children
  in input order and reports each outcome independently.
- `torcho worktree` covers list, show, preflight, merge, and remove; creation
  is `torcho dispatch` or `workspace.create`; no `worktree create` or
  `merge --remove`.
- `torcho role list [--checkout <path>]` lists available role templates and
  `torcho role show <role>... [--checkout <path>]` prints declared permissions
  and source in input order. `torcho authority request --write <path>...`
  submits a write-scope extension request for the bound run, and
  `torcho authority reject <request-handle> <reason>` rejects a pending
  request with an audited reason.
- `torcho read <id...> [--tail <bytes>] [--lines <n|all>] [--max-width <n>]`
  keeps the last 40 lines clipped at 200 chars (`--lines all` and `--max-width 0`
  lift bounds). `torcho wait <run_id>` waits for terminal/waiting;
  `torcho run cancel <run_id>` cancels the Run without retiring its Agent.
- Report disposition is automatic at settle (preserved, absent-confirmed, or
  unknown). Replies follow `Conclusion:` / `Evidence:` / `Uncovered:`.
- `torcho run accept <run_id> --run-revision <n> --node-revision <n>
  --agent-revision <n> [--attempt <n>]` runs frozen acceptance commands for a
  live attempt (`run.accept`; coordinator token or independent verifier only,
  never the code writer or the attempt itself) and records `passed` or
  `rejected` without moving the Node. Repeating returns `acceptance_in_progress`
  or `acceptance_already_recorded` and repairs missing audit entries.
- `torcho run settle <run_id> --run-revision <n> --node-revision <n>
  --agent-revision <n> --acceptance-id <id> [--attempt <n>]` settles an accepted
  live attempt (`run.settle`; coordinator token only): Node becomes `completed`,
  Agent becomes `idle`, terminal and workspace stay bound. Requires `passed`
  acceptance, matching commands digest, HEAD, clean worktree, and live binding;
  else refuses with `acceptance_not_passed`, `workspace_dirty`, `head_changed`,
  `binding_mismatch`, `terminal_not_live`, or `queue_conflict`. Repeating returns
  `already_settled` and repairs missing audit entries.
- `run.accept`/`run.settle` snapshot errors: `audit_unavailable` (state
  committed; retry same request to append audit), `commit_unknown` (inspect
  `core-state.json` before retrying). Flags: `torcho run accept --help`,
  `torcho run settle --help`.
- `torcho file read --worktree <uuid> <path> --caller <agent> [--offset <n>] [--limit <n>]`
  and `torcho file write --worktree <uuid> <path> --caller <agent>` (reads stdin
  bytes) route confined Worktree file I/O through `worktree.file_read` and
  `worktree.file_write`. RPCs: `dispatch.shared_admit`,
  `dispatch.release_claim`, `authority.write_scope_request`,
  `authority.write_scope_approve`, `authority.write_scope_confirm`,
  `authority.write_scope_refuse`, `session.personal_dir`,
  `worktree.file_grant`, and `worktree.file_revoke` (`core-state.json`
  `format_version = 6`; `workspaces.json` is refused as legacy).

## Decision and group actions

- `torcho decision tree-put --file <json>`, `torcho decision start --node <node>
  --tree <tree> --owner human:<id>`, `torcho decision answer --node <node>
  --slug <slug>`, `torcho decision escalate --node <node> --owner <owner>
  --reason <text>`, `torcho decision tick`, and `torcho decision status --node
  <node>` drive static decisions.
- `torcho group create --group <name> --mode hierarchical|claim_board|best_of_n --owner <agent_uuid>`
  and `torcho group claim ...`.
- `torcho group send <board> --author <name> --body <text>`,
  `torcho group join <board> --name <name>`,
  `torcho group roster <board>`,
  `torcho group state <board> <name> <state>`,
  `torcho group wait <board> --member <name>`, and
  `torcho group monitor <board>`.
- `torcho group search <group-handle> [--query <text>]` reads bounded matches
  from one Group Board. The machine `orchestration.conversation.search/show`
  RPCs remain available for other conversation scopes and full-body reads.

## Operator commands

- `torcho doctor`, `torcho authority list`, `torcho authority snapshot`, and
  `torcho config list` print anomalies plus a one-line summary; `--full`
  expands records, `--all` widens listings. `torcho config sync` and
  `torcho config skill check` hide matching entries unless `--full`.

## Rules

- Role gates authorize actions; `deny` returns `permission_denied`, `ask`
  suspends with `needs_authority`. Delegation checks `can_delegate` and
  `can_grant_delegation`; see `docs/authority-policy.md` (`policy.yaml`).
- Declarative global (`<config_dir>/policy.yaml`) and project
  (`<checkout>/.torcho/config/policy.yaml`) rules evaluate together with
  `deny > ask_human > escalate_parent`; project rules cannot weaken global
  rules, and rules never grant authority. `when.command_prefix` gates
  deterministic batch `cmd` launches; joint `when.action: file.write` and
  `when.path_glob` gate confined Worktree writes. `ask_human` and
  `escalate_parent` move the bound Node to `waiting` (`needs_authority`) with
  a `needs_you` item and notify the verified direct parent on
  `escalate_parent`; satisfy once with `torcho authority approve`. `deny` or
  an unavailable route or wait context returns non-requestable
  `permission_denied` without parking or notifying.
- Keep recorded role, write scope, and worktree ownership;
  never bypass the state machine with raw worktree changes.
- Long-lived planner rounds keep one run, terminal, workspace, and role;
  finish all steps before killing.
- Expand details on demand under `references/`:
  `references/admission-and-graph.md` (resource window, `reuse_idle_agent_by_write_scope`, chains),
  `references/roles-and-profiles.md` (contracts, profiles, templates),
  `references/capabilities-and-tokens.md` (tokens, barriers),
  `references/lifecycle-and-rounds.md` (rounds, detach),
  `references/swarm.md` (boards, monitor),
  `references/worktree-provisioning.md` (roots, preflight, cleanup),
  `references/worked-examples.md` (recipes),
  `references/agent-skill-boundaries.org` (layer boundaries).
