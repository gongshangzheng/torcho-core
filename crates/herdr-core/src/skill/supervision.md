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
- Node, agent, and run carry independent UUIDs (`run_uuid` addresses get/wait/kill;
  responses add `node_uuid` and `agent_uuid`). Agent state is `ready`, `idle`,
  `active`, `failed`, or `retired`; `parent_agent_uuid` is immutable.
  Subagents are visible by default; `--window none` is headless.
- Agent handles are `<adjective>-<noun>` labels (`amber-otter`) scoped to
  `torcho.children` on the current core (bound live terminals only); nodes use
  `node-<seq>` (`node-1`). Canonical 32-hex IDs
  (`0123456789abcdef0123456789abcdef`) remain accepted (`format_version = 6`,
  no auto-migration).
- Groups are `hierarchical`, `claim_board`, or `best_of_n` (`active` only); the
  latter two require `--acceptance-gate`.
- Nine-state `Run::State`, `NeedsHuman`, public lease RPCs, and the lease table
  are retired; legacy `runs.json`, `leases.json`, and `workspaces.json` fail closed.
  Decision trees are acyclic (depth <= 3). Pending questions stay in
  `Waiting(decision_pending)`:
  `decision pending: <tree>/<question> (<depth>/<max>) | <prompt> | options: ... | expires_at=<ms>`.

## Task actions

- `torcho dispatch <checkout> <request-id>` submits one `batch.dispatch`
  request. Exclusive inputs: single-task flags (`--to`, `--fork`, `--cmd <shell>`,
  `--independent-acceptance`, `--harness <codex|pi>`, `--model`, `--effort`, argv
  after `--`), `--input '<json>'`, or `--input-file <path|->`. Optional
  `--scope`/`--scope-file` attaches a frozen scope (never grants dispatch
  authority; one out-of-scope item refuses the whole batch). Server computes an
  unoverridable SHA-256 `fingerprint` per `(core_id, store_id, request_id)`.
  Invalid mixes refuse pre-RPC (exit `12`). Retired `--items`, `--items-file`, `--store-id`, `--batch-id`,
  `--change`, `--default-role`, `--default-accept`, `--default-prompt`/`--prompt`,
  and `--full` fail locally (exit `2`, no RPC). `--harness codex` emits
  `-c model_reasoning_effort=<level>`; `pi` emits `--thinking <level>`.
- Targets: omitted creates Agent/worktree; `to` (`--to <handle>`) reuses via
  `queue_reservation`; `fork` (`--fork <handle>`) clones an Active/Idle claude
  or pi session with an attenuated grant; `cmd` (`--cmd <shell>`) runs a
  command terminal (exit `0` moves `active` to `verifying`; nonzero/timeout/loss
  fails). Durable results (`ended`, `outcome`, `exit_code`, `duration_ms`,
  `output_summary`, `failure_reason`) stay on `torcho get`. Parallel writers
  enforce one-to-one bidirectional worktree-agent exclusivity (distinct
  `worktree_uuid` each); `unknown` items keep reservations with no
  auto-redispatch. Exits: `0` started,
  `12` pre-commit refusal, `13` post-commit partial or total failure,
  `14` in-progress duplicate.
- `torcho handoff request <handoff_id> <source> <target> <node> <worktree>
  --expected-revision <n> --summary <text> --next-steps <text> --reason <text>
  --source-grant <id> --target-grant <id> --mode full_session|compact|portable
  --source-session <JSON>` persists takeover: `full_session` matches agent,
  provider, model, and account home; `compact` compacts privately (daily:
  send "/compact"); `portable` imports a redacted agy conversation into pi.
  Offline `torcho handoff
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
  one node id or handle. Prefer batch reads (`tspec task show <id...> [--full]`
  for tasks; `torcho get`, `torcho read`, `torcho worktree preflight` for runs
  and worktrees).
- `torcho run log <run-handle>` reads bounded settled result logs (default
  tail 20 lines, 64 KiB; no `--full`; `--tail`, `--head`, and `--lines`).
- `torcho child list` lists direct children via `agent.list` (`--all` adds
  retired; `--workspace`, `--parent`, `--run` append fields; no `--full`,
  `--children`, or `agent list`). Requires verified run capability or
  coordinator token. `ROLE` prefers unambiguous active role grants
  (`Architect`/`Planner`/`Executor`/`Researcher`), else `Run.work_role`,
  `effective.role`, or `torcho.role`.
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
- Global (`<config_dir>/policy.yaml`) and project
  (`<checkout>/.torcho/config/policy.yaml`) rules evaluate with
  `deny > ask_human > escalate_parent` (never grant authority; project cannot
  weaken global). `when.command_prefix` gates `cmd` launches;
  `when.action: file.write` + `when.path_glob` gate worktree writes.
  `ask_human`/`escalate_parent` park in `waiting` (`needs_authority`) with a
  `needs_you` item (`torcho authority approve`); `deny` returns
  `permission_denied` without parking.
- Keep recorded role, write scope, and worktree ownership;
  never bypass the state machine with raw worktree changes.
- Long-lived planner rounds keep one run, terminal, workspace, and role;
  finish all steps before killing.
- No bundled MCP server: integrate via CLI or OpenRPC JSON-RPC.
- Expand details on demand under `references/`:
  `references/admission-and-graph.md` (resource window, `reuse_idle_agent_by_write_scope`, chains),
  `references/roles-and-profiles.md` (contracts, profiles, templates),
  `references/capabilities-and-tokens.md` (tokens, barriers),
  `references/lifecycle-and-rounds.md` (rounds, detach),
  `references/swarm.md` (boards, monitor),
  `references/worktree-provisioning.md` (roots, preflight, cleanup),
  `references/worked-examples.md` (recipes),
  `references/agent-skill-boundaries.org` (layer boundaries).
