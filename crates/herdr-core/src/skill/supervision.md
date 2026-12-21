---
name: torcho
description: "Use torcho for supervised multi-agent runs: delegate a tspec change, task, or task set into isolated worktrees with single-writer exclusivity, check readiness and conflicts, run declared acceptance commands, walk static decision trees with torcho decision, hand over orphans after a parent terminal exit, or recover runs. 多代理监督派发, 写租约, 孤儿接手, 验收卡住, delegate, workspace, lease, verify, decision, decide, ls --handover, delegate --workspace, recover, doctor, board, torcho --skill, torcho config skill install/check. Also --direct, no tspec change, planner rounds/back-propagation/upstream exit, .torcho/planning, .torcho/tspec, torcho graph vs tspec task graph wave view. Editing skill text is skill-creator work and does not trigger it. tspec doc edits without delegate/lease/wait/graph admission do not trigger it."
---

# torcho: delegated runs that stay accountable

The torcho command delegates one tspec task leaf or one direct task to an agent or program in its own
worktree, keeps the run record and its write lease, verifies the declared acceptance commands when the run
settles, and reclaims the run record only when every gate fact holds; physical worktree removal is a
separate coordinator operation after `torcho workspace preflight`. One command is one API call.
For terminal operations,
run `hc --skill`.

Exact flags: `torcho <command> --help`. This manual prints with
`torcho --skill` and is installed by `torcho config skill install`.

## When to read more

- Read `references/agent-skill-boundaries.org` when a request sits between
  layers: direct work in the current checkout versus a delegated run, a
  terminal window versus a supervised run, an Orca-native worker versus a
  supervised run admitted through torcho, or a choice of remote-execution
  channel. That file defines which tool owns which layer; this manual
  defines how torcho commands behave. Read it before routing, not as a
  substitute for the command surface below.
- Read `references/roles-and-profiles.md` when configuring role profiles,
  `permission`, `skills`, `TORCHO_ROLE`, `TORCHO_SKILLS`, env mounts, labels,
  role files, or `--append-system-prompt`/`--no-skills` behavior in templates.
- Read `references/capabilities-and-tokens.md` when preparing
  `TORCHO_COORDINATOR_TOKEN`, diagnosing `coordinator_token_rejected`, file
  mode `0600`, `install-local` token migration, `torcho send` permission,
  or `torcho doctor --clear-barrier` discretionary reasons.
- Read `references/admission-and-graph.md` when checking the admission resource
  window/headroom formula (`memory_pressure`, free CPU, per-worker budgets),
  diagnosing `startup_reconcile_pending`, or reviewing Chain delegation and
  delegate admission examples.
- Read `references/lifecycle-and-rounds.md` when running a long-lived planner
  across rounds, reading `rounds[]`/`final_text`/`delivered_ms`, diagnosing
  round-end back-propagation or `notes = false`, choosing interactive versus
  one-shot programs, running an ordered chain with `decide retry`, or
  running `torcho kill` before `decide abort`.
- Read `references/swarm.md` when coordinating members on a shared board:
  `torcho swarm` roster, state, post, wake, event-driven wait, and one-shot
  stall monitor, including the coordinator-token boundary and kill terminality.
- Read `references/worktree-provisioning.md` for `TORCHO_SHARED_ROOT`, `.torcho/provisioning.toml`, tracked `full`/`sparse` checkout, `shared`/`per-task` isolation, `preserved` preflight links, `cleanup-output`, and `needs_authority`.
- Read `references/worked-examples.md` before assembling delegate, acceptance,
  reap/close, direct task, Ordered chain, or orphan handover command sequences.
- Herdr Desktop window and layout work belongs to `herdr-app`, an
  independent external tool (`herdr-app --skill`).
- Turn to the terminal manual linked in the opening paragraph when the job
  is starting, talking to, reading, or waiting for an interactive program
  rather than admitting a supervised run. A supervised run is admitted by
  `torcho delegate` alone; interactive terminal work stays with that
  manual because it carries no leaf, workspace binding, or acceptance record.

## Session boundary

Daily supervision runs from the Herdr Desktop main core session named `default`.
Do not start a side-channel core with a different `HC_SESSION` to run
`torcho delegate`: caller ownership checks use `HC_TERMINAL_SOCKET`, so a
terminal created by a side-channel core loses its parent link to the visible
workspace and starts a separate group. Run supervision commands in the
same session as the visible terminal that will own the delegated run.

## Ideas

- **Run.** A delegated task attempt bound to a change leaf, a role, a
  workspace, and a terminal. `torcho delegate` is the only way to create a run.
- **Workspace.** A branch worktree outside the main checkout, created from a
  registered repository. Workspaces enforce 1:1 exclusivity and are reused only
  by successor handover, never shared by two active writers.
- **Acceptance.** Shell commands declared at admission that decide whether the
  work passes. An empty or omitted list never counts as a pass.
- **Observed facts.** Every action reports what was observed, never what was
  assumed. Unproven exits stay fail-closed in `Waiting(needs_authority)`. Peers and holders
  must speak the current protocol: an older hc is refused with `needs_update`
  rather than receiving partial fallback behavior, and old record shapes are
  rejected as unreadable instead of being defaulted.
- **Chain.** A chain delegates 2 to 16 ordered steps into one run and one
  shared terminal, workspace, and role; each step keeps its task, claim,
  acceptance, prompt, and evidence. Steps run serially after OSC 7501 turn ends;
  failures move to `Waiting` and `torcho decision answer` resolves model choices. All verified keeps the
  terminal until `torcho kill <run_id>`.

## Command surface

```sh
torcho delegate <checkout> <change> <leaf_id> --accept 'cargo test' -- sh -c 'claude -p ...'
torcho delegate <checkout> --direct --chain steps.json -- sh -c 'run-agent'
torcho delegate <checkout> --direct --task-id check-readme --title 'Check README' --files 'README.md' --resource 'worktree/docs' --accept 'test -f README.md' -- sh -c 'claude -p ...'
torcho graph <change...> [--checkout <path>] [--full]
torcho ls
torcho get <id...> [--full]
torcho batch <request-id...> [--store-id <store>]
torcho read <id...> [--tail <bytes>]
torcho workspace preflight <worktreeUUID...>
torcho dispatch <checkout> <request-id> --task openspec:<change>:<orgId> --default-worktree <worktreeUUID>
torcho wait <run_id> --timeout 30
torcho decision answer --node <run_id> --slug <slug>
torcho kill <run_id>
torcho report <run_id> preserved --location <path>
torcho recover --apply
torcho doctor
torcho id
```

`--json` is accepted on every command, and piped output selects JSON.
Failures print the typed `{error: {kind, message, hint}}` shape; the hint names
the next command.

## Workspaces

Set `worktree_root` in `~/.config/herdr-core/config.toml` or export `TORCHO_WORKTREE_ROOT` (the environment
variable wins). The root is the shared parent directory for managed worktrees, such as `~/worktrees`, not a
per-repository directory: each workspace is created at `<worktree_root>/<repo>/<workspace-name>`. When neither
is set, `torcho workspace create` and `torcho delegate` refuse fail-closed with
`worktree_root_unconfigured`; plain terminal commands stay unaffected. Failing closed matters because a
guessed root could place a branch worktree inside the main checkout or another writer's tree, which would
break the single-writer guarantee the lease is meant to prove. Plain terminal commands stay unaffected
because they create no worktree and hold no active binding.

```sh
torcho workspace create <checkout> <name> <branch> <base>
torcho workspace ls
torcho workspace preflight <worktreeUUID...>
torcho workspace merge <workspace_id> <main_checkout> [--remove]
torcho workspace remove <workspace_id> <target>
torcho workspace cleanup-output <output_path> --retention-policy <json> --authorization <json>
```

Create registers the repository, validates that the worktree path stays under the configured root and outside
the main checkout, applies `.torcho/provisioning.toml` (`TORCHO_SHARED_ROOT`, `shared`/`per-task`, lockfile guards) without `.worktree.json`, and reuses an existing workspace only on its recorded identity. Preflight evaluates every
removal fact without mutating anything and reports `preserved` external links plus advisory diagnostics. Merge and remove run only after their gates hold; `workspace merge --remove` runs preflight and removes the worktree after a successful merge (preserving shared and `per-task` outputs by default; explicit `cleanup-output` requires `DiscardAuthorization` or reports `needs_authority`).

### Workspace cleanup

The coordinator or session owner who dispatched the run owns physical worktree removal, not the worker. A
worker reports its branch, commit, changed files, report location, and unfinished items, releases its own
lease, and never deletes the worktree; it also holds no removal permission. Remove a workspace only after the
branch is merged into the target or abandonment is recorded with the patch and report kept outside the
worktree, the run terminal and processes on the path have exited, and its report is disposed. Then run
`torcho workspace preflight <worktreeUUID...>` and remove only when the snapshot reports no
blockers: `uncommitted` (git status --porcelain, which counts untracked files), `unmerged`, `git lock`,
active occupancy, retained binding intent, and the recovery barrier all clear. Keep untracked reports and deliverables outside the worktree (for example
`<checkout>/.torcho/planning/`) or commit them, because untracked files block preflight even though
acceptance ignores them. Only `torcho workspace remove <workspace_id> <target>` deletes a torcho-managed
worktree and merged branch; never use bare `git worktree remove` or `rm -rf`. Orca-owned worktrees are
removed only through Orca's own worktree commands after its preview; Orca cleanup must not touch
torcho-registered worktrees, and the two metadata sets are never mixed.

## Admission and graph

`torcho graph <change...> [--checkout <path>] [--full]` reads one or more
change graphs through the `tspec` CLI and reports readiness, conflicts,
resource claims, and live runs. A leaf is ready when tspec marks it startable; admission refuses
candidates whose write scope or resource tokens conflict with live runs. A
tspec leaf that declares no `:FILES:` entries declares no write domain and
conflicts with no other write scope; a declared scope that cannot be proven to
stay inside the repository counts as the whole repository. `:RESOURCES:` tokens
remain exclusive in either case. tspec owns the task graph, task states, and
evidence under `.torcho/tspec/`; torcho never reads Org files directly and never writes task state.

Admission planning runs on demand for `torcho delegate` and `torcho graph`.
If startup audit scanning, table loading, or reconciliation failed, both
commands refuse with `startup_reconcile_pending` until `torcho doctor` resolves
the cause or clears the recovery barrier with a recorded reason. Admission also
applies a host resource window sized by remaining memory and free CPU, with
2 GiB / 1 GiB memory and 10 percent / 1000 millicore CPU budgets; read
`references/admission-and-graph.md` for the memory_pressure/hw.memsize formula,
the unified memory note, and delegate admission examples.

`torcho delegate` checks the change graph, atomically admits and flushes the
`Pending` record before creating or reusing the workspace, starts the terminal
with `TORCHO_LEASE_TOKEN` and a monotonically incremented
`TORCHO_LEASE_GENERATION`, and records the run. If any step fails, the run
parks naming that step; nothing proceeds on a guess. The delegate role is
immutable admitted-run data. `--accept` stores the acceptance commands at
admission and they never change afterwards; repeat `--accept` once per command.
The tspec `<leaf_id>` argument accepts three selector forms, tried in
order: a full leaf id, the leaf's graph position (for example `1.1`), or a
unique id prefix of at least 4 characters. An ambiguous selector is refused
with the candidate full ids and positions listed; `torcho graph` lists every
leaf with its full id and position. For a coordination wave, the dependency wave
view from `tspec task graph` shows what can run first: runnable leaves are
leftmost and leaves in the same wave sit in the same column, while admission facts come
from `torcho graph`.

A run's Desktop pane is chosen by `--window auto|tab|none` (default `auto`). Under `auto`, all spawned Subagent roles inherit the calling terminal's `herdr.space` label so they start visible by default; pass `--window none` to run headless or `--window tab` to require a calling `herdr.space`. The run terminal never copies the caller's `herdr.tab` label. When the calling terminal has no `herdr.space`, `auto` starts without a Desktop pane and `--window tab` refuses with `desktop_space_unavailable` before writing records or starting a terminal. Closing the Desktop tab uses the existing terminal termination path; parent inheritance is automatic via `HC_TERMINAL_ID`.

## Batch reads and explicit batch dispatch

Batch reads are zero-side-effect and one CLI command sends one API request: `torcho get <id...> [--full]`,
`torcho batch <request-id...> [--store-id <store>]`, `torcho graph <change...> [--checkout <path>] [--full]`,
`torcho read <id...> [--tail <bytes>]`, and `torcho workspace preflight <worktreeUUID...>`. Input order is
preserved; any unknown ID fails the whole batch and lists every missing ID. Single-ID JSON is an object and
multi-ID JSON is an array (graph.list uses the same single-change object and multi-change array shape). `get`
defaults to minimal decision fields with `--full` expanding them; `graph` defaults to ready counts and waves
with `--full` adding leaf files, resources, and conflict holders; `read` applies `--tail` byte limits per
item and marks truncation; `workspace preflight` reports worktree state, retention intents, and active agents without mutation. Batch reads expose no credentials or holder tokens.

`torcho dispatch <checkout> <request-id>` is the explicit batch entry point (`batch.dispatch`). Select
items with repeatable `--task openspec:<change>:<orgId>` or `direct:<task_key>`, or `--item <json>`,
`--items-file <path>`, or a complete `--request-file <path>`; `--default-role`, `--default-program`,
`--default-accept`, and `--default-worktree` supply batch defaults, while `--change`, `--store-id`,
`--batch-id`, `--scope`, and `--scope-file` cover the rest. The batch path references existing registered
worktrees only, refuses cross-repository requests, and creates new Node and Agent entities plus a BatchRecord in one core-state snapshot; it creates no legacy Run record and no worktree. The old single `torcho delegate` `run.delegate` contract remains unchanged, including workspace creation.

The caller supplies a persistent `request_id`; the server computes `content_fingerprint` over core/store/repo
identity, changes, effective item config, worktree, `sourceSha256`, and scope digest, and callers cannot
provide or override it. Idempotency is scoped by `(core_id, store_id, request_id)` with `store_id` defaulting
to `default`: replaying the same request_id and content returns the original batch and current item states
without re-dispatch, different content returns `idempotency_conflict`, and a concurrent in-progress batch returns an in-progress result. After a single-snapshot commit, items start individually: started siblings are kept when another item fails, failed items keep audit fields and release their worktree binding, and unknown items keep binding and occupancy for startup reconciliation without automatic re-dispatch.

Exit codes classify dispatch results: `0` means every item started; `12` means a pre-commit refusal with no
record and zero side effects (JSON `status: "refused"` with `request_id` and `error`); `13` means a
post-commit partial or total failure including unknown items; `14` means an in-progress duplicate hit. Successful JSON carries top-level `status`, `request_id`, `batch_id`, `fingerprint`, `source_sha256`, and per-item results, never credentials or tokens.

## Work roles and profiles

`--role` accepts ten words. The eight work roles map to permission ceilings:

| Work role | Permission ceiling |
| --- | --- |
| `architect`, `planner` | `planner` |
| `executor`, `tester`, `writer` | `worker` |
| `reviewer`, `explorer`, `researcher` | `reviewer` |

The same-name permission words `coordinator` and `worker` admit their own
permission. `omni` and unknown words are refused with the legal set. A `:ROLE:`
hint in the leaf is only a suggestion; an explicit `--role` wins. A profile may
lower its permission below the ceiling and may never raise it. Only a
coordinator may reuse an existing workspace with `--workspace`.

A coordinator may delegate all ten work roles. An architect may delegate any work role whose resolved effective permission does not exceed the architect's effective permission, including `planner`, `architect`, `executor`, and `researcher`; direct delegation is permitted, and the default guidance is to prefer delegating a planner or another planning step over dispatching workers directly. A planner may delegate only `executor`, `reviewer`, `explorer`, `tester`, `writer`, `researcher`, or `worker`; it cannot delegate `planner`, `architect`, or `coordinator`. A profile lowered to `reviewer` or `worker` also loses `delegate` and `workspace.create`; a coordinator keeps those operations. `researcher`, `reviewer`, `explorer`, and the worker-tier roles cannot delegate.

`researcher` is a dispatchable read-only subagent: its effective permission is `reviewer`, it cannot delegate, create or merge or remove a workspace, decide a run, or acquire a write lease, and its built-in contract forbids file edits and requires a report through the final trailing output. A delegated child records the calling terminal as its `parent_terminal`; `architect`, `planner`, and `coordinator` children default to long-lived `never`/`independent`, while `researcher` and every other work role default to one-shot `when_done`/`ephemeral_parent`. Children report with the shared `Conclusion:`/`Evidence:`/`Uncovered:` contract; a one-shot child's final output is captured at settle and read with `torcho get` or `torcho wait`, not typed into the parent terminal.

Every legal work role also carries a built-in role contract owned by torcho-core: duty, read/write boundary, prohibitions, and the shared report contract (`Conclusion:`, `Evidence:`, `Uncovered:`). Profiles only append a `## Profile supplement` after that baseline and cannot replace the contract or remove its prohibitions. A missing profile still mounts the built-in contract and writes a role description file; unknown frontmatter keys and malformed profiles fail closed as `invalid_role_profile`. The injected contract does not change report capture, acceptance, or verification.

Admission lifecycle defaults follow the role stated at admission, not a lowered profile permission:
`planner`, `architect`, and `coordinator` default to `never` reclaim with `independent` survival, and every
other role defaults to `when_done` reclaim with `ephemeral_parent` survival.

`torcho authority roles` reads a work role's permissions, lifecycle defaults, built-in role contract, and resolved profile without connecting to core or reading a token. With no role it lists all ten roles, one line each: default permission, long-lived or one-shot, profile source (`project`, `user`, or `none`), and effective permission. An invalid profile marks that row `invalid` and the listing exits 1 while the other rows still print. With a role it prints the detail: effective permission and whether the profile lowered it, the lifecycle defaults (decided by the work role; `delegate --survival` and `--reclaim-policy` override them explicitly), the profile source path and level (`project` overrides `user`), the effective role body (built-in contract plus profile supplement), resolved skill paths, the orchestration operations `permitted` and `denied` by the effective permission, and the delegation matrix (`may_delegate`, `targets`, and the architect's default guidance). A missing profile shows source `none` and still prints the built-in contract body. `--checkout <path>` selects the checkout whose `.torcho/roles` profiles are read instead of the current directory. Invalid profiles fail with the existing `invalid_role_profile` or `role_skill_not_found` error; `--json` emits the same facts structured.

```sh
torcho authority roles
torcho authority roles planner --json
torcho authority roles planner --checkout /repo
```

Read `references/roles-and-profiles.md` when configuring role profiles,
`permission`, `skills`, built-in role contracts, skill resolution, labels,
`TORCHO_ROLE`/`TORCHO_PERM`/`TORCHO_TITLE`/`TORCHO_RUN_ID`/`TORCHO_SKILLS`/`TORCHO_ROLE_FILE`,
role files, template assembly, or the `pi` adapter (`--append-system-prompt`,
`--no-skills`, `-ns`).

### Direct delegation

`torcho delegate --direct` admits a supervised run without a tspec change.
The checkout must be a registered non-bare Git worktree; it may omit
`.torcho/tspec/`, and the path runs no tspec command. The request carries
`--task-id` (1 to 128 ASCII bytes, starting with a letter or digit, then
letters, digits, dots, underscores, or hyphens) and an optional display
`--title`. The program argv follows `--` and is required. The task must declare its write
scope explicitly. Repeat `--files` with a repository-relative pattern for each
proven path, or pass `--whole-repo` for the whole repository. Omitting both,
sending an empty `--files` list, and passing `--files` together with
`--whole-repo` all refuse with `invalid_params`. Unlike a tspec leaf, which
declares no write domain when it omits `:FILES:`, a direct task has no unscoped
form. Repeat `--resource` for exclusive resource tokens; `worktree/<name>`
participates in conflict checks as a token and does not name a workspace. Direct tasks carry no
dependency field; cross-task serialization uses `--resource` tokens. Role,
window, survival, reclaim policy, and acceptance commands keep their existing
meanings, and direct identifiers use their own namespace separate from tspec
change and leaf keys. `torcho ls` and `torcho get` show `source`, `task_id`,
`title`, and the frozen `claim` for direct runs; graph runs keep their change
and leaf fields.

```sh
torcho delegate <checkout> --direct --task-id check-readme --title 'Check README' --files 'README.md' --resource 'worktree/docs' --accept 'test -f README.md' -- sh -c 'run-agent'
torcho delegate <checkout> --direct --task-id check-tree --whole-repo -- sh -c 'run-agent'
```

### Direct handover

A direct successor continues on a retained workspace with `--workspace` and the
same `--task-id`. The workspace must hold a pending handover whose task key
matches; otherwise the request refuses naming the workspace and identifier. The
successor may change `--files`, `--whole-repo`, and `--resource` after the same
validation as the first admission. When the declaration changed, the admitted
successor stores a `handover_claim_change` audit carrying the workspace, the
predecessor run id and attempt, the recorded time, and the predecessor claim;
the predecessor keeps its own claim and marks `superseded_by_run_id` when
provisioning succeeds. Refused handovers leave the predecessor and the audit
unchanged.

```sh
torcho ls --handover
torcho delegate <checkout> --direct --task-id check-readme --workspace <workspace_id> --files 'README.md' --resource 'worktree/docs' --accept 'test -f README.md' -- sh -c 'run-agent'
```

## Capabilities and tokens

Requests authenticate with capabilities. A run's `TORCHO_LEASE_TOKEN` and `TORCHO_LEASE_GENERATION` resolve its recorded role for role-gated requests and authorize its own report; a valid run capability takes precedence over a coordinator token, and `--caller` alone grants nothing.
Inside a run terminal `torcho` submits that run capability and never reads `TORCHO_COORDINATOR_TOKEN` or the coordinator token file; an ordinary coordinator shell keeps environment-first then file precedence.
Coordinator operations include merge, remove, kill, decide, recover, clear barrier, and workspace takeover with `--workspace`.
Terminal and exec children never inherit the coordinator token. Terminal (`Completed`, `Failed`, `Cancelled`) records refuse reports.

```sh
torcho doctor
torcho doctor --clear-barrier 'checked recovery state'
```

Read `references/capabilities-and-tokens.md` for the coordinator token file
path `${XDG_CONFIG_HOME:-$HOME/.config}/torcho/coordinator.token`, mode `0600`
and startup diagnostics (`coordinator_token_rejected`), `install-local` token
provisioning/migration, clear-barrier audit rules, and the token-isolation rationale.

## Acceptance and human decisions

When an execution finishes its turn (`Verifying`), the daemon checks that tracked files in the workspace are
clean (`--untracked-files=no`, ignoring untracked files) and runs its declared
acceptance commands in the run's workspace, outside the state lock. Passing
every command with an unchanged workspace head and clean tracked files records
the evidence and automatically moves the node to `Completed` with no manual reap or close.

A failing or unstartable command, an empty set, a timed-out command, a dirty tracked working tree
(`evidence_dirty_worktree`), or a head that moved during the pass transitions the node to `Failed` naming the
cause. Failing an empty set matters for the same reason as failing a command: with no declared command there
is no observed pass, so treating silence as success would report green evidence that was never produced.
When a model decision is needed, register the static tree with `torcho decision tree-put --file tree.json`, suspend the node with `torcho decision start --node <node> --tree <tree_id> --owner human:<id>`, and answer with `torcho decision answer --node <node> --slug <declared_slug>`. A pending question keeps the node in `Waiting(decision_pending)` and every status or transition output carries one `decision pending:` hint line until a leaf, an explicit escalate, or the timeout converges the cursor.

```sh
torcho decision answer --node node-1 --slug <slug>
torcho report <run_id> preserved --location <path>
torcho report <run_id> absent-confirmed --reason 'no report written'
```

A run token reports its own report disposition with `--capability-token` and `--generation`, or from the run environment. `torcho report` and `torcho recover` print one minimal summary line by default (`torcho recover` prints `ok: nothing to recover` when no verdict needs action); `--full` or `--json` prints the full structure. Legacy `reap`, `close`, and `resume` commands are retired; internal state transitions complete automatically in `core_sm` (`NodeState`: `pending`, `ready`, `active`, `waiting`, `verifying`, `completed`, `failed`, `cancelled`).

## Swarm boards

`torcho swarm` is torcho's native board surface: `join`, `roster`, `state`,
`post`, `wake`, `wait`, and `monitor`. A board stores its roster and
append-only messages in `<state>/orchestration/swarm.json` through the core's
single writer. `post` persists before waking `@name` or `@all` targets and
reports `persisted: true`; undelivered explicit targets escalate as
`needs_authority`; broadcasts exclude the sender; newly joined members read
only messages posted after joining; a
killed member is terminal; `wait` blocks on ordered-writer commit events
without polling; `monitor` is read-only unless `swarm.monitor --wake` appends
one reminder for one suggested target and never `@all`. Coordinator
credentials or a coordinator-role run capability hold join, state, wake, and
monitor `--wake`; workers and planners may post, wait, and read boards. A valid
run capability resolves the recorded role before any coordinator token.

Read `references/swarm.md` for the member and mention rules, wake delivery
statuses, persistence layout, and command examples.

## Report deliverables

Local research reports and stage research reports that a task does not assign
an explicit repository path default to `<checkout>/.torcho/planning/` in the
target checkout, with a file name chosen by the writer and clear in meaning.
That directory is excluded by the checkout `.gitignore` and does not enter
version history. On first use of this convention the executor adds the line
`.torcho/planning/` to the checkout `.gitignore` and states the change in its
report; torcho itself never edits a target repository's `.gitignore`.

Only a report the task explicitly designates as a committed deliverable goes
to a repository path, following the path in the task text. tspec evidence
keeps its existing placement in the change directory (`.torcho/tspec/changes/<id>/`,
`tasks.org` and evidence files) and does not follow this local-report default.
If a repository ignores `.torcho/`, users who want to commit planning specs
may add `!.torcho/tspec/` to their own `.gitignore`; torcho itself never edits
a repository's `.gitignore`.

Run report disposition, `--location`, and retention after reaping belong to torcho's own run lifecycle and remain separate from where a task's research report is written.

Under the shared `.torcho/` prefix, `<checkout>/.torcho/roles/` is the source
of truth for role configuration, `<checkout>/.torcho/tspec/` is the planning
root for tspec specs and changes, and `<checkout>/.torcho/planning/` is the
local report directory; the three directories serve different purposes.

## Long-lived and one-shot runs

`planner`, `architect`, and `coordinator` runs are long-lived by default; every
other role, including `reviewer`, is one-shot by default.

| Role at admission | Reclaim | Survival |
| --- | --- | --- |
| `planner`, `architect`, `coordinator` | `never` | `independent` |
| every other role, including `reviewer` | `when_done` | `ephemeral_parent` |

Defaults follow the role at admission, not a lowered profile permission; use
`--survival` and `--reclaim-policy` only when the task shape decides the
lifetime (for example `--survival ephemeral_parent --reclaim-policy when_done`).

A round ends when the program's OSC 7501 status leaves `working` for `done` or
`idle`; the daemon captures the turn's terminal tail onto `rounds[]`,
back-propagates a marked note to the parent terminal, and keeps the run
executing. `torcho get <id...> [--full]` and `torcho wait <run_id>` read `rounds[]`, and
a round end never runs acceptance commands, records evidence, or becomes
`Verified`. Between rounds the terminal and workspace stay live; upstream
starts the next round with `torcho send <run_id> <text>`, using the next
prompt as its text. Send reminders to an executing run as described under
"Observe and remind while a run is executing" below.
When `torcho graph <change...> --full` shows every leaf `done`, `cancelled`, or `aborted`, or the change is
archived, exit with `torcho kill <run_id>` (and converge any pending question with `torcho decision tick`). Reclaim policy governs only the run
record: no policy deletes the worktree or branch, and the coordinator runs `torcho workspace preflight` and
`torcho workspace remove` after the change is complete. The record and rounds stay history.

Read `references/lifecycle-and-rounds.md` for the `rounds[]` fields (`round`,
`state`, `ended_ms`, `final_text`, `delivered_ms`), terminal-tail capture limits,
back-propagation and `notes = false` delivery, interactive versus one-shot
programs, and full default/override details.

## Observe and remind while a run is executing

Read terminal tails with `torcho read <id...> [--tail <bytes>]`; each item is capped independently and marked
`truncated`. `torcho get <id...> [--full]` returns run metadata and recorded round-end `final_text`, with
full views on `--full`. Send a reminder, correction, or new context with `torcho send <run_id> <text>`;
send requires the original live binding of an executing run on the local core, and `--attempt` selects an
attempt (default: 1). If the binding is missing, the program has exited, or a successor has taken over, the
request is refused. Reading uses local terminal access. Sending also requires a coordinator token.
For ordinary terminals use `hc read` and `hc send`.

```sh
torcho read <id...> --tail 4096
torcho send <run_id> 'Check the Linux path before finishing' --if working
```

`torcho send` types into the running program's terminal; it creates no run,
changes no run state, and adds nothing to `rounds[]`. An interactive `pi`
agent treats input during a turn as steering: it queues the message and
delivers it after the current assistant turn finishes its tool calls, before
the next model call (one message per completed turn by default). One-shot
programs (`pi -p`, scripts, build commands) are not steerable mid-run.
`torcho send` waits for a person's unfinished draft before typing. The option
`--if idle|working` types only when the status matches. The option `--wait`
waits for the turn this send started; `--timeout` sets its check-in interval.
`--force` types into a blocked program's dialog and is used only when that
answer is known to be wanted. `torcho wait <run_id>` waits for run state
changes, while `hc wait <terminal>` waits for the terminal to stop working.
This mid-run reminder differs from the round-end back-propagation and next
round start in `references/lifecycle-and-rounds.md`.

## Handover, recovery, and reaping

When a parent terminal exits, `ephemeral_parent` children that exit with an
observed exit code or signal skip `Settled` and acceptance verification,
persist their trailing output report outside the state lock, keep their worktree
and branch intact, and close `Terminated(orphaned)` with handover metadata.

Unproven child exits (`holder_lost`) stay fail-closed in `Waiting(needs_authority)`. Child
runs already in `Settled` or `Verified` before parent exit keep their chain state and join `pending_handover`
in `torcho ls`. A successor continues on a retained workspace with
`torcho delegate --workspace <workspace_id>`, which refuses active runs
(`workspace_busy`), reuses the worktree and branch unmodified with
an incremented capability generation, and marks prior handover entries superseded. Incrementing
`TORCHO_LEASE_GENERATION` on successor handover matters because the token and generation pair identifies the
current holder: a stale holder from the previous generation cannot pass run ownership checks,
so the successor's claim cannot be confused with leftover credentials.

Only in a recovery scenario, inspect pending handovers with `torcho ls --handover` and use
`torcho recover` (it prints its classification plan by default and acts only with `--apply`, optionally
`--machine <machine>`) to report each observed execution and path state item by item. Internal completion is
automatic in `core_sm` (`Verifying` -> `Completed` or `Failed`); legacy `reap`, `close`, and `resume`
commands are retired. Physical worktree removal is always the coordinator's separate `torcho workspace preflight`
and `torcho workspace remove` sequence after the cleanup gates hold. `torcho doctor` reports holder, barrier,
startup reconcile state, unreadable tables, and git locks as observed; use
`torcho doctor --clear-barrier 'recovery state reconciled'` only with a recorded reason. Name each missing gate
fact or unreadable path and its observed state item by item instead of summarizing a refusal.

## Install and verify this manual

Run `torcho config skill install` or `torcho config skill check` (add `--global` for `$HOME/.agents/skills/torcho/`) only when this manual came from `torcho --skill` or a repo copy, not an installed copy whose check passes (needs no repeat). Without `--global` it writes `.pi/skills/torcho/`; `--global` refuses without writing when `HOME` is unset or empty. It writes `SKILL.md` with a managed sha256 header, `references/` files verbatim, and `.verbatim-manifest.json` last, with no symlink and no deletion of unmanaged files. Check is strictly read-only, exits non-zero on any missing, differing, or unreadable file, neither verb connects to core, and reports every managed path with its state item by item.

**Authority and permissions.** Roles are permission template abstractions; gates check active grants only, prompts are read-only summaries, `ask` uses `needs_authority`, and `deny` (`permission_denied`) cannot be requested. See `references/roles-and-profiles.md`.

## Core state machine (`agent`, `decision`, `group`)

Agent handles use `<role>-<seq>` (for example `planner-1` or `worker-1`), and
node handles use `node-<seq>` (for example `node-1`). Handles have meaning only
in the current core. The full UUID remains valid wherever a handle is accepted,
for example `550e8400-e29b-41d4-a716-446655440000`. FORMAT_VERSION 3 does not
automatically migrate an older `core-state.json`; a v2 file is refused with `format_version_mismatch`.

```sh
torcho agent children planner-1
torcho agent parent worker-1
torcho decision tree-put --file triage.json
torcho decision start --node node-1 --tree triage --owner human:can
torcho decision answer --node node-1 --slug keep-shape
torcho decision status --node node-1
```

A `DecisionTree` is a static table of questions (depth at most 3, acyclic, every option a `continue`/`replan`/`cancel`/`escalate` leaf or the next question). `torcho decision start` suspends an Active node at the first question as `Waiting(decision_pending)`, every answer carries one `decision pending:` line until a leaf is reached, and the node cannot advance until one of the three exits fires: a leaf (`continue` resumes Active, `replan` returns Ready, `cancel` ends Cancelled, `escalate` parks in `needs_authority`), `torcho decision escalate`, or the `expires_at` timeout (default `escalate`). Slugs are lowercase `[a-z0-9_-]`, so external tspec slugs such as `keep-shape` pass unchanged. Collab hints appear only when thresholds trigger. `torcho agent children <parent> [--status <state>] [--verbose]` and `torcho agent parent <agent>` query persisted `parent_agent_uuid` (compact default; details opt-in). `torcho group` (`hierarchical`/`claim_board`/`best_of_n`) requires `--acceptance-gate` for `claim_board`/`best_of_n` and enforces dependency/affinity matching on `group claim`. `torcho graph` outputs a minimalist Mermaid `flowchart LR` plus a 1-line summary and, when at least one leaf is ready, a closing `Next:` line naming claim scope (`--json` trims null/empty fields). OS sandbox flags on `torcho delegate`: `--sandbox`, `--sandbox-git-commit`, `--sandbox-proxy-lock`, `--sandbox-network`. High-risk and end-to-end acceptance leaves must be written and signed by an independent `tester` or `verifier`, never the code writer.
