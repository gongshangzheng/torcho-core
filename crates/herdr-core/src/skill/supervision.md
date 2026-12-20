---
name: torcho
description: "Use torcho for supervised multi-agent runs: delegate an OpenSpec change, task, or task set into isolated worktrees with single-writer exclusivity, check readiness and conflicts, run declared acceptance commands, record NeedsAuthority decisions, hand over orphans after a parent terminal exit, recover, reap, or close runs. 多代理监督派发, 写租约, 孤儿接手, 验收卡住, delegate, workspace, lease, verify, decide, ls --handover, delegate --workspace, reap, close, recover, doctor, board, torcho --skill, torcho skill install/check. Also --direct, no OpenSpec change, planner rounds/back-propagation/upstream exit, sidebar (install-sidebar, HC_INSTALL_NO_SIDEBAR), .torcho/planning, torcho graph vs openspec task graph wave view. Editing skill text is skill-creator work and does not trigger it. OpenSpec doc edits without delegate/lease/wait/graph admission do not trigger it."
---

# torcho: delegated runs that stay accountable

The torcho command delegates one OpenSpec task leaf or one direct task to an agent or program in its own
worktree, keeps the run record and its write lease, verifies the declared acceptance commands when the run
settles, and reclaims the run record only when every gate fact holds; physical worktree removal is a
separate coordinator operation after `torcho workspace preflight`. One command is one API call.
For terminal operations,
run `hc --skill`.

Exact flags: `torcho <command> --help`. This manual prints with
`torcho --skill` and is installed by `torcho skill install`.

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
  lease audit/release, or `torcho lease clear-barrier` discretionary reasons.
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
- Read `references/herdr-sidebar.md` when deploying, repairing, or rolling back
  the Herdr Desktop sidebar (`install-sidebar`, `HC_INSTALL_NO_SIDEBAR`).
- Turn to the terminal manual linked in the opening paragraph when the job
  is starting, talking to, reading, or waiting for an interactive program
  rather than admitting a supervised run. A supervised run is admitted by
  `torcho delegate` alone; interactive terminal work stays with that
  manual because it carries no leaf, lease, or acceptance record.

## Session boundary

Daily supervision runs from the Herdr Desktop main core session named `default`.
Do not start a side-channel core with a different `HC_SESSION` to run
`torcho delegate`: caller ownership checks use `HC_TERMINAL_SOCKET`, so a
terminal created by a side-channel core loses its parent link to the visible
workspace and starts a separate sidebar group. Run supervision commands in the
same session as the visible terminal that will own the delegated run.

## Ideas

- **Run.** A delegated task attempt bound to a change leaf, a role, a
  workspace, a lease, and a terminal. `torcho delegate` is the only way to
  create a run; `torcho lease` has no `acquire` subcommand.
- **Workspace.** A branch worktree outside the main checkout, created from a
  registered repository. Workspaces are reused only by successor handover,
  never shared by two active writers.
- **Lease.** A write or read claim on a workspace. A write lease is held by
  one run and requires its capability token for heartbeat and owner release.
- **Acceptance.** Shell commands declared at admission that decide whether the
  work passes. An empty or omitted list never counts as a pass.
- **Observed facts.** Every action reports what was observed, never what was
  assumed. Unproven exits stay fail-closed in `NeedsHuman`. Peers and holders
  must speak the current protocol: an older hc is refused with `needs_update`
  rather than receiving partial fallback behavior, and old record shapes are
  rejected as unreadable instead of being defaulted.
- **Chain.** A chain delegates 2 to 16 ordered steps into one run and one
  shared terminal, workspace, role, and lease; each step keeps its task, claim,
  acceptance, prompt, and evidence. Steps run serially after OSC 7501 turn ends;
  failures park and `retry` reruns only the current step. All verified keeps the
  terminal until `torcho kill <run_id>`; incomplete chains refuse reap, close,
  `--workspace`, and takeover.

## Command surface

```sh
torcho delegate <checkout> <change> <leaf_id> --accept 'cargo test' -- sh -c 'claude -p ...'
torcho delegate <checkout> --direct --chain steps.json -- sh -c 'run-agent'
torcho delegate <checkout> --direct --task-id check-readme --title 'Check README' --files 'README.md' --resource 'worktree/docs' --accept 'test -f README.md' -- sh -c 'claude -p ...'
torcho graph <change> <checkout>
torcho ls
torcho get <run_id>
torcho wait <run_id> --timeout 30
torcho decide <run_id> retry --reason 'flaky acceptance command'
torcho kill <run_id>
torcho reap <run_id>
torcho close <run_id>
torcho resume <run_id>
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
variable wins). When neither is set, `torcho workspace create` and `torcho delegate` refuse fail-closed with
`worktree_root_unconfigured`; plain terminal commands stay unaffected. Failing closed matters because a
guessed root could place a branch worktree inside the main checkout or another writer's tree, which would
break the single-writer guarantee the lease is meant to prove. Plain terminal commands stay unaffected
because they create no worktree and claim no lease.

```sh
torcho workspace provision-plan <checkout> <name> --checkout-mode sparse --run-id <run_id>
torcho workspace create <checkout> <name> <branch> <base>
torcho workspace ls
torcho workspace preflight <workspace_id> <target>
torcho workspace merge <workspace_id> <main_checkout>
torcho workspace remove <workspace_id> <target>
torcho workspace cleanup-output <output_path> --retention-policy <json> --authorization <json>
```

Create registers the repository, validates that the worktree path stays under the configured root and outside
the main checkout, applies `.torcho/provisioning.toml` (`TORCHO_SHARED_ROOT`, `shared`/`per-task`, lockfile guards) without `.worktree.json`, and reuses an existing workspace only on its recorded identity. Preflight evaluates every
removal fact without mutating anything and reports `preserved` external links plus advisory diagnostics. Merge and remove run only after their gates hold (preserving shared and `per-task` outputs by default; explicit `cleanup-output` requires `DiscardAuthorization` or reports `needs_authority`).

### Workspace cleanup

The coordinator or session owner who dispatched the run owns physical worktree removal, not the worker. A
worker reports its branch, commit, changed files, report location, and unfinished items, releases its own
lease, and never deletes the worktree; it also holds no removal permission. Remove a workspace only after the
branch is merged into the target or abandonment is recorded with the patch and report kept outside the
worktree, the run terminal and processes on the path have exited, and its report is disposed. Then run
`torcho workspace preflight <workspace_id> <target>` and remove only when all six gates pass:
`uncommitted` (git status --porcelain, which counts untracked files), `unmerged`, `git lock`, `occupancy`,
`lease`, and `barrier`. Keep untracked reports and deliverables outside the worktree (for example
`<checkout>/.torcho/planning/`) or commit them, because untracked files block preflight even though
acceptance ignores them. Only `torcho workspace remove <workspace_id> <target>` deletes a torcho-managed
worktree and merged branch; never use bare `git worktree remove` or `rm -rf`. Orca-owned worktrees are
removed only through Orca's own worktree commands after its preview; Orca cleanup must not touch
torcho-registered worktrees, and the two metadata sets are never mixed.

## Admission and graph

`torcho graph <change> <checkout>` reads the change graph through the
`openspec` CLI and reports readiness, conflicts, resource claims, and live
runs. A leaf is ready when OpenSpec marks it startable; admission refuses
candidates whose write scope or resource tokens conflict with live runs. An
OpenSpec leaf that declares no `:FILES:` entries declares no write domain and
conflicts with no other write scope; a declared scope that cannot be proven to
stay inside the repository counts as the whole repository. `:RESOURCES:` tokens
remain exclusive in either case. OpenSpec owns the task graph, task states, and
evidence; torcho never reads Org files directly and never writes task state.

Admission planning runs on demand for `torcho delegate` and `torcho graph`.
If startup audit scanning, table loading, or reconciliation failed, both
commands refuse with `startup_reconcile_pending` until `torcho doctor` resolves
the cause or clears the recovery barrier with a recorded reason. Admission also
applies a host resource window sized by remaining memory and free CPU, with
2 GiB / 1 GiB memory and 10 percent / 1000 millicore CPU budgets; read
`references/admission-and-graph.md` for the memory_pressure/hw.memsize formula,
the unified memory note, and delegate admission examples.

`torcho delegate` checks the change graph, atomically admits and flushes the
`Admitted` record before creating or reusing the workspace, starts the terminal
with `TORCHO_LEASE_TOKEN` and a monotonically incremented
`TORCHO_LEASE_GENERATION`, and records the run. If any step fails, the run
parks naming that step; nothing proceeds on a guess. The delegate role is
immutable admitted-run data. `--accept` stores the acceptance commands at
admission and they never change afterwards; repeat `--accept` once per command.
The OpenSpec `<leaf_id>` argument accepts three selector forms, tried in
order: a full leaf id, the leaf's graph position (for example `1.1`), or a
unique id prefix of at least 4 characters. An ambiguous selector is refused
with the candidate full ids and positions listed; `torcho graph` lists every
leaf with its full id and position. For a coordination wave, the dependency wave
view from `openspec task graph` shows what can run first: runnable leaves are
leftmost and leaves in the same wave sit in the same column, while admission facts come
from `torcho graph`.

A run's Desktop pane is chosen by `--window auto|tab|none` (default `auto`). Under `auto`, `planner`, `architect`, and `coordinator` runs add the calling terminal's `herdr.space` label so Herdr Desktop shows the run in a new tab in that space; every other role stays headless unless requested. `--window tab` adds the label for any role and `--window none` suppresses it. The run terminal never copies the caller's `herdr.tab` label. When the calling terminal has no `herdr.space`, `auto` starts the run without a Desktop pane and `--window tab` refuses with `desktop_space_unavailable` before writing the run record, workspace, lease, or terminal. The labels affect only Desktop presentation; role authorization, admission, leases, lifecycle, acceptance, and exit decisions do not read them. Closing the Desktop tab uses the existing terminal termination path. Lifecycle defaults are by work role; see "Long-lived and one-shot runs" below. Parent inheritance is automatic and has no separate parent-selection flag: when the calling terminal environment carries `HC_TERMINAL_ID`, the run terminal inherits that calling terminal.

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

`torcho role` reads a work role's permissions, lifecycle defaults, built-in role contract, and resolved profile without connecting to core or reading a token. With no role it lists all ten roles, one line each: default permission, long-lived or one-shot, profile source (`project`, `user`, or `none`), and effective permission. An invalid profile marks that row `invalid` and the listing exits 1 while the other rows still print. With a role it prints the detail: effective permission and whether the profile lowered it, the lifecycle defaults (decided by the work role; `delegate --survival` and `--reclaim-policy` override them explicitly), the profile source path and level (`project` overrides `user`), the effective role body (built-in contract plus profile supplement), resolved skill paths, the orchestration operations `permitted` and `denied` by the effective permission, and the delegation matrix (`may_delegate`, `targets`, and the architect's default guidance). A missing profile shows source `none` and still prints the built-in contract body. `--checkout <path>` selects the checkout whose `.torcho/roles` profiles are read instead of the current directory. Invalid profiles fail with the existing `invalid_role_profile` or `role_skill_not_found` error; `--json` emits the same facts structured.

```sh
torcho role
torcho role planner --json
torcho role planner --checkout /repo
```

Read `references/roles-and-profiles.md` when configuring role profiles,
`permission`, `skills`, built-in role contracts, skill resolution, labels,
`TORCHO_ROLE`/`TORCHO_PERM`/`TORCHO_TITLE`/`TORCHO_RUN_ID`/`TORCHO_SKILLS`/`TORCHO_ROLE_FILE`,
role files, template assembly, or the `pi` adapter (`--append-system-prompt`,
`--no-skills`, `-ns`).

### Direct delegation

`torcho delegate --direct` admits a supervised run without an OpenSpec change.
The checkout must be a registered non-bare Git worktree; it may omit
`openspec/`, and the path runs no OpenSpec command. The request carries
`--task-id` (1 to 128 ASCII bytes, starting with a letter or digit, then
letters, digits, dots, underscores, or hyphens) and an optional display
`--title`. The program argv follows `--` and is required. The task must declare its write
scope explicitly. Repeat `--files` with a repository-relative pattern for each
proven path, or pass `--whole-repo` for the whole repository. Omitting both,
sending an empty `--files` list, and passing `--files` together with
`--whole-repo` all refuse with `invalid_params`. Unlike an OpenSpec leaf, which
declares no write domain when it omits `:FILES:`, a direct task has no unscoped
form. Repeat `--resource` for exclusive resource tokens; `worktree/<name>`
participates in conflict checks as a token and does not name a workspace. Direct tasks carry no
dependency field; cross-task serialization uses `--resource` tokens. Role,
window, survival, reclaim policy, and acceptance commands keep their existing
meanings, and direct identifiers use their own namespace separate from OpenSpec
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

## Leases and capabilities

Requests authenticate with capabilities. A run's `TORCHO_LEASE_TOKEN` and `TORCHO_LEASE_GENERATION` resolve its recorded role for role-gated requests and authorize its own lease release and report; a valid run capability takes precedence over a coordinator token, and `--caller` alone grants nothing.
Inside a run terminal `torcho` submits that run capability and never reads `TORCHO_COORDINATOR_TOKEN` or the coordinator token file; an ordinary coordinator shell keeps environment-first then file precedence.
Coordinator operations include merge, remove, kill, decide, resume, reap, close, recover, clear barrier, discretionary release, and workspace takeover with `--workspace`.
Terminal and exec children never inherit the coordinator token, preserving the one-writer guarantee. Deleting a lease revokes its capability; reaped and `Terminated` records refuse reports.

```sh
torcho lease list --workspace-id <workspace_id>
torcho lease heartbeat <lease_id> <generation>
torcho lease release <lease_id> --capability-token <token>
```

Read `references/capabilities-and-tokens.md` for the coordinator token file
path `${XDG_CONFIG_HOME:-$HOME/.config}/torcho/coordinator.token`, mode `0600`
and startup diagnostics (`coordinator_token_rejected`), `install-local` token
provisioning/migration, the full lease command list, discretionary release and
clear-barrier audit rules, and the token-isolation rationale.

## Acceptance and human decisions

When a run settles, the daemon checks that tracked files in the workspace are
clean (`--untracked-files=no`, ignoring untracked files) and runs its declared
acceptance commands in the run's workspace, outside the state lock. Passing
every command with an unchanged workspace head and clean tracked files records
the evidence and moves the run to `Verified` with no person involved.

A failing or unstartable command, an empty set, a timed-out command, a dirty tracked working tree
(`evidence_dirty_worktree`), or a head that moved during the pass parks the run in `NeedsHuman` naming the
cause. Parking an empty set matters for the same reason as parking a failure: with no declared command there
is no observed pass, so treating silence as success would report green evidence that was never produced. The
commands do not run again until `torcho decide <run_id> retry --reason <reason>` clears that evidence.
`torcho decide <run_id> accept` is refused on a verification park; use `retry` or `abort`. The scan runs at
startup and on every lifecycle notification; a completed result survives a restart, while an interrupted pass
during daemon stop is abandoned without parking so restart re-verifies it.

```sh
torcho decide <run_id> accept --reason 'manual review passed'
torcho decide <run_id> retry --reason 're-run after fixing the build'
torcho decide <run_id> abort --reason 'change abandoned'
torcho report <run_id> preserved --location <path>
torcho report <run_id> absent-confirmed --reason 'no report written'
```

A run token reports its own report disposition with `--capability-token` and `--generation`, or from the run environment. `torcho decide` accepts `accept`, `retry`, or `abort`; the reason and basis are recorded in the audit. `abort`
is also legal from `Admitted` and `Blocked` when no live terminal is bound
to the run (for example, the program exited before the run executed): it
terminates the run, releases its lease through the audited path, and removes
its role file while keeping the run record and its history.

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
to a repository path, following the path in the task text. OpenSpec evidence
keeps its existing placement in the change directory (`tasks.org` and evidence
files) and does not follow this local-report default.

Run report disposition, `--location`, and retention after reaping belong to torcho's own run lifecycle and remain separate from where a task's research report is written.

Under the shared `.torcho/` prefix, `<checkout>/.torcho/roles/` is the source
of truth for role configuration, while `<checkout>/.torcho/planning/` is the
local report directory; the two directories serve different purposes.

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
executing. `torcho get <run_id>` and `torcho wait <run_id>` read `rounds[]`, and
a round end never runs acceptance commands, records evidence, or becomes
`Verified`. Between rounds the terminal and workspace stay live; upstream
starts the next round with `torcho send <run_id> <text>`, using the next
prompt as its text. Send reminders to an executing run as described under
"Observe and remind while a run is executing" below.
When `torcho graph <change> <checkout>` shows every leaf `done`, `cancelled`, or `aborted`, or the change is
archived, exit with `torcho kill <run_id>` then
`torcho decide <run_id> abort --reason '<why>' --basis '<change state>'`. Reclaim policy governs only the run
record: no policy deletes the worktree or branch, and the coordinator runs `torcho workspace preflight` and
`torcho workspace remove` after the change is complete. The record and rounds stay history.

Read `references/lifecycle-and-rounds.md` for the `rounds[]` fields (`round`,
`state`, `ended_ms`, `final_text`, `delivered_ms`), terminal-tail capture limits,
back-propagation and `notes = false` delivery, interactive versus one-shot
programs, and full default/override details.

## Observe and remind while a run is executing

Read the live screen with `torcho read <run_id>`. The option `--lines <N>` adds history above the screen.
`torcho get <run_id>` returns run metadata and recorded round-end `final_text`. Send a reminder, correction,
or new context with `torcho send <run_id> <text>`. Both commands require the original live binding of an
executing run on the local core. Use `--attempt` to select an attempt (default: 1). If the binding is missing,
the program has exited, or a successor has taken over, the request is refused. Reading uses local terminal
access. Sending also requires a coordinator token. For ordinary terminals use `hc read` and
`hc send`.

```sh
torcho read <run_id> --lines 40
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
persist their trailing output report outside the state lock, release their
write lease through the audited single-writer path, keep their worktree and
branch intact, and close `Terminated(orphaned)` with handover metadata.

Unproven child exits (`holder_lost`) stay fail-closed in `NeedsHuman` holding a `Blocked` write lease. Child
runs already in `Settled` or `Verified` before parent exit keep their chain state and join `pending_handover`
in `torcho ls`. A successor continues on a retained workspace with
`torcho delegate --workspace <workspace_id>`, which refuses `Active` or `Blocked` write leases
(`workspace_busy`), clears any `Stale` lease in audit order, reuses the worktree and branch unmodified with
an incremented lease generation, and marks prior handover entries superseded. Incrementing
`TORCHO_LEASE_GENERATION` on successor handover matters because the token and generation pair identifies the
current holder: a stale holder from the previous generation cannot heartbeat or release under the new lease,
so the successor's claim cannot be revoked by leftover credentials.

Only in a recovery or reap scenario, inspect pending handovers with `torcho ls --handover` and use
`torcho recover` (it prints its classification plan by default and acts only with `--apply`, optionally
`--machine <machine>`) to report each observed run and path state item by item. `torcho reap` moves every
settled or verified run whose gate holds to `Reaped`: observed exit fact, clean acceptance evidence, settled
worktree (the recorded path is observed, not deleted), released or absent lease, and disposed report;
`torcho reap <run_id> --attempt 1` targets one attempt. Reclaim policy `when_done` and `torcho reap` and
`torcho close` touch run records only and never delete a worktree or branch; physical removal is the
coordinator's separate `torcho workspace preflight` and `torcho workspace remove` sequence after the cleanup
gates hold. `torcho close <run_id>` terminates a record whose terminal is no longer live and whose report is
disposed. `torcho resume <run_id>` reopens a parked run only when its recorded workspace and terminal
precondition still holds. `torcho doctor` reports holder, barrier, startup reconcile state, unreadable
tables, git locks, and stale or blocked leases as observed; use
`torcho doctor --clear-barrier 'lease records reconciled'` only with a recorded reason. Name each missing gate
fact or unreadable path and its observed state item by item instead of summarizing a refusal.

## Worked examples

Read `references/worked-examples.md` before assembling delegate, acceptance,
reap/close, direct task, or orphan handover command sequences; it carries the
normal delegated run, direct task, and parent-exit orphan handover flows.

## Board documents

The board is a document, not an event stream: document events carry
`torcho.board` and `torcho.run.<short>` when a run changes phase or parks.
Output never rewrites a document; the runtime stores no layout.

## Install and verify this manual

Run `torcho skill install` or `torcho skill check` (add `--global` for the global
copy) only when this manual came from `torcho --skill` or a repository copy, not an
installed skill, or when an upgrade may have drifted the installed copy from this
binary. An installed skill whose check passes needs no repeat. Without `--global`
it writes `.pi/skills/torcho/` under the current project; with `--global` it writes
`$HOME/.agents/skills/torcho/` and refuses without writing when `HOME` is unset or
empty. It writes `SKILL.md` with a managed sha256 header, `references/` files verbatim,
and `.verbatim-manifest.json` last, with no symlink and no deletion of unmanaged files.
Check is strictly read-only, reports each managed path and state, and exits non-zero
on any missing, differing, or unreadable file; neither verb connects to core. Report
every managed path with its state item by item, not as one summary statement.

## Authority and three-tier permissions

Roles are composable permission template abstractions; runtime gates check
active grants only, and short prompts (including `identity_prompt`) are one-way
read-only summaries that never grant authority. Permissions resolve to `allow`
(proceed), `ask` (suspend with `needs_authority` and grant one-time scoped
approval), or `deny` (`permission_denied`, never requestable). See
`references/roles-and-profiles.md` for `torcho authority`, four-source role
JSON rules, `.torcho/` gitignore isolation, and `torcho config sync`.

## Deploy and manage the Herdr Desktop sidebar

The full sidebar handbook lives in `references/herdr-sidebar.md`, outside this
manual. Read it only when deploying or repairing the Herdr Desktop sidebar: when
an install or upgrade of torcho should also deploy the sidebar, when the sidebar
is broken and needs repair, or on rollback. `HC_INSTALL_NO_SIDEBAR=1` skips the
sidebar step during install.

```sh
sh scripts/install-sidebar.sh
```
