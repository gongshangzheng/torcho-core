---
name: torcho
description: "Use torcho for supervised multi-agent runs: delegate one OpenSpec tasks.org leaf into an isolated worktree under a single-writer write lease, check readiness and conflicts, run declared acceptance commands, record NeedsHuman decisions, hand over orphans after a parent terminal exits, and recover, reap, or close runs. Use it whenever the user asks for 多代理监督派发, 写租约, 孤儿接手, or 验收卡住, or mentions delegate, workspace, lease, verify, decide, ls --handover, delegate --workspace, reap, close, recover, doctor, board, torcho --skill, or torcho skill install/check, even when they never name torcho explicitly. Running torcho's own `torcho skill install` or `torcho skill check` triggers this skill; writing eval cases for a skill, drafting or editing skill text, or optimizing a trigger description is skill-creator work and does not trigger this skill."
---

# torcho: delegated runs that stay accountable

The torcho command delegates one OpenSpec task leaf or one direct task to an
agent or program in its own worktree, keeps the run record and its write lease,
verifies the declared acceptance commands when the run settles, and reclaims the
workspace only when every gate fact holds. One command is one API call. For terminal operations,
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
  assumed. Unproven exits stay fail-closed in `NeedsHuman`.

## Command surface

```sh
torcho delegate <checkout> <change> <leaf_id> --accept 'cargo test' -- sh -c 'claude -p ...'
torcho delegate <checkout> --direct --task-id check-readme --title 'Check README' --files 'README.md' --resource 'worktree/docs' --accept 'test -f README.md' -- sh -c 'claude -p ...'
torcho graph <change> <checkout>
torcho ls
torcho get <run_id>
torcho wait <run_id> --timeout 30
torcho decide <run_id> retry --reason 'flaky acceptance command'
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

Set `worktree_root` in `~/.config/herdr-core/config.toml` or export
`TORCHO_WORKTREE_ROOT` (the environment variable wins). When neither is set,
`torcho workspace create` and `torcho delegate` refuse fail-closed with
`worktree_root_unconfigured`; plain terminal commands stay unaffected.
Failing closed matters because a guessed root could place a branch worktree
inside the main checkout or another writer's tree, which would break the
single-writer guarantee the lease is meant to prove. Plain terminal commands
stay unaffected because they create no worktree and claim no lease.

```sh
torcho workspace create <checkout> <name> <branch> <base>
torcho workspace ls
torcho workspace preflight <workspace_id> <target>
torcho workspace merge <workspace_id> <main_checkout>
torcho workspace remove <workspace_id> <target>
```

Create registers the repository, validates that the worktree path stays under
the configured root and outside the main checkout, and reuses an existing
workspace only on its recorded identity. Preflight evaluates every removal fact
without mutating anything. Merge and remove run only after their gates hold;
a refusal names the failing fact and the command that resolves it.

## Admission and graph

`torcho graph <change> <checkout>` reads the change graph through the
`openspec` CLI and reports readiness, conflicts, resource claims, and live
runs. OpenSpec owns the task graph, task states, and evidence; torcho never
reads Org files directly and never writes task state.

Admission planning runs on demand for `torcho delegate` and `torcho graph`.
If startup audit scanning (`lease-audit.jsonl`), table loading
(`workspaces.json`, `leases.json`, `runs.json`), or reconciliation failed, both
commands refuse with `startup_reconcile_pending` until `torcho doctor` resolves
the cause or clears the recovery barrier with a recorded reason.

Admission also applies a resource window. On macOS, available memory is the
`memory_pressure` System-wide memory free percentage multiplied by
`hw.memsize` and divided by 100, with a 2 GiB safety floor and 1 GiB reserved
per worker. The effective per-CPU load is `(load1 + load5) / 2.0 / cpus`: below
1.0 the full memory window stands, from 1.0 to below 1.75 it is halved
rounding up, from 1.75 to below 2.5 at most one slot remains, and at 2.5 or
above the window is zero with a held detail stating that the effective load is
at the ceiling. A probe answer without `load5` uses `load1` for the
five-minute figure.

`torcho delegate` checks the change graph, atomically admits and flushes the
`Admitted` record before creating or reusing the workspace, starts the terminal
with `TORCHO_LEASE_TOKEN` and a monotonically incremented
`TORCHO_LEASE_GENERATION`, and records the run. If any step fails, the run
parks naming that step; nothing proceeds on a guess. The delegate role is
immutable admitted-run data. `--accept` stores the acceptance commands at
admission and they never change afterwards; repeat `--accept` once per command.

```sh
torcho delegate <checkout> <change> <leaf_id> --role worker --accept 'cargo test' -- sh -c 'run-agent'
torcho delegate <checkout> <change> <leaf_id> --workspace <workspace_id> --accept 'cargo test' -- sh -c 'run-agent'
torcho delegate <checkout> <change> <leaf_id> --role architect --accept 'cargo test' -- pi --model <model>
```

A run's panel is `none` unless `--panel observe` or `--panel lead` is given; a
headless run is the normal case. Lifecycle defaults are by work role; see
"Long-lived and one-shot runs" below. Parent inheritance
is automatic and has no separate parent-selection flag: when the calling
terminal environment carries `HC_TERMINAL_ID`, the run terminal inherits that
calling terminal.

## Work roles and profiles

`--role` accepts ten words. The eight work roles map to permission ceilings:
`architect` and `planner` admit `planner`; `executor`, `tester`, and `writer`
admit `worker`; `reviewer`, `explorer`, and `researcher` admit `reviewer`. The
same-name permission words `coordinator` and `worker` admit their own permission.
`omni` and unknown words are refused with the legal set. A `:ROLE:` hint in the
leaf is only a suggestion; an explicit `--role` wins. A profile may lower its
permission below the ceiling and may never raise it.

Role profiles are Markdown files with YAML-style frontmatter delimited by `---`
and keys `permission` and `skills`; unknown frontmatter keys are ignored. The
two levels are the user profile at
`$XDG_CONFIG_HOME/torcho/roles/<role>.md` (falling back to
`$HOME/.config/torcho/roles/<role>.md`) and the project profile at
`<checkout>/.torcho/roles/<role>.md`; the project file overrides the user file.
A missing profile yields the default body-free role. A bare skill entry resolves
in order through `<checkout>/.agents/skills/<name>`, `~/.agents/skills/<name>`,
`<checkout>/.pi/skills/<name>`, and `~/.pi/skills/<name>`; paths must be
relative without `..` or absolute. A malformed profile fails closed as
`invalid_role_profile`; a skill without `SKILL.md` fails closed as
`role_skill_not_found`.

Each run terminal carries labels `torcho.role`, `torcho.perm`, `torcho.title`,
and `torcho.run`, and never the retired `orch.role` or bare `run` label. The
terminal name is `<work-role>-<short>` using the first 12 characters of the run
id. The title comes from the leaf title, falls back to the leaf id when empty,
strips newlines and control characters, collapses whitespace, and is truncated
to 80 Unicode characters.

The shell environment of a delegated program receives `TORCHO_ROLE`,
`TORCHO_PERM`, `TORCHO_TITLE`, `TORCHO_RUN_ID`, `TORCHO_SKILLS`, and
`TORCHO_ROLE_FILE`. `TORCHO_SKILLS` is a comma-separated list of resolved skill
entries and `TORCHO_ROLE_FILE` is an absolute path; each is the empty string when
no skills or no profile-backed role description exists. A profile-backed role
description is written atomically with mode `0600` inside a private `0700`
directory at `<state>/orchestration/roles/<run_id>.md`, outside the Git
worktree. Startup failure removes the file immediately; a running run keeps it
for takeover and diagnosis; `torcho close` removes it after termination.

When the delegated program matches a template, its first message is assembled in
the order template body, role body, task text, separated by blank lines. A
non-template program receives no extra terminal input. After template expansion,
a registered `pi` adapter applies to a template command whose first command word
is `pi` or an absolute path ending in `/pi`, and to a non-template argv whose
program is `pi` or such a path. The adapter inserts deduplicated `--skill`
arguments and `--append-system-prompt <role_file>` before `--` or positional
arguments; `--no-skills` and `-ns` skip skill injection. Unknown agents and
wrapper scripts are left unchanged by the adapter.

### Direct delegation

`torcho delegate --direct` admits a supervised run without an OpenSpec change.
The checkout must be a registered non-bare Git worktree; it may omit
`openspec/`, and the path runs no OpenSpec command. The request carries
`--task-id` (1 to 128 ASCII bytes, starting with a letter or digit, then
letters, digits, dots, underscores, or hyphens) and an optional display
`--title`. The program argv follows `--` and is required.

The task must declare its write scope explicitly. Repeat `--files` with a
repository-relative pattern for each proven path, or pass `--whole-repo` for the
whole repository. Omitting both, sending an empty `--files` list, and passing
`--files` together with `--whole-repo` all refuse with `invalid_params`. Repeat
`--resource` for exclusive resource tokens; `worktree/<name>` participates in
conflict checks as a token and does not name a workspace. Direct tasks carry no
dependency field; cross-task serialization uses `--resource` tokens. Role,
panel, survival, reclaim policy, and acceptance commands keep their existing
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

Requests authenticate with capabilities. Export `TORCHO_COORDINATOR_TOKEN` as
64 hexadecimal characters before starting core and in the coordinating shell
for coordinator operations. The environment variable takes precedence. When
it is absent, the daemon and the `torcho` CLI load the persistent coordinator
token from `${XDG_CONFIG_HOME:-$HOME/.config}/torcho/coordinator.token`. An
explicitly set variable, including an empty or whitespace-only value, is an
override and never falls back to the file: the daemon refuses startup and the
CLI sends the empty value, which the daemon refuses. The
file must be mode 0600, owned by the current user, and hold one 64-character
hexadecimal value with at most one trailing newline. A loose, malformed, or
oversized file is rejected with a `coordinator_token_rejected` diagnostic
naming the reason and path, the daemon stays unauthenticated, and terminal
panels still start. `scripts/install-local.sh` prepares the file before any
core restart when it is missing: it generates one token at mode 0600 in a
mode 0700 directory, or migrates an existing `herdr-core/coordinator.token`
that is already mode 0600. Caller terminal addresses provide attribution only.

A run's `TORCHO_LEASE_TOKEN` and `TORCHO_LEASE_GENERATION` authorize its own
lease release and report. Reports remain available after exit, in `Settled`,
`Verified`, and parked states while the bound lease exists. Reaped and
`Terminated` records refuse reports. Deleting the lease revokes its capability;
a coordinator can then record a legal disposition before `Reaped`. A run token
grants only its own operations even for a coordinator-role run.

```sh
torcho lease list
torcho lease list --workspace-id <workspace_id>
torcho lease heartbeat <lease_id> <generation>
torcho lease release <lease_id> --capability-token <token>
torcho lease release <lease_id> --discretionary --reason 'owner gone'
torcho lease clear-barrier 'checked every stale lease'
```

Discretionary release requires coordinator credentials and a non-empty
`--reason`; both are recorded in the audit. Clearing the recovery barrier also
requires a non-empty recorded reason. Terminal and exec children never inherit
`TORCHO_COORDINATOR_TOKEN`: both environment builders delete it after explicit
environment overrides merge, so an explicit override cannot restore it; the
daemon retains its boot environment. Filtering matters because a delegated
program holds only its own lease capability: if it also inherited the
coordinator token, it could discretionarily release another run's lease and
break the one-writer guarantee from inside the run it was meant to confine.

## Acceptance and human decisions

When a run settles, the daemon checks that tracked files in the workspace are
clean (`--untracked-files=no`, ignoring untracked files) and runs its declared
acceptance commands in the run's workspace, outside the state lock. Passing
every command with an unchanged workspace head and clean tracked files records
the evidence and moves the run to `Verified` with no person involved.

A failing or unstartable command, an empty set, a timed-out command, a dirty
tracked working tree (`evidence_dirty_worktree`), or a head that moved during
the pass parks the run in `NeedsHuman` naming the cause. Parking an empty set
matters for the same reason as parking a failure: with no declared command
there is no observed pass, so treating silence as success would report green
evidence that was never produced. The commands do not
run again until `torcho decide <run_id> retry --reason <reason>` clears that
evidence. `torcho decide <run_id> accept` is refused on a verification park;
use `retry` or `abort`. The scan runs at startup and on every lifecycle
notification; a completed result survives a restart, while an interrupted pass
during daemon stop is abandoned without parking so restart re-verifies it.

```sh
torcho decide <run_id> accept --reason 'manual review passed'
torcho decide <run_id> retry --reason 're-run after fixing the build'
torcho decide <run_id> abort --reason 'change abandoned'
torcho report <run_id> preserved --location <path>
torcho report <run_id> absent-confirmed --reason 'no report written'
```

A run token reports its own report disposition with `--capability-token` and
`--generation`, or from the run environment. `torcho decide` accepts `accept`,
`retry`, or `abort`; the reason and basis are recorded in the audit. `abort`
is also legal from `Admitted` and `Blocked` when no live terminal is bound
to the run (for example, the program exited before the run executed): it
terminates the run, releases its lease through the audited path, and removes
its role file while keeping the run record and its history.

## Long-lived and one-shot runs

Lifecycle defaults follow the work role stated at admission, not the
permission tier a role profile may lower. `planner`, `architect`, and
`coordinator` runs are long-lived by default: `never` reclaim with
`independent` survival. `architect` shares the planner tier and its default
permission ceiling, so it is long-lived with `planner`. Every other role
(`executor`, `reviewer`, `explorer`, `tester`, `writer`, `researcher`,
`worker`) is one-shot by default: `when_done` reclaim with `ephemeral_parent`
survival. Explicit `--survival` and `--reclaim-policy` flags override the
defaults for any role, for example a one-shot planner with
`--survival ephemeral_parent --reclaim-policy when_done`, or a long-lived
executor with `--survival independent --reclaim-policy never`. Use an
explicit override only when the task shape, not the role, decides the
lifetime.

A long-lived run needs a program that stays alive between prompts, such as
interactive `pi` without `-p`. A one-shot program (`pi -p`, a script, a test
command) exits when its turn ends whatever the policy says, and the run then
follows the ordinary settle, acceptance, and reap chain. A round is one turn
of the long-lived program, begun by upstream input and ended when the
program's OSC 7501 status leaves `working` for `done` or `idle`.

At a round end the daemon captures the turn's terminal tail onto the run
record: the last 20 non-empty lines, each cut to 300 characters with control
characters removed. `torcho get <run_id>` shows the rounds as `rounds[]`
with `round`, `state`, `ended_ms`, `final_text`, and `delivered_ms`;
`torcho wait <run_id>` started before the round end returns with
`ended: true` when the round is recorded, while the run state stays
`executing`. Acceptance commands do not run at a round end and no evidence
is recorded, so a round end is never `Verified`; acceptance keeps its
existing meaning at settle, when the program itself exits. A planner with
no acceptance commands therefore reports each round without ever showing
green evidence.

The captured final lines are back-propagated to the parent terminal recorded
at admission as a marked note, when that terminal can take notes:

```text
<hc>t5 planner-0123abcd round 1 ended (done). Final: Plan drafted in proposal.org.
...last lines...
Read: hc read t5</hc>
```

The back-propagation rides the ordinary parent-notes channel, so
`notes = false` in config suppresses the typing exactly as it suppresses
every other note the daemon adds; the round stays on the record with no
`delivered_ms` and remains readable through `torcho get` and `torcho wait`.
When the parent terminal has exited, the round likewise stays undelivered
on the record until a reader takes it from `torcho get`.

Between rounds the terminal and workspace stay live and retained: nothing is
reaped or closed at a round end. Upstream sends the next round through the
ordinary terminal channel, `hc send <terminal> '<next prompt>'`. Upstream
detaches the planner when its OpenSpec change is complete: `torcho graph
<change> <checkout>` shows every leaf in a terminal state (`done`,
`cancelled`, or `aborted`), or the change itself archived. Exit is then two
commands in order: `torcho kill <run_id>` ends the terminal, and
`torcho decide <run_id> abort --reason '<why>' --basis '<change state>'`
terminates the record from the killed park, releases the write lease through
the audited path, and deletes the role file. The workspace stays where the
run's reclaim policy puts it (`never` keeps worktree and branch), and the
run record and its rounds remain as history.

```sh
torcho get <run_id>                 # rounds[] shows each ended turn
hc send t5 'next round prompt'      # begin the next round
torcho kill <run_id>
torcho decide <run_id> abort --reason 'change complete' --basis 'graph shows all leaves done'
```

## Handover, recovery, and reaping

When a parent terminal exits, `ephemeral_parent` children that exit with an
observed exit code or signal skip `Settled` and acceptance verification,
persist their trailing output report outside the state lock, release their
write lease through the audited single-writer path, keep their worktree and
branch intact, and close `Terminated(orphaned)` with handover metadata.

Unproven child exits (`holder_lost`) stay fail-closed in `NeedsHuman` holding
a `Blocked` write lease. Child runs already in `Settled` or `Verified` before
parent exit keep their chain state and join `pending_handover` in
`torcho ls`. A successor continues on a retained workspace with
`torcho delegate --workspace <workspace_id>`, which refuses `Active` or
`Blocked` write leases (`workspace_busy`), clears any `Stale` lease in audit
order, reuses the worktree and branch unmodified with an incremented lease
generation, and marks prior handover entries superseded. Incrementing
`TORCHO_LEASE_GENERATION` on successor handover matters because the token
and generation pair identifies the current holder: a stale holder from the
previous generation cannot heartbeat or release under the new lease, so the
successor's claim cannot be revoked by leftover credentials.

```sh
torcho ls --handover
torcho recover
torcho recover --apply
torcho recover --apply --machine <machine>
torcho reap
torcho reap <run_id> --attempt 1
torcho close <run_id>
torcho resume <run_id>
torcho doctor
torcho doctor --clear-barrier 'lease records reconciled'
```

`torcho recover` prints its classification plan by default and acts only with
`--apply`. `torcho reap` reclaims every settled or verified run whose gate
holds: observed exit fact, clean acceptance evidence, settled worktree, released
or absent lease, and disposed report. `torcho close` terminates a record whose
terminal is no longer live and whose report is disposed. `torcho resume`
reopens a parked run only when its recorded workspace and terminal
precondition still holds. `torcho doctor` reports holder, barrier, startup
reconcile state, unreadable tables, git locks, and stale or blocked leases as
observed.

## Worked examples

### Normal delegated run: delegate, wait, reap, close

Check readiness first, then delegate one leaf with its acceptance commands.
`torcho wait` waits through `Settled` while automatic acceptance runs. It
returns with `ended: true` as soon as the run is `Verified`, `Reaped`,
`Terminated`, `Blocked`, or `NeedsHuman`, including if the run is already
in one of those states. A timeout with the run still in progress returns
`ended: false` and the current run record.

After `Verified`, reap and close once their gates hold. If the run parks
in `NeedsHuman` after a verification failure, use `retry` or `abort` with
a recorded reason.

```sh
torcho graph <change> <checkout>
torcho delegate <checkout> <change> <leaf_id> --role worker --accept 'cargo test' -- sh -c 'run-agent'
torcho wait <run_id> --timeout 30
torcho get <run_id>
torcho reap <run_id>
torcho close <run_id>
```

### Direct task: delegate, wait, verify, reap

Publish a direct task with its write scope and acceptance commands, then check
the recorded claim through `ls` and `get` and wait for settlement. Reap and
close after the acceptance evidence records a pass; a run without acceptance
commands parks in `NeedsHuman` after settlement.

```sh
torcho delegate <checkout> --direct --task-id check-readme --title 'Check README' --files 'README.md' --resource 'worktree/docs' --accept 'test -f README.md' -- sh -c 'run-agent'
torcho ls
torcho get <run_id>
torcho wait <run_id> --timeout 30
torcho reap <run_id>
torcho close <run_id>
```

### Orphan handover: parent terminal exited

List runs awaiting a successor, confirm no active or blocked write lease
remains on the retained workspace, then delegate the next attempt onto that
same workspace. The successor reuses the worktree and branch and receives an
incremented lease generation.

```sh
torcho ls --handover
torcho lease list --workspace-id <workspace_id>
torcho delegate <checkout> <change> <leaf_id> --workspace <workspace_id> --accept 'cargo test' -- sh -c 'run-agent'
torcho wait <run_id> --timeout 30
```

If `torcho delegate --workspace` refuses with `workspace_busy`, an active or
blocked lease still holds the workspace; resolve that lease by its observed
state first instead of forcing a second writer onto the same tree.

## Board documents

The board is a document, not an event stream: document events carry
`torcho.board` and `torcho.run.<short>` when a run changes phase or parks.
Output never rewrites a document; the runtime stores no layout.

## Install and verify this manual

```sh
torcho skill install
torcho skill install --global
torcho skill check
torcho skill check --global
```

Without `--global`, install writes `.pi/skills/torcho/` under the current
project directory. With `--global`, it writes
`$HOME/.agents/skills/torcho/` and refuses without writing when `HOME` is unset
or empty. Install materializes `SKILL.md` with a managed sha256 header,
`references/agent-skill-boundaries.org` verbatim, and `.verbatim-manifest.json`
last, creates no symlink, and deletes no unmanaged file. `torcho skill check`
is strictly read-only: a full match exits 0, and any missing, differing, or
unreadable file exits non-zero naming each relative path and observed state.
Neither verb connects to core.

When reporting a `torcho skill check` result, list all three managed files by
relative path with each file's observed state: `SKILL.md`,
`references/agent-skill-boundaries.org`, and `.verbatim-manifest.json`, each
with its state such as `matching`. Give the three paths and states item by
item in place of a single summary statement covering the check result.

## Deploy and manage the Herdr Desktop sidebar

The torcho sidebar bundle ships as a deployment snapshot in
`packaging/herdr-sidebar/`: `mods/sheet-side-roles/`,
`layouts/main-roles.json`, and `settings-fragment.json` carrying only the
`layouts.main-roles` entry. The snapshot's README records the MyConf source
paths, the MyConf commit hash, and the commands that resync the bundle from
`~/MyConf/agents/herdr-app/`. The bundle is the install source; MyConf keeps
its dotfiles copy but is not the installation path.

Both Unix installers deploy the sidebar by default after the skill step.
`sh scripts/install-local.sh` calls `sh scripts/install-sidebar.sh` with the
install backup directory, and the published `distribution/install.sh` runs the
`install-sidebar.sh` carried in the release archive beside `herdr-sidebar/`.
Set `HC_INSTALL_NO_SIDEBAR=1` to skip the sidebar step; root installs skip it
and print the reason because the Herdr Desktop config is user level. Run
`sh scripts/install-sidebar.sh` by itself to deploy or repair the sidebar
without rebuilding binaries. On Windows the installers print that the sidebar
mirror is not implemented in this wave.

The deployment target is `${HERDR_APP_CONFIG_DIR:-$HOME/.config/herdr-app}`.
The script backs up the prior mods content and symlink target,
`layouts/main-roles.json`, `settings.json`, `shared.json`, and rollback
metadata to `~/.local/share/herdr-core/backups/sidebar-<timestamp>` (inside
`<install backup>/sidebar` when called by `scripts/install-local.sh`). It
then deploys these parts:

- `mods/sheet-side-roles`: a symlinked `mods` directory is first materialized
  as a real directory with every existing mod copied and the old symlink target
  recorded, then `sheet-side-roles` is replaced from the bundle. A real `mods`
  directory keeps its other mods untouched. The script never writes through a
  symlink into MyConf.
- `layouts/main-roles.json`: replaced from the bundle after backing up the old
  file.
- `settings.json`: a symlinked file is replaced by a real copy first; then
  `python3` merges the `layouts.main-roles` fragment while preserving every
  other key.
- Layout activation: if `herdr-app` is running and provides `layout.switch`,
  the script runs `herdr-app do layout.switch '{"name":"main-roles"}'`;
  otherwise it merges the `layout` key of `shared.json` to `main-roles`.

After deployment the script runs
`herdr-app check "$HOME/.config/herdr-app/mods/sheet-side-roles"` when
`herdr-app` is on PATH and prints the result; with `HERDR_APP_CONFIG_DIR` set,
use that root's `mods/sheet-side-roles` path. A failing check rolls the whole
sidebar deployment back to the backup and exits non-zero.

Verify a deployment in two steps. First confirm the deployed files match the
bundle in the checkout:

```sh
root="${HERDR_APP_CONFIG_DIR:-$HOME/.config/herdr-app}"
diff -r packaging/herdr-sidebar/mods/sheet-side-roles "$root/mods/sheet-side-roles"
cmp packaging/herdr-sidebar/layouts/main-roles.json "$root/layouts/main-roles.json"
herdr-app check "$root/mods/sheet-side-roles"
```

`torcho skill check --global` only verifies the three installed skill files
(`SKILL.md`, `references/agent-skill-boundaries.org`, and
`.verbatim-manifest.json`); it does not check or repair the sidebar. Use the
comparison and `herdr-app check` above for the sidebar.

To repair the sidebar, rerun `sh scripts/install-sidebar.sh` or
`sh scripts/install-local.sh`. To roll back, run
`sh scripts/rollback-local.sh [install-backup]`; when that backup contains a
`sidebar` snapshot it restores the mods symlink or directory, layout,
settings, and shared state and verifies the restored content against the
backup. A standalone sidebar backup is restored with
`sh scripts/install-sidebar.sh --restore <sidebar-backup>`. The deployment
script never restarts Herdr Desktop. Herdr Desktop reloads a saved mod in
place; the deployment leaves the running window in place and reports any mod
load error through `herdr-app status` and `herdr-app check`. Restart Herdr
Desktop only when an updated sidebar does not appear in the window.
