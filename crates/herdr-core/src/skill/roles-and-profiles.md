## Work roles and profiles details

Read this reference when configuring role profiles and skills, debugging role mounts, labels, environment variables, or template/pi adaptation.

Role profiles are Markdown files with YAML-style frontmatter delimited by `---`
and keys `permission` and `skills`. An unknown frontmatter key fails closed as
`invalid_role_profile` and names the key and the recognized keys; a malformed
frontmatter, an illegal permission, a permission above the role ceiling, or an
invalid skill entry fails closed the same way. The two levels are the user
profile at `$XDG_CONFIG_HOME/torcho-core/roles/<role>.md` (falling back to
`$HOME/.config/torcho-core/roles/<role>.md`) and the project profile at
`<checkout>/.torcho/roles/<role>.md`; the project file overrides the user file.

Every one of the eight legal work roles has a core-owned built-in role contract:
its duty, read/write boundary, prohibitions, and the shared report contract.
The contract is always present, even when both profile files are absent. A
project or user profile is a supplement appended as `## Profile supplement`
after the built-in contract; it cannot replace the contract or remove its
prohibitions. A missing profile therefore uses the built-in contract and no
extra skills, with `source: none`. The architect contract keeps the repository
read-only except `AGENTS.md`, allows delegating any work role within its
effective permission tier, and recommends preferring a planner for planned
work as guidance rather than a permission restriction. The planner contract
owns tspec planning (`.torcho/tspec/`) and task-state orchestration and directs business-source
implementation to delegated writing roles. The researcher contract is read-only
and writes no files; it reports findings with citations through the shared
report contract. Roles remain a closed set; undeclared or custom role words are
refused.

`torcho authority roles <role>` reports the resolved role contract and profile for one
work role offline (no core connection, no token): source path and level, the
effective body (built-in contract plus profile supplement), effective
permission, lifecycle defaults, skill entries with resolved paths, the
orchestration operations the effective permission permits and denies, and the
delegation matrix (`delegation.can_delegate`, `delegation.can_grant_delegation`,
`delegation.targets`, `delegation.delegation_targets`, and the
architect's `delegation.guidance`). Delegation needs the caller to hold
`can_delegate`, plus `can_grant_delegation` when the target role's preset
itself carries `can_delegate = Allow`. `torcho authority roles` with no role lists all eight
roles; `--checkout <path>` reads the profiles of another checkout and `--json`
emits the same facts structured. A missing profile still shows the built-in
contract body with profile source `none`.

`torcho role self` is the self-check for a run: it reads the caller's
`TORCHO_LEASE_TOKEN`/`TORCHO_LEASE_GENERATION`, finds the matching non-terminal
run, and returns the effective snapshot, the role name, work role and permission
bound to its effective role grant, the role contract, delegation targets, and an
executable `--checkout` command. It never accepts a principal string and never
falls back to the coordinator; outside a run terminal it returns
`permission_denied`.
`torcho role catalog --checkout <path>` lists built-in templates and user and
checkout `roles.json` entries without `identity_prompt` or `roles/*.md` profiles.
Labels and prompt text are display data.

A bare skill entry resolves in the fixed order
`<checkout>/.agents/skills/<name>`, `<checkout>/.pi/skills/<name>`,
`$HOME/.pi/agent/skills/<name>`, and `$HOME/.agents/skills/<name>`; the first
directory containing `SKILL.md` wins. Paths must be relative without `..` or
absolute. A malformed profile fails closed as `invalid_role_profile`; a skill
without `SKILL.md` fails closed as `role_skill_not_found`.

A coordinator may delegate all eight work roles. An architect may delegate any
work role whose resolved effective permission does not exceed the architect's
effective permission, including `planner`, `architect`, `executor`, and
`researcher`; its default guidance prefers delegating a planner for planned
work, while direct delegation stays permitted. A planner may delegate only
`executor`, `reviewer`, `explorer`, `verifier`, `writer`, or
`researcher`; it cannot delegate `planner`, `architect`, or `coordinator`. Only a
coordinator may reuse a workspace with `--workspace`. The effective permission recorded at admission governs
both the RPC role gate and `torcho authority roles` output, so lowering a planner or
architect profile to `reviewer` or `worker` removes
`delegate` and `workspace.create` while preserving the work role and lifecycle
defaults.

`researcher` is a dispatchable read-only subagent: it has the `reviewer`
permission tier, cannot delegate, create, merge, or remove a workspace, acquire
a write lease, or decide a run, and its built-in contract forbids file writes
and reports only through the final trailing output. It defaults to one-shot
`when_done` reclaim with `ephemeral_parent` survival, while `architect`,
`planner`, and `coordinator` default to long-lived `never`/`independent`. A
delegated child records the calling terminal as `parent_terminal` and reports
with the shared `Conclusion:`/`Evidence:`/`Uncovered:` contract; the parent
reads a one-shot child's captured report with `torcho get` or `torcho wait`.

Each run terminal carries labels `torcho.role`, `torcho.permission_role`,
`torcho.perm`, `torcho.title`, and `torcho.run`, and never the retired
`orch.role` or bare `run` label. The
terminal name is `<work-role>-<short>` using the first 12 characters of the run
id. When `--window` selects a Desktop pane, the terminal also carries
`herdr.space` copied from the calling terminal's `herdr.space`, and never the
caller's `herdr.tab`; an absent or suppressed Desktop pane carries no
`herdr.space`. Explicit `--window tab` without a calling `herdr.space` fails with `desktop_space_unavailable`. The label is presentation data only and changes no permission, lease, lifecycle, or acceptance fact.

The title comes from the leaf title, falls back to the leaf id when empty,
strips newlines and control characters, collapses whitespace, and is truncated
to 80 Unicode characters.

The shell environment of a delegated program receives `TORCHO_ROLE`,
`TORCHO_PERM`, `TORCHO_TITLE`, `TORCHO_RUN_ID`, `TORCHO_SKILLS`, and
`TORCHO_ROLE_FILE`. `TORCHO_SKILLS` is a comma-separated list of resolved skill
entries and is the empty string when no skills are declared. `TORCHO_ROLE_FILE`
is always an absolute path for a delegated run. The role description is written
atomically with mode `0600` inside a private `0700` directory at
`<state>/orchestration/roles/<run_id>.md`, outside the Git worktree. It carries
the role header, skill entries, the built-in role contract and any profile
supplement, including the shared report contract with `Conclusion:`,
`Evidence:`, and `Uncovered:` lines. Startup failure removes the file
immediately; a running execution keeps it for takeover and diagnosis; terminal cleanup
removes it after termination. The runtime captures the trailing output as the
run report; it does not parse this contract or change acceptance and
verification.

Role-gated requests from a run terminal present its `TORCHO_LEASE_TOKEN` and
`TORCHO_LEASE_GENERATION` with its recorded role; a coordinator token never
outranks a valid run capability, and a caller address alone grants nothing.

When the delegated program matches a template, its first message is assembled in
the order template body, role body, task text, separated by blank lines. The
role body is the same effective body as the role description file. A
non-template program receives no extra terminal input. After template expansion,
a registered `pi` adapter applies to a template command whose first command word
is `pi` or an absolute path ending in `/pi`, and to a non-template argv whose
program is `pi` or such a path. The adapter inserts deduplicated `--skill`
arguments and `--append-system-prompt <role_file>` before `--` or positional
arguments; `--no-skills` and `-ns` skip skill injection. Unknown agents and
wrapper scripts are left unchanged by the adapter.

### Authority table, four-source role JSON, and derived prompts

Roles are composable abstractions over preset permission templates rather than
runtime authorization checks. Runtime gates check active grant records only,
never role names or prompt text. Role templates resolve in four layers (later
layers override matching names): built-in presets (`Architect`, `Planner`,
`Executor`, `Verifier`, `Researcher`), user
`$XDG_CONFIG_HOME/torcho-core/templates/roles.json` (falling back to
`~/.config/torcho-core/templates/roles.json`), optional repo `<checkout>/.torcho/config/roles.json`,
and dispatch-time `--role-file <path>` or `--role-json <json>`. Every JSON
entry uses `deny_unknown_fields` and permits only `name`, `permissions`, and
optional `identity_prompt`. Delegation enforces strict proper subset attenuation
(`child ⊂ parent`), global `deny` redlines (`secrets:read coordinator.token`)
cannot be overridden, and `VerificationPassed` forbids self-verification by the
node's code writer.

Short permission prompts and custom `identity_prompt` framing are strictly
one-way read-only summaries derived from the effective grant snapshot and never
grant or expand authority. Permissions follow three tiers: `allow` proceeds,
`ask` suspends with `needs_authority` pointing to a matching `Principal`
(`human` or explicitly authorized `agent`) and grants only a single-use scoped
temporary grant upon approval, and `deny` returns `permission_denied`
immediately and cannot be requested. Use `torcho authority` (`list`, `revoke`, `approve`, `role-switch`, `snapshot`),
`torcho authority roles --role-file <path>`, and `torcho authority roles --role-json <json>` to inspect
or manage grants and templates. Use `torcho role catalog` to list every resolved role and
`torcho role self` inside a run to read the grants actually in effect.
`.torcho/` is gitignored by default (users who track planning specs may add `!.torcho/tspec/` to their own `.gitignore`; torcho itself never edits `.gitignore`);
`.torcho/groups/` holds readable message history only, while runtime cursors,
locks, inboxes, and credentials stay in `~/.local/state/herdr-core/`.
Cross-peer commands compare logical digests of `roles.json` and
`provisioning.toml` across declared `peers` in `~/.config/torcho/config.toml`
and fail closed with a `torcho config sync` hint on drift, never syncing
absolute paths or `coordinator.token`. Use `torcho config` (`list`, `enable`,
`disable`, `digest`, `sync`) to manage optional components (`torcho-skill`,
recommended `tspec`, and read-only observed `agent-hooks`) and align policy
configs across peers.
