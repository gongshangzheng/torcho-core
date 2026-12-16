## Work roles and profiles details

Read this reference when configuring role profiles and skills, debugging role mounts, labels, environment variables, or template/pi adaptation.

Role profiles are Markdown files with YAML-style frontmatter delimited by `---`
and keys `permission` and `skills`. An unknown frontmatter key fails closed as
`invalid_role_profile` and names the key and the recognized keys; a malformed
frontmatter, an illegal permission, a permission above the role ceiling, or an
invalid skill entry fails closed the same way. The two levels are the user
profile at `$XDG_CONFIG_HOME/torcho/roles/<role>.md` (falling back to
`$HOME/.config/torcho/roles/<role>.md`) and the project profile at
`<checkout>/.torcho/roles/<role>.md`; the project file overrides the user file.

Every one of the ten legal work roles has a core-owned built-in role contract:
its duty, read/write boundary, prohibitions, and the shared report contract.
The contract is always present, even when both profile files are absent. A
project or user profile is a supplement appended as `## Profile supplement`
after the built-in contract; it cannot replace the contract or remove its
prohibitions. A missing profile therefore uses the built-in contract and no
extra skills, with `source: none`. The architect contract keeps the repository
read-only except `AGENTS.md`; the planner contract owns OpenSpec planning and
task-state orchestration and directs business-source implementation to
delegated worker roles. Roles remain a closed set; undeclared or custom role
words are refused.

`torcho role <role>` reports the resolved role contract and profile for one
work role offline (no core connection, no token): source path and level, the
effective body (built-in contract plus profile supplement), effective
permission, lifecycle defaults, skill entries with resolved paths, and the
orchestration operations the effective permission permits and denies.
`torcho role` with no role lists all ten roles; `--checkout <path>` reads the
profiles of another checkout and `--json` emits the same facts structured. A
missing profile still shows the built-in contract body with profile source
`none`.

A bare skill entry resolves in the fixed order
`<checkout>/.agents/skills/<name>`, `<checkout>/.pi/skills/<name>`,
`$HOME/.pi/agent/skills/<name>`, and `$HOME/.agents/skills/<name>`; the first
directory containing `SKILL.md` wins. Paths must be relative without `..` or
absolute. A malformed profile fails closed as `invalid_role_profile`; a skill
without `SKILL.md` fails closed as `role_skill_not_found`.

A planner or architect run may delegate only `executor`, `reviewer`, `explorer`,
`tester`, `writer`, `researcher`, or `worker`; it cannot delegate `planner`,
`architect`, or `coordinator`, or reuse a workspace with `--workspace`. The
effective permission recorded at admission governs both the RPC role gate and
`torcho role` output, so lowering a planner or architect profile to `reviewer`
or `worker` removes `delegate` and `workspace.create` while preserving the work
role and lifecycle defaults.

Each run terminal carries labels `torcho.role`, `torcho.perm`, `torcho.title`,
and `torcho.run`, and never the retired `orch.role` or bare `run` label. The
terminal name is `<work-role>-<short>` using the first 12 characters of the run
id. The title comes from the leaf title, falls back to the leaf id when empty,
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
immediately; a running run keeps it for takeover and diagnosis; `torcho close`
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
