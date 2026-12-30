# herdr-core

If AGENTS.local.md exists, read it too: the maintainer's local rules.

`herdr-core` (alias `hc`) is a terminal runtime for coding agents: it runs
programs in terminals, keeps them alive, relays raw bytes to any viewer,
reads status from OSC 7501, and lets agents start, talk to, read, wait on and
get notified by other agents. It draws nothing.

Read the code. This file only holds what reading won't tell you: the rules,
the traps, and the handful of decisions that look arbitrary until you know
why.

Can (`ogulcancelik`) maintains it. The code is authoritative; ask the
maintainer about conflicting requirements.

`hc --skill` prints the terminal manual in
`crates/herdr-core/src/skill/terminal.md`; `torcho --skill` prints the
supervision manual in `crates/herdr-core/src/skill/supervision.md`. The
installable skills are the short stubs in `skills/herdr-core/SKILL.md` and
`skills/torcho/SKILL.md`.
Keep the manuals current when changing agent-facing behavior.

## State-machine and OpenSpec design

Before writing any proposal, design, spec, or task for state-machine, entity, or OpenSpec work, read `docs/design-principles.org`.

## The rule

Core is a runtime, not a multiplexer. If a feature only makes sense with a
layout or a workspace to return to, it does not belong here.

## Rules that aren't in the code

- Fresh code. Do not copy from Herdr 1
  ([herdrdev/herdr](https://github.com/herdrdev/herdr)). Read it for ideas,
  lessons and edge cases.
- libghostty-vt comes from fresh upstream Ghostty master, not Herdr's
  vendored copy.
- Status comes only from OSC 7501. No screen detection, no agent registry,
  no vendor-specific logic. This is the one most likely to be helpfully
  added; don't.
- Every action reports what was observed, never what was assumed.
- One API; the CLI is one call per command. After an API change, regenerate:
  `HC_UPDATE_SCHEMA=1 cargo test -p herdr-core --test m0`.
- Lean, KISS, always. Fewer lines, fewer files, fewer dependencies. No
  abstraction before a second real caller, no config for things nobody asked
  to configure.
- Deciding code stays separate from IO, so it tests without processes.
- Gate per OS only where the OS really behaves differently, and keep it in
  `platform/` (`unix.rs`, `windows.rs`) behind one interface: shared code
  calls `platform::…` and has no `#[cfg]` of its own. A platform quirk gets
  a test on its platform, and other platforms keep their behavior.
- TDD. A test first for every required documented behavior. One good test per
  behavior, not five checking the same thing. A few end-to-end tests with real
  PTYs beat many mocks. The suite runs in seconds; keep it that way.
- Do not change documented behavior silently. Behavior changes need maintainer
  agreement.
- Aim for source files under ~32 KB. Split along a real seam when you next
  touch one that's over.

## Traps

- Tests and smokes run in isolated sessions (`HC_SESSION`) with scratch XDG
  paths under `/var/tmp`. Never touch the machine's real core, Torcho, or its
  running agents. Clean up scratch data.
- `just install` replaces the installed binary and restarts core. Running terminals are kept. It restarts through `scripts/restart-core.sh`, so a core it has to start inherits only the login variables that script lists, not the rest of your shell's. Never run a bare `hc server start` or an autostarting `hc` command from an agent shell when no core is running: that core, and every terminal it opens, takes your env.
- Real-agent smokes (Claude Code with haiku, Pi with a cheap model) cost
  money. Ask before running them.
- After a dependency change, run `just notices`; before proposing a commit,
  run `just check` (recipes in `justfile`).

### Worktree ownership and cleanup

Every worktree has one responsible owner: the coordinator or session owner that
dispatched it, never the worker. A worker ends by reporting its branch, commit,
changed files, report location, and unfinished items; it never removes its own
worktree. `torcho run cancel`, `torcho run settle`, and the `when_done` reclaim policy
settle run records only and never delete a physical worktree or branch.

Remove a worktree only after the branch is merged into the target (or an
abandonment is recorded with patch and report preserved outside the worktree),
its terminals and processes have exited, its write lease is released, and its
report is disposed. For torcho-managed workspaces the coordinator runs
`torcho workspace preflight <workspace_id> <target>` and removes only when all
six gates pass: `uncommitted` (includes untracked files), `unmerged`,
`git lock`, `occupancy`, `lease`, and `barrier`. Only
`torcho workspace remove <workspace_id> <target>` deletes a torcho-managed
worktree and merged branch. Never use bare `git worktree remove` or `rm -rf`,
and never let Orca cleanup remove a torcho-registered worktree or mix Orca and
torcho worktree metadata. Keep untracked reports and deliverables outside the
worktree or commit them, because untracked files block preflight.

### Shared Cargo target directory & serial builds

All Rust repositories and worktrees on this machine use the single shared Cargo
target directory `/Volumes/LEGION_PSSD/toolchain/target/shared`.

- Do not add a repository or worktree `build.target-dir` override in
  `.cargo/config.toml`, do not set `CARGO_TARGET_DIR`, do not pass
  `--target-dir`, and do not generate `<worktree>/target`.
- Ensure `CARGO_HOME` is set (`/Volumes/LEGION_PSSD/toolchain/cargo`) so Cargo
  reads the machine-level `$CARGO_HOME/config.toml` that selects the shared
  target directory.
- Run all Cargo builds and tests serially; wait for an active build or test run
  to finish before starting another so invocations do not contend for the shared
  target directory lock.
- Never run `cargo clean` against the shared target directory; remove only the
  specific profile or package output you verified is unused and unheld.

## Contributing

Work on a branch and open a pull request to `master`. CI must pass and Can
approves; merges are squashed. Commit messages: lowercase conventional
commits, single line, no AI co-author lines. Only Can releases (a `v*` tag).
CHANGELOG.md: every release gets a `## [x.y.z] - YYYY-MM-DD` section
(`### New` / `### Fixed`), written at release time from the commits since the
last tag; `just release-prepare` refuses without it. One line per change, in
user words (what a person notices, not code), with the issue or PR number and
`thanks @name` for contributors. Leave out internal changes and fixes for bugs
that never shipped.
