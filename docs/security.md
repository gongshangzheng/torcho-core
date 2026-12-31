# Security and trust

Core runs commands with your account's access. It is not a sandbox or a permission broker for agents.
Anyone who can connect to its API can run commands, read and change files, and control its terminals with that access.

[Back to the README](../README.md) · [API](../schema/README.md) · [Report a vulnerability](../SECURITY.md)

## What runs

The CLI starts a background core when it needs one.
Holder processes own the terminals so a core restart or update can leave programs running.
Programs run as the account that runs core, with its filesystem and network access.
Templates are shell commands and opening instructions, not isolation rules.

Do not run core as root or as an administrator unless you intend to give its clients that access.
A status of blocked can prevent a normal send, but it is not an access boundary against another client.

## Who can connect

On Unix, core listens on a local Unix socket, not a public TCP port.
It creates its state and socket directories with mode 0700.
It does not repair permissions on directories that already exist.
Keep custom socket paths in directories only your account can enter.
There is no separate API password or per-client permission check.
Other programs running as your account are part of the trust boundary.

On Windows, core uses named pipes. Their access rules allow the current account and SYSTEM.
The integrity label prevents a lower-integrity process from controlling an elevated core.
State files use the filesystem's directory permissions; core does not install a separate Windows state-directory ACL.

Do not expose the socket or forward the raw API to people you would not trust with a shell on that machine.

## Sessions

The default session is named default.
Setting `HC_SESSION` selects a separate core, terminals, and state directory:

```sh
HC_SESSION=scratch hc ls
```

Sessions are useful for tests and separate sets of work.
They are not security boundaries: another process under the same account can select the same session.
Config and templates are shared across sessions in the same config home.
Tests should also use scratch XDG directories so they do not touch your real state or config.

## Remote trust

SSH handles login, host keys, and encryption. Core carries its protocol through that connection.
A custom connection command must provide its own trust and transport guarantees.
Core does not add another encryption layer or authenticate a remote user itself.

Adding a machine gives local clients access to its hc account's commands, files, and terminals.
Trust the destination, the SSH target, and any custom connection command.
Machine installation or update copies executable code there, including `torcho` when the payload carries it, and restarts that session's core.
Remote installation skips the global skill refresh on that machine and reports the delivered file set.
Forgetting a machine removes the connection here, not its remote programs or state.
See [machines](machines.md).

## Supervision state machine

The orchestration API models a Node with eight states: `pending`, `ready`, `active`, `waiting`, `verifying`, `completed`, `failed`, and `cancelled`.
An Agent has five states: `ready`, `idle`, `active`, `failed`, and `retired`; `retired` is the only terminal state.
Each Agent's `parent_agent_uuid` is fixed at creation, and startup rejects a missing parent or a cycle in the parent tree.
Spawned Subagents are visible by default; `window: "none"` requests an explicitly headless Subagent.

Groups have only the `active` state.
The modes are `hierarchical`, `claim_board`, and `best_of_n`.
`claim_board` and `best_of_n` require a non-empty objective `acceptance_gate`, and claims check affinity and permission.
A decision posted to a Group has one winning claimant: `decision.claim_group` compares the observed Node revision with the stored revision and returns `revision_conflict` unless they match.

The former nine-state `Run::State` and its `NeedsHuman` state are retired.
Exclusive Worktree/Agent occupancy, `Node.attempt`, and the Agent queue now carry work ownership and reuse.
The public `lease.*` RPC family and its lease table are also retired.
Legacy `runs.json`, `leases.json`, and `workspaces.json` fail closed with `legacy_format_refused`; core does not parse, migrate, or import them.

## State and endpoints

| Item | Default |
| --- | --- |
| Unix state | `~/.local/state/herdr-core/<session>/` |
| Unix config | `~/.config/herdr-core/config.toml` |
| Windows state | `%LOCALAPPDATA%\herdr-core\<session>\` |
| Windows config | `%APPDATA%\herdr-core\config.toml` |
| Templates | A templates directory beside the config file |

`XDG_STATE_HOME` and `XDG_CONFIG_HOME` override the state and config homes on both platforms.
On Unix, sockets live under `$XDG_RUNTIME_DIR/herdr-core/` when set.
Otherwise core uses `/run/user/<uid>/herdr-core/` if that runtime directory exists, then falls back to the session's state directory.
The client socket is named `<session>.sock`; holder sockets sit beside it.
On Windows, pipe names include the account name and session.

`HC_SOCKET` overrides the client endpoint. Otherwise the socket setting in config can override it.
A custom endpoint does not move the state directory.
Keep Unix socket paths short; the OS limits their length.

State includes terminal records, saved screens and history, machine connections, peer records, and API documents.
Core and holder logs also live there. Treat the whole directory as private: terminal output and saved screens may contain secrets.
State is not encrypted by core. Removing state is destructive, not a way to stop running programs safely.

## Updates and signing

Network update is disabled. `hc update` without arguments and
`hc update --version` return an unavailable error and download nothing. Upgrade
by running the release install script again or by rebuilding from source with
`scripts/install-local.sh`. Both routes install `herdr-core`, `hc`, and `torcho`
together and refresh the global skill unless the skip conditions apply.
Local swaps restart the core while holders keep the terminals running.

The local form installs a local build or bundle:

```sh
hc update --from /path/to/herdr-core
```

Only use a build you trust. The updater's compatibility checks cover protocol
compatibility only, so review the local build before installing it.

Release installers download a manifest and archive from the
`gongshangzheng/torcho-core` GitHub Releases. Every archive carries both
`herdr-core` and `torcho`, and the installer verifies the archive's SHA-256
against the manifest before unpacking it. The manifest has no separate signing
key. The trust boundary is GitHub repository permissions, HTTPS, and the
manifest SHA-256. Anyone who controls the repository or its Release can replace
the archive and the manifest together. Users who need a path independent of
those controls should build from source.

Windows release archives are unsigned. The release workflow has no paid signing
step, and Windows may warn or block the downloaded installer or executables. Do
not assume a downloaded Windows build carries a signature.

macOS prebuilt archives are ad-hoc signed with identifier `dev.herdr.core` and
are not notarized. The installer verifies the bundle seal and that identifier
with the system `codesign` before installing `Torcho Core.app`. A browser
download carries the quarantine attribute; remove it before launching:

```sh
xattr -dr com.apple.quarantine "/path/to/Torcho Core.app"
```

To keep a stable privacy identity, use the source build route with
`scripts/setup-codesign-cert.sh` and `scripts/install-local.sh`, or extract the
archive and re-sign the bundle and executables locally with `scripts/mac-sign`.
Ad-hoc signatures change with each release, so macOS may ask for privacy access
again after an upgrade. Review or reset grants under System Settings, Privacy &
Security. [macOS signing](../distribution/macos-signing.md) gives the complete
steps.

On macOS, a release that ships `Torcho Core.app` installs as that bundle when hc
is installed under your home folder and not as root. As root or outside your
home folder, the installer places the plain `herdr-core` and `torcho`
executables, checked by SHA-256 and the bundle check where applicable. Bundles
downloaded through a manifest verify under the strict signature policy; a
custom `TORCHO_RELEASES_URL` does not loosen that check. Once hc runs from the
bundle, a local update refuses to replace it with a bare executable.

## Optional OS process sandbox

The `run.delegate` RPC offers explicit opt-in OS process sandboxing while
keeping ordinary runs unsandboxed (`disabled`) by default. Role configuration
files do not declare sandbox policy (D1). When requested, the RPC parameters are:

- `sandbox: "readonly"` or `sandbox: "workspace-write-offline"`
- `sandbox_git_commit: true` (D2: opt-in `.git` write when `git:commit=allow`)
- `sandbox_proxy_lock: true` (D4: opt-in single-file `cargo-window.lock` write)
- `sandbox_network: true` (opt-in outbound network when `net:outbound=allow`)

The sandbox wraps only the managed PTY child process after role adapters run.
It never wraps `herdr-core` or `holder`.

### One-way permission projection

Sandbox rules come solely from a read-only `ReadOnlyPermissionSnapshot`
(`EffectivePermissionSnapshot`) and canonicalized runtime paths:

- `GLOBAL_DENY_ACTIONS` (including `secrets:read coordinator.token`) are always
  denied and override any conflicting allow rule.
- `code:write` set to `ask` or `deny` (or omitted) projects to read-only; the
  sandbox has no interactive approval callback.
- `code:write` with `scope="*"` is bounded to the run's bound `workspace_dir`
  and never grants write access to other host directories.
- Each sandboxed run receives a private mode-0700 `SANDBOX_TMPDIR` under the
  orchestration state directory. `state_root`, `coordinator.token`, and user
  secret directories (`~/.ssh`, `~/.aws`, `~/.gnupg`, `~/.config/gh`) are denied
  read access; only the run's single `role_file` is re-allowed for reading.

### Honest enforcement state

Orchestration persists per-run enforcement state in `core-state.json`
(`Agent.sandbox_state`) with three distinct variants:

- `disabled`: no sandbox was requested.
- `enforced`: the OS sandbox wrapped the PTY child process; records `backend`,
  `max_revocation_epoch`, and `active_grant_ids`.
- `failed_closed`: a sandbox was requested but could not be enforced (errors:
  `sandbox_unsupported_platform`, `sandbox_unavailable`, or
  `sandbox_policy_invalid`); records `reason` and refuses to spawn an
  unsandboxed terminal.

OS sandbox policies are fixed when the child executes and cannot be hot-revoked
in place. When `max_revocation_epoch` advances or a grant is revoked, core
enforces isolation or terminates affected runs rather than claiming live policy
downgrades.

### Git, Cargo, and proxy boundaries

- **Shared build cache residual risk**: when `target_dir` points at the shared
  `/Volumes/LEGION_PSSD/toolchain/target/shared` directory and write access is
  enabled, a sandboxed worker can overwrite another repository's build
  artifacts. Serial builds remain mandatory across the shared target directory.
- **D2 default no `.git` write**: `.git` stays non-writable unless
  `sandbox_git_commit: true` is passed and the snapshot grants `git:commit=allow`.
  Enabling it allows writes to the linked worktree `git_dir` plus
  `<git_common_dir>/objects`, `refs`, and `logs` (which carries a residual risk
  of updating loose refs on other branches). The worktree `.git` pointer file,
  `hooks/`, `config`, and `config.worktree` remain unconditionally denied.
- **D3 `packed-refs.lock` denial**: `<git_common_dir>/packed-refs` and
  `<git_common_dir>/packed-refs.lock` stay denied even with
  `sandbox_git_commit: true`. Git may print
  `Unable to create '.../packed-refs.lock': Operation not permitted` during
  commit while exiting `0` with the commit persisted.
- **D4 proxy lock guidance**: when `sandbox_proxy_lock: true` is set, the
  sandbox grants single-file write access only to `cargo-window.lock` and
  prepends `/usr/bin` to `PATH` so proxy wrapper scripts execute Apple system
  `/usr/bin/python3` without exposing conda directories.

### Platform support (phase 1)

| Platform | Phase-1 status | Behavior when sandbox is requested |
| --- | --- | --- |
| macOS | Supported | Uses `/usr/bin/sandbox-exec` with minimal SBPL (`(literal "/")`, `/private/etc/ssl`, zero default `mach-lookup`, PTY `file-write*`/`file-ioctl`); missing binary returns `sandbox_unavailable` |
| Linux | Phase-2 planned (`bwrap + seccomp`) | Fails closed with `sandbox_unsupported_platform` in phase 1; never silently downgrades |
| Windows | Unsupported | Fails closed with `sandbox_unsupported_platform`; use WSL2 or a remote Linux machine |
