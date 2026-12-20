# Cargo and evaluation window lock

The machine uses one exclusive lock for Cargo builds, Rust compilation, and whole
evaluation windows that must not overlap with a build. The lock is a local
`fcntl.flock` on `/Volumes/LEGION_PSSD/toolchain/cargo/window/cargo-window.lock`;
the kernel releases it when the holder exits, receives a terminating signal, or
crashes. The path sits under the shared Cargo home so sandboxed build workers
that may write only `/Volumes/LEGION_PSSD/toolchain/cargo` can open and lock it.
Set `TORCHO_WINDOW_LOCK_PATH` to override the lock file path (tests use this).

## Installed files

`sh scripts/cargo-window-lock-install.sh install` installs into
`/Volumes/LEGION_PSSD/toolchain/cargo/bin`:

- `cargo-window-lock`: the lock helper.
- Lock directory and file: install creates `/Volumes/LEGION_PSSD/toolchain/cargo/window`
  and `cargo-window.lock` when missing and makes the directory and file readable
  and writable by their owner. The `TORCHO_WINDOW_LOCK_PATH` override is resolved
  during install when set.
- `cargo`, `rustc`, `rustdoc`, `cargo-clippy`, `clippy-driver`, `cargo-fmt`,
  `cargo-miri`: Python wrappers replacing the rustup proxy symlinks. Each waits
  for the lock, writes owner metadata (`pid`, `command`, `cwd`, `started_at`,
  `host`), exports `TORCHO_WINDOW_LOCK_BYPASS=1` to its child, and executes the
  original rustup binary with `argv[0]` set to the tool name so rustup proxy
  dispatch is unchanged.
- Backups: every replaced proxy is kept beside it as
  `$BIN/<tool>.rustup-proxy` (for example `cargo.rustup-proxy`, still a symlink
  to `rustup`).

`sh scripts/cargo-window-lock-install.sh status` prints wrapper and lock state.
`sh scripts/cargo-window-lock-install.sh uninstall` restores every
`<tool>.rustup-proxy` backup and removes the wrappers and helper. No target-dir
override, Cargo config, shell profile, or Rust binary changes.

The previous lock path `/Volumes/LEGION_PSSD/toolchain/cargo-window.lock` is no
longer used. Switch only after confirming that no `cargo`, `rustc`, or
`cargo-window-lock` holder is active, so two lock files never guard builds at
the same time. The residual old file is removed only when it is not held; if it
is held, wait and record the holder instead of unlinking it.

## Usage

Wrapped `cargo`, `rustc`, and related tools acquire the lock automatically.
When the lock is busy, the waiter prints one line on stderr naming the current
holder (pid, command, cwd, start time) and then blocks. A child command started
by a wrapper inherits the lock and `TORCHO_WINDOW_LOCK_BYPASS=1`, so nested
`cargo` or `rustc` calls by Cargo, `cargo clippy`, `cargo nextest`, or `just`
do not take the lock again or deadlock. Set `TORCHO_WINDOW_LOCK_BYPASS=1`
explicitly only to run a known child of an already locked holder.

Manual inspection and whole-round holds:

```sh
/Volumes/LEGION_PSSD/toolchain/cargo/bin/cargo-window-lock status
/Volumes/LEGION_PSSD/toolchain/cargo/bin/cargo-window-lock hold -- sh -c 'sleep 30'
/Volumes/LEGION_PSSD/toolchain/cargo/bin/cargo-window-lock --hold -- python3 runner.py
```

`hold`, `run`, and `cargo-window-lock --hold` do the same thing: acquire the lock, set the bypass
variable for the child, and replace the helper process with the command. The
lock therefore lasts for the command's whole lifetime and disappears when that
process exits or is killed.

## Evaluation runners 85 and 139

A frozen runner needs no edit. Prefix its whole invocation with the helper so
the evaluation window holds the same lock for the entire round:

```sh
/Volumes/LEGION_PSSD/toolchain/cargo/bin/cargo-window-lock \
  --label "eval-85" hold -- <existing runner command and arguments>
```

The runner and every subprocess inherit `TORCHO_WINDOW_LOCK_BYPASS=1`, so Cargo
started inside the runner passes through without retrying the lock. Any other
worker's `cargo` waits and prints the runner as the current holder.

The item-85 formal broker runs host Cargo under its own Seatbelt write rule for
`/Volumes/LEGION_PSSD/toolchain/cargo`, which covers the new lock path. Its build
worker environment is a fixed dictionary, however, and does not copy
`TORCHO_WINDOW_LOCK_BYPASS` from the broker process into the Cargo child. An
outer `cargo-window-lock hold` therefore leaves the broker's Cargo wrapper
waiting on the lock held by the runner until the broker timeout. Running a whole
round under `hold` with that frozen broker requires an explicit environment
adaptation that forwards the bypass value (or the inherited lock file descriptor)
to the build child; changing the frozen broker or runner needs owner approval.

## Limits

Direct execution of a toolchain binary by absolute path under
`$RUSTUP_HOME/toolchains/.../bin` bypasses the PATH wrappers; it is safe only
inside a process that already holds the lock. `just` itself is not wrapped, but
the `cargo` calls it starts are wrapped. Windows is unsupported and reports a
clear `fcntl` error. Running `cargo --version` and `rustc --version` take the
lock momentarily like any other wrapped invocation.

## Verification

`sh scripts/cargo-window-lock-test.sh` uses a scratch lock path under
`/var/tmp` and checks serialization, waiting output, owner metadata, release
after `kill -9`, nested bypass, rustup proxy dispatch, a blocked wrapped
`cargo --version`, install/uninstall proxy restoration in a scratch bin, and
opening the new default lock path inside a write-limited Seatbelt profile.
