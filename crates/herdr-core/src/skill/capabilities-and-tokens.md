## Leases and capabilities details

Read this reference when preparing coordinator credentials, diagnosing token rejection, auditing lease release or barriers, or inheriting environment into delegated programs.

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
naming the reason and path, the daemon stays unauthenticated, and ordinary
terminals still start. `scripts/install-local.sh` prepares the file before any
core restart when it is missing: it generates one token at mode 0600 in a
mode 0700 directory, or migrates an existing `herdr-core/coordinator.token`
that is already mode 0600. Caller terminal addresses provide attribution only.
`torcho send` requires the coordinator credential even with `--force`;
`torcho read` uses local terminal access. Neither command accepts a remote
connection.

A run's `TORCHO_LEASE_TOKEN` and `TORCHO_LEASE_GENERATION` serve role identity
and target-bound ownership. For role-gated RPC requests the CLI submits hidden
`run_capability` and `run_generation` fields; the daemon verifies the digest,
generation, workspace, terminal, and non-terminal run binding and evaluates the
recorded `Run.role`. A valid run capability takes precedence over any
coordinator token in the same request, and a caller address alone grants nothing.
Lowered profile permissions govern this check, so a planner or architect run
loses `delegate`; a read-only `researcher` run resolves to `reviewer` and cannot
delegate or create a workspace. The same token and generation authorize the run's own lease
release and report through target-bound fields; reports remain available after
exit, in `Settled`, `Verified`, and parked states while the bound lease exists.
Reaped and `Terminated` records refuse reports. Deleting the lease revokes its
capability; a coordinator can then record a legal disposition before `Reaped`.

Inside a run terminal (`TORCHO_RUN_ID` or `TORCHO_LEASE_TOKEN` present), the
`torcho` CLI fills the run capability fields and sets `coordinator_token` to
null without reading `TORCHO_COORDINATOR_TOKEN` or the persistent file; outside
that context it keeps environment-first then file precedence. The same process
user can still open a 0600 token file directly; this CLI boundary is not an OS
sandbox.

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
