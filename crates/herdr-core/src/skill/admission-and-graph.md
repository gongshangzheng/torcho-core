## Admission and graph details

Read this reference when tuning the admission resource window or headroom checks, diagnosing startup reconciliation, or reviewing delegate admission examples and flags.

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
