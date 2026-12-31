## Admission and graph details

Read this reference when tuning the admission resource window or headroom checks, diagnosing startup reconciliation, or reviewing delegate admission examples and flags.

Admission planning runs on demand for `torcho dispatch`, and the `graph.list` RPC remains available to `torcho-viewer` and admission scheduling without a CLI verb. The read-only `node.graph` RPC exposes the persisted runtime causal graph through `torcho get --graph [<node>]`, with optional node, worktree, or session scoping and omitted-edge counts for authorized slices.

Model-facing output stays compact: `torcho run list` lists active, waiting, verifying, and failed runs unless `--all` expands history; `torcho read` keeps the last 40 lines clipped at 200 characters unless `--lines all` or `--max-width 0` lift them; `torcho doctor`, `torcho authority`, and `torcho config` print anomalies plus a one-line summary unless `--full` expands the complete record.
If startup audit scanning (`recovery-audit.jsonl`, `authority-audit.jsonl`),
table loading (`core-state.json` at `format_version = 6`, holding `worktrees`,
`repos`, `sessions`, and run tables; legacy `runs.json`, `leases.json`, and
`workspaces.json` fail closed with `legacy_format_refused`), or reconciliation
failed, both
commands refuse with `startup_reconcile_pending` until `torcho doctor` resolves
the cause or clears the recovery barrier with a recorded reason. Run records
must have the current required fields (`work_role`, `claim`, `task.source`,
`acceptance`, `history`); a file missing any of them is reported unreadable and
is never rewritten or defaulted.

Write-domain claims come from the leaf's `:FILES:` entries. A leaf with no
`:FILES:` entries claims no write domain and conflicts with no other write
scope, including a proven scope, another unscoped leaf, or the whole repository.
A leaf whose `:FILES:` entry is absolute, escapes the repository, contains an
empty segment, a volume prefix, a NUL byte, or a leading `!` exclusion marker
claims the whole repository and conflicts with every other leaf. `:RESOURCES:`
tokens are exclusive in every case, so an unscoped leaf still serializes on a
shared token such as `gpu` or `worktree/<name>`. Direct tasks are the exception
to the omitted-scope rule: they must declare `--files` or `--whole-repo` and
have no unscoped form.

Admission also applies a resource window sized by the remaining resources the
probe observes, not by the number of existing runs. On macOS, available memory
is the `memory_pressure` System-wide memory free percentage multiplied by
`hw.memsize` and divided by 100; that unified memory figure covers RAM and
GPU/VRAM, and no separate GPU probe is used. Memory keeps a 2 GiB safety floor
(`SAFETY_FLOOR_BYTES`) and reserves 1 GiB per additional worker
(`WORKER_RESERVE_BYTES`). The probe also samples the free CPU percentage
(`cpu_free`); CPU keeps a 10 percent total floor (`CPU_SAFETY_FLOOR_PERCENT`)
and reserves 1000 millicores, one logical CPU, per additional worker
(`WORKER_CPU_MILLICORES`). Memory slots are `(available - floor) / reserve`;
CPU slots are the free millicores past the CPU floor divided by the per-worker
budget. The window is the smaller of the two and estimates how many more
workers fit now. Existing occupancy is reported as `slots_in_use` from the
larger of recorded slots and live run terminals, and is not deducted from the
window because the sampled remaining resources already reflect running agents.
Load averages (`load1`, `load5`) are recorded for observation only and never
gate admission; a probe answer without `load5` uses `load1` for that figure.
A held leaf reports `resource_pressure` only when available memory or free CPU
is below its floor plus one worker budget, and the detail names the resource.
One pass admits every ready non-conflicting candidate in order until the window
is full; there is no per-pass admission cap, and candidates past the window
report `window_full`.

`torcho dispatch` checks the change graph, atomically admits and flushes the
`Pending` record before creating or reusing the workspace, starts the terminal
with `TORCHO_LEASE_TOKEN` and a monotonically incremented
`TORCHO_LEASE_GENERATION`, and records the run. If any step fails, the run
parks naming that step; nothing proceeds on a guess. The delegate role is
immutable admitted-run data. `--accept` stores the acceptance commands at
admission and they never change afterwards; repeat `--accept` once per command.

```sh
torcho dispatch <checkout> <request_id> --task openspec:<change>:<leaf_id> --role executor --accept 'cargo test' --default-worktree <workspace_id> -- sh -c 'run-agent'
torcho dispatch <checkout> <request_id> --input '[{"task":{"source":"openspec","change":"<change>","org_id":"<leaf_id>"},"overrides":{"worktree_uuid":"<workspace_id>","role":"architect","accept":"cargo test","program":"pi"}}]'
```

Graph leaves carry `claimable_by` (agent uuids whose write scope covers the
leaf) and `out_of_scope`, and `counts.out_of_scope` tallies leaves held back
by the caller's write scope. The experimental switch
`[experimental].reuse_idle_agent_by_write_scope` in `~/.config/torcho/config.toml`
defaults to `false`; when enabled, an Idle agent holding a Leased worktree
whose write scope covers the task can be reused, and any refusal records
`reuse_refused` and falls back to a new agent.

Chain delegation validates the whole ordered request once before provisioning:
tspec steps must be open TODO leaves in dependency order with external
dependencies already terminal, and direct steps each declare their own task key
and write scope. Admission arbitrates every step's claim as one union against
active runs, candidates, and resource windows; conflicts inside the chain are
allowed and conflicts with another run refuse with the conflicted step named.
A chain occupies one slot and one exclusive worktree binding. If tspec leaf role hints differ,
pass an explicit `--role` to unify the chain; otherwise admission refuses.
An incomplete chain cannot be adopted through `--workspace`.
