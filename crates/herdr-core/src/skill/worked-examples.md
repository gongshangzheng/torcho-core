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
