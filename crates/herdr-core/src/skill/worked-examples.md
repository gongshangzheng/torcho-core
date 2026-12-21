## Worked examples

### Normal dispatched run: dispatch, wait

Check readiness first, then dispatch one leaf with its acceptance commands.
`torcho wait` waits through `verifying` while automatic acceptance runs. It
returns with `ended: true` as soon as the execution is `completed`, `failed`,
`cancelled`, or `waiting`, including if it is already in one of those states.
A timeout with the execution still in progress returns `ended: false` and the
current record.

Internal completion happens automatically in `core_sm` once acceptance passes
(`verifying` -> `completed`); legacy `reap`, `close`, and `resume` commands are
retired. When a model decision is needed, start a decision tree on the node and answer it with `torcho decision answer`.

```sh
torcho graph <change> <checkout>
torcho dispatch <checkout> <request_id> --task openspec:<change>:<leaf_id> --role executor --accept 'cargo test' --default-worktree <workspace_id> -- sh -c 'run-agent'
torcho wait <run_id> --timeout 30
torcho get <run_id>
```

Internal state transitions settle execution records only; they do not delete
the physical worktree, branch, or Orca workspace metadata. The worker reports
its branch, commit, changed files, report location, and unfinished items and
never removes its own worktree. The coordinator who dispatched the run owns
physical removal and performs it only after the branch is merged into the
target (or abandonment is recorded with the patch and report kept outside the
worktree), the terminal and path processes exited, the lease is released, and
the report is disposed. Keep untracked reports outside the worktree or commit
them; untracked files block preflight. Run preflight first and remove only when
all six gates pass (`uncommitted` including untracked files, `unmerged`,
`git lock`, `occupancy`, `lease`, `barrier`):

```sh
torcho workspace preflight <workspace_id> <target>
torcho workspace remove <workspace_id> <target>
```

`torcho workspace remove` is the only deletion path for a torcho-managed
worktree; never use bare `git worktree remove` or `rm -rf`. Orca-owned
worktrees use Orca's own removal after its preview, and Orca cleanup must not
touch torcho-registered worktrees or mix metadata.

### Direct task: delegate, wait, verify

Publish a direct task with its write scope and acceptance commands, then check
the recorded claim through `ls` and `get` and wait for completion. Automatic
acceptance moves the execution from `verifying` to `completed` (or `failed`).

```sh
torcho dispatch <checkout> <request_id> --direct --task-id check-readme --title 'Check README' --files 'README.md' --resource 'worktree/docs' --accept 'test -f README.md' --default-worktree <workspace_id> -- sh -c 'run-agent'
torcho ls
torcho get <run_id>
torcho wait <run_id> --timeout 30
```

As in the normal flow, internal completion touches only execution records.
The coordinator removes the torcho-managed worktree through
`torcho workspace preflight` and `torcho workspace remove` once every gate
holds after merge or recorded abandonment; the worker only reports and never
deletes the worktree.

### Orphan handover: parent terminal exited

List runs awaiting a successor, then delegate the next attempt onto that
same workspace. The successor reuses the worktree and branch and receives an
incremented capability generation.

```sh
torcho ls --handover
torcho dispatch <checkout> <request_id> --task openspec:<change>:<leaf_id> --accept 'cargo test' --default-worktree <workspace_id> -- sh -c 'run-agent'
torcho get --batch <request_id>
```

If `torcho dispatch --to <handle>` refuses with `workspace_busy` or a lease
conflict, an active run still holds the worktree; wait for that run to finish
first or dispatch a new item instead of forcing a second writer onto the same
tree.

An orphan handover retains the worktree and branch intact for its successor.
When no successor is needed and the work is merged or abandoned, the
coordinator still owns physical removal through `torcho workspace preflight`
and `torcho workspace remove` after all six gates hold; the `when_done` policy
never deletes the worktree.

### Deterministic command: dispatch, get

A `cmd` item runs one shell command in a target worktree without creating an
Agent. Exit code 0 moves the runtime Node from active to verifying and records
the durable result; nonzero exit, timeout or cancellation records the failure
reason instead and never fabricates deterministic completion.

```sh
torcho dispatch <checkout> <request_id> --items '[{"cmd":"cargo test","overrides":{"worktree_uuid":"<workspace_id>","accept":"cargo test"}}]'
torcho get <node_uuid>
torcho get --batch <request_id>
```

### Provisioned workspace: create, preflight, merge-remove

Create a sparse or full provisioned worktree with a per-run `per-task`
partition, inspect `preserved` external links in preflight, merge and remove
the worktree in one command while keeping shared roots and `results/<run_id>/`
intact:

```sh
torcho workspace create <checkout> <name> <branch> <base> --checkout-mode sparse --run-id run-1 --write-domain src
torcho workspace preflight <workspace_id> <target> --json
torcho workspace merge <workspace_id> <main_checkout> --remove
torcho workspace remove <workspace_id> <target>
```
