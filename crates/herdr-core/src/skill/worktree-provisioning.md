## Worktree provisioning and safe cleanup details

Worktree provisioning separates host-owned absolute roots from repository-owned
relative rules, runs read-only planning before any disk write, rolls back only
newly created entries on failure, and keeps every provisioning receipt in
backend state (`<state>/orchestration/provisioning-receipts.json`). Torcho never
writes `.worktree.json` inside a worktree root, never edits
`<git-common-dir>/info/exclude`, never maintains a cross-host
`syncedConfigDigest`, and never loads legacy `.worktree.json`,
`.worktree-share.json`, or `pi-worktree.json` files.

### Host roots and narrow repository config

Configure fixed host roots with environment variables or
`~/.config/herdr-core/config.toml` (environment variables win):

- `TORCHO_WORKTREE_ROOT` (or `worktree_root`): fixed root for managed
  worktrees. Required fail-closed (`worktree_root_unconfigured`).
- `TORCHO_SHARED_ROOT` (or `shared_root`): fixed host shared asset root.
  Required fail-closed (`shared_root_unconfigured`) when repository rules
  reference the logical `shared` root.
- `[provisioning.overrides]` in host `config.toml`: optional per-host map from a
  logical root name to an absolute host path for exceptional directories only.
  The reserved names `shared` and `main_checkout` cannot be overridden there.

Repository rules live in `<checkout>/.torcho/provisioning.toml` under a narrow
schema (`deny_unknown_fields`):

- Only repository-relative paths and logical root references (`shared`,
  `main_checkout`, or a named host override) are allowed. Any POSIX, drive, or
  UNC absolute path fails closed with `absolute_path_forbidden_in_repo_config`.
- Wildcards (`*`, `?`, `[`, `]`), `..`, `.git` path segments, parent-child path
  overlaps (`overlapping_provisioning_paths`), and unrelated orchestration keys
  (model pools, equipment, integration commands) fail closed.

### Tracked checkout scope

- Default (`checkout.mode = "full"`): checks out all tracked files.
- Repository exclude list (`checkout.exclude`): uses
  `git worktree add --no-checkout` plus non-cone `git sparse-checkout` to omit
  named large tracked directories without modifying the main checkout or
  `.gitignore`.
- Opt-in sparse mode (`--checkout-mode sparse`): restricts tracked checkout to
  the union of `--write-domain` paths/patterns and declared
  `checkout.read_only_paths`. Unprovable boundaries fail closed with
  `invalid_provisioning_path`.

### Untracked assets, concurrent isolation, and dependency guards

1. **Env/config bindings first (`[[env]]`)**: resolve logical roots to host
   paths and inject them into the bound Agent terminal without creating links.
2. **Platform directory links (`shared` / `per-task`)**: used only when a tool
   cannot accept env/config overrides. POSIX hosts create `symlink`; Windows
   hosts create directory `junction`. Writable `shared` links always emit
   `shared_link_not_os_readonly` to note that links do not enforce OS read-only
   protection.
3. **Exclusive copy (`copy`)**: copies regular files with `COPYFILE_EXCL`
   (refuses symlink or directory sources; identical bytes skip idempotently;
   mismatched bytes refuse with `copy_conflict`).
4. **Forbidden paths (`forbidden`)**: refuses with `forbidden_path_present` when
   the declared path exists.
5. **Concurrent write isolation (`per-task`)**: writable shared directories must
   be declared `per-task` and partitioned at runtime by `--run-id <run_id>` (for
   example `results/<run_id>/` or `checkpoints/runs/<run_id>/`). Split mixed
   parents into explicit subpaths (`checkpoints/pretrained` as `shared`,
   `checkpoints/runs` as `per-task`). A `per-task` base inside the main checkout
   must be untracked (`git ls-files`) and git-ignored (`git check-ignore`) with
   no path overlap; torcho never edits `.gitignore`.
6. **Read-only planning, ancestor containment, and LIFO undo**: planning stays
   read-only and writes nothing to disk. Before writing, physical ancestor
   resolution blocks symlink escapes (`path_escape_refused`).
   Mid-apply failure unwinds only newly created links, copies, and empty
   `per-task` directories via the LIFO undo stack.
7. **Shared dependency lockfile guard**: sharing dependency directories verifies
   declared lockfiles byte-for-byte between the main checkout and worktree
   (blocking on `lockfile_drift`, plus Python editable-install boundary checks)
   and injects worktree-local guard env vars (`PNPM_HOME`,
   `npm_config_store_dir`, `npm_config_cache`, `npm_config_prefer_offline=true`).

### Preflight, removal, and explicit per-task output cleanup

Worktree bindings enforce bidirectional one-to-one Worktree-to-Agent
exclusivity: one worktree binds at most one unexited Agent at a time.

`torcho workspace preflight <workspace_id> <target>` evaluates all six gates
without mutating disk:

- `uncommitted`: checks `git status --porcelain` and hidden index flags
  (`skip-worktree`, `assume-unchanged`).
- `ignored`: verifies every ignored entry against the backend
  `ProvisioningReceipt` without following links, collecting verified external
  link targets into `preserved` and blocking undeclared ignored entries with
  `undeclared_ignored_present` or invalid targets with
  `managed_link_target_invalid`.
- `unmerged` and `git lock`: checks unmerged commits, `.git/*.lock`, and Git
  lock holders `(agentUUID, worktreeUUID, generation)`.
- `occupancy` and `barrier`: cross-platform removal occupancy is governed by
  backend-authoritative facts (active Agent binding, Git lock holder, pending
  retention intent, active write lease) and the recovery barrier. External
  process scans (`lsof` / `/proc`) are recorded only under
  `advisory_diagnostics` and never hard-block removal across platforms.

`torcho workspace merge <workspace_id> <main_checkout> --remove` merges and then
runs preflight and removal in one command. `torcho workspace remove <workspace_id> <target>`
delegates physical deletion strictly to `git worktree remove` (never custom recursive delete), keeping
shared roots and external `per-task` outputs (`results/<run_id>/`) intact by
default. Removing a `per-task` output requires explicit
`torcho workspace cleanup-output` after CAS-verified zero
`EvidenceRecord`/`ArtifactRef` holds, an explicit versioned retention policy,
and a signed unexpired `DiscardAuthorization` (verified against
`TORCHO_DISCARD_SIGNING_KEY` or the daemon coordinator authority digest).
Missing, expired, revoked, or mismatched authority fails closed with
`wait_reason=needs_authority`.

```sh
torcho workspace create <checkout> <name> <branch> <base> --checkout-mode sparse --run-id run-1 --write-domain src
torcho workspace merge <workspace_id> <main_checkout> --remove
torcho workspace preflight <workspace_id> <target> --json
torcho workspace remove <workspace_id> <target>
torcho workspace cleanup-output <output_path> --retention-policy @policy.json --authorization @auth.json
```
