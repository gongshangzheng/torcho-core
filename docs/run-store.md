# Run store

Orchestration state lives in `core-state.json` under the `orchestration/`
directory of the session state directory. `swarm.json` remains beside it in the
same directory as a separate side table. `core-state.json` is one JSON object
whose `format_version` is `6`: the `nodes`, `edges`, `agents`, `groups`, `outbox`,
`worktree_bindings`, `handoffs`, `handoff_audit`, `decision_trees`,
`role_switch_intents`, `queued_notifications`, `sessions`,
`write_scope_requests`, `task_write_claims`, `approved_overlaps`,
`overlap_notifications_sent`, `worktree_file_grants`, `worktrees`, `repos`,
`handle_seq`, `batches`, `deterministic_results`, and `runs` tables. Unknown
fields and the removed `executions` mirror are refused.

`authorities.json` beside it holds the authority table as a complete JSON
snapshot that every save overwrites atomically. Only `authority-audit.jsonl` is
append-only.

A missing file loads as an empty store. `core-state.json` writes run under the
core state lock and serialize the whole file as pretty-printed JSON. Each save
writes a unique temporary file in the same directory, fsyncs it, renames it over
the target, and syncs the directory. A crash leaves either the previous complete
file or the new complete file.

## Errors

The loader reports the file path and failing fact for these conditions, except
for the table validations in the last bullet: those pass the table's error
straight through, so the message names the offending entity without repeating
the file path.

- a legacy `runs.json`, `leases.json`, or `workspaces.json` file still sits in
  the orchestration directory (`legacy_format_refused`)
- the file is corrupt JSON or carries unknown fields (`recovery_required`)
- `format_version` is not `6` or an old `executions` field is present
  (`format_version_mismatch`)
- a run key or reference, node/agent identity, attempt binding, or acceptance
  command is invalid (`recovery_required`)
- the batch table fails its integrity check, a decision tree fails validation, or
  a decision cursor is invalid

`server.status` reports the failure through `torcho_startup_error` and lists the
unreadable run table in `torcho_unreadable_tables`; `torcho doctor` prints the
same facts. The loader does not rewrite, delete, or truncate a rejected file, and
the writer does not replace it: startup keeps an empty in-memory store and every
later write fails with the same error.

## Migration from the old shape

Legacy `orchestration/runs.json`, `orchestration/leases.json`, and
`orchestration/workspaces.json` are not parsed, translated, or imported. Startup
reports `legacy_format_refused` and loads an empty store.

The rebuild procedure:

1. Stop the core and confirm no terminal or run write is in flight.
2. Copy the legacy files outside the store for audit. Keep the original bytes.
3. Remove the legacy files from the orchestration directory.
4. Start the core. A missing `core-state.json` loads as an empty store; startup
   reconciliation and the board start from no run records.
5. Admit runs again. The first save writes `core-state.json` at
   `format_version = 6`. A record that must be kept is recreated through the
   current RPC or CLI surface while the legacy bytes stay as an audit artifact.

There is no compatibility layer, no automatic conversion, and no fallback
parser. A corrupt or unsupported `core-state.json` follows the same recovery path
after the old bytes are preserved.

## Notices and schema generation

License notices and the OpenRPC schema remain checked-in generated artifacts
produced by explicit repository commands.

- Notices: `scripts/notices` through `just notices`. The `m0` test checks every
  `Cargo.lock` registry package and every checked-in non-Cargo text against
  `hc --licenses`.
- OpenRPC schema: `HC_UPDATE_SCHEMA=1 cargo test --locked -p herdr-core --test m0`
  regenerates `schema/hc.openrpc.json` from the runtime document. A plain `m0`
  run fails when the checked-in file is stale.

A `build.rs` step is excluded because a normal target build does not fetch
license sources for targeted dependencies of every platform in `Cargo.lock`.
