# Run store

Run records live in `orchestration/runs.json` under the session state directory.
The file is one JSON object: a manifest index named `hc-runs-v2` followed by the
`runs` array of record bodies. Each index entry names the record key, its state,
its handover fact, its outcome, the body offset and length, and the body SHA-256.
Offsets and lengths use a fixed decimal width, so the encoder can compute the
final header after it lays out the bodies.

The daemon read path has three phases:

1. Startup reads the file once, parses the manifest, and verifies every range
   and digest. It parses non-terminated records and terminated records that
   carry a handover or an orphaned outcome, because startup reconciliation,
   the board, and pending-handover decisions read those records.
2. Every other terminated record stays deferred with its raw bytes and index
   entry. `run.get`, `run.wait`, `run.kill`, `run.reap`, `run.close`,
   `run.resume`, `run.decide`, and `run.report` parse only the attempt they
   name. `run.list` and `run.recover` parse the whole table.
3. A hydration parse or validation failure marks the run table unreadable, drops
   every trusted record, and returns `unavailable`. The file stays untouched and
   later writes are refused until a person inspects it.

The write path keeps the ordered single-writer queue and atomic replacement.
`Table::put` marks the table dirty only when the record content differs. A save
serializes loaded records, copies each deferred body byte-for-byte from its
recorded range, and writes a unique temporary file, fsyncs, and renames it over
the target. The run writer compares the produced bytes with the bytes already on
disk and leaves the file in place when they match. A crash leaves either the
previous complete file or the new complete file.

## Errors

The loader reports the file path and failing fact for these conditions:

- the `,"runs":[` marker is absent or the format is not `hc-runs-v2`
- a key appears twice
- a body range does not continue the previous range, exceeds the file, or
  overflows
- a body does not match its SHA-256
- the record array is truncated or carries trailing bytes
- a parsed body disagrees with its index state, handover fact, or outcome
- a parsed body fails the current Run validation

`server.status` exposes the result as `torcho_unreadable_tables`, and
`torcho doctor` lists the same reason. The loader does not rewrite, delete, or
truncate a rejected file, and the writer does not replace it.

## Migration from the old shape

The pre-change file `{"runs":[...]}` is not parsed, translated, or imported.
Startup reports it as an unreadable run table naming the required `hc-runs-v2`
format. Local master before this change wrote that shape; the current branch
does not read it.

The rebuild procedure:

1. Stop the core and confirm no terminal or run write is in flight.
2. Copy the old `orchestration/runs.json` outside the store for audit. Keep the
   original bytes.
3. Remove the old file from the store path.
4. Start the core. A missing run file loads as an empty store; startup
   reconciliation and the board start from no run records.
5. Admit runs again. The first save writes the v2 format. A record that must be
   kept is recreated through the current RPC or CLI surface while the old file
   stays as an audit artifact.

There is no compatibility layer, no automatic conversion, and no fallback
parser. A truncated or corrupt v2 file follows the same recovery path after the
old bytes are preserved.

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
