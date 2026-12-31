# Declarative authority gate policy rules

Declarative policy rules layer static restrictions over the existing Torcho authority gate. Rules can require human approval, escalate to a verified direct parent, or deny an operation. No rule grants authority or weakens existing authorization, confinement, or redline checks.

Implementation lives in:

- [config.rs](../crates/herdr-core/src/orchestration/config.rs) — path resolution, strict YAML/JSON parsing, symlink refusal, and peer digest slots.
- [authority.rs](../crates/herdr-core/src/orchestration/authority.rs) — rule validation, command-prefix and path-glob matching, strictest-wins selection, and approval digest binding.
- [authority_gate.rs](../crates/herdr-core/src/orchestration/run/authority_gate.rs) — gate evaluation, route eligibility checks, one-time approval consumption, and wait-request creation.
- [batch_dispatch.rs](../crates/herdr-core/src/api/orchestration/batch_dispatch.rs) — `cmd:exec` enforcement before deterministic command launch.
- [worktree_file.rs](../crates/herdr-core/src/api/orchestration/worktree_file.rs) — `file.write` enforcement before confined Worktree writes.
- [mod.rs](../crates/herdr-core/src/api/orchestration/mod.rs) — `bridge_authority_wait` (`Node::Block` into `Waiting` / `needs_you`, `WakePayload(Authority)`, `authority.json` persistence, and `NeedsAuthoritySuspended` audit append) and `resolve_wait_owner_terminal`.
- [terminal_io.rs](../crates/herdr-core/src/api/orchestration/terminal_io.rs) — `notify_verified_parent` delivery over the verified live direct parent terminal.

## Policy layers and file locations

Torcho loads two optional layers for each covered operation:

| Layer | Path | Peer sync slot |
| --- | --- | --- |
| `global` | `<config_dir>/policy.yaml` (`$XDG_CONFIG_HOME/torcho/policy.yaml`, or `~/.config/torcho/policy.yaml`) | `user_policy_yaml` |
| `project` | `<checkout>/.torcho/config/policy.yaml` (registered operation checkout) | `repo_policy_yaml` |

A missing optional file contributes zero rules. Both files are opened via `symlink_metadata`; symlinks and unreadable files fail closed with `invalid_config` before any covered launch or write.

`collect_policy_bundle` includes both layers in cross-machine policy digests by parsing each file and hashing its canonical JSON representation (`SHA-256`). Receiving bundles with `allow_repo_slots = false` rejects `repo_policy_yaml`.

## File format and schema

Each `policy.yaml` accepts a strict YAML subset (spaces only, no tabs, `#` comments, single/double-quoted scalars, flow lists `[...]`, and block `- item` lists) or an equivalent JSON object when the trimmed content begins with `{`. An empty or comment-only file parses as `{ rules: [] }`.

Top-level objects accept only the `rules` key. Unknown keys, duplicate keys, trailing commas in flow lists, block scalars (`|`, `>`), and unexpected indentation fail with `invalid_config` and report the offending file label.

Each entry in `rules` requires all four fields:

| Field | Requirement |
| --- | --- |
| `name` | Non-blank string identifying the rule in diagnostics. |
| `when` | Nested mapping containing exactly one selector form (`command_prefix`, or `action` + `path_glob`). |
| `effect` | One of `escalate_parent`, `ask_human`, or `deny`. The value `allow` is rejected. |
| `reason` | Non-blank string reported in errors, audit events, and wait requests. |

### Command selector (`when.command_prefix`)

`when.command_prefix` is a nonempty list of non-blank prefix strings. Each alternative is split on whitespace and compared against complete leading tokens of the original command before shell wrapping or log redirection.

- For `CommandInput::ShellLine`, the command line is split on whitespace and compared token by token.
- For `CommandInput::Tokens`, tokens are compared verbatim without splitting individual elements.
- Partial token matches do not trigger a rule: `gh pr create` matches `gh pr create --draft` and does not match `gh pr create-preview` or `gh pr view`.

```yaml
rules:
  - name: pr-requires-owner
    when:
      command_prefix: ["gh pr create", "gh pr merge"]
    effect: ask_human
    reason: "creating or merging a pull request requires owner confirmation"
```

### File-write selector (`when.action` and `when.path_glob`)

`when.action` and `when.path_glob` form a joint selector and must appear together. Combining `command_prefix` with either `action` or `path_glob` fails validation.

| Field | Requirement |
| --- | --- |
| `action` | Must equal `file.write` (the only supported value). |
| `path_glob` | Nonempty list of non-blank relative, slash-separated patterns. Leading `/`, `\`, empty segments, `..`, and partial `**` segments (such as `foo**`) fail validation. |

In `path_glob` matching:

- `*` matches any sequence of characters within a single path segment.
- `**` as a full segment matches zero or more path segments (`infra/**` matches `infra` and `infra/prod/settings.toml`; `**/settings.toml` matches `settings.toml` and `infra/prod/settings.toml`).
- Relative paths that start with `/`, contain `\`, or contain empty or `..` segments never match.

```yaml
rules:
  - name: critical-path-escalate
    when:
      action: file.write
      path_glob: ["infra/**", "migrations/**"]
    effect: escalate_parent
    reason: "writes under critical directories require coordinator escalation"
```

## Precedence and layering

Both layers are loaded and validated in full before matching begins. An invalid rule in either layer returns `invalid_config`, even if the other layer contains a valid matching `deny`.

All matching rules across both layers are evaluated without stopping at the first match or shadowing rules by `name`. The selected effect follows strict total order:

`deny > ask_human > escalate_parent > allow`

Here `allow` means no policy rule matched; it grants no permission by itself. Project rules cannot weaken global rules, including when both layers define the same rule `name`.

For diagnostic reporting (`layer`, `name`, `reason`):

- If the winning effect matches in both layers, the `global` rule is reported.
- Within a single layer, the earliest declared matching rule is reported.

## Effects and approval binding

When no rule matches, command dispatch delegates unchanged to `evaluate_and_park`, and `worktree.file_write` proceeds after existing access and confinement checks.

When a rule matches, the gate evaluates the winning effect:

| Effect | Gate behavior | Required route and context |
| --- | --- | --- |
| `deny` | Returns non-requestable `permission_denied` immediately without parking, recording a pending request, or consuming a prior one-time grant. | None. |
| `ask_human` | Checks for a matching one-time human approval; otherwise records a `needs_authority` wait request or returns non-requestable `permission_denied`. | Non-blank `node_id` and `return_point`, plus an eligible `Principal::Human` (distinct from the requester) holding an active non-one-time `Allow` grant covering the domain, action, and scope. |
| `escalate_parent` | Checks for a matching one-time parent approval; otherwise records a `needs_authority` wait request or returns non-requestable `permission_denied`. | Non-blank `node_id` and `return_point`, plus a `verified_parent` (distinct from the requester) holding an active non-one-time `Allow` grant covering the domain, action, and scope. |

Before consuming an approval or creating a wait request, the gate checks scope validity, global redline actions (`is_global_deny_action`), and explicit requester denials in `AuthorityStore`. Those denials remain final.

### Digest binding for one-time approvals

`policy_rules_digest` computes a SHA-256 digest over both layers' rule names, effects, reasons, whitespace-normalized command prefixes, actions, and path globs. `policy_bound_params_digest` hashes `(params_digest, policy_revision, rules_digest, effect)` and prefixes the result with the winning route:

- `policy:ask_human:<sha256>`
- `policy:escalate_parent:<sha256>`
- `policy:deny:<sha256>`

A one-time grant satisfies a matching approval rule only when its grantee, domain, action, normalized scope, `bound_params_digest`, and issuer all match the current request and winning route (`Principal::Human` for `ask_human`, or `verified_parent` for `escalate_parent`). Changes to parameters, policy revision, either policy layer, or the winning effect invalidate prior approvals. Approved grants are consumed once atomically so replay fails.

## Covered call sites and current boundaries

- **Batch deterministic commands (`batch_dispatch.rs`)**: Loads policy rules before batch commit when any batch item targets `Cmd`, evaluates `cmd:exec` against `CommandInput::ShellLine(shell)` (scope is the resolved worktree UUID, else `repo_id`, else `*`), and resolves requester and `verified_parent` from `caller_terminal` (defaulting to `Principal::Human("coordinator")` with no parent when no active non-terminal run matches). On `WaitingAuthority`, the handler calls `bridge_authority_wait` in `api/orchestration/mod.rs` to move the Node to `Waiting(needs_authority)` with `needs_you_id`, persist a `WakePayload(Authority)` record and `pending_requests`, append `NeedsAuthoritySuspended`, deliver `escalate_parent` notices through `terminal_io::notify_verified_parent` when a live parent terminal is bound (reporting `parent_notified=none` or the delivery failure otherwise), and return `RpcError` (`needs_authority`) without launching the command. On `Denied`, it appends `PermissionDenied` and returns the error. Note that evaluation occurs after batch admission commits the item record; invalid policy layers fail closed with `invalid_config` before batch commit.
- **Confined Worktree writes (`worktree_file.rs`)**: After worktree authorization and `verify_confined_file_path`, evaluates `file.write` against `auth.normalized_path` (scope is `normalized_path`; `node_uuid: None` passes an empty wait context, so matching approval rules return `permission_denied`). When `node_uuid` is provided and an approval rule matches, `enforce_file_write_policy` routes `WaitingAuthority` through `bridge_authority_wait` (transitioning the Node to `Waiting(needs_authority)` with `needs_you_id`, persisting `WakePayload(Authority)` and `pending_requests`, appending `NeedsAuthoritySuspended`, and calling `notify_verified_parent` for `escalate_parent`) and returns `RpcError` (`needs_authority`) before writing any bytes. Writes to unrelated paths and `worktree.file_read` retain their existing authorization behavior.
- **Policy revision**: Both call sites currently pass `policy_revision: 1`.
- **Scope boundary**: Prefix matching inspects literal leading command tokens and does not interpret shell syntax, variable expansion, indirect execution, raw PTY input, arbitrary subprocesses, or OS sandboxing.

See [security.md](security.md) for the core trust model and [commands.md](commands.md) for command reference details.
