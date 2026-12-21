---
name: torcho
description: "Use torcho whenever work needs supervised multi-agent delegation: delegate a tspec change, task, or task set into isolated worktrees with single-writer exclusivity, verify declared acceptance commands and record needs_authority decisions, query agent children/parent, walk static decision trees with torcho decision (tree-put/start/answer/escalate/tick/status), manage mode-bound groups, take over orphans after a parent terminal exits (ls --handover, delegate --workspace), or recover, doctor, and board runs; also for offline torcho --skill and torcho config skill install/check."
---

This skill is for torcho, the supervised-run command surface over herdr-core.

If `$HC_TERMINAL_ID` is set, you are running inside herdr-core; use torcho for
delegated runs, including `torcho read` and `torcho send` by run ID. Chains of
ordered steps keep the same run, terminal, workspace, and role with per-step
evidence; finish all steps before an explicit kill. Spawned Subagents start visible by default (`--window none` opts into
headless). High-risk and end-to-end acceptance leaves must be written and
signed by an independent `tester` or `verifier`, never the code writer. Use
`hc` for ordinary terminals.

Before using torcho, run `torcho --skill` and follow it. Each legal work
role carries a built-in contract (duty, read/write boundary, prohibitions,
and the shared `Conclusion` / `Evidence` / `Uncovered` report contract);
role profiles only append a supplement, and `torcho authority roles` reports the
resolved contract offline. Prefer torcho over a raw worktree command for
tspec leaves because admission records the leaf, write lease, workspace
identity, and acceptance commands together: a bare worktree proves none of
those facts, so a later reader cannot tell who may write or whether the
work passed. When a request sits between
layers (direct work versus a delegated run, terminal versus supervised
run, Orca-native worker versus torcho run), the manual's bundled
`references/agent-skill-boundaries.org` section defines the routing.
An active architect or planner run can delegate with `torcho delegate` under
its recorded run capability; the CLI inside a run never reads coordinator
credentials. An architect may delegate any work role within its effective
permission tier (prefer a planner for planned work; direct delegation is
permitted), a planner may delegate only a subordinate role, and `researcher`
is a read-only subagent that reports through its final trailing output. Only a
coordinator may reuse a workspace with `--workspace`.

Batch reads are zero-side-effect and one command makes one API call:
`torcho get <id...> [--full]`, `torcho batch <request-id...> [--store-id <store>]`,
`torcho graph <change...> [--checkout <path>] [--full]`, `torcho read <id...> [--tail <bytes>]`,
and `torcho workspace preflight <worktreeUUID...>`. Single-ID JSON is an object and multi-ID JSON
is an array; unknown IDs fail the whole batch. Explicit `torcho dispatch <checkout> <request-id>`
selects tasks with `--task`, `--item`, or `--items-file`, references existing worktrees only,
and creates new Node/Agent entities plus a BatchRecord without a legacy Run record; the server
computes `content_fingerprint` and scopes idempotency by `(core_id, store_id, request_id)`.
Dispatch exits `0` when all items started, `12` for a pre-commit refusal without a record,
`13` for a post-commit partial or total failure, and `14` for an in-progress duplicate hit;
legacy single `torcho delegate` keeps its contract.

For terminal work (programs, agents, waiting, reading, other machines),
run `hc --skill`.
For worktree provisioning (`TORCHO_SHARED_ROOT`, `.torcho/provisioning.toml`,
`torcho workspace create`, `preserved` preflight links, and explicit
`torcho workspace cleanup-output` with `needs_authority`), read
`references/worktree-provisioning.md` bundled with `torcho --skill`.
For the Herdr window (spaces, tabs, layouts, mods, what is shown), use
`herdr-app --skill`, an independent external tool.

Agent handles use `<role>-<seq>`, such as `planner-1`; node handles use
`node-<seq>`, such as `node-1`. Handles have meaning only in the current core;
the full UUID remains valid wherever a handle is accepted (for example
`550e8400-e29b-41d4-a716-446655440000`). FORMAT_VERSION 3 does not automatically
migrate an older `core-state.json`; a v2 state file is refused with
`format_version_mismatch`.

Roles are composable permission template abstractions: runtime gates check
active grants only, prompts (including `identity_prompt`) are one-way read-only
summaries that never grant authority, `ask` suspends with `needs_authority` for
a single-use scoped approval, and `deny` returns `permission_denied` and cannot
be requested. Core state-machine commands expose `torcho agent children/parent`
(compact by default), `torcho decision` (`tree-put --file`, `start --node --tree --owner`,
`answer --node --slug`, `escalate --node --owner --reason`, `tick`, `status --node`) driven by
static `DecisionTree` definitions (acyclic, depth <= 3, leaf actions `continue`/`replan`/`cancel`/`escalate`,
default timeout `escalate` to `Waiting(needs_authority)`), and `torcho group` (`hierarchical`/`claim_board`/`best_of_n`
with affinity checks). While a question is pending every answer or status response carries exactly one
`decision pending: <tree>/<question> (<depth>/<max>) | <prompt> | options: ... | expires_at=<ms>` line. OS sandbox flags on `torcho delegate` are `--sandbox`
(`readonly` | `workspace-write-offline`), `--sandbox-git-commit`,
`--sandbox-proxy-lock`, and `--sandbox-network`. `torcho graph` prints a
minimalist Mermaid `flowchart LR` + 1-line summary by default (`--json` emits
trimmed JSON without null/empty fields).
