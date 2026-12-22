//! The method table: every method's description, errors and handler. Its
//! params and results are in `api/types.rs`; `run` and the waits have their
//! own files.

use crate::holder_proto as proto;
use crate::rpc::{RpcError, methods};
use crate::runtime::{Core, now_ms};
use crate::terminals::{NewTerminal, Public, Terminal};
use crate::wait::{WaitResult, WaitSpec};
use serde_json::json;
use std::collections::BTreeMap;
use std::io::{self, Write};
use std::sync::Arc;
use std::time::Duration;

pub const GENERATION: u32 = 1;
pub const FEATURES: &[&str] = &[
    "framed",
    "attach",
    "events",
    "status",
    "shell",
    "resize_notifications",
    "automatic_input",
    "size_control",
    "restart_environment",
    "put_chunks",
    crate::network::FEATURE,
    "orchestration",
];

pub const FINISHED_LINES: usize = 1000;
/// Terminal identity variables replaced by the core's defaults unless explicitly overridden.
pub const IDENTITY_VARS: &[&str] = &["TERM", "TERM_PROGRAM", "TERM_PROGRAM_VERSION", "COLORTERM"];

mod doc;
mod orchestration;
mod put;
mod run;
mod terminal_io;
mod types;
pub(crate) use doc::set_in_state;
use doc::*;
use put::*;
pub use put::{begin_read, forget_puts};
mod waiting;
use run::*;
pub(crate) use run::{child_env, not_stopping, tail, terminal_env, terminal_identity};
use terminal_io::{terminal_read, terminal_send};
pub use types::*;
use waiting::*;

/// The API as an OpenRPC document.
pub fn openrpc() -> serde_json::Value {
    let (methods, defs) = discover();
    crate::rpc::openrpc(methods, defs, &version(), GENERATION)
}

/// One call: the core plus the connection it came on.
pub struct Call<'a> {
    pub core: &'a Arc<Core>,
    /// The framed connection, if any.
    pub conn: Option<&'a Arc<crate::wire::Conn>>,
    /// The authenticated network peer for this connection, if it came over a network line.
    pub(crate) peer: Option<&'a crate::network::Peer>,
    /// Where a plain connection receives its subscription.
    pub plain: Option<&'a std::sync::Mutex<Option<PlainSub>>>,
    /// Whether this caller is allowed to call `terminal.wait` (and therefore
    /// should retain `last_send` wait bookkeeping).
    pub can_wait: bool,
}

impl std::ops::Deref for Call<'_> {
    type Target = Arc<Core>;
    fn deref(&self) -> &Arc<Core> {
        self.core
    }
}

type Ctx<'a> = &'a Call<'a>;

methods! { Ctx<'_>;
    "hello" => hello, HelloParams => HelloResult,
        "Handshake: protocol generation, core identity, methods and features. `framed: true` switches the connection to framed mode.",
        errors ["unsupported_generation", "denied"];
    "server.status" => server_status, Empty => StatusResult,
        "This core's identity, version, pid, uptime, holder and terminal counts.",
        errors [];
    "server.stop" => server_stop, Empty => StopResult,
        "Stop the core and its programs. Kept terminals remain pending and get new shells when the core next starts.",
        errors [];
    "server.restart" => server_restart, RestartParams => StopResult,
        "Planned restart (e.g. after an update): screens are saved, programs keep running, the next core adopts them.",
        errors ["invalid_params"];
    "network.status" => network_status, Empty => NetworkStatusResult,
        "This core's network membership, relays, sync state, members, and local blocks.",
        errors ["denied", "internal"];
    "network.leave" => network_leave, Empty => NetworkLeaveResult,
        "Forget this core's local network credentials and disconnect network peers. Local terminals keep running.",
        errors ["denied", "unavailable", "internal"];
    "network.login.start" => network_login_start, NetworkLoginStartParams => NetworkLoginStartResult,
        "Start a hosted login and return the browser approval URL and code. Local only.",
        errors ["denied", "invalid_params", "config", "conflict", "unavailable", "cancelled"];
    "network.login.wait" => network_login_wait, Empty => NetworkLoginWaitResult,
        "Wait for hosted login approval and enroll this device. Local only.",
        errors ["denied", "not_found", "conflict", "unavailable", "cancelled", "internal"];
    "network.login.cancel" => network_login_cancel, Empty => NetworkLoginCancelResult,
        "Cancel this core's pending hosted login. Local only.",
        errors ["denied"];
    "network.invite.create" => network_invite_create, NetworkInviteCreateParams => NetworkInviteResult,
        "Create a 10-minute single-use invitation for another device to join this network.",
        errors ["denied", "invalid_params", "conflict", "unavailable", "internal"];
    "network.invite.list" => network_invite_list, Empty => NetworkInviteListResult,
        "List active pending invitations held by this admin core.",
        errors ["denied", "unavailable"];
    "network.invite.cancel" => network_invite_cancel, NetworkInviteCancelParams => NetworkInviteCancelResult,
        "Cancel one pending invitation by id prefix, or all pending invitations.",
        errors ["denied", "unavailable"];
    "network.relays" => network_relays, NetworkRelaysParams => NetworkRelaysResult,
        "Update the self-hosted relay endpoint for this network.",
        errors ["denied", "invalid_params", "unavailable", "internal"];
    "terminal.run" => terminal_run, RunParams => RunResult,
        "Start a program in a new terminal; or, when argv[0] names a template, start its command and send its body plus the rest of argv as the first message once the agent is ready. Returns once it runs (and the first message is sent or not).",
        errors ["invalid_params", "name_taken", "spawn_failed", "unavailable", "invalid_template", "not_found", "machine_unknown", "config", "denied"];
    "templates.list" => templates_list, Empty => TemplatesResult,
        "Templates by name and description, so you can pick a role without knowing its command.",
        errors [];
    "terminal.list" => terminal_list, ListParams => ListResult,
        "Live terminals (all with `all`), optionally filtered by labels or scoped to one machine.",
        errors ["invalid_params", "machine_unknown", "unavailable", "needs_update", "denied"];
    "terminal.get" => terminal_get, TerminalParams => Public,
        "One terminal's facts, live or finished.",
        errors ["not_found", "machine_unknown", "denied"];
    "terminal.kill" => terminal_kill, TerminalForceParams => Public,
        "End the program: hangup, then terminate, then kill. Returns the observed result.",
        errors ["not_found", "machine_unknown", "unavailable", "denied"];
    "terminal.rm" => terminal_rm, TerminalForceParams => RemoveResult,
        "Remove a finished terminal.",
        errors ["not_found", "machine_unknown", "live", "unavailable", "denied"];
    "terminal.keep" => terminal_keep, KeepParams => Public,
        "Set whether a live terminal restarts as a shell after loss, including death by signal without an exit code. Exit with a code and explicit kill close it. Recovery runs on every OS after a grace delay, except while the core stops/restarts or Windows reports session shutdown. Streams end on loss; reattach after restarted.", errors ["not_found", "invalid_params", "unavailable", "denied"];
    "terminal.label" => terminal_label, LabelParams => Public,
        "Set or remove labels (free-form `key=value`, never interpreted).",
        errors ["not_found", "machine_unknown", "invalid_params", "unavailable", "denied"];
    "terminal.read" => terminal_read, ReadParams => ReadResult,
        "The screen plus `lines` of history as text, live or finished.",
        errors ["not_found", "machine_unknown", "denied"];
    "terminal.attach" => terminal_attach, AttachParams => AttachResult,
        "Open a raw stream to a live terminal on this framed connection (see `hello` with `framed`). Loss ends the stream even when kept; reattach after the restarted event.",
        errors ["not_found", "machine_unknown", "finished", "unavailable", "needs_framed", "denied"];
    "terminal.send" => terminal_send, SendParams => SendResult,
        "Paste text and press Enter after a person sends or clears their draft (at most 60 s since their last key), otherwise after ~3 s of quiet. Keys pressed during delivery are held, then delivered. Refuses a blocked program unless `force`.",
        errors ["not_found", "machine_unknown", "finished", "unavailable", "blocked", "status_mismatch", "invalid_params", "config", "cancelled", "denied"];
    "terminal.wait" => terminal_wait, WaitParams => crate::wait::WaitResult,
        "Wait until the program is not working (any word but working, or it exited/was lost); already not working returns at once. A program that never reported status is working until it exits. After a send from the same caller, waits for the turn that send started. A message to the caller also ends it: ended false, reason message, from = sender. A timeout is a check-in: ended false, current status.",
        errors ["not_found", "machine_unknown", "invalid_params", "needs_target", "config", "unavailable", "denied"];
    "terminal.keys" => terminal_keys, KeysParams => KeysResult,
        "Press named keys, encoded for the program's current keyboard modes, after ~3 s of quiet. Does not wait for an unsent draft.",
        errors ["not_found", "machine_unknown", "finished", "unavailable", "invalid_params", "denied"];
    "terminal.interrupt" => terminal_interrupt, InterruptParams => InterruptResult,
        "Press the stop key (esc if it reports status, else ctrl+c), then report what was observed. Never escalates.",
        errors ["not_found", "machine_unknown", "finished", "unavailable", "invalid_params", "denied"];
    "terminal.put" => terminal_put, PutParams => PutResult,
        "Write bytes to a file beside a live terminal, on its machine, for its program to read (a pasted image). Lands in a folder of its own, removed with the terminal; the name is kept (a suffix when taken). On a direct route with chunk support, the timeout applies to each piece. A core sending the whole file to a relay applies its machine timeout to that call. Types nothing: paste the path yourself.",
        errors ["not_found", "machine_unknown", "finished", "invalid_params", "unavailable", "internal", "denied"];
    "terminal.put_begin" => terminal_put_begin, PutBeginParams => PutBeginResult,
        "Between cores: begin a put that comes in pieces, so a big file never holds up a line. The file appears only once finished.",
        errors ["not_found", "finished", "invalid_params", "unavailable", "internal", "needs_framed"];
    "terminal.put_chunk" => terminal_put_chunk, PutPieceParams => PutPieceResult,
        "Between cores: the next piece of a put, at exactly the offset received so far. Answers once written.",
        errors ["not_found", "finished", "invalid_params", "internal", "needs_framed"];
    "terminal.put_finish" => terminal_put_finish, PutTransferParams => PutResult,
        "Between cores: the put is whole: the file lands as terminal.put lands it, never replacing another.",
        errors ["not_found", "finished", "invalid_params", "internal", "needs_framed"];
    "terminal.put_abort" => terminal_put_abort, PutTransferParams => Empty,
        "Between cores: give up a put; what came is removed. Also happens when its connection or terminal goes.",
        errors ["invalid_params", "unavailable", "needs_framed"];
    "machine.exec" => machine_exec, ExecParams => ExecResult,
        "Run one program here or on a machine (`on`) without a terminal; return its exit code and exactly what it wrote (base64). `argv` runs as given, `line` in that machine's shell. Everything it started ends with it: at its exit, at `timeout` (default 60 s), or when the caller goes away. A nonzero exit or a timeout is a result, not an error.",
        errors ["invalid_params", "spawn_failed", "machine_unknown", "unavailable", "needs_update", "denied"];
    "file.read" => file_read, FileReadParams => FileReadResult,
        "Read a text file here or on a machine (`on`): lines from `offset`, at most `limit` and 8 MB, and how many it has.",
        errors ["invalid_params", "not_found", "not_text", "io", "machine_unknown", "unavailable", "needs_update", "denied"];
    "file.write" => file_write, FileWriteParams => FileResult,
        "Write a file here or on a machine (`on`), making missing folders. Swapped in whole: a reader sees old or new, never half. An existing file keeps its mode; a symlink is followed.",
        errors ["invalid_params", "io", "machine_unknown", "unavailable", "needs_update", "denied"];
    "file.edit" => file_edit, FileEditParams => FileResult,
        "Edit a text file here or on a machine (`on`): each `old` must be found exactly once in the file as it was, edits must not overlap; all are made or none. Written like file.write.",
        errors ["invalid_params", "edit_failed", "not_found", "not_text", "io", "machine_unknown", "unavailable", "needs_update", "denied"];
    "doc.get" => doc_get, DocGetParams => DocGetResult,
        "Read an opaque JSON document and its version (zero when never written). Optional on selects another machine.",
        errors ["invalid_params", "machine_unknown", "unavailable", "needs_update", "denied"];
    "doc.set" => doc_set, DocSetParams => DocSetResult,
        "Write an opaque JSON document (at most 1 MiB) if its version still matches. Null deletes the value but retains its version. Persists atomically and emits a doc event.",
        errors ["invalid_params", "conflict", "internal", "machine_unknown", "unavailable", "needs_update", "denied"];
    "events.subscribe" => events_subscribe, SubscribeParams => SubscribeResult,
        "Snapshot of matching terminals, then every matching fact change in order (created, lost, restarted, keep, finished, removed, status, turn, title, labels, size, doc) as `event` notifications, `heartbeat` every 15 s, and `missed` + fresh snapshot for a subscriber that fell behind. Document-only subscriptions receive empty terminal snapshots.",
        errors ["not_found", "machine_unknown"];
    "machine.add" => machine_add, MachineAddParams => crate::machines::Machine,
        "Add another machine: dial it over ssh, check that hc answers there, and keep it under a name.",
        errors ["invalid_params", "name_taken", "already_added", "unreachable", "hc_missing", "incompatible", "denied"];
    "machine.list" => machine_list, Empty => MachineListResult,
        "The machines this core has added.",
        errors ["denied"];
    "machine.connect" => machine_connect, MachineParams => crate::remote::MachineView,
        "Dial a machine now instead of at its next retry (after a login), and report its line.",
        errors ["machine_unknown", "denied"];
    "machine.rename" => machine_rename, MachineRenameParams => crate::machines::Machine,
        "Give a machine a new name here. Only this core's name for it changes.",
        errors ["invalid_params", "name_taken", "machine_unknown", "denied"];
    "machine.rm" => machine_rm, MachineRmParams => RemoveResult,
        "Forget an SSH machine or revoke a network device (admins only). Its terminals keep running there.",
        errors ["machine_unknown", "invalid_params", "denied", "unavailable"];
    "machine.access" => machine_access, MachineAccessParams => NetworkAccessResult,
        "Update a network device's inbound/outbound scope, admin role, or expiry (admins only).",
        errors ["denied", "invalid_params", "unavailable", "internal"];
    "machine.block" => machine_block, MachineBlockParams => NetworkBlockResult,
        "Block or unblock a network device locally on this core.",
        errors ["denied", "invalid_params", "unavailable", "internal"];
    "workspace.create" => orchestration::workspace_create, WorkspaceCreateParams => WorkspaceCreateResult,
        "Create and provision a repository workspace (worktree) for a branch with optional checkout shaping and per-task run isolation; registers the repository on first use.",
        errors ["invalid_workspace_name", "repo_not_registered", "workspace_exists", "branch_held", "bare_repository", "worktree_root_unconfigured", "shared_root_unconfigured", "invalid_provisioning_path", "absolute_path_forbidden_in_repo_config", "unsupported_provisioning_config", "overlapping_provisioning_paths", "path_escape_refused", "copy_conflict", "forbidden_path_present", "per_task_output_conflict", "per_task_base_unprotected", "lockfile_drift", "deps_writeback_refused", "shared_link_conflict", "invalid_provisioning_source", "role_denied", "invalid_params", "unavailable", "internal"];
    "workspace.list" => orchestration::workspace_list, Empty => WorkspaceListResult,
        "List registered repositories and workspaces with their generations.",
        errors [];
    "workspace.preflight" => orchestration::workspace_preflight, WorkspacePreflightParams => PreflightResult,
        "Evaluate the six preflight items (including ignored-entry whitelist, preserved external links, authoritative occupancy, and advisory diagnostics) without mutating anything.",
        errors ["workspace_not_found", "recovery_required", "role_denied", "invalid_params", "unavailable", "internal"];
    "workspace.preflight_batch" => workspace_preflight_batch, WorkspacePreflightBatchParams => WorkspacePreflightBatchResult,
        "Evaluate worktree preflight snapshots in bulk without mutating anything; output preserves input order and fails atomically on any missing ID.",
        errors ["role_denied", "invalid_params", "unavailable", "internal"];
    "workspace.merge" => orchestration::workspace_merge, WorkspaceMergeParams => MergeResult,
        "Merge a workspace branch into the main checkout, serialized per repository; conflicts refuse and leave the checkout unchanged.",
        errors ["workspace_not_found", "merge_target_mismatch", "merge_conflict", "role_denied", "invalid_params", "internal"];
    "workspace.remove" => orchestration::workspace_remove, WorkspaceRemoveParams => WorkspaceView,
        "Remove a workspace via `git worktree remove` after a passing preflight in the same call, preserving shared roots and external per-task outputs by default.",
        errors ["workspace_not_found", "workspace_dirty", "undeclared_ignored_present", "managed_link_target_invalid", "ignored_inspection_failed", "workspace_unmerged", "workspace_locked", "workspace_occupied", "recovery_required", "role_denied", "invalid_params", "unavailable", "internal"];
    "run.delegate" => orchestration::run_delegate, DelegateParams => DelegateResult,
        "Delegate one OpenSpec leaf or a direct task: input validation, admission, workspace, terminal start with its capability token in the environment, then Admitted to Provisioned to Executing.",
        errors ["role_denied", "invalid_params", "desktop_space_unavailable", "unavailable", "repo_not_registered", "leaf_held", "internal"];
    "batch.dispatch" => batch_dispatch, BatchDispatchParams => BatchDispatchResult,
        "Dispatch a batch of explicitly selected OpenSpec or direct tasks: read-only preparation, server fingerprint, single-snapshot admission, then per-item terminal start with isolated failures and idempotent replay.",
        errors ["role_denied", "batch_refused", "idempotency_conflict", "startup_reconcile_pending", "invalid_params", "unavailable", "internal"];
    "run.list" => orchestration::run_list, RunListParams => RunListResult,
        "List run records, optionally filtered by state or run id.",
        errors ["invalid_params", "internal"];
    "run.get" => orchestration::run_get, RunGetParams => RunView,
        "Read one run record by id and attempt.",
        errors ["not_found", "invalid_params", "internal"];
    "run.get_batch" => run_get_batch, RunGetBatchParams => RunGetBatchResult,
        "Read run records in input order with a minimal default payload and optional full views; any missing ID fails the whole batch.",
        errors ["not_found", "invalid_params", "internal"];
    "run.read" => orchestration::run_read, RunReadParams => ReadResult,
        "Read the original live local terminal bound to a run attempt.",
        errors ["denied", "not_found", "run_unbound", "run_not_executing", "binding_lost", "invalid_params", "internal"];
    "run.read_batch" => run_read_batch, RunReadBatchParams => RunReadBatchResult,
        "Read terminal tails for multiple run IDs in input order with an independent byte limit and truncation flag for each item.",
        errors ["not_found", "invalid_params", "internal"];
    "run.send" => orchestration::run_send, RunSendParams => SendResult,
        "As coordinator, send text to the original live local terminal bound to a run attempt.",
        errors ["denied", "role_denied", "not_found", "run_unbound", "run_not_executing", "binding_lost", "blocked", "status_mismatch", "cancelled", "unavailable", "invalid_params", "config", "internal"];
    "run.wait" => orchestration::run_wait, RunWaitParams => RunWaitResult,
        "Wait until a run reaches a terminal or parked state; a timeout is a check-in, not an error.",
        errors ["not_found", "invalid_params", "internal"];
    "run.kill" => orchestration::run_kill, RunIdParams => RunView,
        "Kill the terminal bound to a run; its exit arrives through the finish observation.",
        errors ["not_found", "role_denied", "invalid_params", "unavailable", "internal"];
    "run.report" => orchestration::run_report, RunReportParams => RunView,
        "Record a report disposition for one attempt; recording verifies nothing.",
        errors ["not_found", "report_not_disposed", "role_denied", "invalid_params", "internal"];
    "run.recover" => orchestration::run_recover, RunRecoverParams => RecoverResult,
        "Classify every execution record (intact, orphaned, unknown, missing, deferred); apply acts per class, dry-run only plans.",
        errors ["role_denied", "invalid_params", "internal"];
    "graph.list" => graph_list_batch, GraphListBatchParams => GraphListResult,
        "Read one or more changes' readiness and conflict summaries; a single change returns one object, multiple changes return an array, and --full expands leaf write domains, resources, and conflict holders.",
        errors ["startup_reconcile_pending", "invalid_params", "unavailable", "internal"];
    "batch.get" => batch_get, BatchGetParams => BatchGetResult,
        "Read one or more persisted batch audit records by request_id in input order; missing or cross-core IDs fail the whole batch.",
        errors ["not_found", "invalid_params", "internal"];
    "swarm.join" => orchestration::swarm_join, SwarmJoinParams => SwarmMemberResult,
        "Register or re-register a board member. killed is terminal and cannot rejoin. Requires coordinator credentials.",
        errors ["role_denied", "invalid_board", "invalid_member_name", "invalid_member", "member_killed", "unavailable", "internal"];
    "swarm.roster" => orchestration::swarm_roster, SwarmRosterParams => SwarmRosterResult,
        "Read one board's roster; probe observes terminal liveness without rewriting the roster.",
        errors ["invalid_board", "unavailable", "internal"];
    "swarm.state" => orchestration::swarm_state, SwarmStateParams => SwarmMemberResult,
        "Transition one member state; killed is terminal. Requires coordinator credentials.",
        errors ["role_denied", "invalid_board", "invalid_member_name", "invalid_member", "member_not_found", "member_killed", "unavailable", "internal"];
    "swarm.post" => orchestration::swarm_post, SwarmPostParams => SwarmWakeResult,
        "Append one message then wake its @name/@all targets; persisted stays true when an explicit target is unreachable (needs_authority).",
        errors ["role_denied", "invalid_board", "invalid_member_name", "invalid_member", "invalid_message", "invalid_params", "unavailable", "internal"];
    "swarm.wait" => orchestration::swarm_wait, SwarmWaitParams => SwarmWaitResult,
        "Wait without polling on ordered-writer commit events. Capture the commit cursor before reading and flush before exposing messages; timeout reports timed_out.",
        errors ["invalid_board", "invalid_member_name", "member_not_found", "member_killed", "invalid_params", "unavailable", "internal"];
    "swarm.monitor" => orchestration::swarm_monitor, SwarmMonitorParams => SwarmMonitorResult,
        "One-shot stateless stall inspection; strictly read-only unless --wake appends one reminder for one suggested target (coordinator only).",
        errors ["role_denied", "invalid_board", "invalid_params", "unavailable", "internal"];
    "authority.list" => orchestration::authority_list, AuthorityListParams => AuthorityListResult,
        "List persisted authority grants and optionally compute an effective permission snapshot for a principal.",
        errors ["invalid_params", "internal"];
    "authority.issue" => orchestration::authority_issue, AuthorityIssueParams => AuthorityIssueResult,
        "Insert a root grant or issue a strictly attenuated derived grant. Requires coordinator credentials.",
        errors ["role_denied", "attenuation_violation", "invalid_params", "internal"];
    "authority.revoke" => orchestration::authority_revoke, AuthorityRevokeParams => AuthorityRevokeResult,
        "Cascade-revoke a grant tree and record uncertain in-flight effects. Requires coordinator credentials.",
        errors ["role_denied", "invalid_params", "internal"];
    "authority.evaluate" => orchestration::authority_evaluate, AuthorityEvaluateParams => AuthorityEvaluateResult,
        "Evaluate an action through grant-only gates, consuming a one-time grant or parking with needs_authority. Requires coordinator credentials.",
        errors ["role_denied", "needs_authority", "permission_denied", "invalid_params", "internal"];
    "authority.approve" => orchestration::authority_approve, AuthorityApproveParams => AuthorityApproveResult,
        "Approve a pending needs_authority request with digest verification, issuing a single-use grant. Requires coordinator credentials.",
        errors ["role_denied", "permission_denied", "invalid_params", "internal"];
    "authority.role_switch" => orchestration::authority_role_switch, AuthorityRoleSwitchParams => AuthorityRoleSwitchResult,
        "Atomically revoke old role grants and issue a new role grant from the four-source template resolver. Requires coordinator credentials.",
        errors ["role_denied", "attenuation_violation", "permission_denied", "invalid_params", "internal"];
    "authority.snapshot" => orchestration::authority_snapshot, AuthoritySnapshotParams => AuthoritySnapshotResult,
        "Compute a read-only EffectivePermissionSnapshot for a principal.",
        errors ["invalid_params", "internal"];
    "decision.tree_put" => orchestration::decision_tree_put, DecisionTreePutParams => DecisionTreePutResult,
        "Register a static DecisionTree after the four validation rules (acyclic, max_depth <= 3, no dangling references, leaf action whitelist). Requires coordinator credentials.",
        errors ["role_denied", "decision_tree_cycle", "decision_tree_depth_exceeded", "decision_tree_dangling_ref", "decision_tree_invalid_definition", "decision_tree_invalid_action", "invalid_params", "internal"];
    "decision.start" => orchestration::decision_start, DecisionStartParams => DecisionAnswerResult,
        "Start a DecisionCursor on an Active node and suspend it to Waiting(decision_pending); returns the one-line pending_hint. Requires coordinator credentials.",
        errors ["role_denied", "not_found", "invalid_params", "invalid_transition", "recovery_required", "internal"];
    "decision.answer" => orchestration::decision_answer, DecisionAnswerParams => DecisionAnswerResult,
        "Answer the current question with a declared slug: advance the cursor or execute the leaf exit (continue, replan, cancel, escalate). Requires coordinator credentials.",
        errors ["role_denied", "not_found", "unknown_decision_option", "decision_cursor_expired", "invalid_params", "invalid_transition", "recovery_required", "internal"];
    "decision.escalate" => orchestration::decision_escalate, DecisionEscalateParams => DecisionStatusResult,
        "Hand the unresolved cursor to Waiting(needs_authority, Principal), keeping tree_id and chosen_path in return_point. Requires coordinator credentials.",
        errors ["role_denied", "not_found", "invalid_params", "recovery_required", "internal"];
    "decision.tick" => orchestration::decision_tick, DecisionTickParams => DecisionTickResult,
        "Converge every cursor whose expires_at has passed to its timeout_action (default escalate) in node order. Requires coordinator credentials.",
        errors ["role_denied", "recovery_required", "internal"];
    "decision.status" => orchestration::decision_status, DecisionStatusParams => DecisionStatusResult,
        "Return the node's cursor and the single-line pending_hint, or neither once the cursor has converged.",
        errors ["not_found", "recovery_required", "internal"];
    "group.create" => orchestration::group_create, GroupCreateParams => GroupView,
        "Create a mode-bound Group; claim_board and best_of_n require an objective acceptance_gate. Requires coordinator credentials.",
        errors ["role_denied", "owner_required", "acceptance_required", "invalid_transition", "internal"];
    "group.claim" => orchestration::group_claim, GroupClaimParams => GroupClaimResult,
        "Claim a Ready claim_board leaf after affinity and permission checks via atomic Admission CAS. Requires coordinator credentials.",
        errors ["role_denied", "not_found", "affinity_mismatch", "acceptance_required", "reservation_conflict", "revision_conflict", "invalid_transition", "internal"];
    "handoff.request" => orchestration::handoff_request, HandoffRequestParams => crate::orchestration::core_store::HandoffTransaction,
        "Request an exclusive agent handoff, persist it, then stop the source terminal if it is live. Requires coordinator credentials.",
        errors ["role_denied", "permission_denied", "not_found", "invalid_params", "revision_conflict", "reservation_conflict", "invalid_transition", "internal"];
    "handoff.get" => orchestration::handoff_get, HandoffGetParams => crate::orchestration::core_store::HandoffTransaction,
        "Read one persisted handoff transaction and its audit record.",
        errors ["not_found"];
    "handoff.list" => orchestration::handoff_list, Empty => HandoffListResult,
        "List persisted handoff transactions.",
        errors [];
    "handoff.launch" => orchestration::handoff_launch, HandoffLaunchParams => crate::orchestration::core_store::HandoffTransaction,
        "Admit an exited handoff's target, persist a reserved terminal launch intent, then start the successor. Requires coordinator credentials.",
        errors ["role_denied", "permission_denied", "not_found", "invalid_params", "revision_conflict", "reservation_conflict", "invalid_transition", "spawn_failed", "spawn_ambiguous", "internal"];
    "handoff.cancel" => orchestration::handoff_cancel, HandoffCancelParams => crate::orchestration::core_store::HandoffTransaction,
        "Cancel a requested handoff before source exit or release. Requires coordinator credentials.",
        errors ["role_denied", "not_found", "invalid_transition", "internal"];
    "rpc.discover" => rpc_discover, Empty => serde_json::Value,
        "The whole API as an OpenRPC document: every method with its params, result and errors in JSON Schema.",
        errors [];
}

fn version() -> String {
    env!("CARGO_PKG_VERSION").into()
}

fn resolve(core: &Core, address: &str) -> Result<u32, RpcError> {
    let local = crate::addr::local(address, &core.info.id, &core.info.name)?;
    core.lock().reg.resolve(local)
}

fn record(core: &Core, id: u32) -> Result<Terminal, RpcError> {
    core.lock().reg.terminals.get(&id).cloned().ok_or_else(|| {
        RpcError::new("not_found", format!("{} was removed", crate::terminals::address(id)), "see `hc ls --all`")
    })
}

async fn hello(core: Ctx<'_>, p: HelloParams) -> Result<HelloResult, RpcError> {
    if let Some(g) = p.generation.filter(|g| *g != GENERATION) {
        return Err(RpcError::new(
            "unsupported_generation",
            format!("protocol generation {g} not supported"),
            format!("this core speaks generation {GENERATION}"),
        ));
    }
    let (keeps_running_after_logout, logout_linger_user) = crate::platform::logout_linger();
    Ok(HelloResult {
        generation: GENERATION,
        version: version(),
        core: core.info.clone(),
        framed: p.framed,
        methods: METHOD_NAMES.iter().map(|m| m.to_string()).collect(),
        features: FEATURES.iter().map(|m| m.to_string()).collect(),
        login_session: core.login_session,
        keeps_running_after_logout,
        logout_linger_user,
    })
}

async fn server_status(core: Ctx<'_>, _: Empty) -> Result<StatusResult, RpcError> {
    let (keeps_running_after_logout, logout_linger_user) = crate::platform::logout_linger();
    let st = core.lock();
    let live = st.reg.terminals.values().filter(|t| t.is_live()).count();
    let holders: Vec<HolderInfo> = st
        .holders
        .iter()
        .map(|l| HolderInfo {
            pid: l.pid,
            instance: l.instance.clone(),
            current: l.current,
            terminals: st
                .reg
                .terminals
                .values()
                .filter(|t| t.is_live() && t.holder.as_ref() == Some(&l.instance))
                .count(),
        })
        .collect();
    Ok(StatusResult {
        core: core.info.clone(),
        version: version(),
        pid: std::process::id(),
        uptime_ms: core.started.elapsed().as_millis() as u64,
        holder: holders.iter().find(|h| h.current).cloned(),
        holders,
        live,
        finished: st.reg.terminals.len() - live,
        installed_by: crate::client::installed_by().map(String::from),
        keeps_running_after_logout,
        logout_linger_user,
        torcho_active_runs: Some(
            st.orchestration.core.runs().values().filter(|r| !st.orchestration.core.run_state(r).is_terminal()).count(),
        ),
        torcho_parked_runs: Some(
            st.orchestration
                .core
                .runs()
                .values()
                .filter(|r| st.orchestration.core.run_state(r) == crate::orchestration::core_sm::NodeState::Waiting)
                .count(),
        ),
        torcho_startup_reconciled: Some(core.startup_reconciled()),
        torcho_startup_error: st.orchestration.startup_error().map(str::to_string),
        torcho_unreadable_tables: st.orchestration.unreadable_tables(),
        torcho_pending_handover: Some(
            st.orchestration
                .core
                .runs()
                .values()
                .filter(|r| {
                    crate::orchestration::run::is_pending_handover(
                        r,
                        st.orchestration.core.run_state(r),
                        &st.orchestration.workspaces,
                    )
                })
                .count(),
        ),
    })
}

async fn server_stop(core: Ctx<'_>, _: Empty) -> Result<StopResult, RpcError> {
    if core.restart.load(std::sync::atomic::Ordering::SeqCst) {
        return Err(RpcError::new("unavailable", "the core is restarting", "run it again once it has restarted"));
    }
    crate::restart::discard(&core.paths);
    if let Err(e) = core.shutdown().await {
        let _ = writeln!(io::stderr(), "core: shutdown registry flush failed: {}", e.message);
    }
    Ok(StopResult { stopped: true })
}

async fn server_restart(core: Ctx<'_>, p: RestartParams) -> Result<StopResult, RpcError> {
    crate::restart::prepare(core, p.environment).map_err(|e| {
        if e.kind() == std::io::ErrorKind::InvalidInput {
            RpcError::invalid_params(e.to_string())
        } else {
            RpcError::internal(e.to_string())
        }
    })?;
    Ok(StopResult { stopped: true })
}

async fn templates_list(core: Ctx<'_>, _: Empty) -> Result<TemplatesResult, RpcError> {
    Ok(TemplatesResult { templates: crate::templates::list(&core.paths) })
}

async fn terminal_list(core: Ctx<'_>, p: ListParams) -> Result<ListResult, RpcError> {
    // Asked from another machine: only ours. Two machines that added each
    // other would otherwise ask each other back until the timeout.
    let afar = from_afar(core);
    let (mut terminals, mut hidden_finished, machines) = {
        let mut st = core.lock();
        core.prune(&mut st);
        let matching: Vec<&Terminal> = st
            .reg
            .terminals
            .values()
            .filter(|t| p.labels.iter().all(|Label(k, v)| t.labels.get(k) == Some(v)))
            .collect();
        let hidden = if p.all { 0 } else { matching.iter().filter(|t| !t.is_live()).count() };
        let terminals: Vec<serde_json::Value> =
            matching.into_iter().filter(|t| p.all || t.is_live()).cloned().map(|t| json!(Public(t))).collect();
        let machines = if afar || p.on.is_some() { Vec::new() } else { st.machines.clone() };
        (terminals, hidden, machines)
    };
    // Each machine at once, each given a moment: a slow one never holds up the list.
    let asks: Vec<_> = machines
        .iter()
        .map(|m| {
            let (core, m, params) = (core.core.clone(), m.clone(), serde_json::to_value(&p).unwrap_or_default());
            tokio::spawn(async move {
                let ask = crate::remote::forward(&core, &m, "terminal.list", params);
                tokio::time::timeout(Duration::from_secs(3), ask).await.ok().and_then(Result::ok)
            })
        })
        .collect();
    for ask in asks {
        if let Ok(Some(r)) = ask.await {
            terminals.extend(r["terminals"].as_array().cloned().unwrap_or_default());
            hidden_finished += r["hidden_finished"].as_u64().unwrap_or(0) as usize;
        }
    }
    let machines = {
        let st = core.lock();
        machines.iter().map(|m| crate::remote::view(&st, m)).collect()
    };
    core.flush_observed().await?;
    Ok(ListResult { terminals, hidden_finished, machines })
}

async fn terminal_get(core: Ctx<'_>, p: TerminalParams) -> Result<Public, RpcError> {
    let id = resolve(core, &p.terminal)?;
    core.saw(p.caller.as_deref(), id);
    let result = record(core, id).map(Public);
    core.flush_observed().await?;
    result
}

/// The kill and rm guard (I28): a terminal bound to an active run is refused
/// without `force`, naming the run and the command that owns the lifecycle.
/// The guard reads orchestration state and writes none of it; a forced call
/// proceeds on the shipped path, and the park arrives through the finish
/// observation the daemon already performs.
fn guard_run_bound(core: &Core, id: u32, force: bool, action: &str) -> Result<(), RpcError> {
    if force {
        return Ok(());
    }
    let address = crate::terminals::address(id);
    let bound = {
        let st = core.lock();
        crate::orchestration::roles::active_run_for_terminal(&st.orchestration.core, &address)
    };
    let Some((run_id, attempt)) = bound else { return Ok(()) };
    let (verb, why) = if action == "rm" {
        ("torcho ls", "removing it would forget a run whose lifecycle is still open")
    } else {
        ("torcho kill", "killing it would leave the run with an unknown exit fact")
    };
    Err(RpcError::new(
        "run_bound",
        format!("{address} is bound to active run {run_id} attempt {attempt}; {why}"),
        format!("use `{verb} {run_id}` for the run's lifecycle, or repeat with --force to proceed anyway"),
    ))
}

async fn terminal_kill(core: Ctx<'_>, p: TerminalForceParams) -> Result<Public, RpcError> {
    let id = resolve(core, &p.terminal)?;
    guard_run_bound(core, id, p.force, "kill")?;
    if core.lock().reg.terminals.get(&id).is_some_and(|t| t.is_live()) {
        core.lock().killing.insert(id);
        core.kill(&[id]).await;
    }
    core.saw(p.caller.as_deref(), id); // covers the exit it caused
    let result = record(core, id).map(Public);
    core.flush_saved().await?;
    result
}

async fn terminal_rm(core: Ctx<'_>, p: TerminalForceParams) -> Result<RemoveResult, RpcError> {
    let id = resolve(core, &p.terminal)?;
    guard_run_bound(core, id, p.force, "rm")?;
    {
        let mut st = core.lock();
        if st.reg.terminals.get(&id).is_some_and(|t| t.is_live()) {
            return Err(RpcError::new(
                "live",
                format!("{} is still running", crate::terminals::address(id)),
                format!("kill it first: hc kill {}", crate::terminals::address(id)),
            ));
        }
        core.remove(&mut st, id);
    }
    core.flush_saved().await?;
    Ok(RemoveResult { removed: crate::terminals::address(id) })
}

async fn terminal_keep(core: Ctx<'_>, p: KeepParams) -> Result<Public, RpcError> {
    let id = resolve(core, &p.terminal)?;
    {
        let mut st = core.lock();
        let t = st.reg.terminals.get_mut(&id).expect("resolved");
        if !t.is_live() {
            return Err(RpcError::invalid_params("only live terminals can be kept"));
        }
        t.keep = p.keep;
        let lost = (!p.keep && t.holder.is_none()).then(|| t.reason.clone().unwrap_or_else(|| "holder_lost".into()));
        core.emit(&mut st, "keep", id, json!({"keep": p.keep}));
        if let Some(reason) = lost {
            core.record_finish(&mut st, id, proto::Exit { code: None, signal: None }, &reason);
            core.changed.notify_waiters();
        }
        core.save(&st);
    }
    let result = record(core, id).map(Public);
    core.flush_saved().await?;
    result
}

async fn terminal_label(core: Ctx<'_>, p: LabelParams) -> Result<Public, RpcError> {
    let id = resolve(core, &p.terminal)?;
    {
        let mut st = core.lock();
        let was = st.reg.terminals.get(&id).cloned();
        st.reg.label(id, &labels(&p.labels))?;
        core.save(&st);
        let labels = serde_json::to_value(&st.reg.terminals[&id].labels).unwrap_or_default();
        core.emit_from(&mut st, "labels", id, json!({"labels": labels}), was.as_ref());
    }
    let result = record(core, id).map(Public);
    core.flush_saved().await?;
    result
}

async fn terminal_attach(core: Ctx<'_>, p: AttachParams) -> Result<AttachResult, RpcError> {
    let Some(conn) = core.conn else {
        return Err(RpcError::new(
            "needs_framed",
            "attach needs a framed connection",
            "send hello with framed: true first, or use `hc attach`",
        ));
    };
    let id = resolve(core, &p.terminal)?;
    if p.caller.as_deref().and_then(crate::terminals::parse_id) == Some(id) {
        return Err(RpcError::new(
            "refused",
            format!(
                "{} is the terminal you are in: attached to itself, it would show its own output forever",
                crate::terminals::address(id)
            ),
            "attach from another terminal",
        ));
    }
    let req = crate::viewers::AttachRequest {
        observe: p.observe,
        resize_notifications: p.resize_notifications,
        size_control: p.size_control,
        history: p.history,
        size: (p.cols, p.rows),
        display: p.display,
        resumed: p.resumed,
    };
    let channel = core.attach(conn, id, req)?;
    Ok(AttachResult {
        channel,
        terminal: Public(record(core, id)?),
        resize_notifications: p.observe && p.resize_notifications && !p.size_control,
        size_control: p.size_control,
        automatic_input: true,
    })
}

async fn machine_exec(core: Ctx<'_>, p: ExecParams) -> Result<ExecResult, RpcError> {
    crate::exec::run(core, p, from_afar(core)).await
}

fn from_afar(core: Ctx<'_>) -> bool {
    core.conn.is_some_and(|conn| conn.network || crate::remote::is_peer(core, conn))
}

async fn file_read(core: Ctx<'_>, p: FileReadParams) -> Result<FileReadResult, RpcError> {
    let afar = from_afar(core);
    blocking(move || crate::files::read(p, afar)).await
}

async fn file_write(core: Ctx<'_>, p: FileWriteParams) -> Result<FileResult, RpcError> {
    let afar = from_afar(core);
    blocking(move || crate::files::write(p, afar)).await
}

async fn file_edit(core: Ctx<'_>, p: FileEditParams) -> Result<FileResult, RpcError> {
    let afar = from_afar(core);
    blocking(move || crate::files::edit(p, afar)).await
}

async fn blocking<T: Send + 'static>(f: impl FnOnce() -> Result<T, RpcError> + Send + 'static) -> Result<T, RpcError> {
    tokio::task::spawn_blocking(f).await.map_err(|e| RpcError::internal(e.to_string()))?
}

async fn terminal_keys(core: Ctx<'_>, p: KeysParams) -> Result<KeysResult, RpcError> {
    let id = resolve(core, &p.terminal)?;
    let (status, turn) = core.keys(id, &p.keys).await?;
    core.saw(p.caller.as_deref(), id);
    core.flush_observed().await?;
    Ok(KeysResult { status, turn })
}

async fn terminal_interrupt(core: Ctx<'_>, p: InterruptParams) -> Result<InterruptResult, RpcError> {
    use crate::input::Interrupted;
    let timeout = seconds(p.timeout)?.unwrap_or(Duration::from_secs(10));
    let id = resolve(core, &p.terminal)?;
    let (outcome, key) = core.interrupt(id, timeout).await?;
    let outcome = match outcome {
        Interrupted::Stopped => "stopped",
        Interrupted::Exited => "exited",
        Interrupted::StillWorking => "still_working",
        Interrupted::Unknown => "unknown",
    };
    core.flush_observed().await?;
    Ok(InterruptResult { outcome: outcome.into(), key })
}

async fn events_subscribe(core: Ctx<'_>, p: SubscribeParams) -> Result<SubscribeResult, RpcError> {
    use crate::events::{Filter, Sink};
    // A terminal on a machine is named as it is here; one here, by its id.
    let address = |t: &str| match t.split_once('/').filter(|(m, _)| core.lock().machines.iter().any(|x| x.name == *m)) {
        Some(_) => Ok(t.to_string()),
        None => resolve(core, t).map(crate::terminals::address),
    };
    let terminal = p.terminal.as_deref().map(address).transpose()?;
    let children_of = p.children_of.as_deref().map(address).transpose()?;
    let filter = Filter { terminal, children_of, labels: labels(&p.labels), docs: p.docs, here_only: from_afar(core) };
    let (sink, channel) = match (core.conn, core.plain) {
        (Some(conn), _) => {
            let channel = conn.new_channel();
            conn.with(|out| out.open(channel));
            (Sink::Framed { conn: conn.clone(), channel }, Some(channel))
        }
        (None, Some(slot)) => {
            let (tx, rx) = tokio::sync::mpsc::channel(crate::events::PLAIN_QUEUE);
            let behind = Arc::new(std::sync::atomic::AtomicBool::new(false));
            *slot.lock().unwrap_or_else(|p| p.into_inner()) =
                Some(PlainSub { rx, behind: behind.clone(), filter: filter.clone() });
            (Sink::Plain { tx, behind }, None)
        }
        (None, None) => return Err(RpcError::internal("no connection to deliver events on")),
    };
    let (seq, terminals) = {
        let mut st = core.lock();
        let terminals = core.matching(&st, &filter);
        core.subscribe(&mut st, filter, sink);
        (st.events.seq, terminals)
    };
    if let (Some(channel), Some(conn)) = (channel, core.conn)
        && !conn.network
    {
        crate::server::heartbeat(core.core.clone(), conn.clone(), channel);
    }
    Ok(SubscribeResult { seq, terminals, channel })
}

/// A machine name that is free: valid, not another machine's, not this core's own.
fn free_name(core: &Core, st: &crate::runtime::State, name: &str) -> Result<(), RpcError> {
    crate::addr::check_name(name)?;
    if name == core.info.name || name == core.info.id || st.machines.iter().any(|m| m.name == name) {
        return Err(RpcError::new(
            "name_taken",
            format!("{name:?} is already a machine here"),
            "pick another with --name",
        ));
    }
    Ok(())
}

async fn machine_add(core: Ctx<'_>, p: MachineAddParams) -> Result<crate::machines::Machine, RpcError> {
    let (target, via) = match (p.target, p.via) {
        (Some(target), None) => (crate::machines::ssh_target(target), false),
        (None, Some(command)) => (command, true),
        _ => return Err(RpcError::invalid_params("give either target or via")),
    };
    let to = crate::machines::Reach { target: &target, via };
    crate::machines::check_target(to)?;
    if let Some(session) = &p.session {
        crate::addr::check_name(session)?;
    }
    let name = |st: &crate::runtime::State| match &p.name {
        Some(name) => free_name(core, st, name).map(|_| name.clone()),
        None => (!via)
            .then(|| crate::machines::default_name(&target, |name| free_name(core, st, name).is_err()))
            .flatten()
            .ok_or_else(|| {
                RpcError::invalid_params(format!("can't make a name from {target:?}")).with_hint("give one with --name")
            }),
    };
    name(&core.lock())?;
    let hello = crate::machines::hello(&core.paths, to, p.session.as_deref()).await?;
    let text = |k: &str| hello["core"][k].as_str().unwrap_or_default().to_string();
    let id = text("id");
    if core.network().is_some_and(|net| net.has_core(&id)) {
        return Err(RpcError::new("already_added", "that core already belongs to this network", "hc machine ls"));
    }
    let mut st = core.lock();
    let machine = crate::machines::Machine {
        name: name(&st)?,
        target,
        via,
        temporary: p.temporary,
        session: p.session,
        id,
        host: text("name"),
        version: hello["version"].as_str().unwrap_or_default().into(),
        keeps_running_after_logout: hello["keeps_running_after_logout"].as_bool(),
        logout_linger_user: hello["logout_linger_user"].as_str().map(String::from),
    };
    if machine.id == core.info.id {
        return Err(RpcError::invalid_params(format!("{} is this core", machine.target))
            .with_hint("add another machine, or another --session"));
    }
    if let Some(m) = st.machines.iter().find(|m| m.id == machine.id) {
        // Reached another way yet the same core: a copy of that machine's disk
        // whose system kept its machine id (some container images).
        if (m.target.as_str(), m.via) != (machine.target.as_str(), machine.via) {
            return Err(RpcError::new(
                "already_added",
                format!("{} answers as {}'s core: it looks like a copy of {}", machine.target, m.name, m.name),
                "on the copy, stop hc and delete its core.json in hc's state folder, then add it again",
            ));
        }
        return Err(RpcError::new(
            "already_added",
            format!("that core is already added as {}", m.name),
            format!("rename it: hc machine rename {} <name>", m.name),
        ));
    }
    st.machines.push(machine.clone());
    crate::machines::save(&core.paths.state, &st.machines);
    drop(st);
    crate::remote::keep_up(core.core, machine.id.clone());
    if let Some(net) = core.network() {
        net.sync_machines(core.core);
    }
    Ok(machine)
}

fn batch_run_role_from_capability(
    st: &crate::runtime::State,
    token: Option<&str>,
    generation: Option<u64>,
) -> Result<Option<crate::orchestration::roles::Role>, RpcError> {
    let Some(token) = token else { return Ok(None) };
    st.orchestration
        .core
        .runs()
        .values()
        .find(|record| {
            !st.orchestration.core.run_state(record).is_terminal()
                && crate::orchestration::identity::owns(record, Some(token), generation)
        })
        .map(crate::orchestration::roles::recorded_role)
        .transpose()
}

fn batch_run_work_role_from_capability(
    st: &crate::runtime::State,
    token: Option<&str>,
    generation: Option<u64>,
) -> Result<Option<crate::orchestration::roles::WorkRole>, RpcError> {
    let Some(token) = token else { return Ok(None) };
    st.orchestration
        .core
        .runs()
        .values()
        .find(|record| {
            !st.orchestration.core.run_state(record).is_terminal()
                && crate::orchestration::identity::owns(record, Some(token), generation)
        })
        .map(crate::orchestration::roles::recorded_work_role)
        .transpose()
}

fn batch_gate(
    core: &Core,
    coordinator_token: Option<&str>,
    run_capability: Option<&str>,
    run_generation: Option<u64>,
    caller: Option<&str>,
    operation: crate::orchestration::roles::Operation,
) -> Result<Option<crate::orchestration::roles::Role>, RpcError> {
    let (bound_role, suppressed) = {
        let st = core.lock();
        let bound = batch_run_role_from_capability(&st, run_capability, run_generation)?;
        let suppressed = bound.is_none()
            && caller.is_some_and(|caller| {
                crate::orchestration::roles::active_run_for_terminal(&st.orchestration.core, caller).is_some()
            });
        (bound, suppressed)
    };
    let (coordinator_authorized, effective_role) = if let Some(role) = bound_role {
        (false, Some(role))
    } else if suppressed {
        (false, Some(crate::orchestration::roles::Role::Worker))
    } else if crate::orchestration::identity::coordinator(core, coordinator_token) {
        (true, None)
    } else {
        (false, Some(crate::orchestration::roles::Role::Worker))
    };
    crate::orchestration::roles::decide_with_credential(coordinator_authorized, effective_role, operation)?;
    Ok(effective_role)
}

async fn run_get_batch(core: Ctx<'_>, p: RunGetBatchParams) -> Result<RunGetBatchResult, RpcError> {
    let result = orchestration::batch_read::run_get_batch_from_core(core, &p.ids, p.full)?;
    Ok(RunGetBatchResult { items: result.items })
}

async fn run_read_batch(core: Ctx<'_>, p: RunReadBatchParams) -> Result<RunReadBatchResult, RpcError> {
    let requests: Vec<orchestration::batch_read::ReadRequest> = p
        .requests
        .into_iter()
        .map(|request| orchestration::batch_read::ReadRequest { id: request.id, max_bytes: request.max_bytes })
        .collect();
    let result = orchestration::batch_read::run_read_batch_from_core(core, &requests)?;
    Ok(RunReadBatchResult { items: result.items })
}

async fn batch_get(core: Ctx<'_>, p: BatchGetParams) -> Result<BatchGetResult, RpcError> {
    let store_id = p.store_id.as_deref().unwrap_or("default");
    let result = orchestration::batch_read::batch_get_from_core(core, store_id, &p.ids)?;
    Ok(BatchGetResult { items: result.items })
}

async fn graph_list_batch(core: Ctx<'_>, p: GraphListBatchParams) -> Result<GraphListResult, RpcError> {
    let mut changes = Vec::new();
    if let Some(change) = p.change {
        changes.push(change);
    }
    changes.extend(p.changes);
    if changes.is_empty() {
        return Err(RpcError::invalid_params("graph.list requires at least one change"));
    }
    let single = changes.len() == 1;
    let mut items = orchestration::batch_read::graph_list_from_core(core, &p.checkout, &changes, p.full).await?.items;
    if single { Ok(GraphListResult::One(items.remove(0))) } else { Ok(GraphListResult::Many(items)) }
}

async fn workspace_preflight_batch(
    core: Ctx<'_>,
    p: WorkspacePreflightBatchParams,
) -> Result<WorkspacePreflightBatchResult, RpcError> {
    batch_gate(
        core.core,
        p.coordinator_token.as_deref(),
        p.run_capability.as_deref(),
        p.run_generation,
        p.caller.as_deref(),
        crate::orchestration::roles::Operation::WorkspacePreflight,
    )?;
    let result = orchestration::batch_read::workspace_preflight_batch_from_core(core, &p.worktree_uuids)?;
    Ok(WorkspacePreflightBatchResult { items: result.items })
}

fn batch_dispatch_scope(
    scope: BatchDispatchScopeParams,
) -> Result<crate::orchestration::dispatch_scope::DispatchScope, RpcError> {
    use crate::orchestration::dispatch_scope::{DispatchScopeRequest, ScopeEdge};
    let edges = scope
        .edges
        .into_iter()
        .map(|edge| {
            let from = serde_json::from_value(edge.from)
                .map_err(|error| RpcError::invalid_params(format!("invalid scope edge from: {error}")))?;
            let to = serde_json::from_value(edge.to)
                .map_err(|error| RpcError::invalid_params(format!("invalid scope edge to: {error}")))?;
            Ok(ScopeEdge { from, to })
        })
        .collect::<Result<Vec<_>, RpcError>>()?;
    crate::orchestration::dispatch_scope::parse(DispatchScopeRequest {
        change: scope.change,
        leaf_id: scope.leaf_id,
        direct: scope.direct,
        task_id: scope.task_id,
        title: scope.title,
        claim: scope.claim,
        dependencies: scope.dependencies,
        task_set: scope.task_set,
        edges,
        topology: scope.topology,
    })
}

fn batch_view(st: &crate::runtime::State, record: &crate::orchestration::batch::BatchRecord) -> BatchView {
    let state = st.orchestration.core.state();
    BatchView {
        request_id: record.request_id().to_string(),
        batch_id: record.batch_id.clone(),
        status: record.status,
        fingerprint: record.content_fingerprint().to_string(),
        source_sha256: record.source_sha256.clone(),
        items: record
            .items
            .iter()
            .map(|item| BatchItemView {
                run_uuid: item
                    .node_uuid
                    .as_deref()
                    .and_then(|node| {
                        state.runs.values().filter(|run| run.node_uuid == node).max_by_key(|run| run.attempt)
                    })
                    .map(|run| run.run_id.clone()),
                task: item.task.clone(),
                target: item.target.clone(),
                node_uuid: item.node_uuid.clone(),
                agent_uuid: item.agent_uuid.clone(),
                node_handle: item
                    .node_uuid
                    .as_deref()
                    .and_then(|id| state.nodes.get(id))
                    .map(|node| node.handle.clone()),
                agent_handle: item
                    .agent_uuid
                    .as_deref()
                    .and_then(|id| state.agents.get(id))
                    .map(|agent| agent.handle.clone()),
                worktree_uuid: item.worktree_uuid.clone(),
                terminal: item.reserved_terminal_id.clone(),
                attempt: item.attempt,
                state: item.state,
                stage: item.stage.clone(),
                reason: item.reason.clone(),
                ended: item
                    .node_uuid
                    .as_deref()
                    .and_then(|node| state.deterministic_results.get(node))
                    .map(|result| result.ended),
                outcome: item
                    .node_uuid
                    .as_deref()
                    .and_then(|node| state.deterministic_results.get(node))
                    .map(|result| result.outcome.clone()),
                exit_code: item
                    .node_uuid
                    .as_deref()
                    .and_then(|node| state.deterministic_results.get(node))
                    .and_then(|result| result.exit_code),
                duration_ms: item
                    .node_uuid
                    .as_deref()
                    .and_then(|node| state.deterministic_results.get(node))
                    .and_then(|result| result.duration_ms),
                output_summary: item
                    .node_uuid
                    .as_deref()
                    .and_then(|node| state.deterministic_results.get(node))
                    .and_then(|result| result.output_summary.clone()),
                failure_reason: item
                    .node_uuid
                    .as_deref()
                    .and_then(|node| state.deterministic_results.get(node))
                    .and_then(|result| result.failure_reason.clone()),
            })
            .collect(),
    }
}

async fn batch_dispatch(core: Ctx<'_>, p: BatchDispatchParams) -> Result<BatchDispatchResult, RpcError> {
    use crate::orchestration::admission::BatchScope;
    use crate::orchestration::batch::{
        BatchCommitInput, BatchCommitItem, BatchExecutionTarget, BatchScopeKey, BatchTaskIdentity, CommitOutcome,
    };
    use crate::orchestration::dispatch_scope::DispatchScope;
    use crate::orchestration::roles::{Operation, Role, WorkRole};
    use crate::orchestration::run::TaskKey;

    let caller_role = batch_gate(
        core.core,
        p.coordinator_token.as_deref(),
        p.run_capability.as_deref(),
        p.run_generation,
        p.caller.as_deref(),
        Operation::Delegate,
    )?;
    let caller_work_role = {
        let st = core.lock();
        batch_run_work_role_from_capability(&st, p.run_capability.as_deref(), p.run_generation)?
    };
    let (caller, caller_work_role) = match caller_role {
        Some(role) => (role, caller_work_role),
        None => (Role::Planner, Some(WorkRole::Architect)),
    };
    if p.request_id.trim().is_empty() {
        return Err(RpcError::invalid_params("batch.dispatch requires a non-empty request_id"));
    }
    if p.items.is_empty() {
        return Err(RpcError::invalid_params("batch.dispatch requires at least one item"));
    }
    for item in &p.items {
        if let Some(role) = item.overrides.role.as_deref().or(p.defaults.role.as_deref()) {
            WorkRole::parse(role)?;
        }
    }
    let needs_auto_new = p.items.iter().any(|item| {
        let explicit = item.overrides.worktree_uuid.as_deref().or(p.defaults.worktree_uuid.as_deref());
        item.to.is_none() && item.fork.is_none() && item.cmd.is_none() && explicit.is_none()
    });
    if needs_auto_new {
        let _root = crate::config::resolve_worktree_root(&core.paths.config)?;
    }
    let (repo_id, claims, items) = {
        let st = core.lock();
        let mut repo = None;
        let mut claims = BTreeMap::new();
        let mut items = Vec::with_capacity(p.items.len());
        for mut item in p.items {
            if let Some(prompt) = item.prompt.take() {
                item.overrides.prompt = Some(prompt);
            }
            let target_count =
                [item.to.as_deref(), item.fork.as_deref(), item.cmd.as_deref()].into_iter().flatten().count();
            if target_count > 1 {
                return Err(RpcError::invalid_params(
                    "dispatch item selects mutually exclusive execution targets: use at most one of to, fork or cmd",
                ));
            }
            let target = match (item.to.take(), item.fork.take(), item.cmd.take()) {
                (Some(handle), None, None) => BatchExecutionTarget::To { handle: handle.trim().to_string() },
                (None, Some(handle), None) => BatchExecutionTarget::Fork { handle: handle.trim().to_string() },
                (None, None, Some(shell)) => BatchExecutionTarget::Cmd { shell },
                _ => BatchExecutionTarget::New,
            };
            let explicit_worktree = item.overrides.worktree_uuid.as_deref().or(p.defaults.worktree_uuid.as_deref());
            let worktree_uuid: Option<String> = match (&target, explicit_worktree) {
                (_, Some(worktree)) => Some(worktree.to_string()),
                (BatchExecutionTarget::To { handle }, None) => {
                    let agent_uuid = orchestration::handles::resolve_agent(&st.orchestration.core, handle)?;
                    st.orchestration.core.state().agents.get(&agent_uuid).and_then(|agent| agent.worktree_uuid.clone())
                }
                (BatchExecutionTarget::Fork { handle }, None) => {
                    let agent_uuid = orchestration::handles::resolve_agent(&st.orchestration.core, handle)?;
                    st.orchestration.core.state().agents.get(&agent_uuid).and_then(|agent| agent.worktree_uuid.clone())
                }
                (BatchExecutionTarget::Cmd { .. }, None) | (BatchExecutionTarget::New, None) => None,
            };
            if let Some(worktree_uuid) = worktree_uuid.as_deref() {
                let record = st.orchestration.workspaces.workspaces.get(worktree_uuid).ok_or_else(|| {
                    RpcError::invalid_params(format!(
                        "unknown worktree {worktree_uuid}; create the worktree before dispatch"
                    ))
                })?;
                if let Some(existing) = &repo {
                    if existing != &record.repo_id {
                        return Err(RpcError::invalid_params(format!(
                            "batch items reference worktrees in different repositories: {existing} and {}",
                            record.repo_id
                        )));
                    }
                } else {
                    repo = Some(record.repo_id.clone());
                }
                if explicit_worktree.is_none() && !matches!(target, BatchExecutionTarget::Fork { .. }) {
                    item.overrides.worktree_uuid = Some(worktree_uuid.to_string());
                }
            }
            if let Some(claim) = &item.claim {
                claim.validate().map_err(|why| RpcError::invalid_params(format!("item claim: {why}")))?;
            }
            match (&item.task, &item.claim) {
                (Some(BatchTaskIdentity::Direct { task_key }), Some(claim)) => {
                    claims.insert(TaskKey::Direct(task_key.clone()), claim.clone());
                }
                (Some(BatchTaskIdentity::OpenSpec { .. }), Some(_)) => {
                    return Err(RpcError::invalid_params("claim is only valid on direct batch items"));
                }
                _ => {}
            }
            items.push(BatchCommitItem {
                task: item.task,
                overrides: item.overrides,
                claim: item.claim,
                target,
                node_uuid: None,
                agent_uuid: None,
                worktree_uuid: None,
                attempt: None,
            });
        }
        (repo, claims, items)
    };
    let parsed_scope = p.scope.map(batch_dispatch_scope).transpose()?;
    let checkout = std::path::PathBuf::from(&p.checkout);
    let repo_id = if needs_auto_new {
        if crate::orchestration::git::is_bare(&checkout).await? {
            return Err(RpcError::new(
                crate::orchestration::workspace::KIND_BARE,
                format!("{} is a bare repository; torcho workspaces need a working tree", checkout.display()),
                "register a working checkout of the repository instead: merging and editing both need files on disk"
                    .to_string(),
            ));
        }
        let common = crate::orchestration::git::common_dir(&checkout).await?;
        let repo = {
            let mut st = core.lock();
            st.orchestration.workspaces.ensure_readable()?;
            st.orchestration.workspaces.register_repository_with_common_dir(&common, crate::runtime::now_ms())?
        };
        if repo_id.as_deref().is_some_and(|explicit| explicit != repo.repo_id) {
            return Err(RpcError::invalid_params("batch items reference worktrees in different repositories"));
        }
        repo.repo_id
    } else {
        repo_id.ok_or_else(|| {
            RpcError::invalid_params("batch items require existing worktree_uuid values or a to/fork target")
        })?
    };
    let store_id = p.store_id.unwrap_or_else(|| "default".to_string());
    let input = BatchCommitInput {
        batch_id: p.batch_id.unwrap_or_else(|| format!("batch-{}", crate::platform::random_hex())),
        scope: BatchScopeKey::new(core.info.id.clone(), store_id, p.request_id),
        repo_id,
        changes: p.changes,
        defaults: p.defaults,
        items,
        source_sha256: BTreeMap::new(),
        scope_digest: None,
        now_ms: now_ms(),
    };
    let change_members = match parsed_scope.as_ref() {
        Some(DispatchScope::Change { change, .. }) => input
            .items
            .iter()
            .filter_map(|item| match &item.task {
                Some(BatchTaskIdentity::OpenSpec { change: item_change, org_id }) if item_change == change => {
                    Some(TaskKey::OpenSpec(item_change.clone(), org_id.clone()))
                }
                _ => None,
            })
            .collect(),
        _ => Default::default(),
    };
    let batch_scope = parsed_scope.as_ref().map(|scope| BatchScope { scope, change_members });
    let request = orchestration::batch_dispatch::BatchDispatchRequest {
        input,
        checkout,
        caller,
        caller_work_role,
        caller_terminal: p.caller,
        claims,
        forks: Default::default(),
    };
    let outcome = orchestration::batch_dispatch::dispatch_batch(core, request, batch_scope.as_ref()).await?;
    let (outcome, record) = match outcome {
        CommitOutcome::Committed(record) => (BatchDispatchOutcome::Committed, record),
        CommitOutcome::Replayed(record) => (BatchDispatchOutcome::Replayed, record),
        CommitOutcome::InProgress(record) => (BatchDispatchOutcome::InProgress, record),
    };
    let batch = {
        let st = core.lock();
        batch_view(&st, &record)
    };
    Ok(BatchDispatchResult { outcome, batch })
}

mod network;
use network::*;

pub(crate) async fn promote_batch_node(
    core: std::sync::Arc<crate::runtime::Core>,
    scope: crate::orchestration::batch::BatchScopeKey,
    agent_uuid: String,
) {
    orchestration::batch_dispatch::promote_queued_node(core, scope, agent_uuid).await;
}

async fn rpc_discover(_: Ctx<'_>, _: Empty) -> Result<serde_json::Value, RpcError> {
    Ok(openrpc())
}

#[cfg(test)]
mod tests;
