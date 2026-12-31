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
    crate::stream::FEATURE,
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
pub use orchestration::agent_list::{AgentListParams, AgentListResult};
pub(crate) use orchestration::batch_read::{
    format_human_acceptance_summary, human_acceptance_facts_from_view, project_human_acceptance_summary,
};
use run::*;
pub(crate) use run::{child_env, not_stopping, tail, terminal_env, terminal_identity};
use terminal_io::{terminal_read, terminal_read_bound, terminal_send};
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
    "terminal.kill" => terminal_kill, TerminalForceParams => TerminalKillResult,
        "End one terminal, or retire a direct parent's idle child handles in one validated request with ordered outcomes.",
        errors ["not_found", "machine_unknown", "unavailable", "denied", "role_denied", "child_busy", "invalid_params", "invalid_transition", "revision_conflict", "recovery_required", "internal"];
    "terminal.rm" => terminal_rm, TerminalForceParams => RemoveResult,
        "Remove a finished terminal.",
        errors ["not_found", "machine_unknown", "live", "unavailable", "denied"];
    "terminal.keep" => terminal_keep, KeepParams => Public,
        "Set whether a live terminal restarts as a shell after loss, including death by signal without an exit code. Exit with a code and explicit kill close it. Recovery runs on every OS after a grace delay, except while the core stops/restarts or Windows reports session shutdown. Streams end on loss; reattach after restarted.", errors ["not_found", "invalid_params", "unavailable", "denied"];
    "terminal.label" => terminal_label, LabelParams => Public,
        "Set or remove labels (free-form `key=value`, never interpreted).",
        errors ["not_found", "machine_unknown", "invalid_params", "unavailable", "denied"];
    "terminal.label_assign" => terminal_label_assign, LabelAssignParams => crate::terminals::TerminalLabel,
        "Assign a unique space-scoped terminal label bound to a canonical local terminal identity.",
        errors ["not_found", "invalid_params", "label_taken", "forbidden", "unavailable", "denied"];
    "terminal.label_resolve" => terminal_label_resolve, LabelResolveParams => crate::terminals::TerminalLabel,
        "Resolve a live terminal's bound label within a space; deleted or finished terminals return not_found.",
        errors ["not_found", "denied"];
    "terminal.read" => terminal_read, ReadParams => ReadResult,
        "The screen plus `lines` of history as text, live or finished.",
        errors ["not_found", "machine_unknown", "denied"];
    "terminal.read_bound" => terminal_read_bound, TerminalReadBoundParams => TerminalReadBoundResult,
        "Read a local terminal tail only while its original program binding matches.",
        errors ["not_found", "binding_lost", "invalid_params", "denied"];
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
    "stream.check" => local_stream, StreamCheck => StreamReady,
        "Local plain socket after hello only. Check a Herdr Network line and hold the connection until that session ends or the caller disconnects.",
        errors ["denied","unavailable","needs_update"];
    "stream.open" => local_stream, StreamOpen => StreamReady,
        "Local plain socket after hello only. Upgrade to binary frames (32 KiB maximum). Channel 1 DATA for stdin/stdout or TCP, empty CLOSE for EOF, 2 DATA for stderr, 0 CLOSE for JSON exit status or error.",
        errors ["denied","unavailable","needs_update","spawn_failed"];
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
    "workspace.list" => orchestration::workspace_list, WorkspaceListParams => WorkspaceListResult,
        "List caller-visible repositories and worktrees with their persisted semantic handles and generations.",
        errors ["role_denied", "not_found", "ambiguous_handle", "recovery_required", "internal"];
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
    "barrier.clear" => orchestration::barrier_clear, BarrierClearParams => BarrierClearResult,
        "Clear the recovery barrier as an authenticated coordinator outside any run, appending the reason to the audit log first.",
        errors ["role_denied", "machine_unknown", "invalid_params", "internal"];
    "run.delegate" => orchestration::run_delegate, DelegateParams => DelegateResult,
        "Delegate one OpenSpec leaf or a direct task: input validation, admission, workspace, terminal start with its capability token in the environment, then Admitted to Provisioned to Executing.",
        errors ["role_denied", "invalid_params", "desktop_space_unavailable", "unavailable", "repo_not_registered", "leaf_held", "internal"];
    "batch.dispatch" => batch_dispatch, BatchDispatchParams => BatchDispatchResult,
        "Dispatch a batch of explicitly selected OpenSpec or direct tasks: read-only preparation, server fingerprint, single-snapshot admission, then per-item terminal start with isolated failures and idempotent replay.",
        errors ["role_denied", "batch_refused", "idempotency_conflict", "startup_reconcile_pending", "invalid_params", "desktop_space_unavailable", "unavailable", "internal"];
    "run.list" => orchestration::run_list, RunListParams => RunListResult,
        "List run records, optionally filtered by state or run id.",
        errors ["invalid_params", "internal"];
    "agent.list" => orchestration::agent_list, AgentListParams => AgentListResult,
        "List the authorized caller's direct child agents as compact handle-first rows. --all includes retired direct children within the caller scope.",
        errors ["role_denied", "recovery_required", "internal"];
    "run.get" => orchestration::run_get, RunGetParams => RunView,
        "Read one run record by id and attempt.",
        errors ["not_found", "invalid_params", "internal"];
    "run.get_batch" => run_get_batch, RunGetBatchParams => RunGetBatchResult,
        "Read run records in input order with a minimal default payload and optional full views; any missing ID fails the whole batch.",
        errors ["not_found", "invalid_params", "internal"];
    "run.read" => orchestration::run_read, RunReadParams => ReadResult,
        "Read the original live local terminal bound to a run attempt.",
        errors ["denied", "not_found", "run_unbound", "run_not_executing", "binding_lost", "invalid_params", "internal"];
    "run.log" => orchestration::run_log, RunLogParams => RunLogResult,
        "Resolve a Run handle under current authority and read a bounded captured log segment locally or from its owning machine.",
        errors ["denied", "role_denied", "permission_denied", "needs_authority", "recovery_required", "not_found", "ambiguous_handle", "out_of_range", "not_text", "invalid_params", "machine_unknown", "unavailable", "internal"];
    "run.read_batch" => run_read_batch, RunReadBatchParams => RunReadBatchResult,
        "Read terminal tails for up to 64 run IDs (max 1 MiB response) in input order, authorizing each resolved target and returning `{id, ok, ...}` or `{id, ok: false, error}` per item.",
        errors ["denied", "permission_denied", "not_found", "response_too_large", "invalid_params", "internal"];
    "run.send" => orchestration::run_send, RunSendParams => SendResult,
        "As coordinator, send text to the original live local terminal bound to a run attempt; with parent, send a current run's text to its direct parent.",
        errors ["denied", "role_denied", "not_found", "run_unbound", "run_not_executing", "binding_lost", "blocked", "status_mismatch", "cancelled", "unavailable", "invalid_params", "config", "internal"];
    "run.wait" => orchestration::run_wait, RunWaitParams => RunWaitResult,
        "Wait until a run reaches a terminal or parked state; a timeout is a check-in, not an error.",
        errors ["not_found", "invalid_params", "internal"];
    "run.kill" => orchestration::run_kill, RunIdParams => RunView,
        "Kill the terminal bound to a run; its exit arrives through the finish observation.",
        errors ["not_found", "role_denied", "invalid_params", "unavailable", "internal"];
    "run.accept" => orchestration::run_accept, RunAcceptParams => RunAcceptResult,
        "Run the frozen acceptance commands for a live attempt through daemon exec and record the attempt-scoped acceptance result without touching Node or Agent lifecycle.",
        errors ["invalid_params", "role_denied", "permission_denied", "needs_authority", "self_verification_denied", "not_found", "run_not_active", "node_not_active", "agent_not_active", "revision_conflict", "node_binding_missing", "acceptance_not_recorded", "acceptance_in_progress", "acceptance_already_recorded", "terminal_not_live", "binding_mismatch", "commit_unknown", "audit_unavailable", "recovery_required", "internal"];
    "run.settle" => orchestration::run_settle, RunSettleParams => RunSettleResult,
        "As coordinator, settle an accepted live attempt: complete the Node, idle the Agent, record the Run settlement, and keep the terminal and worktree binding alive.",
        errors ["invalid_params", "role_denied", "permission_denied", "needs_authority", "self_verification_denied", "not_found", "run_not_active", "node_not_active", "agent_not_active", "revision_conflict", "node_binding_missing", "acceptance_not_recorded", "acceptance_not_passed", "acceptance_rejected", "acceptance_interrupted", "acceptance_stale", "acceptance_in_progress", "acceptance_already_recorded", "terminal_not_live", "binding_mismatch", "workspace_dirty", "head_changed", "queue_conflict", "decision_pending", "already_settled", "audit_unavailable", "commit_unknown", "recovery_required", "internal"];
    "run.report" => orchestration::run_report, RunReportParams => RunView,
        "Record a report disposition for one attempt; recording verifies nothing.",
        errors ["not_found", "report_not_disposed", "role_denied", "invalid_params", "internal"];
    "run.recover" => orchestration::run_recover, RunRecoverParams => RecoverResult,
        "Classify every execution record (intact, orphaned, unknown, missing, deferred); apply acts per class, dry-run only plans.",
        errors ["role_denied", "invalid_params", "internal"];
    "graph.list" => graph_list_batch, GraphListBatchParams => GraphListResult,
        "Read one or more changes' readiness and conflict summaries; a single change returns one object, multiple changes return an array, and --full expands leaf write domains, resources, and conflict holders.",
        errors ["startup_reconcile_pending", "invalid_params", "unavailable", "internal"];
    "node.graph" => orchestration::node_graph::node_graph, NodeGraphParams => NodeGraphResult,
        "Read the persisted read-only runtime Node causal graph scoped to an authorized session, worktree, or node.",
        errors ["role_denied", "not_found", "recovery_required", "invalid_params", "internal"];
    "node.get" => orchestration::node_graph::node_get, NodeGetParams => NodeGetResult,
        "Read one authorized Node with its worktree, current Run, child Agent, and wait reason.",
        errors ["role_denied", "not_found", "ambiguous_handle", "recovery_required", "invalid_params", "internal"];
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
        errors ["role_denied", "attenuation_violation", "ambiguous_target_grant", "permission_denied", "invalid_params", "internal"];
    "authority.snapshot" => orchestration::authority_snapshot, AuthoritySnapshotParams => AuthoritySnapshotResult,
        "Compute a read-only EffectivePermissionSnapshot for a principal.",
        errors ["invalid_params", "internal"];
    "authority.roles_list" => orchestration::authority_roles_list, AuthorityRolesListParams => AuthorityRolesListResult,
        "Read the resolved role catalog for a checkout: builtin, user roles.json, and repo roles.json. Read-only; prompts are omitted.",
        errors ["invalid_role_profile", "invalid_params", "unavailable", "internal"];
    "authority.self" => orchestration::authority_self, AuthoritySelfParams => AuthoritySelfResult,
        "Resolve the caller's run from its capability token and return its effective snapshot and grant-bound role. Read-only; never falls back to another principal.",
        errors ["ambiguous_target_grant", "permission_denied", "invalid_params", "unavailable", "internal"];
    "authority.migrate_legacy" => orchestration::authority_migrate_legacy, AuthorityMigrateLegacyParams => AuthorityMigrateLegacyResult,
        "Issue initial effective authority grants for active legacy runs that lack one. Requires coordinator credentials.",
        errors ["role_denied", "permission_denied", "invalid_params", "internal"];
    "decision.tree_put" => orchestration::decision_tree_put, DecisionTreePutParams => DecisionTreePutResult,
        "Register a static DecisionTree after the four validation rules (acyclic, max_depth <= 3, no dangling references, leaf action whitelist). Requires coordinator credentials.",
        errors ["role_denied", "decision_tree_cycle", "decision_tree_depth_exceeded", "decision_tree_dangling_ref", "decision_tree_invalid_definition", "decision_tree_invalid_action", "invalid_params", "internal"];
    "decision.start" => orchestration::decision_start, DecisionStartParams => DecisionAnswerResult,
        "Start a DecisionCursor on an Active node and suspend it to Waiting(decision_pending); returns the one-line pending_hint. Requires coordinator credentials.",
        errors ["role_denied", "not_found", "invalid_params", "invalid_transition", "recovery_required", "internal"];
    "decision.answer" => orchestration::decision_answer, DecisionAnswerParams => DecisionAnswerResult,
        "Answer the current question with a declared slug: advance the cursor or execute the leaf exit (continue, replan, cancel, escalate). Requires coordinator credentials.",
        errors ["role_denied", "not_found", "unknown_decision_option", "decision_cursor_expired", "invalid_params", "invalid_transition", "recovery_required", "internal"];
    "decision.claim_group" => orchestration::decision_claim_group, DecisionClaimGroupParams => DecisionClaimGroupResult,
        "Claim a Group-posted decision by node-revision CAS; the first Active Group member to claim becomes the winner. Requires coordinator credentials.",
        errors ["role_denied", "not_found", "invalid_params", "decision_claim_conflict", "invalid_transition", "self_verification_denied", "revision_conflict", "recovery_required", "internal"];
    "decision.escalate" => orchestration::decision_escalate, DecisionEscalateParams => DecisionStatusResult,
        "Hand the unresolved cursor to Waiting(needs_authority, Principal), keeping tree_id and chosen_path in return_point. Requires coordinator credentials.",
        errors ["role_denied", "not_found", "invalid_params", "recovery_required", "internal"];
    "decision.tick" => orchestration::decision_tick, DecisionTickParams => DecisionTickResult,
        "Converge every cursor whose expires_at has passed to its timeout_action (default escalate) in node order. Requires coordinator credentials.",
        errors ["role_denied", "recovery_required", "internal"];
    "decision.status" => orchestration::decision_status, DecisionStatusParams => DecisionStatusResult,
        "Return the node's cursor and the single-line pending_hint, or neither once the cursor has converged.",
        errors ["not_found", "recovery_required", "internal"];
    "node.pause" => orchestration::node_pause, NodePauseParams => NodeAttentionResult,
        "Pause a non-terminal node through HumanPause, recording the typed human owner and resume state. Requires coordinator credentials.",
        errors ["role_denied", "not_found", "invalid_params", "invalid_transition", "recovery_required", "internal"];
    "node.requirements_changed" => orchestration::node_requirements_changed, NodeRequirementsChangedParams => NodeAttentionResult,
        "Record a human requirements-change pause on a node, preserving its resume state and append-only audit record. Requires coordinator credentials.",
        errors ["role_denied", "not_found", "invalid_params", "invalid_transition", "recovery_required", "internal"];
    "node.block" => orchestration::node_block, NodeBlockParams => NodeAttentionResult,
        "Park a Ready, Active, or Verifying node in Waiting with a typed wait cause, typed owner, resume state, and optional five-field wake payload. Requires coordinator credentials.",
        errors ["role_denied", "not_found", "invalid_params", "invalid_transition", "recovery_required", "internal"];
    "node.confirm_scope" => orchestration::node_confirm_scope, NodeConfirmScopeParams => NodeConfirmScopeResult,
        "Record an append-only human scope confirmation token for a paused node; a newer scope version expires older active confirmations. Requires coordinator credentials.",
        errors ["role_denied", "not_found", "invalid_params", "recovery_required", "internal"];
    "node.resume" => orchestration::node_resume, NodeResumeParams => NodeAttentionResult,
        "Resume a paused node after revalidating its matching release evidence; expired or consumed confirmation tokens are rejected explicitly. Requires coordinator credentials.",
        errors ["role_denied", "not_found", "invalid_params", "invalid_transition", "confirmation_expired", "confirmation_not_found", "recovery_required", "internal"];
    "node.record_release" => orchestration::node_record_release, NodeRecordReleaseParams => NodeAttentionResult,
        "Append an authorization release record for a node wait without changing node state. Resumed and scope-confirmed records are machine-written. Requires coordinator credentials.",
        errors ["role_denied", "not_found", "invalid_params", "invalid_transition", "self_verification_denied", "recovery_required", "internal"];
    "group.list" => orchestration::group_list, GroupListParams => GroupListResult,
        "List caller-visible Groups with persisted handles and bound board summaries.",
        errors ["role_denied", "not_found", "ambiguous_handle", "unresolved", "invalid_binding", "internal"];
    "group.get" => orchestration::group_get, GroupGetParams => GroupSummaryView,
        "Read one caller-visible Group by persisted handle or internal UUID.",
        errors ["role_denied", "not_found", "ambiguous_handle", "unresolved", "invalid_binding", "internal"];
    "group.create" => orchestration::group_create, GroupCreateParams => GroupView,
        "Create a mode-bound Group; claim_board and best_of_n require an objective acceptance_gate. Requires coordinator credentials.",
        errors ["role_denied", "owner_required", "acceptance_required", "invalid_transition", "internal"];
    "orchestration.conversation.search" => orchestration::conversation_search, ConversationSearchParams => ConversationSearchResult,
        "Search a group Board or a verified Codex subagent conversation. Read-only, scope-specific filters, compact summaries, stable locators and bound cursors.",
        errors ["role_denied", "invalid_params", "not_found", "unresolved", "invalid_binding", "unsupported", "historical_read_denied", "stale_cursor", "incomplete", "unavailable", "internal"];
    "orchestration.conversation.show" => orchestration::conversation_show, ConversationShowParams => ConversationShowResult,
        "Read one conversation locator's original body with optional bounded before/after context. Read-only and scope-specific.",
        errors ["role_denied", "invalid_params", "not_found", "unresolved", "invalid_binding", "unsupported", "historical_read_denied", "invalid_locator", "incomplete", "unavailable", "internal"];
    "group.claim" => orchestration::group_claim, GroupClaimParams => GroupClaimResult,
        "Claim a Ready claim_board leaf after affinity and permission checks via atomic Admission CAS. Requires coordinator credentials.",
        errors ["role_denied", "not_found", "affinity_mismatch", "acceptance_required", "reservation_conflict", "revision_conflict", "invalid_transition", "internal"];
    "handoff.request" => orchestration::handoff_request, HandoffRequestParams => crate::orchestration::core_store::HandoffTransaction,
        "Request an agent handoff, persist it, and for managed sources stop the source terminal if it is live. Portable mode imports an agy conversation for a new pi session. Requires coordinator credentials.",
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
    "dispatch.shared_admit" => orchestration::dispatch_shared_admit, DispatchSharedAdmitParams => DispatchSharedAdmitResult,
        "Atomically admit tasks onto a shared Worktree generation with task write-domain exclusion, explicit --force pair authorization, and once-only overlap notifications. Requires coordinator credentials.",
        errors ["role_denied", "not_found", "workspace_mismatch", "write_domain_held", "reservation_conflict", "revision_conflict", "invalid_params", "invalid_transition", "recovery_required", "internal"];
    "dispatch.release_claim" => orchestration::dispatch_release_claim, DispatchReleaseClaimParams => DispatchReleaseClaimResult,
        "Release a task write-domain claim only when stop is confirmed, retaining unconfirmed claims marked unknown and emitting once-only steer release notifications. Requires coordinator credentials.",
        errors ["role_denied", "not_found", "recovery_required", "internal"];
    "authority.write_scope_request" => orchestration::authority_write_scope_request, WriteScopeRequestSubmitParams => WriteScopeRequestSubmitResult,
        "Persist a task-scoped write extension request, park the requesting Node in Waiting(needs_authority), and queue at most one durable decision Node for an eligible Agent approver. Requires coordinator credentials.",
        errors ["role_denied", "permission_denied", "not_found", "workspace_mismatch", "invalid_params", "invalid_transition", "recovery_required", "internal"];
    "authority.write_scope_approve" => orchestration::authority_write_scope_approve, WriteScopeRequestApproveParams => WriteScopeRequestApproveResult,
        "Evaluate write conflicts for a pending WriteScopeRequest and move Pending to Applying when disjoint or authorized with --force. Plain conflicts leave the request Pending. Requires coordinator credentials.",
        errors ["role_denied", "not_found", "workspace_mismatch", "write_domain_held", "revision_conflict", "invalid_transition", "recovery_required", "internal"];
    "authority.write_scope_confirm" => orchestration::authority_write_scope_confirm, WriteScopeRequestConfirmParams => WriteScopeRequestConfirmResult,
        "Confirm sandbox enforcement for an Applying WriteScopeRequest, merge the task-scoped delta, bump scope_version, and emit once-only steer overlap notifications. Requires coordinator credentials.",
        errors ["role_denied", "not_found", "revision_conflict", "invalid_transition", "recovery_required", "internal"];
    "authority.write_scope_refuse" => orchestration::authority_write_scope_refuse, WriteScopeRequestRefuseParams => WriteScopeRequestRefuseResult,
        "Refuse a pending WriteScopeRequest and remove any obsolete queued decision Node reference from the approver queue. Requires coordinator credentials.",
        errors ["role_denied", "not_found", "revision_conflict", "invalid_transition", "recovery_required", "internal"];
    "session.personal_dir" => orchestration::session_personal_dir, SessionPersonalDirParams => SessionPersonalDirResult,
        "Resolve, validate, and optionally create an isolated per-Change personal work directory (<change>/workspace/<agent-handle>/) strictly inside the agent's bound Worktree. Creation requires coordinator credentials.",
        errors ["role_denied", "permission_denied", "not_found", "invalid_params", "recovery_required", "internal"];
    "worktree.file_grant" => orchestration::worktree_file_grant, WorktreeFileGrantParams => WorktreeFileGrantResult,
        "Record a scoped downward Worktree file read/write grant for a direct child after enforcing strict permission-subset and sandbox-policy inheritance guards. Requires coordinator credentials.",
        errors ["role_denied", "permission_denied", "not_found", "workspace_mismatch", "machine_unknown", "invalid_params", "invalid_transition", "recovery_required", "internal"];
    "worktree.file_revoke" => orchestration::worktree_file_revoke, WorktreeFileRevokeParams => WorktreeFileRevokeResult,
        "Revoke a Worktree file grant only after sandbox enforcement confirmation. Requires coordinator credentials.",
        errors ["role_denied", "permission_denied", "not_found", "recovery_required", "internal"];
    "worktree.file_read" => orchestration::worktree_file_read, WorktreeFileReadParams => FileReadResult,
        "Read a working file inside a Worktree after verifying caller grant or direct-parent derivation, path boundaries, and symlink confinement.",
        errors ["permission_denied", "not_found", "machine_unknown", "invalid_params", "io", "recovery_required", "internal"];
    "worktree.file_write" => orchestration::worktree_file_write, WorktreeFileWriteParams => FileResult,
        "Write a working file inside a Worktree after verifying caller grant or direct-parent derivation, protected checkout, task write-domain claims, path boundaries, and symlink confinement.",
        errors ["permission_denied", "protected_checkout", "write_domain_held", "not_found", "machine_unknown", "invalid_params", "io", "recovery_required", "internal"];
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

fn record(core: Ctx<'_>, id: u32) -> Result<Terminal, RpcError> {
    let afar = from_afar(core);
    let st = core.lock();
    let mut t = st.reg.terminals.get(&id).cloned().ok_or_else(|| {
        RpcError::new("not_found", format!("{} was removed", crate::terminals::address(id)), "see `hc ls --all`")
    })?;
    if afar && let Some(p) = &t.parent {
        t.parent = Some(crate::remote::stable_address(&st, p));
    }
    Ok(t)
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
        stream_session: None,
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

pub(crate) mod batch;
mod terminal_machine;

use batch::*;
use terminal_machine::*;
mod network;
use network::*;

pub(crate) async fn promote_batch_node(
    core: std::sync::Arc<crate::runtime::Core>,
    scope: crate::orchestration::batch::BatchScopeKey,
    agent_uuid: String,
) {
    orchestration::batch_dispatch::promote_queued_node(core, scope, agent_uuid).await;
}

pub(crate) async fn recover_compacting_handoff(core: std::sync::Arc<crate::runtime::Core>, handoff_id: String) {
    orchestration::handoff::recover_compacting_handoff(core, handoff_id).await;
}

async fn local_stream<T>(_: Ctx<'_>, _: T) -> Result<StreamReady, RpcError> {
    Err(RpcError::new("denied", "streams require a fresh local unframed connection", ""))
}

async fn rpc_discover(_: Ctx<'_>, _: Empty) -> Result<serde_json::Value, RpcError> {
    Ok(openrpc())
}

#[cfg(test)]
mod tests;
