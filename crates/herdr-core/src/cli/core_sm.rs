//! `torcho decision` and `torcho group`: CLI front-end for the `core-engine`
//! RPCs (`decision.*`, `group.*`).

use super::orch::one;
use super::{Out, call, to};
use crate::api::{
    DecisionAnswerParams, DecisionEscalateParams, DecisionStartParams, DecisionStatusParams, DecisionTickParams,
    DecisionTreePutParams, GroupClaimParams, GroupCreateParams, GroupGetParams, GroupListParams, NodeBlockParams,
    NodeConfirmScopeParams, NodeGetParams, NodePauseParams, NodeRecordReleaseParams, NodeRequirementsChangedParams,
    NodeResumeParams, SwarmJoinParams, SwarmMonitorParams, SwarmPostParams, SwarmRosterParams, SwarmStateParams,
    SwarmWaitParams,
};
use crate::orchestration::core_sm::GroupMode;
use crate::orchestration::types::{WaitReason, WakeDraft};
use crate::paths::Paths;
use crate::rpc::RpcError;
use clap::{Args, Subcommand};
use serde_json::Value;
use std::path::PathBuf;

#[derive(Subcommand)]
pub(super) enum DecisionCmd {
    /// Register a static decision tree from a JSON file after validation.
    TreePut(DecisionTreePutArgs),
    /// Start a decision cursor on an Active node and suspend it at the first question.
    Start(DecisionStartArgs),
    /// Answer the current question with one of its declared slugs.
    Answer(DecisionAnswerArgs),
    /// Hand the unresolved cursor to Waiting(needs_authority).
    Escalate(DecisionEscalateArgs),
    /// Converge expired cursors to their timeout action.
    Tick(DecisionTickArgs),
    /// Show the node's cursor and the one-line pending hint.
    Status(DecisionStatusArgs),
}

#[derive(Args)]
pub(super) struct DecisionTreePutArgs {
    /// Path to a JSON file holding the DecisionTree definition.
    #[arg(long)]
    pub file: PathBuf,
    #[arg(long)]
    pub verbose: bool,
    #[arg(skip)]
    pub coordinator_token: Option<String>,
}

#[derive(Args)]
pub(super) struct DecisionStartArgs {
    #[arg(long)]
    pub node: String,
    #[arg(long)]
    pub tree: String,
    /// Principal recorded as wait_owner: human:<id> or agent:<uuid>.
    #[arg(long)]
    pub owner: String,
    /// Seconds the questions stay answerable; default 3600.
    #[arg(long, default_value = "3600")]
    pub ttl: u64,
    /// Explicit question_id=option_slug,... path from root_id; executes the leaf action when complete.
    #[arg(long)]
    pub decision_path: Option<String>,
    #[arg(long)]
    pub verbose: bool,
    #[arg(skip)]
    pub coordinator_token: Option<String>,
}

#[derive(Args)]
pub(super) struct DecisionAnswerArgs {
    #[arg(long)]
    pub node: String,
    #[arg(long)]
    pub slug: String,
    #[arg(long)]
    pub reason: Option<String>,
    #[arg(long)]
    pub verbose: bool,
    #[arg(skip)]
    pub coordinator_token: Option<String>,
}

#[derive(Args)]
pub(super) struct DecisionEscalateArgs {
    #[arg(long)]
    pub node: String,
    #[arg(long)]
    pub owner: String,
    #[arg(long)]
    pub reason: String,
    #[arg(long)]
    pub verbose: bool,
    #[arg(skip)]
    pub coordinator_token: Option<String>,
}

#[derive(Args)]
pub(super) struct DecisionTickArgs {
    /// Converge only cursors expired at this epoch-millisecond instant; default now.
    #[arg(long)]
    pub now_ms: Option<u64>,
    #[arg(long)]
    pub verbose: bool,
    #[arg(skip)]
    pub coordinator_token: Option<String>,
}

#[derive(Args)]
pub(super) struct DecisionStatusArgs {
    #[arg(long)]
    pub node: String,
    #[arg(long)]
    pub verbose: bool,
}

#[derive(Subcommand)]
pub(super) enum GroupCmd {
    /// List caller-visible Groups and their bound board summaries.
    List,
    /// Create a mode-bound Group; claim_board and best_of_n require --acceptance-gate.
    Create(GroupCreateArgs),
    /// Show one caller-visible Group by persisted handle.
    Show(GroupShowArgs),
    /// Search one group's board messages.
    Search(super::orch::conversation::GroupSearchArgs),
    /// Claim a Ready claim_board leaf after affinity and permission checks.
    Claim(GroupClaimArgs),
    /// Send a message to the group board.
    Send(SwarmPostParams),
    /// Join the group board roster.
    Join(SwarmJoinParams),
    /// Print the group board roster.
    Roster(SwarmRosterParams),
    /// Update one group board member state.
    State(SwarmStateParams),
    /// Wait for matching group board messages.
    Wait(SwarmWaitParams),
    /// Inspect the group board for stalls.
    Monitor(SwarmMonitorParams),
}

#[derive(Subcommand)]
pub(super) enum NodeCmd {
    /// Show one authorized Node by persisted handle.
    Show(NodeShowArgs),
    /// Pause a non-terminal node through HumanPause with a typed human owner.
    Pause(NodePauseArgs),
    /// Record a human requirements-change pause on a node.
    RequirementsChanged(NodeRequirementsChangedArgs),
    /// Park a Ready, Active, or Verifying node in a typed wait.
    Block(NodeBlockArgs),
    /// Record an append-only human scope confirmation for a paused node.
    ConfirmScope(NodeConfirmScopeArgs),
    /// Append an authorization release record (info, sign-off, or authority) for a waiting node.
    RecordRelease(NodeRecordReleaseArgs),
    /// Resume a paused node after revalidating its release evidence.
    Resume(NodeResumeArgs),
}

#[derive(Args)]
pub(super) struct GroupShowArgs {
    /// Group handle.
    #[arg(value_name = "GROUP_HANDLE")]
    pub group: String,
}

#[derive(Args)]
pub(super) struct NodeShowArgs {
    /// Node handle.
    #[arg(value_name = "NODE_HANDLE")]
    pub node: String,
}

#[derive(Args)]
pub(super) struct NodePauseArgs {
    #[arg(long)]
    pub node: String,
    /// Human initiator recorded as wait_owner: human:<id>.
    #[arg(long)]
    pub owner: String,
    #[arg(long)]
    pub reason: Option<String>,
    #[arg(long)]
    pub now_ms: Option<u64>,
    #[arg(long)]
    pub verbose: bool,
    #[arg(skip)]
    pub coordinator_token: Option<String>,
}

#[derive(Args)]
pub(super) struct NodeRequirementsChangedArgs {
    #[arg(long)]
    pub node: String,
    /// Human initiator recorded as wait_owner: human:<id>.
    #[arg(long)]
    pub owner: String,
    #[arg(long)]
    pub detail: Option<String>,
    #[arg(long)]
    pub now_ms: Option<u64>,
    #[arg(long)]
    pub verbose: bool,
    #[arg(skip)]
    pub coordinator_token: Option<String>,
}

#[derive(Args)]
pub(super) struct NodeBlockArgs {
    #[arg(long)]
    pub node: String,
    /// needs_authority, decision_pending, needs_info, needs_signoff, paused_by_human, or orphaned_observed.
    #[arg(long)]
    pub cause: String,
    /// Typed wait owner: human:<id>, agent:<uuid>, parent, or authority.
    #[arg(long)]
    pub owner: String,
    #[arg(long, default_value = "")]
    pub detail: String,
    #[arg(long)]
    pub return_point: String,
    /// Optional JSON file holding a five-field WakeDraft.
    #[arg(long)]
    pub wake_file: Option<PathBuf>,
    #[arg(long)]
    pub now_ms: Option<u64>,
    #[arg(long)]
    pub verbose: bool,
    #[arg(skip)]
    pub coordinator_token: Option<String>,
}

#[derive(Args)]
pub(super) struct NodeConfirmScopeArgs {
    #[arg(long)]
    pub node: String,
    #[arg(long)]
    pub token: String,
    #[arg(long)]
    pub scope_version: String,
    /// Human confirmer: human:<id>.
    #[arg(long)]
    pub confirmer: String,
    #[arg(long)]
    pub expires_at_ms: Option<u64>,
    #[arg(long)]
    pub now_ms: Option<u64>,
    #[arg(long)]
    pub verbose: bool,
    #[arg(skip)]
    pub coordinator_token: Option<String>,
}

#[derive(Args)]
pub(super) struct NodeResumeArgs {
    #[arg(long)]
    pub node: String,
    #[arg(long)]
    pub confirmation: Option<String>,
    #[arg(long)]
    pub now_ms: Option<u64>,
    #[arg(long)]
    pub verbose: bool,
    #[arg(skip)]
    pub coordinator_token: Option<String>,
}

#[derive(Args)]
pub(super) struct NodeRecordReleaseArgs {
    #[arg(long)]
    pub node: String,
    /// info_supplied, signoff_granted, signoff_rejected, or authority_consumed.
    #[arg(long)]
    pub event: String,
    /// Principal recorded on the release as human:<id> or agent:<uuid>.
    #[arg(long)]
    pub principal: String,
    #[arg(long)]
    pub now_ms: Option<u64>,
    #[arg(long)]
    pub verbose: bool,
    #[arg(skip)]
    pub coordinator_token: Option<String>,
}

#[derive(Args)]
pub(super) struct GroupCreateArgs {
    #[arg(long)]
    pub verbose: bool,
    #[arg(long)]
    pub group: String,
    /// `hierarchical`, `claim_board`, or `best_of_n`.
    #[arg(long)]
    pub mode: String,
    #[arg(long)]
    pub owner: String,
    #[arg(long = "member")]
    pub members: Vec<String>,
    #[arg(long)]
    pub acceptance_gate: Option<String>,
    #[arg(long)]
    pub history_ref: Option<String>,
    #[arg(skip)]
    pub coordinator_token: Option<String>,
}

#[derive(Args)]
pub(super) struct GroupClaimArgs {
    #[arg(long)]
    pub verbose: bool,
    #[arg(long)]
    pub group: String,
    #[arg(long)]
    pub node: String,
    #[arg(long)]
    pub expected_node_revision: u64,
    #[arg(long)]
    pub claimant: String,
    #[arg(long)]
    pub expected_agent_revision: u64,
    #[arg(long)]
    pub admission_id: String,
    #[arg(long)]
    pub worktree: Option<String>,
    #[arg(long)]
    pub has_dependency_link: bool,
    #[arg(long)]
    pub shared_module_or_file_affinity: bool,
    #[arg(long)]
    pub permission_matches: bool,
    #[arg(skip)]
    pub coordinator_token: Option<String>,
}

fn parse_group_mode(raw: &str) -> Result<GroupMode, RpcError> {
    match raw.trim().to_ascii_lowercase().as_str() {
        "hierarchical" => Ok(GroupMode::Hierarchical),
        "claim_board" => Ok(GroupMode::ClaimBoard),
        "best_of_n" => Ok(GroupMode::BestOfN),
        other => Err(RpcError::invalid_params(format!("unknown group mode {other:?}"))),
    }
}

fn render(value: Value, verbose: bool) -> Out {
    fn human(value: &Value, verbose: bool) -> Value {
        match value {
            Value::Array(items) => Value::Array(items.iter().map(|item| human(item, verbose)).collect()),
            Value::Object(fields) => {
                let mut result: serde_json::Map<String, Value> =
                    fields.iter().map(|(key, value)| (key.clone(), human(value, verbose))).collect();
                for (handle_key, id_keys) in [("handle", &["id", "agent_uuid", "node_uuid"][..])] {
                    if fields.get(handle_key).and_then(Value::as_str).is_some_and(|s| !s.is_empty()) && !verbose {
                        for id in id_keys {
                            result.remove(*id);
                        }
                    }
                }
                Value::Object(result)
            }
            _ => value.clone(),
        }
    }
    Out { human: serde_json::to_string_pretty(&human(&value, verbose)).unwrap_or_default(), json: value }
}

fn semantic_one(paths: &Paths, method: &str, params: Value, verbose: bool) -> Result<Out, RpcError> {
    Ok(render(one(paths, method, params)?.json, verbose))
}

pub(super) fn run_decision(paths: &Paths, action: DecisionCmd) -> Result<Out, RpcError> {
    match action {
        DecisionCmd::TreePut(args) => {
            let raw = std::fs::read_to_string(&args.file)
                .map_err(|e| RpcError::invalid_params(format!("cannot read tree file {}: {e}", args.file.display())))?;
            let tree: crate::orchestration::decision_tree::DecisionTree = serde_json::from_str(&raw).map_err(|e| {
                RpcError::invalid_params(format!("tree file {} is not a DecisionTree: {e}", args.file.display()))
            })?;
            semantic_one(
                paths,
                "decision.tree_put",
                to(&DecisionTreePutParams { tree, coordinator_token: args.coordinator_token }),
                args.verbose,
            )
        }
        DecisionCmd::Start(args) => semantic_one(
            paths,
            "decision.start",
            to(&DecisionStartParams {
                node_uuid: args.node,
                tree_id: args.tree,
                wait_owner: args.owner,
                ttl_seconds: args.ttl,
                decision_path: args.decision_path,
                coordinator_token: args.coordinator_token,
            }),
            args.verbose,
        ),
        DecisionCmd::Answer(args) => semantic_one(
            paths,
            "decision.answer",
            to(&DecisionAnswerParams {
                node_uuid: args.node,
                slug: args.slug,
                reason: args.reason,
                coordinator_token: args.coordinator_token,
            }),
            args.verbose,
        ),
        DecisionCmd::Escalate(args) => semantic_one(
            paths,
            "decision.escalate",
            to(&DecisionEscalateParams {
                node_uuid: args.node,
                wait_owner: args.owner,
                reason: args.reason,
                coordinator_token: args.coordinator_token,
            }),
            args.verbose,
        ),
        DecisionCmd::Tick(args) => semantic_one(
            paths,
            "decision.tick",
            to(&DecisionTickParams { now_ms: args.now_ms, coordinator_token: args.coordinator_token }),
            args.verbose,
        ),
        DecisionCmd::Status(args) => {
            let r = call(
                paths,
                "decision.status",
                super::orch::with_caller(
                    paths,
                    to(&DecisionStatusParams {
                        node_uuid: args.node,
                        coordinator_token: None,
                        caller: None,
                        run_capability: None,
                        run_generation: None,
                    }),
                ),
            )?;
            Ok(render(r, args.verbose))
        }
    }
}

pub(super) fn run_group(paths: &Paths, action: GroupCmd) -> Result<Out, RpcError> {
    match action {
        GroupCmd::List => {
            let out = one(
                paths,
                "group.list",
                super::orch::add_auth_keys(to(&GroupListParams::default())),
            )?;
            let human = describe_group_list(&out.json);
            Ok(Out { human, json: out.json })
        }
        GroupCmd::Create(args) => semantic_one(
            paths,
            "group.create",
            to(&GroupCreateParams {
                group_uuid: args.group,
                mode: parse_group_mode(&args.mode)?,
                owner_agent_uuid: args.owner,
                initial_members: args.members,
                acceptance_gate: args.acceptance_gate,
                history_ref: args.history_ref,
                coordinator_token: args.coordinator_token,
            }),
            args.verbose,
        ),
        GroupCmd::Show(args) => {
            let out = one(
                paths,
                "group.get",
                super::orch::add_auth_keys(to(&GroupGetParams {
                    group: args.group,
                    caller: None,
                    coordinator_token: None,
                    run_capability: None,
                    run_generation: None,
                })),
            )?;
            let human = describe_group_show(&out.json);
            Ok(Out { human, json: out.json })
        }
        GroupCmd::Search(args) => super::orch::conversation::run_group_search(paths, args),
        GroupCmd::Claim(args) => semantic_one(
            paths,
            "group.claim",
            to(&GroupClaimParams {
                group_uuid: args.group,
                node_uuid: args.node,
                expected_node_revision: args.expected_node_revision,
                claimant_agent_uuid: args.claimant,
                expected_agent_revision: args.expected_agent_revision,
                admission_id: args.admission_id,
                worktree_uuid: args.worktree,
                has_dependency_link: args.has_dependency_link,
                shared_module_or_file_affinity: args.shared_module_or_file_affinity,
                permission_matches: args.permission_matches,
                coordinator_token: args.coordinator_token,
            }),
            args.verbose,
        ),
        GroupCmd::Send(p) => super::swarm::run(paths, super::swarm::SwarmCmd::Post(p)),
        GroupCmd::Join(p) => super::swarm::run(paths, super::swarm::SwarmCmd::Join(p)),
        GroupCmd::Roster(p) => super::swarm::run(paths, super::swarm::SwarmCmd::Roster(p)),
        GroupCmd::State(p) => super::swarm::run(paths, super::swarm::SwarmCmd::State(p)),
        GroupCmd::Wait(p) => super::swarm::run(paths, super::swarm::SwarmCmd::Wait(p)),
        GroupCmd::Monitor(p) => super::swarm::run(paths, super::swarm::SwarmCmd::Monitor(p)),
    }
}

pub(super) fn run_node(paths: &Paths, action: NodeCmd) -> Result<Out, RpcError> {
    match action {
        NodeCmd::Show(args) => {
            let out = one(
                paths,
                "node.get",
                super::orch::add_auth_keys(to(&NodeGetParams {
                    node: args.node,
                    caller: None,
                    coordinator_token: None,
                    run_capability: None,
                    run_generation: None,
                })),
            )?;
            let human = describe_node_show(&out.json);
            Ok(Out { human, json: out.json })
        }
        NodeCmd::Pause(args) => semantic_one(
            paths,
            "node.pause",
            to(&NodePauseParams {
                node_uuid: args.node,
                wait_owner: args.owner,
                reason: args.reason,
                now_ms: args.now_ms,
                coordinator_token: args.coordinator_token,
            }),
            args.verbose,
        ),
        NodeCmd::RequirementsChanged(args) => semantic_one(
            paths,
            "node.requirements_changed",
            to(&NodeRequirementsChangedParams {
                node_uuid: args.node,
                wait_owner: args.owner,
                detail: args.detail,
                now_ms: args.now_ms,
                coordinator_token: args.coordinator_token,
            }),
            args.verbose,
        ),
        NodeCmd::Block(args) => {
            let wake = match args.wake_file {
                Some(path) => {
                    let raw = std::fs::read_to_string(&path).map_err(|e| {
                        RpcError::invalid_params(format!("cannot read wake file {}: {e}", path.display()))
                    })?;
                    Some(serde_json::from_str::<WakeDraft>(&raw).map_err(|e| {
                        RpcError::invalid_params(format!("wake file {} is not a WakeDraft: {e}", path.display()))
                    })?)
                }
                None => None,
            };
            semantic_one(
                paths,
                "node.block",
                to(&NodeBlockParams {
                    node_uuid: args.node,
                    wait_cause: parse_wait_reason(&args.cause)?,
                    wait_owner: args.owner,
                    wait_detail: args.detail,
                    return_point: args.return_point,
                    wake,
                    now_ms: args.now_ms,
                    coordinator_token: args.coordinator_token,
                }),
                args.verbose,
            )
        }
        NodeCmd::ConfirmScope(args) => semantic_one(
            paths,
            "node.confirm_scope",
            to(&NodeConfirmScopeParams {
                node_uuid: args.node,
                token: args.token,
                scope_version: args.scope_version,
                confirmer: args.confirmer,
                expires_at_ms: args.expires_at_ms,
                now_ms: args.now_ms,
                coordinator_token: args.coordinator_token,
            }),
            args.verbose,
        ),
        NodeCmd::RecordRelease(args) => semantic_one(
            paths,
            "node.record_release",
            to(&NodeRecordReleaseParams {
                node_uuid: args.node,
                event: args.event,
                principal: args.principal,
                now_ms: args.now_ms,
                coordinator_token: args.coordinator_token,
            }),
            args.verbose,
        ),
        NodeCmd::Resume(args) => semantic_one(
            paths,
            "node.resume",
            to(&NodeResumeParams {
                node_uuid: args.node,
                confirmation_token: args.confirmation,
                now_ms: args.now_ms,
                coordinator_token: args.coordinator_token,
            }),
            args.verbose,
        ),
    }
}

fn describe_group_list(result: &Value) -> String {
    let groups = result["groups"].as_array().into_iter().flatten().collect::<Vec<_>>();
    let mut widths = [6, 11, 7, 8, 7];
    for group in &groups {
        let values = [
            group["handle"].as_str().unwrap_or("-").to_string(),
            serde_json::to_string(&group["mode"]).unwrap_or_default().trim_matches('"').to_string(),
            serde_json::to_string(&group["state"]).unwrap_or_default().trim_matches('"').to_string(),
            group["revision"].to_string(),
            group["members"].as_array().map_or(0, Vec::len).to_string(),
        ];
        for (index, value) in values.into_iter().enumerate() {
            widths[index] = widths[index].max(value.chars().count());
        }
    }
    let render = |cells: [String; 5]| {
        cells
            .into_iter()
            .zip(widths)
            .map(|(value, width)| format!("{value:<width$}"))
            .collect::<Vec<_>>()
            .join(" ")
    };
    let mut lines = vec![render(
        ["GROUP".into(), "MODE".into(), "STATE".into(), "REVISION".into(), "MEMBERS".into()],
    )];
    lines.extend(groups.iter().map(|group| {
        render([
            group["handle"].as_str().unwrap_or("-").to_string(),
            serde_json::to_string(&group["mode"]).unwrap_or_default().trim_matches('"').to_string(),
            serde_json::to_string(&group["state"]).unwrap_or_default().trim_matches('"').to_string(),
            group["revision"].to_string(),
            group["members"].as_array().map_or(0, Vec::len).to_string(),
        ])
    }));
    lines.join("\n")
}

fn describe_group_show(group: &Value) -> String {
    [
        ("GROUP", group["handle"].as_str().unwrap_or("-").to_string()),
        (
            "MODE",
            serde_json::to_string(&group["mode"]).unwrap_or_default().trim_matches('"').to_string(),
        ),
        (
            "STATE",
            serde_json::to_string(&group["state"]).unwrap_or_default().trim_matches('"').to_string(),
        ),
        ("REVISION", group["revision"].to_string()),
        ("OWNER", group["owner"].as_str().unwrap_or("-").to_string()),
        (
            "MEMBERS",
            group["members"]
                .as_array()
                .map(|members| members.iter().filter_map(Value::as_str).collect::<Vec<_>>().join(", "))
                .unwrap_or_default(),
        ),
        ("BOARD", group["board"].as_str().unwrap_or("-").to_string()),
    ]
    .into_iter()
    .map(|(label, value)| format!("{label:<10} {value}"))
    .collect::<Vec<_>>()
    .join("\n")
}

fn describe_node_show(node: &Value) -> String {
    [
        ("NODE", node["handle"].as_str().unwrap_or("-").to_string()),
        (
            "KIND",
            serde_json::to_string(&node["node_kind"]).unwrap_or_default().trim_matches('"').to_string(),
        ),
        (
            "STATE",
            serde_json::to_string(&node["state"]).unwrap_or_default().trim_matches('"').to_string(),
        ),
        ("ATTEMPT", node["attempt"].to_string()),
        ("REVISION", node["revision"].to_string()),
        ("TITLE", node["title"].as_str().unwrap_or("-").to_string()),
        ("SUMMARY", node["summary"].as_str().unwrap_or("-").to_string()),
        ("WORKTREE", node["worktree"].as_str().unwrap_or("-").to_string()),
        ("RUN", node["run"].as_str().unwrap_or("-").to_string()),
        (
            "CHILDREN",
            node["children"]
                .as_array()
                .map(|children| {
                    children
                        .iter()
                        .map(|child| {
                            format!(
                                "{}:{}",
                                child["handle"].as_str().unwrap_or("-"),
                                serde_json::to_string(&child["state"])
                                    .unwrap_or_default()
                                    .trim_matches('"')
                            )
                        })
                        .collect::<Vec<_>>()
                        .join(", ")
                })
                .unwrap_or_default(),
        ),
        ("WAIT", node["wait_reason"].as_str().unwrap_or("-").to_string()),
    ]
    .into_iter()
    .map(|(label, value)| format!("{label:<10} {value}"))
    .collect::<Vec<_>>()
    .join("\n")
}

fn parse_wait_reason(raw: &str) -> Result<WaitReason, RpcError> {
    match raw {
        "needs_authority" => Ok(WaitReason::NeedsAuthority),
        "decision_pending" => Ok(WaitReason::DecisionPending),
        "needs_info" => Ok(WaitReason::NeedsInfo),
        "needs_signoff" => Ok(WaitReason::NeedsSignoff),
        "paused_by_human" => Ok(WaitReason::PausedByHuman),
        "orphaned_observed" => Ok(WaitReason::OrphanedObserved),
        other => Err(RpcError::invalid_params(format!(
            "unknown wait cause {other:?}; expected needs_authority, decision_pending, needs_info, needs_signoff, paused_by_human, or orphaned_observed"
        ))),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use clap::Parser;
    use serde_json::json;

    #[test]
    fn handles_render_compact_and_verbose_without_changing_json() {
        let id = "0123456789abcdef0123456789abcdef";
        let value =
            json!({"parent_agent_uuid": "parent", "children": [{"id": id, "handle": "worker-1", "state": "ready"}]});
        let compact = render(value.clone(), false);
        assert!(compact.human.contains("worker-1"));
        assert!(!compact.human.contains(id));
        assert_eq!(compact.json, value);
        let verbose = render(value.clone(), true);
        assert!(verbose.human.contains("worker-1"));
        assert!(verbose.human.contains(id));
        assert_eq!(verbose.json, value);

        let fallback = json!({"group": {"owner_agent_uuid": id}});
        assert!(render(fallback.clone(), false).human.contains(id));
        assert_eq!(render(fallback.clone(), false).json, fallback);

        let node_id = "fedcba9876543210fedcba9876543210";
        let keyed = json!({"handle": "node-1", "node_uuid": node_id, "agent_uuid": id});
        let compact_keyed = render(keyed.clone(), false);
        assert!(compact_keyed.human.contains("node-1"));
        assert!(!compact_keyed.human.contains(node_id));
        assert!(!compact_keyed.human.contains(id));
        assert_eq!(compact_keyed.json, keyed);
        let verbose_keyed = render(keyed.clone(), true);
        assert!(verbose_keyed.human.contains(node_id));
        assert!(verbose_keyed.human.contains(id));
        assert_eq!(verbose_keyed.json, keyed);

        let empty_handle = json!({"handle": "", "agent_uuid": id});
        assert!(render(empty_handle.clone(), false).human.contains(id));
        assert_eq!(render(empty_handle.clone(), false).json, empty_handle);
    }

    #[test]
    fn verbose_flags_parse_for_decision_and_group_commands() {
        #[derive(Parser)]
        struct Decision {
            #[command(subcommand)]
            action: DecisionCmd,
        }
        #[derive(Parser)]
        struct Group {
            #[command(subcommand)]
            action: GroupCmd,
        }
        assert!(matches!(
            Decision::try_parse_from(["decision", "status", "--node", "node-1", "--verbose"]).unwrap().action,
            DecisionCmd::Status(DecisionStatusArgs { verbose: true, .. })
        ));
        let DecisionCmd::Start(start) = Decision::try_parse_from([
            "decision",
            "start",
            "--node",
            "node-1",
            "--tree",
            "triage",
            "--owner",
            "human:can",
            "--decision-path",
            "q1=keep-shape,q2=proceed",
        ])
        .unwrap()
        .action
        else {
            panic!("decision start parses");
        };
        assert_eq!(start.decision_path.as_deref(), Some("q1=keep-shape,q2=proceed"));
    }
}

