//! `torcho agent`, `torcho decision`, and `torcho group`: CLI front-end for
//! the `core-engine` RPCs (`agent.*`, `decision.*`, `group.*`).

use super::orch::{one, with_caller};
use super::{Out, call, to};
use crate::api::{
    AgentChildrenParams, AgentParentParams, DecisionClaimParams, DecisionForwardParams, DecisionListParams,
    DecisionOpenOption, DecisionOpenParams, DecisionPostGroupParams, DecisionSubmitParams, GroupClaimParams,
    GroupCreateParams, GroupWakeParams,
};
use crate::orchestration::core_sm::GroupMode;
use crate::paths::Paths;
use crate::rpc::RpcError;
use clap::{Args, Subcommand};
use serde_json::Value;

#[derive(Subcommand)]
pub(super) enum AgentCmd {
    /// List direct child Subagents for parent_agent_uuid (compact by default).
    Children(AgentChildrenParams),
    /// Show the persisted immutable parent_agent_uuid summary for an Agent.
    Parent(AgentParentParams),
}

#[derive(Subcommand)]
pub(super) enum DecisionCmd {
    /// List selector decisions persisted in core-state.json.
    List(DecisionListParams),
    /// Open an initial Decision with business options plus the built-in unknown escape.
    Open(DecisionOpenArgs),
    /// Submit a reasoned choice; unknown opens Stage-2 routing, invalid choices suspend.
    Submit(DecisionSubmitArgs),
    /// Atomically forward an open Decision to parent, same-Group member, or Group owner.
    Forward(DecisionForwardArgs),
    /// Post an open Decision into an Active Group as Unclaimed.
    PostGroup(DecisionPostGroupArgs),
    /// Claim an Unclaimed Group Decision via atomic single-winner CAS.
    Claim(DecisionClaimArgs),
}

#[derive(Args)]
pub(super) struct DecisionOpenArgs {
    #[arg(long)]
    pub owner: String,
    #[arg(long)]
    pub node: String,
    #[arg(long)]
    pub group: Option<String>,
    /// Option spec as `<slug>=<meaning>`; repeat per business option.
    #[arg(long = "option", required = true)]
    pub options: Vec<String>,
    #[arg(skip)]
    pub coordinator_token: Option<String>,
}

#[derive(Args)]
pub(super) struct DecisionSubmitArgs {
    /// Short local id (`dec-<N>`) or storage key (`<owner>:<seq>`).
    pub decision_id: String,
    #[arg(long)]
    pub actor: String,
    #[arg(long)]
    pub choice: String,
    #[arg(long)]
    pub reason: String,
    #[arg(skip)]
    pub coordinator_token: Option<String>,
}

#[derive(Args)]
pub(super) struct DecisionForwardArgs {
    pub decision_id: String,
    #[arg(long)]
    pub actor: String,
    #[arg(long)]
    pub target: String,
    #[arg(long)]
    pub reason: String,
    #[arg(skip)]
    pub coordinator_token: Option<String>,
}

#[derive(Args)]
pub(super) struct DecisionPostGroupArgs {
    pub decision_id: String,
    #[arg(long)]
    pub actor: String,
    #[arg(long)]
    pub group: String,
    #[arg(long)]
    pub reason: String,
    #[arg(skip)]
    pub coordinator_token: Option<String>,
}

#[derive(Args)]
pub(super) struct DecisionClaimArgs {
    pub decision_id: String,
    #[arg(long)]
    pub claimant: String,
    #[arg(long)]
    pub expected_revision: u64,
    #[arg(skip)]
    pub coordinator_token: Option<String>,
}

#[derive(Subcommand)]
pub(super) enum GroupCmd {
    /// Create a mode-bound Group; claim_board and best_of_n require --acceptance-gate.
    Create(GroupCreateArgs),
    /// Claim a Ready claim_board leaf after affinity and permission checks.
    Claim(GroupClaimArgs),
    /// Wake a Waiting Group as owner_agent_uuid only.
    Wake(GroupWakeArgs),
}

#[derive(Args)]
pub(super) struct GroupCreateArgs {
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

#[derive(Args)]
pub(super) struct GroupWakeArgs {
    #[arg(long)]
    pub group: String,
    #[arg(long)]
    pub actor: String,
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

fn parse_options(raw: Vec<String>) -> Result<Vec<DecisionOpenOption>, RpcError> {
    raw.into_iter()
        .map(|entry| {
            let (id, meaning) = entry
                .split_once('=')
                .ok_or_else(|| RpcError::invalid_params(format!("--option {entry:?} must be <slug>=<meaning>")))?;
            Ok(DecisionOpenOption { option_id: id.trim().to_string(), meaning: meaning.trim().to_string() })
        })
        .collect()
}

pub(super) fn run_agent(paths: &Paths, action: AgentCmd) -> Result<Out, RpcError> {
    match action {
        AgentCmd::Children(p) => {
            let r = call(paths, "agent.children", to(&p))?;
            Ok(Out { human: serde_json::to_string_pretty(&r).unwrap_or_default(), json: r })
        }
        AgentCmd::Parent(p) => {
            let r = call(paths, "agent.parent", to(&p))?;
            Ok(Out { human: serde_json::to_string_pretty(&r).unwrap_or_default(), json: r })
        }
    }
}

pub(super) fn run_decision(paths: &Paths, action: DecisionCmd) -> Result<Out, RpcError> {
    match action {
        DecisionCmd::List(p) => {
            let r = call(paths, "decision.list", to(&p))?;
            Ok(Out { human: serde_json::to_string_pretty(&r).unwrap_or_default(), json: r })
        }
        DecisionCmd::Open(args) => one(
            paths,
            "decision.open",
            to(&DecisionOpenParams {
                owner_agent_uuid: args.owner,
                node_uuid: args.node,
                group_uuid: args.group,
                options: parse_options(args.options)?,
                coordinator_token: args.coordinator_token,
            }),
        ),
        DecisionCmd::Submit(args) => one(
            paths,
            "decision.submit",
            to(&DecisionSubmitParams {
                decision_id: args.decision_id,
                actor_agent_uuid: args.actor,
                choice: args.choice,
                reason: args.reason,
                coordinator_token: args.coordinator_token,
            }),
        ),
        DecisionCmd::Forward(args) => one(
            paths,
            "decision.forward",
            to(&DecisionForwardParams {
                decision_id: args.decision_id,
                actor_agent_uuid: args.actor,
                target_agent_uuid: args.target,
                reason: args.reason,
                coordinator_token: args.coordinator_token,
            }),
        ),
        DecisionCmd::PostGroup(args) => one(
            paths,
            "decision.post_group",
            to(&DecisionPostGroupParams {
                decision_id: args.decision_id,
                actor_agent_uuid: args.actor,
                group_uuid: args.group,
                reason: args.reason,
                coordinator_token: args.coordinator_token,
            }),
        ),
        DecisionCmd::Claim(args) => one(
            paths,
            "decision.claim",
            to(&DecisionClaimParams {
                decision_id: args.decision_id,
                claimant_agent_uuid: args.claimant,
                expected_revision: args.expected_revision,
                coordinator_token: args.coordinator_token,
            }),
        ),
    }
}

pub(super) fn run_group(paths: &Paths, action: GroupCmd) -> Result<Out, RpcError> {
    match action {
        GroupCmd::Create(args) => one(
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
        ),
        GroupCmd::Claim(args) => one(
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
        ),
        GroupCmd::Wake(args) => {
            let r = call(
                paths,
                "group.wake",
                with_caller(
                    paths,
                    to(&GroupWakeParams {
                        group_uuid: args.group,
                        actor_agent_uuid: args.actor,
                        coordinator_token: args.coordinator_token,
                    }),
                ),
            )?;
            Ok(Out { human: serde_json::to_string_pretty(&r).unwrap_or_default(), json: r })
        }
    }
}

fn mermaid_id(raw: &str) -> String {
    let cleaned: String = raw.chars().map(|c| if c.is_ascii_alphanumeric() || c == '_' { c } else { '_' }).collect();
    if cleaned.is_empty() { "node".into() } else { format!("n_{cleaned}") }
}

pub(super) fn render_graph_output(graph: Value) -> Out {
    let mut lines = vec!["flowchart LR".to_string()];
    if let Some(leaves) = graph["leaves"].as_array() {
        for leaf in leaves {
            let id = leaf["id"].as_str().unwrap_or("?");
            let node = mermaid_id(id);
            let title = leaf["title"].as_str().unwrap_or(id).replace('"', "'");
            let readiness = leaf["readiness"].as_str().unwrap_or("?");
            lines.push(format!("  {node}[\"{title} ({readiness})\"]"));
            if let Some(blockers) = leaf["blocked_by"].as_array() {
                for b in blockers {
                    if let Some(dep) = b["dependency"].as_str() {
                        lines.push(format!("  {} --> {node}", mermaid_id(dep)));
                    }
                }
            }
        }
    }
    let c = &graph["counts"];
    let summary = format!(
        "leaves={} startable={} ready={} blocked={} running={} parked={}",
        c["leaves"].as_u64().unwrap_or(0),
        c["startable"].as_u64().unwrap_or(0),
        c["ready"].as_u64().unwrap_or(0),
        c["blocked"].as_u64().unwrap_or(0),
        c["running"].as_u64().unwrap_or(0),
        c["parked"].as_u64().unwrap_or(0),
    );
    lines.push(summary);
    let out = Out { human: lines.join("\n"), json: graph.clone() };
    append_graph_hint(out, &graph)
}

pub(super) fn append_graph_hint(mut out: Out, graph: &Value) -> Out {
    let ready = graph.pointer("/counts/ready").and_then(Value::as_u64).unwrap_or(0) as usize;
    let signals = crate::orchestration::core_sm::CollaborationSignals {
        parallel_ready_leaves: ready,
        has_objective_acceptance_gate: ready >= 2,
        ..Default::default()
    };
    if let Some(hint) = crate::orchestration::collab::format_contextual_cli_hint(
        crate::orchestration::collab::HintSurface::Graph,
        false,
        &signals,
    ) {
        if !out.human.is_empty() {
            out.human.push('\n');
        }
        out.human.push_str(&hint);
    }
    out
}
