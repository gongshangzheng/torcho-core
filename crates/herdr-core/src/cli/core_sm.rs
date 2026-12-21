//! `torcho agent`, `torcho decision`, and `torcho group`: CLI front-end for
//! the `core-engine` RPCs (`agent.*`, `decision.*`, `group.*`).

use super::orch::{one, with_caller};
use super::{Out, call, to};
use crate::api::{
    AgentChildrenParams, AgentParentParams, DecisionAnswerParams, DecisionEscalateParams, DecisionStartParams,
    DecisionStatusParams, DecisionTickParams, DecisionTreePutParams, GroupClaimParams, GroupCreateParams,
    GroupWakeParams, SwarmJoinParams, SwarmMonitorParams, SwarmPostParams, SwarmRosterParams, SwarmStateParams,
    SwarmWaitParams,
};
use crate::orchestration::core_sm::GroupMode;
use crate::paths::Paths;
use crate::rpc::RpcError;
use clap::{Args, Subcommand};
use serde_json::Value;
use std::path::PathBuf;

#[derive(Subcommand)]
pub(super) enum AgentCmd {
    /// List direct child Subagents for parent_agent_uuid (compact by default).
    Children(AgentChildrenParams),
    /// Show the persisted immutable parent_agent_uuid summary for an Agent.
    Parent(AgentParentArgs),
}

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
pub(super) struct AgentParentArgs {
    #[command(flatten)]
    params: AgentParentParams,
    #[arg(long)]
    verbose: bool,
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
    /// Create a mode-bound Group; claim_board and best_of_n require --acceptance-gate.
    Create(GroupCreateArgs),
    /// Claim a Ready claim_board leaf after affinity and permission checks.
    Claim(GroupClaimArgs),
    /// Wake a Waiting Group as owner_agent_uuid only.
    Wake(GroupWakeArgs),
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

#[derive(Args)]
pub(super) struct GroupWakeArgs {
    #[arg(long)]
    pub verbose: bool,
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

pub(super) fn run_agent(paths: &Paths, action: AgentCmd) -> Result<Out, RpcError> {
    match action {
        AgentCmd::Children(p) => {
            let r = call(paths, "agent.children", to(&p))?;
            Ok(render(r, p.verbose))
        }
        AgentCmd::Parent(p) => {
            let r = call(paths, "agent.parent", to(&p.params))?;
            Ok(render(r, p.verbose))
        }
    }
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
            let r = call(paths, "decision.status", to(&DecisionStatusParams { node_uuid: args.node }))?;
            Ok(render(r, args.verbose))
        }
    }
}

pub(super) fn run_group(paths: &Paths, action: GroupCmd) -> Result<Out, RpcError> {
    match action {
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
            Ok(render(r, args.verbose))
        }
        GroupCmd::Send(p) => super::swarm::run(paths, super::swarm::SwarmCmd::Post(p)),
        GroupCmd::Join(p) => super::swarm::run(paths, super::swarm::SwarmCmd::Join(p)),
        GroupCmd::Roster(p) => super::swarm::run(paths, super::swarm::SwarmCmd::Roster(p)),
        GroupCmd::State(p) => super::swarm::run(paths, super::swarm::SwarmCmd::State(p)),
        GroupCmd::Wait(p) => super::swarm::run(paths, super::swarm::SwarmCmd::Wait(p)),
        GroupCmd::Monitor(p) => super::swarm::run(paths, super::swarm::SwarmCmd::Monitor(p)),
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
    }

    #[test]
    fn graph_output_ends_with_the_claim_scope_hint_only_when_a_leaf_is_ready() {
        let ready = render_graph_output(json!({"leaves": [], "counts": {"leaves": 2, "startable": 2, "ready": 2}}));
        assert!(
            ready.human.ends_with("Next: Claim only a task matching your current role and scope."),
            "{}",
            ready.human
        );
        assert_eq!(ready.human.lines().filter(|line| line.starts_with("Next:")).count(), 1, "{}", ready.human);
        let idle = render_graph_output(
            json!({"leaves": [], "counts": {"leaves": 2, "startable": 2, "ready": 0, "blocked": 2}}),
        );
        assert!(!idle.human.contains("Next:"), "{}", idle.human);
    }

    #[test]
    fn verbose_flags_parse_for_agent_decision_and_group_commands() {
        #[derive(Parser)]
        struct Agent {
            #[command(subcommand)]
            action: AgentCmd,
        }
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
            Agent::try_parse_from(["agent", "parent", "worker-1", "--verbose"]).unwrap().action,
            AgentCmd::Parent(AgentParentArgs { verbose: true, .. })
        ));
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
        assert!(matches!(
            Group::try_parse_from(["group", "wake", "--group", "g", "--actor", "worker-1", "--verbose"])
                .unwrap()
                .action,
            GroupCmd::Wake(GroupWakeArgs { verbose: true, .. })
        ));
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
        "leaves={} startable={} ready={} blocked={} running={} parked={} out_of_scope={}",
        c["leaves"].as_u64().unwrap_or(0),
        c["startable"].as_u64().unwrap_or(0),
        c["ready"].as_u64().unwrap_or(0),
        c["blocked"].as_u64().unwrap_or(0),
        c["running"].as_u64().unwrap_or(0),
        c["parked"].as_u64().unwrap_or(0),
        c["out_of_scope"].as_u64().unwrap_or(0),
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
    if ready > 0 {
        out.human.push('\n');
        out.human.push_str(CLAIM_SCOPE_NEXT_HINT);
    }
    out
}

const CLAIM_SCOPE_NEXT_HINT: &str = "Next: Claim only a task matching your current role and scope.";
