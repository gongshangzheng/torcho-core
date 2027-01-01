use super::hydrate_runs;
use crate::api::Ctx;
use crate::orchestration::authority::{PermissionGrant, Principal};
use crate::orchestration::batch::{BatchExecutionTarget, BatchItem};
use crate::orchestration::batch_finish::bounded_redacted_cmd_tail;
use crate::orchestration::core_sm::{AgentRow, NodeRow};
use crate::orchestration::git::run_git_with_timeout;
use crate::orchestration::identity;
use crate::orchestration::persistence::load_authority;
use crate::orchestration::role_config::templates::{
    SOURCE_BUILTIN, SOURCE_DISPATCH_INLINE_JSON, SOURCE_DISPATCH_ROLE_FILE, SOURCE_REPO_ROLES_JSON,
    SOURCE_USER_ROLES_JSON,
};
use crate::orchestration::run::Run;
use crate::orchestration::types::{AuthorityFile, WorkspaceRecord};
use crate::rpc::RpcError;
use crate::terminals::Terminal;
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, HashMap};
use std::path::Path;
use std::time::Duration;

const OBSERVE_TIMEOUT: Duration = Duration::from_secs(5);

#[derive(clap::Args, Serialize, Deserialize, JsonSchema, Clone, Debug, Default)]
pub struct AgentListParams {
    /// Return only the managed direct child with this persisted handle.
    #[arg(skip)]
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub child: Option<String>,
    /// List only direct children of the resolved caller (the default scope).
    #[arg(long)]
    #[serde(default)]
    pub children: bool,
    /// Also include ended (retired) direct children within the caller scope.
    #[arg(long)]
    #[serde(default)]
    pub all: bool,
    /// Append the bound Worktree handle column and JSON field.
    #[arg(long)]
    #[serde(default)]
    pub workspace: bool,
    /// Append the parent agent handle column and JSON field.
    #[arg(long)]
    #[serde(default)]
    pub parent: bool,
    /// Append the authoritative node handle column and JSON field.
    #[arg(long)]
    #[serde(default)]
    pub run: bool,
    /// Include managed CMD children in the projection.
    #[arg(skip)]
    #[serde(default)]
    pub commands: bool,
    #[arg(skip)]
    #[serde(default)]
    pub caller: Option<String>,
    #[arg(skip)]
    #[serde(default)]
    pub coordinator_token: Option<String>,
    #[arg(skip)]
    #[serde(default)]
    pub run_capability: Option<String>,
    #[arg(skip)]
    #[serde(default)]
    pub run_generation: Option<u64>,
}

#[derive(Serialize, Deserialize, JsonSchema, Clone, Debug, PartialEq, Eq)]
pub struct AgentRowView {
    pub handle: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub kind: Option<String>,
    pub role: Option<String>,
    pub state: String,
    pub commit: Option<String>,
    pub title: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub workspace: Option<Option<String>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub parent: Option<Option<String>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub run: Option<Option<String>>,
}

#[derive(Serialize, Deserialize, JsonSchema, Clone, Debug, PartialEq, Eq)]
pub struct AgentListResult {
    pub agents: Vec<AgentRowView>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub hidden: Option<u64>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
enum CallerScope {
    Agent(String),
    Coordinator,
}

struct PreparedRow {
    view: AgentRowView,
    workspace_path: Option<String>,
}

struct ProjectionSources<'a> {
    agents: &'a BTreeMap<String, AgentRow>,
    nodes: &'a BTreeMap<String, NodeRow>,
    workspaces: &'a BTreeMap<String, WorkspaceRecord>,
    worktree_handles: &'a BTreeMap<String, String>,
    terminals: &'a BTreeMap<u32, Terminal>,
    runs: Vec<&'a Run>,
    batch_items: Vec<(&'a BatchItem, u64)>,
    deterministic_results: &'a BTreeMap<String, crate::orchestration::run::DeterministicResult>,
    authority: &'a AuthorityFile,
    now_ms: u64,
}

fn role_denied() -> RpcError {
    RpcError::new(
        "role_denied",
        "agent.list requires a valid run capability with its generation, or the coordinator token",
        "run from an agent session with its lease token or pass coordinator credentials",
    )
}

fn non_empty(value: &str) -> Option<&str> {
    (!value.trim().is_empty()).then_some(value)
}

fn agent_for_caller_run<'s>(sources: &ProjectionSources<'s>, run: &Run) -> Option<&'s AgentRow> {
    let agents = sources.agents;
    if let Some(agent) = agents.get(&run.agent_uuid).or_else(|| agents.get(&run.run_id)) {
        return Some(agent);
    }
    if let Some(address) = run.terminal.as_deref()
        && let Some(agent) = agents.values().find(|a| a.terminal_address.as_deref() == Some(address))
    {
        return Some(agent);
    }
    for (item, _) in &sources.batch_items {
        let matches_node = item.node_uuid.as_deref() == Some(run.run_id.as_str())
            || item.agent_uuid.as_deref() == Some(run.run_id.as_str());
        let matches_terminal =
            run.terminal.is_some() && item.reserved_terminal_id.as_deref() == run.terminal.as_deref();
        if (matches_node || matches_terminal)
            && let Some(agent_uuid) = item.agent_uuid.as_deref()
            && let Some(agent) = agents.get(agent_uuid)
        {
            return Some(agent);
        }
    }
    None
}

fn resolve_scope(
    sources: &ProjectionSources<'_>,
    p: &AgentListParams,
    coordinator_ok: bool,
) -> Result<CallerScope, RpcError> {
    if let Some(token) = p.run_capability.as_deref().filter(|token| !token.is_empty()) {
        let generation = p.run_generation.ok_or_else(role_denied)?;
        let run = sources
            .runs
            .iter()
            .copied()
            .find(|run| {
                !sources.nodes.get(&run.node_uuid).is_some_and(|node| node.state.is_terminal())
                    && identity::owns(run, Some(token), Some(generation))
            })
            .ok_or_else(role_denied)?;
        let agent = agent_for_caller_run(sources, run).ok_or_else(role_denied)?;
        return Ok(CallerScope::Agent(agent.agent_uuid.clone()));
    }
    if coordinator_ok {
        return Ok(CallerScope::Coordinator);
    }
    Err(role_denied())
}

fn latest_batch_item<'s>(sources: &ProjectionSources<'s>, agent_uuid: &str) -> Option<&'s BatchItem> {
    sources
        .batch_items
        .iter()
        .filter(|(item, _)| item.agent_uuid.as_deref() == Some(agent_uuid))
        .max_by_key(|(item, created_ms)| (item.attempt.unwrap_or(0), *created_ms))
        .map(|(item, _)| *item)
}

fn associated_run<'s>(sources: &ProjectionSources<'s>, agent: &AgentRow) -> Option<&'s Run> {
    sources
        .runs
        .iter()
        .copied()
        .filter(|run| {
            run.agent_uuid == agent.agent_uuid
                || run.run_id == agent.agent_uuid
                || (agent.terminal_address.is_some() && run.terminal == agent.terminal_address)
                || sources.batch_items.iter().any(|(item, _)| {
                    item.agent_uuid.as_deref() == Some(agent.agent_uuid.as_str())
                        && (item.node_uuid.as_deref() == Some(run.node_uuid.as_str())
                            || item.node_uuid.as_deref() == Some(run.run_id.as_str())
                            || (item.reserved_terminal_id.is_some()
                                && item.reserved_terminal_id.as_deref() == run.terminal.as_deref()))
                })
        })
        .max_by_key(|run| (run.attempt, run.updated_ms))
}

fn is_template_source(source: Option<&str>) -> bool {
    matches!(
        source,
        Some(
            SOURCE_BUILTIN
                | SOURCE_USER_ROLES_JSON
                | SOURCE_REPO_ROLES_JSON
                | SOURCE_DISPATCH_ROLE_FILE
                | SOURCE_DISPATCH_INLINE_JSON
        )
    )
}

fn is_role_grant(grant: &PermissionGrant) -> bool {
    if grant.one_time {
        return false;
    }
    if is_template_source(grant.source.as_deref()) {
        return true;
    }
    let non_fork = grant.source.as_deref().is_none_or(|source| !source.starts_with("fork:"));
    non_fork && grant.preset.as_deref().and_then(non_empty).is_some()
}

fn work_role_for_grant(grant: &PermissionGrant) -> Option<String> {
    if grant.source.as_deref() != Some(SOURCE_BUILTIN) {
        return None;
    }
    let role = match grant.preset.as_deref() {
        Some("Architect") => "architect",
        Some("Planner") => "planner",
        Some("Executor") => "executor",
        Some("Researcher") => "researcher",
        _ => return None,
    };
    Some(role.to_string())
}

fn authority_role_for(authority: &AuthorityFile, agent_uuid: &str, now_ms: u64) -> Option<Option<String>> {
    let principal = Principal::Agent(agent_uuid.to_string());
    let mut saw_role_grant = false;
    let mut active_roles = Vec::new();
    for grant in authority.grants.values() {
        if grant.grantee != principal || !is_role_grant(grant) {
            continue;
        }
        saw_role_grant = true;
        if grant.is_effective_at(now_ms) {
            active_roles.push(work_role_for_grant(grant));
        }
    }
    if !saw_role_grant {
        return None;
    }
    let Some(first) = active_roles.first().cloned() else {
        return Some(None);
    };
    Some(if active_roles.iter().all(|role| *role == first) { first } else { None })
}

fn agent_role(sources: &ProjectionSources<'_>, agent: &AgentRow, batch: Option<&BatchItem>) -> Option<String> {
    if let Some(current) = authority_role_for(sources.authority, &agent.agent_uuid, sources.now_ms) {
        return current;
    }
    if let Some(run) = associated_run(sources, agent)
        && let Some(role) = run.work_role.as_deref().and_then(non_empty)
    {
        return Some(role.to_string());
    }
    if let Some(item) = batch
        && let Some(role) = non_empty(&item.effective.role)
    {
        return Some(role.to_string());
    }
    let terminal_id = agent.terminal_address.as_deref().and_then(crate::terminals::parse_id)?;
    let terminal = sources.terminals.get(&terminal_id)?;
    terminal.labels.get("torcho.role").and_then(|role| non_empty(role)).map(str::to_string)
}

fn node_handle<'s>(sources: &ProjectionSources<'s>, node_uuid: &str) -> Option<&'s str> {
    sources.nodes.get(node_uuid).and_then(|node| non_empty(&node.handle))
}

fn agent_run_handle(sources: &ProjectionSources<'_>, agent: &AgentRow, batch: Option<&BatchItem>) -> Option<String> {
    if let Some(entry) = agent.node_queue.first()
        && let Some(handle) = node_handle(sources, &entry.node_uuid)
    {
        return Some(handle.to_string());
    }
    if let Some(node_uuid) = batch.and_then(|item| item.node_uuid.as_deref())
        && let Some(handle) = node_handle(sources, node_uuid)
    {
        return Some(handle.to_string());
    }
    if let Some(run) = associated_run(sources, agent)
        && let Some(handle) = node_handle(sources, &run.node_uuid).or_else(|| node_handle(sources, &run.run_id))
    {
        return Some(handle.to_string());
    }
    None
}

fn projected_agent_handle(sources: &ProjectionSources<'_>, agent: &AgentRow) -> String {
    super::handles::bound_agent_label(sources.terminals, agent).unwrap_or_default()
}

fn command_parent<'a>(sources: &'a ProjectionSources<'_>, item: &BatchItem) -> Option<&'a AgentRow> {
    let parent_address = item
        .reserved_terminal_id
        .as_deref()
        .and_then(crate::terminals::parse_id)
        .and_then(|id| sources.terminals.get(&id))
        .and_then(|terminal| terminal.parent.as_deref())?;
    sources.agents.values().find(|agent| agent.terminal_address.as_deref() == Some(parent_address))
}

fn command_tail(result: Option<&crate::orchestration::run::DeterministicResult>) -> String {
    let Some(result) = result else { return "running".to_string() };
    let text = result
        .output_summary
        .as_deref()
        .or(result.stdout_summary.as_deref())
        .or(result.stderr_summary.as_deref())
        .unwrap_or("");
    if text.is_empty() {
        return match result.exit_code {
            Some(code) => format!("exited {code}"),
            None => "ended".to_string(),
        };
    }
    bounded_redacted_cmd_tail(text)
}

fn select_rows(
    sources: &ProjectionSources<'_>,
    scope: &CallerScope,
    p: &AgentListParams,
) -> (Vec<PreparedRow>, Option<u64>) {
    let mut in_scope: Vec<&AgentRow> = sources
        .agents
        .values()
        .filter(|agent| match scope {
            CallerScope::Agent(id) => agent.parent_agent_uuid.as_deref() == Some(id.as_str()),
            CallerScope::Coordinator => agent.parent_agent_uuid.is_none(),
        })
        .collect();
    in_scope
        .sort_by(|a, b| (a.handle.as_str(), a.agent_uuid.as_str()).cmp(&(b.handle.as_str(), b.agent_uuid.as_str())));
    let mut hidden_count =
        if p.all { 0 } else { in_scope.iter().filter(|agent| agent.state.is_terminal()).count() as u64 };
    let mut prepared = Vec::new();
    for agent in in_scope {
        if !p.all && agent.state.is_terminal() {
            continue;
        }
        let batch = latest_batch_item(sources, &agent.agent_uuid);
        let workspace = agent.worktree_uuid.as_deref().and_then(|id| sources.workspaces.get(id));
        let view = AgentRowView {
            handle: projected_agent_handle(sources, agent),
            kind: Some("agent".to_string()),
            role: agent_role(sources, agent, batch),
            state: agent.state.name().to_string(),
            commit: None,
            title: None,
            workspace: p
                .workspace
                .then(|| agent.worktree_uuid.as_deref().and_then(|id| sources.worktree_handles.get(id)).cloned()),
            parent: p.parent.then(|| {
                agent
                    .parent_agent_uuid
                    .as_deref()
                    .and_then(|id| sources.agents.get(id))
                    .and_then(|parent| super::handles::bound_agent_label(sources.terminals, parent))
            }),
            run: p.run.then(|| agent_run_handle(sources, agent, batch)),
        };
        prepared.push(PreparedRow { view, workspace_path: workspace.map(|ws| ws.path.clone()) });
    }
    if p.commands {
        let mut latest_cmds: BTreeMap<u32, (&BatchItem, u64)> = BTreeMap::new();
        for (item, created_ms) in &sources.batch_items {
            if !matches!(item.target, BatchExecutionTarget::Cmd { .. }) {
                continue;
            }
            let Some(terminal_id) = item.reserved_terminal_id.as_deref().and_then(crate::terminals::parse_id) else {
                continue;
            };
            match latest_cmds.entry(terminal_id) {
                std::collections::btree_map::Entry::Vacant(entry) => {
                    entry.insert((*item, *created_ms));
                }
                std::collections::btree_map::Entry::Occupied(mut entry) => {
                    if entry.get().1 < *created_ms {
                        entry.insert((*item, *created_ms));
                    }
                }
            }
        }
        for (terminal_id, (item, _)) in latest_cmds {
            let Some(node_uuid) = item.node_uuid.as_deref() else { continue };
            let Some(node) = sources.nodes.get(node_uuid) else { continue };
            let Some(terminal) = sources.terminals.get(&terminal_id) else { continue };
            let Some(label) = terminal.terminal_label.as_ref().filter(|label| {
                label.space == crate::terminals::CHILD_LABEL_SPACE
                    && label.owner.is_none()
                    && label.terminal_id == terminal.address
            }) else {
                continue;
            };
            let parent = command_parent(sources, item);
            let direct_parent = match scope {
                CallerScope::Agent(caller) => parent.is_some_and(|parent| {
                    parent.agent_uuid == *caller && terminal.parent.as_deref() == parent.terminal_address.as_deref()
                }),
                CallerScope::Coordinator => parent.is_none(),
            };
            if !direct_parent {
                continue;
            }
            let result = sources.deterministic_results.get(node_uuid);
            if !p.all && !terminal.is_live() {
                hidden_count = hidden_count.saturating_add(1);
                continue;
            }
            let workspace = item.worktree_uuid.as_deref().and_then(|id| sources.workspaces.get(id));
            prepared.push(PreparedRow {
                view: AgentRowView {
                    handle: label.label.clone(),
                    kind: Some("cmd".to_string()),
                    role: Some("cmd".to_string()),
                    state: result
                        .filter(|result| result.ended)
                        .map_or_else(|| node.state.name().to_string(), |_| "ended".to_string()),
                    commit: None,
                    title: Some(command_tail(result)),
                    workspace: p.workspace.then(|| {
                        item.worktree_uuid.as_deref().and_then(|id| sources.worktree_handles.get(id)).cloned()
                    }),
                    parent: p.parent.then(|| {
                        parent.and_then(|parent| super::handles::bound_agent_label(sources.terminals, parent))
                    }),
                    run: None,
                },
                workspace_path: workspace.map(|workspace| workspace.path.clone()),
            });
        }
    }
    prepared.sort_by(|a, b| {
        a.view
            .handle
            .as_str()
            .cmp(b.view.handle.as_str())
            .then_with(|| a.view.kind.as_deref().cmp(&b.view.kind.as_deref()))
    });
    if let Some(child) = p.child.as_deref() {
        prepared.retain(|row| row.view.handle == child);
    }
    let hidden = (hidden_count > 0).then_some(hidden_count);
    (prepared, hidden)
}

async fn observe_head(path: &Path) -> (Option<String>, Option<String>) {
    let Ok(raw) = run_git_with_timeout(path, &["log", "-1", "--format=%h%x00%s"], OBSERVE_TIMEOUT).await else {
        return (None, None);
    };
    let line = raw.trim_end_matches(['\r', '\n']);
    let Some((short, subject)) = line.split_once('\0') else { return (None, None) };
    if short.is_empty() || !short.bytes().all(|b| b.is_ascii_hexdigit()) {
        return (None, None);
    }
    (Some(short.to_string()), Some(subject.to_string()))
}

pub(in crate::api) async fn agent_list(core: Ctx<'_>, p: AgentListParams) -> Result<AgentListResult, RpcError> {
    hydrate_runs(core)?;
    let coordinator_ok = identity::coordinator(core.core, p.coordinator_token.as_deref());
    let authority = load_authority(&super::orch_dir(core.core))?;
    let now = crate::runtime::now_ms();
    if coordinator_ok && p.run_capability.is_none() {
        super::check_coordinator_file_active(&authority, now)?;
    }
    let (mut prepared, hidden) = {
        let st = core.lock();
        let core_state = st.orchestration.core.state();
        let sources = ProjectionSources {
            agents: &core_state.agents,
            nodes: &core_state.nodes,
            workspaces: &st.orchestration.workspaces.workspaces,
            worktree_handles: &core_state.worktree_handles,
            terminals: &st.reg.terminals,
            runs: st.orchestration.core.runs().values().collect(),
            batch_items: core_state
                .batches
                .records
                .values()
                .flat_map(|record| record.items.iter().map(move |item| (item, record.created_ms)))
                .collect(),
            deterministic_results: &core_state.deterministic_results,
            authority: &authority,
            now_ms: now,
        };
        let scope = resolve_scope(&sources, &p, coordinator_ok)?;
        select_rows(&sources, &scope, &p)
    };
    if p.child.is_some() && prepared.is_empty() {
        return Err(RpcError::new(
            "not_found",
            format!("child {} not found", p.child.as_deref().unwrap_or_default()),
            "run `torcho child list --all`",
        ));
    }

    let mut cache: HashMap<String, (Option<String>, Option<String>)> = HashMap::new();
    for row in &mut prepared {
        if row.view.kind.as_deref() == Some("cmd") {
            continue;
        }
        let Some(path) = row.workspace_path.as_deref().filter(|path| Path::new(path).is_dir()) else { continue };
        if !cache.contains_key(path) {
            let observed = observe_head(Path::new(path)).await;
            cache.insert(path.to_string(), observed);
        }
        if let Some((commit, title)) = cache.get(path) {
            row.view.commit = commit.clone();
            row.view.title = title.clone();
        }
    }
    Ok(AgentListResult { agents: prepared.into_iter().map(|row| row.view).collect(), hidden })
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn agent(uuid: &str, handle: &str, state: &str, parent: Option<&str>) -> AgentRow {
        serde_json::from_value(json!({
            "agent_uuid": uuid, "handle": handle, "display_name": handle, "revision": 0,
            "state": state, "parent_agent_uuid": parent,
            "sandbox_state": {"state": "disabled"}, "window_mode": "visible"
        }))
        .unwrap()
    }

    fn run(run_id: &str, attempt: u32, work_role: &str, role: &str) -> Run {
        serde_json::from_value(json!({
            "run_id": run_id, "node_uuid": format!("node-{run_id}"), "agent_uuid": format!("agent-for-{run_id}"),
            "attempt": attempt, "state": "active",
            "reclaim_policy": "when_done", "survival": "independent",
            "role": role, "work_role": work_role,
            "claim": {"scope": "unscoped", "files": [], "resources": []},
            "task": {"change": "c", "leaf": "l", "source": "openspec"},
            "terminal": "t1", "workspace_id": "ws1",
            "evidence": {"recorded": false}, "report": {"status": "preserved", "attempt": attempt},
            "last_exit": {}, "acceptance": [], "created_ms": 1, "updated_ms": attempt as u64, "history": []
        }))
        .unwrap()
    }

    fn batch_item(agent_uuid: Option<&str>, node_uuid: Option<&str>, role: &str, attempt: u32) -> BatchItem {
        serde_json::from_value(json!({
            "target": {"kind": "new"},
            "effective": {"role": role},
            "node_uuid": node_uuid,
            "agent_uuid": agent_uuid,
            "attempt": attempt,
            "state": "started"
        }))
        .unwrap()
    }

    fn command_item(node_uuid: &str, terminal: &str) -> BatchItem {
        serde_json::from_value(json!({
            "target": {"kind": "cmd", "shell": "printf cmd"},
            "effective": {"role": "cmd"},
            "node_uuid": node_uuid,
            "attempt": 1,
            "reserved_terminal_id": terminal,
            "state": "started"
        }))
        .unwrap()
    }

    fn command_node(node_uuid: &str) -> NodeRow {
        serde_json::from_value(json!({
            "node_uuid": node_uuid,
            "handle": format!("node-{node_uuid}"),
            "node_kind": "command",
            "title": "command",
            "summary": "command",
            "revision": 0,
            "state": "active",
            "attempt": 1
        }))
        .unwrap()
    }

    fn command_result(summary: &str) -> crate::orchestration::run::DeterministicResult {
        serde_json::from_value(json!({
            "ended": true,
            "outcome": "completed",
            "exit_code": 0,
            "output_summary": summary
        }))
        .unwrap()
    }

    fn child_terminal_owned(
        registry: &mut crate::terminals::Registry,
        parent: &str,
        handle: Option<&str>,
        owner: Option<&str>,
    ) -> crate::terminals::Terminal {
        let id = registry
            .create(
                crate::terminals::NewTerminal {
                    argv: vec!["sh".into()],
                    cwd: "/tmp".into(),
                    parent: Some(parent.into()),
                    ..Default::default()
                },
                10,
            )
            .unwrap();
        if let Some(handle) = handle {
            registry
                .assign_terminal_label(
                    id,
                    crate::terminals::CHILD_LABEL_SPACE,
                    Some(handle),
                    crate::terminals::LabelSource::Dispatch,
                    owner,
                )
                .unwrap();
        }
        registry.terminals.get(&id).unwrap().clone()
    }

    fn child_terminal(
        registry: &mut crate::terminals::Registry,
        parent: &str,
        handle: Option<&str>,
    ) -> crate::terminals::Terminal {
        child_terminal_owned(registry, parent, handle, None)
    }

    fn empty_sources<'a>(
        agents: &'a BTreeMap<String, AgentRow>,
        runs: Vec<&'a Run>,
        batch_items: Vec<(&'a BatchItem, u64)>,
    ) -> ProjectionSources<'a> {
        ProjectionSources {
            agents,
            nodes: &EMPTY_NODES,
            workspaces: &EMPTY_WORKSPACES,
            worktree_handles: &EMPTY_WORKTREE_HANDLES,
            terminals: &EMPTY_TERMINALS,
            runs,
            batch_items,
            deterministic_results: &EMPTY_RESULTS,
            authority: &EMPTY_AUTHORITY,
            now_ms: 1_000,
        }
    }

    static EMPTY_NODES: std::sync::LazyLock<BTreeMap<String, NodeRow>> = std::sync::LazyLock::new(BTreeMap::new);
    static EMPTY_WORKSPACES: std::sync::LazyLock<BTreeMap<String, WorkspaceRecord>> =
        std::sync::LazyLock::new(BTreeMap::new);
    static EMPTY_WORKTREE_HANDLES: std::sync::LazyLock<BTreeMap<String, String>> =
        std::sync::LazyLock::new(BTreeMap::new);
    static EMPTY_TERMINALS: std::sync::LazyLock<BTreeMap<u32, Terminal>> = std::sync::LazyLock::new(BTreeMap::new);
    static EMPTY_AUTHORITY: std::sync::LazyLock<AuthorityFile> = std::sync::LazyLock::new(AuthorityFile::default);
    static EMPTY_RESULTS: std::sync::LazyLock<BTreeMap<String, crate::orchestration::run::DeterministicResult>> =
        std::sync::LazyLock::new(BTreeMap::new);

    #[test]
    fn role_skips_permission_tier_and_run_handle_uses_node_handle_only() {
        let mut a = agent("agent-a", "executor-7", "idle", Some("parent-p"));
        a.terminal_address = Some("t1".into());
        let r1 = run("run-a", 1, "executor", "worker");
        let r2 = run("run-a", 2, "", "reviewer");
        let authority = AuthorityFile::default();
        let mut agents = BTreeMap::new();
        agents.insert(a.agent_uuid.clone(), a);
        let mut nodes = BTreeMap::new();
        let node: NodeRow = serde_json::from_value(json!({
            "node_uuid": "run-a",
            "handle": "node-handle-9",
            "node_kind": "task",
            "title": "node",
            "summary": "node",
            "revision": 0,
            "state": "active",
            "attempt": 2
        }))
        .unwrap();
        nodes.insert("run-a".to_string(), node);
        let s = ProjectionSources {
            agents: &agents,
            nodes: &nodes,
            workspaces: &BTreeMap::new(),
            worktree_handles: &BTreeMap::new(),
            terminals: &BTreeMap::new(),
            runs: vec![&r1, &r2],
            batch_items: Vec::new(),
            deterministic_results: &EMPTY_RESULTS,
            authority: &authority,
            now_ms: 1_000,
        };
        let a_ref = s.agents.get("agent-a").unwrap();
        assert_eq!(agent_role(&s, a_ref, None), None, "Run.role is a permission tier, never a work role");
        assert_eq!(agent_run_handle(&s, a_ref, None).as_deref(), Some("node-handle-9"));

        let s_empty = ProjectionSources {
            agents: &agents,
            nodes: &BTreeMap::new(),
            workspaces: &BTreeMap::new(),
            worktree_handles: &BTreeMap::new(),
            terminals: &BTreeMap::new(),
            runs: Vec::new(),
            batch_items: Vec::new(),
            deterministic_results: &EMPTY_RESULTS,
            authority: &authority,
            now_ms: 1_000,
        };
        assert_eq!(agent_run_handle(&s_empty, a_ref, None), None, "never truncates a UUID into a run handle");
    }

    fn role_grant(
        id: &str,
        agent_uuid: &str,
        preset: Option<&str>,
        source: Option<&str>,
        status: crate::orchestration::authority::GrantStatus,
        expires_at_ms: Option<u64>,
    ) -> PermissionGrant {
        PermissionGrant {
            grant_id: id.into(),
            parent_grant_id: Some("parent-grant".into()),
            issuer: Principal::Agent("parent".into()),
            grantee: Principal::Agent(agent_uuid.into()),
            domain: crate::orchestration::authority::AuthorityDomain::ScopedGrant,
            rules: Vec::new(),
            expires_at_ms,
            budget_limit: None,
            revocation_epoch: 0,
            one_time: false,
            consumed: false,
            status,
            bound_params_digest: None,
            preset: preset.map(str::to_string),
            source: source.map(str::to_string),
            content_digest: None,
        }
    }

    fn authority_with(grants: Vec<PermissionGrant>) -> AuthorityFile {
        AuthorityFile { grants: grants.into_iter().map(|g| (g.grant_id.clone(), g)).collect(), ..Default::default() }
    }

    #[test]
    fn authority_role_maps_only_unambiguous_builtin_presets_and_never_falls_back_when_ambiguous() {
        use crate::orchestration::authority::GrantStatus;
        let id = "child-agent";
        for (preset, expected) in [
            ("Architect", Some("architect")),
            ("Planner", Some("planner")),
            ("Executor", Some("executor")),
            ("Researcher", Some("researcher")),
            ("Verifier", None),
        ] {
            let auth = authority_with(vec![role_grant(
                "g1",
                id,
                Some(preset),
                Some(SOURCE_BUILTIN),
                GrantStatus::Active,
                None,
            )]);
            assert_eq!(authority_role_for(&auth, id, 1_000), Some(expected.map(str::to_string)), "{preset}");
        }

        for (preset, source) in [
            (Some("CustomExec"), Some(SOURCE_USER_ROLES_JSON)),
            (Some("Executor"), Some(SOURCE_REPO_ROLES_JSON)),
            (None, Some(SOURCE_DISPATCH_INLINE_JSON)),
            (Some("InlineVerifier"), Some(SOURCE_DISPATCH_ROLE_FILE)),
        ] {
            let auth = authority_with(vec![role_grant("g1", id, preset, source, GrantStatus::Active, None)]);
            assert_eq!(authority_role_for(&auth, id, 1_000), Some(None), "{preset:?} {source:?}");
        }

        let stale_run = run("child-agent", 1, "reviewer", "reviewer");
        let item = batch_item(Some(id), Some("child-agent"), "reviewer", 1);
        let mut child = agent(id, "child-h", "idle", Some("parent"));
        child.terminal_address = Some("t1".into());
        let mut agents = BTreeMap::new();
        agents.insert(child.agent_uuid.clone(), child);
        let mut terminals = BTreeMap::new();
        let mut registry = crate::terminals::Registry::default();
        let label_map = BTreeMap::from([("torcho.role".to_string(), "reviewer".to_string())]);
        let tid = registry
            .create(
                crate::terminals::NewTerminal { argv: vec!["sh".into()], labels: label_map, ..Default::default() },
                1,
            )
            .unwrap();
        let term = registry.terminals.get(&tid).unwrap().clone();
        terminals.insert(1, term);
        let auth = authority_with(vec![role_grant(
            "g1",
            id,
            Some("Executor"),
            Some(SOURCE_BUILTIN),
            GrantStatus::Active,
            None,
        )]);
        let s = ProjectionSources {
            agents: &agents,
            nodes: &BTreeMap::new(),
            workspaces: &BTreeMap::new(),
            worktree_handles: &BTreeMap::new(),
            terminals: &terminals,
            runs: vec![&stale_run],
            batch_items: vec![(&item, 1)],
            deterministic_results: &EMPTY_RESULTS,
            authority: &auth,
            now_ms: 1_000,
        };
        let a_ref = s.agents.get(id).unwrap();
        assert_eq!(agent_role(&s, a_ref, Some(&item)).as_deref(), Some("executor"));

        let ambiguous = authority_with(vec![role_grant(
            "g1",
            id,
            Some("Verifier"),
            Some(SOURCE_BUILTIN),
            GrantStatus::Active,
            None,
        )]);
        let s_amb = ProjectionSources { authority: &ambiguous, ..s };
        assert_eq!(
            agent_role(&s_amb, a_ref, Some(&item)),
            None,
            "ambiguous current grant never falls back to reviewer"
        );
    }

    #[test]
    fn authority_role_handles_inactive_conflicting_fork_and_one_time_grants() {
        use crate::orchestration::authority::GrantStatus;
        let id = "child-x";
        let active_exec = role_grant("g-exec", id, Some("Executor"), Some(SOURCE_BUILTIN), GrantStatus::Active, None);
        for inactive in [
            role_grant("g-rev", id, Some("Executor"), Some(SOURCE_BUILTIN), GrantStatus::Revoked, None),
            role_grant("g-exp", id, Some("Executor"), Some(SOURCE_BUILTIN), GrantStatus::Active, Some(1_000)),
            {
                let mut g = role_grant("g-con", id, Some("Executor"), Some(SOURCE_BUILTIN), GrantStatus::Active, None);
                g.consumed = true;
                g
            },
        ] {
            let auth = authority_with(vec![inactive]);
            assert_eq!(authority_role_for(&auth, id, 1_000), Some(None), "non-effective role history gives null");
        }

        let two_same = authority_with(vec![
            active_exec.clone(),
            role_grant("g-exec-2", id, Some("Executor"), Some(SOURCE_BUILTIN), GrantStatus::Active, None),
        ]);
        assert_eq!(authority_role_for(&two_same, id, 1_000), Some(Some("executor".into())));

        let conflicting = authority_with(vec![
            active_exec.clone(),
            role_grant("g-plan", id, Some("Planner"), Some(SOURCE_BUILTIN), GrantStatus::Active, None),
        ]);
        assert_eq!(authority_role_for(&conflicting, id, 1_000), Some(None));

        let mixed_unmapped = authority_with(vec![
            active_exec.clone(),
            role_grant("g-ver", id, Some("Verifier"), Some(SOURCE_BUILTIN), GrantStatus::Active, None),
        ]);
        assert_eq!(authority_role_for(&mixed_unmapped, id, 1_000), Some(None));

        for non_assignment in [
            role_grant("g-fork", id, Some("Architect"), Some("fork:g-root"), GrantStatus::Active, None),
            {
                let mut g = role_grant("g-once", id, Some("Executor"), Some(SOURCE_BUILTIN), GrantStatus::Active, None);
                g.one_time = true;
                g
            },
            role_grant("g-other", "other-agent", Some("Executor"), Some(SOURCE_BUILTIN), GrantStatus::Active, None),
        ] {
            let auth = authority_with(vec![non_assignment]);
            assert_eq!(
                authority_role_for(&auth, id, 1_000),
                None,
                "non-role-assignment grants leave admission fallback"
            );
        }
    }

    #[test]
    fn scope_resolution_rejects_bogus_capability_without_downgrading() {
        let parent = agent("agent-parent", "planner-1", "active", None);
        let mut agents = BTreeMap::new();
        agents.insert(parent.agent_uuid.clone(), parent);
        let s = empty_sources(&agents, Vec::new(), Vec::new());
        let p = AgentListParams {
            run_capability: Some("bad-token".into()),
            coordinator_token: Some("valid-coord".into()),
            ..Default::default()
        };
        assert_eq!(resolve_scope(&s, &p, true).unwrap_err().kind, "role_denied");
    }

    #[test]
    fn run_capability_requires_explicit_generation_even_when_run_generation_is_null() {
        let token = "00112233445566778899aabbccddeeff00112233445566778899aabbccddeeff";
        let parent = agent("agent-parent", "planner-1", "active", None);
        let child = agent("agent-child", "executor-1", "idle", Some("agent-parent"));
        let mut agents = BTreeMap::new();
        agents.insert(parent.agent_uuid.clone(), parent);
        agents.insert(child.agent_uuid.clone(), child);
        let mut record = run("run-parent", 1, "planner", "worker");
        record.terminal = Some("t1".into());
        record.workspace_id = Some("ws1".into());
        record.capability_digest = Some(identity::digest(token).unwrap());
        record.capability_generation = None;
        let s = empty_sources(&agents, vec![&record], Vec::new());
        let missing = AgentListParams {
            run_capability: Some(token.into()),
            coordinator_token: Some("valid-coord".into()),
            ..Default::default()
        };
        assert_eq!(resolve_scope(&s, &missing, true).unwrap_err().kind, "role_denied");
        let null_generation = AgentListParams { run_generation: None, ..missing.clone() };
        assert_eq!(resolve_scope(&s, &null_generation, true).unwrap_err().kind, "role_denied");
        let mut generated = null_generation;
        generated.run_generation = Some(0);
        assert_eq!(resolve_scope(&s, &generated, true).unwrap_err().kind, "role_denied");
    }

    #[test]
    fn batch_item_resolves_agent_and_role_when_terminal_and_run_id_are_unavailable() {
        let mut registry = crate::terminals::Registry::default();
        let child_term = child_terminal_owned(&mut registry, "t-host", Some("executor-1"), Some("agent-child"));
        let role_only_term = child_terminal_owned(&mut registry, "t-host", Some("reviewer-1"), Some("agent-role-only"));
        let terminals = BTreeMap::from([(child_term.id(), child_term.clone()), (role_only_term.id(), role_only_term.clone())]);
        let token = "00112233445566778899aabbccddeeff00112233445566778899aabbccddeeff";
        let parent = agent("agent-parent", "planner-1", "active", None);
        let mut child = agent("agent-child", "executor-1", "idle", Some("agent-parent"));
        child.terminal_address = Some(child_term.address.clone());
        let mut role_only_child = agent("agent-role-only", "reviewer-1", "idle", Some("agent-parent"));
        role_only_child.terminal_address = Some(role_only_term.address.clone());
        let mut agents = BTreeMap::new();
        agents.insert(parent.agent_uuid.clone(), parent);
        agents.insert(child.agent_uuid.clone(), child);
        agents.insert(role_only_child.agent_uuid.clone(), role_only_child);
        let mut record = run("run-node-9", 1, "executor", "worker");
        record.terminal = Some("t-unmatched".into());
        record.workspace_id = Some("ws1".into());
        record.capability_digest = Some(identity::digest(token).unwrap());
        record.capability_generation = Some(2);
        let mut child_run = run("run-child-1", 1, "executor", "worker");
        child_run.terminal = Some("t-child-run".into());
        child_run.workspace_id = Some("ws2".into());
        let item = batch_item(Some("agent-parent"), Some("run-node-9"), "planner", 1);
        let child_item = batch_item(Some("agent-child"), Some("run-child-1"), "reviewer", 2);
        let role_only_item = batch_item(Some("agent-role-only"), Some("run-role-only"), "reviewer", 3);
        let s = ProjectionSources {
            agents: &agents,
            nodes: &EMPTY_NODES,
            workspaces: &EMPTY_WORKSPACES,
            worktree_handles: &EMPTY_WORKTREE_HANDLES,
            terminals: &terminals,
            runs: vec![&record, &child_run],
            batch_items: vec![(&item, 10), (&child_item, 20), (&role_only_item, 30)],
            deterministic_results: &EMPTY_RESULTS,
            authority: &EMPTY_AUTHORITY,
            now_ms: 1_000,
        };
        let p = AgentListParams { run_capability: Some(token.into()), run_generation: Some(2), ..Default::default() };
        assert_eq!(
            resolve_scope(&s, &p, false).unwrap(),
            CallerScope::Agent("agent-parent".into()),
            "batch item maps the run capability to the owning agent without matching run_id"
        );
        let listed = select_rows(&s, &CallerScope::Agent("agent-parent".into()), &p).0;
        assert_eq!(listed.len(), 2, "both direct children are listed");
        let listed_child = listed.iter().find(|row| row.view.handle == "executor-1").unwrap();
        assert_eq!(listed_child.view.role.as_deref(), Some("executor"), "run work_role wins over batch effective role");
        let listed_role_only = listed.iter().find(|row| row.view.handle == "reviewer-1").unwrap();
        assert_eq!(
            listed_role_only.view.role.as_deref(),
            Some("reviewer"),
            "batch effective.role fallback applies when no run or terminal role exists"
        );

        let role_sources = empty_sources(&agents, Vec::new(), vec![(&role_only_item, 50)]);
        let role_only_ref = role_sources.agents.get("agent-role-only").unwrap();
        assert_eq!(
            agent_role(&role_sources, role_only_ref, latest_batch_item(&role_sources, "agent-role-only")).as_deref(),
            Some("reviewer"),
            "batch effective.role fallback applies when no run or terminal role exists"
        );
    }

    #[test]
    fn caller_terminal_address_alone_never_authorizes() {
        let mut parent = agent("agent-parent", "planner-1", "active", None);
        parent.terminal_address = Some("t1".into());
        let mut agents = BTreeMap::new();
        agents.insert(parent.agent_uuid.clone(), parent);
        let s = empty_sources(&agents, Vec::new(), Vec::new());
        let caller_only = AgentListParams { caller: Some("t1".into()), ..Default::default() };
        assert_eq!(resolve_scope(&s, &caller_only, false).unwrap_err().kind, "role_denied");
        assert_eq!(resolve_scope(&s, &caller_only, true).unwrap(), CallerScope::Coordinator);
    }

    #[test]
    fn owned_run_without_matching_agent_row_fails_closed_without_run_id_parent_match() {
        let token = "00112233445566778899aabbccddeeff00112233445566778899aabbccddeeff";
        let decoy = agent("child-under-runid", "child-decoy", "idle", Some("run-missing-agent"));
        let mut agents = BTreeMap::new();
        agents.insert(decoy.agent_uuid.clone(), decoy);
        let mut record = run("run-missing-agent", 1, "planner", "worker");
        record.terminal = Some("t-missing".into());
        record.workspace_id = Some("ws1".into());
        record.capability_digest = Some(identity::digest(token).unwrap());
        record.capability_generation = Some(4);
        let s = empty_sources(&agents, vec![&record], Vec::new());
        let p = AgentListParams { run_capability: Some(token.into()), run_generation: Some(4), ..Default::default() };
        assert_eq!(resolve_scope(&s, &p, true).unwrap_err().kind, "role_denied");
    }

    #[test]
    fn cmd_rows_are_direct_parent_scoped_latest_bounded_and_not_hidden_by_command_end() {
        let mut registry = crate::terminals::Registry::default();
        let parent_home = child_terminal(&mut registry, "t-host", None);
        let sibling_home = child_terminal(&mut registry, "t-host", None);
        let own_cmd = child_terminal(&mut registry, &parent_home.address, Some("amber-fox"));
        let sibling_cmd = child_terminal(&mut registry, &sibling_home.address, Some("blue-fox"));
        let agent_owned_id = child_terminal(&mut registry, &parent_home.address, Some("green-fox")).id();
        registry
            .assign_terminal_label(
                agent_owned_id,
                crate::terminals::CHILD_LABEL_SPACE,
                Some("green-fox"),
                crate::terminals::LabelSource::Dispatch,
                Some("agent-owned"),
            )
            .unwrap();
        let agent_owned = registry.terminals.get(&agent_owned_id).unwrap().clone();

        let mut parent = agent("parent-a", "planner-1", "active", None);
        parent.terminal_address = Some(parent_home.address.clone());
        let mut sibling = agent("parent-b", "planner-2", "active", None);
        sibling.terminal_address = Some(sibling_home.address.clone());
        let mut child = agent("child-agent", "executor-1", "idle", Some("parent-a"));
        child.terminal_address = Some("t-child".into());
        let agents = BTreeMap::from([
            (parent.agent_uuid.clone(), parent),
            (sibling.agent_uuid.clone(), sibling),
            (child.agent_uuid.clone(), child),
        ]);
        let own_node = "cmd-own";
        let sibling_node = "cmd-sibling";
        let latest_node = "cmd-latest";
        let owned_node = "cmd-owned";
        let nodes = BTreeMap::from([
            (own_node.to_string(), command_node(own_node)),
            (sibling_node.to_string(), command_node(sibling_node)),
            (latest_node.to_string(), command_node(latest_node)),
            (owned_node.to_string(), command_node(owned_node)),
        ]);
        let stale = command_item(own_node, &own_cmd.address);
        let latest = command_item(latest_node, &own_cmd.address);
        let foreign = command_item(sibling_node, &sibling_cmd.address);
        let owned = command_item(owned_node, &agent_owned.address);
        let batch_items = vec![(&stale, 1), (&latest, 2), (&foreign, 2), (&owned, 2)];
        let results = BTreeMap::from([
            (latest_node.to_string(), command_result("line-1 api_key=sk-1234567890abcdefghijkl\nline-2 tail")),
            (owned_node.to_string(), command_result("agent terminal")),
        ]);
        let terminals =
            BTreeMap::from([(own_cmd.id(), own_cmd), (sibling_cmd.id(), sibling_cmd), (agent_owned.id(), agent_owned)]);
        let sources = ProjectionSources {
            agents: &agents,
            nodes: &nodes,
            workspaces: &EMPTY_WORKSPACES,
            worktree_handles: &EMPTY_WORKTREE_HANDLES,
            terminals: &terminals,
            runs: Vec::new(),
            batch_items,
            deterministic_results: &results,
            authority: &EMPTY_AUTHORITY,
            now_ms: 1_000,
        };
        let params = AgentListParams { commands: true, ..Default::default() };
        let (rows, hidden) = select_rows(&sources, &CallerScope::Agent("parent-a".into()), &params);
        assert_eq!(hidden, None);
        assert_eq!(rows.iter().filter(|row| row.view.kind.as_deref() == Some("cmd")).count(), 1);
        let row = rows.iter().find(|row| row.view.kind.as_deref() == Some("cmd")).unwrap();
        assert_eq!(row.view.handle, "amber-fox");
        assert!(!rows.iter().any(|row| row.view.handle == "green-fox"), "agent terminals are not CMD rows");
        assert_eq!(row.view.state, "ended");
        let tail = row.view.title.as_deref().unwrap();
        assert!(tail.lines().count() <= 2, "{tail}");
        assert!(tail.chars().count() <= 120, "{tail}");
        assert!(!tail.contains("sk-1234567890abcdefghijkl"), "{tail}");

        let coordinator_rows = select_rows(&sources, &CallerScope::Coordinator, &params).0;
        assert!(
            coordinator_rows.iter().all(|row| row.view.kind.as_deref() != Some("cmd")),
            "coordinator scope contains only direct children, not commands owned by top-level agents"
        );
    }

    #[test]
    fn cmd_shell_visibility_tracks_terminal_liveness_after_the_command_ends() {
        let mut registry = crate::terminals::Registry::default();
        let host = child_terminal(&mut registry, "t-host", None);
        let live_shell = child_terminal(&mut registry, &host.address, Some("amber-fox"));
        let dead_shell = child_terminal(&mut registry, &host.address, Some("blue-fox"));
        let mut parent = agent("parent-a", "planner-1", "active", None);
        parent.terminal_address = Some(host.address.clone());
        let agents = BTreeMap::from([(parent.agent_uuid.clone(), parent)]);
        let live_node = "cmd-live";
        let dead_node = "cmd-dead";
        let live_item = command_item(live_node, &live_shell.address);
        let dead_item = command_item(dead_node, &dead_shell.address);
        let nodes = BTreeMap::from([
            (live_node.to_string(), command_node(live_node)),
            (dead_node.to_string(), command_node(dead_node)),
        ]);
        let results = BTreeMap::from([
            (live_node.to_string(), command_result("still idle")),
            (dead_node.to_string(), command_result("shell gone")),
        ]);
        let mut dead_shell = dead_shell;
        dead_shell.state = "finished".into();
        let terminals = BTreeMap::from([(live_shell.id(), live_shell), (dead_shell.id(), dead_shell)]);
        let batch_items = vec![(&live_item, 1), (&dead_item, 1)];
        let sources = ProjectionSources {
            agents: &agents,
            nodes: &nodes,
            workspaces: &EMPTY_WORKSPACES,
            worktree_handles: &EMPTY_WORKTREE_HANDLES,
            terminals: &terminals,
            runs: Vec::new(),
            batch_items,
            deterministic_results: &results,
            authority: &EMPTY_AUTHORITY,
            now_ms: 1_000,
        };
        let params = AgentListParams { commands: true, ..Default::default() };
        let (rows, hidden) = select_rows(&sources, &CallerScope::Agent("parent-a".into()), &params);
        assert_eq!(hidden, Some(1));
        assert_eq!(rows.iter().filter(|row| row.view.kind.as_deref() == Some("cmd")).count(), 1);
        assert_eq!(rows.iter().find(|row| row.view.kind.as_deref() == Some("cmd")).unwrap().view.handle, "amber-fox");

        let all = AgentListParams { commands: true, all: true, ..Default::default() };
        let all_rows = select_rows(&sources, &CallerScope::Agent("parent-a".into()), &all).0;
        assert_eq!(all_rows.iter().filter(|row| row.view.kind.as_deref() == Some("cmd")).count(), 2);
    }

    #[test]
    fn agent_rows_project_bound_child_labels_and_reject_mismatched_bindings() {
        let mut registry = crate::terminals::Registry::default();
        let parent_term = child_terminal_owned(&mut registry, "t-host", Some("amber-fox"), Some("parent-a"));
        let child_term =
            child_terminal_owned(&mut registry, &parent_term.address, Some("blue-otter"), Some("child-bound"));
        let mut stale_term =
            child_terminal_owned(&mut registry, &parent_term.address, Some("stale-fox"), Some("child-stale"));
        stale_term.terminal_label.as_mut().unwrap().terminal_id = "t999".into();
        let mut other_space_term =
            child_terminal_owned(&mut registry, &parent_term.address, Some("other-fox"), Some("child-other"));
        other_space_term.terminal_label.as_mut().unwrap().space = "ws-1".into();

        let mut parent = agent("parent-a", "planner-1", "active", None);
        parent.terminal_address = Some(parent_term.address.clone());
        let mut child = agent("child-bound", "executor-1", "idle", Some("parent-a"));
        child.terminal_address = Some(child_term.address.clone());
        let mut stale_child = agent("child-stale", "executor-2", "idle", Some("parent-a"));
        stale_child.terminal_address = Some(stale_term.address.clone());
        let mut other_child = agent("child-other", "executor-3", "idle", Some("parent-a"));
        other_child.terminal_address = Some(other_space_term.address.clone());

        let agents = BTreeMap::from([
            (parent.agent_uuid.clone(), parent),
            (child.agent_uuid.clone(), child),
            (stale_child.agent_uuid.clone(), stale_child),
            (other_child.agent_uuid.clone(), other_child),
        ]);
        let terminals = BTreeMap::from([
            (parent_term.id(), parent_term),
            (child_term.id(), child_term),
            (stale_term.id(), stale_term),
            (other_space_term.id(), other_space_term),
        ]);
        let sources = ProjectionSources {
            agents: &agents,
            nodes: &EMPTY_NODES,
            workspaces: &EMPTY_WORKSPACES,
            worktree_handles: &EMPTY_WORKTREE_HANDLES,
            terminals: &terminals,
            runs: Vec::new(),
            batch_items: Vec::new(),
            deterministic_results: &EMPTY_RESULTS,
            authority: &EMPTY_AUTHORITY,
            now_ms: 1_000,
        };
        let params = AgentListParams { parent: true, ..Default::default() };
        let (rows, hidden) = select_rows(&sources, &CallerScope::Agent("parent-a".into()), &params);
        assert_eq!(hidden, None);
        let handles: Vec<&str> = rows.iter().map(|row| row.view.handle.as_str()).collect();
        assert_eq!(handles, vec!["", "", "blue-otter"]);
        for row in &rows {
            assert_eq!(row.view.parent, Some(Some("amber-fox".to_string())));
        }
    }
}
