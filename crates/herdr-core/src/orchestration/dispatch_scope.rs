//! Pure dispatch-scope model and validator for `change`, single `task`, and
//! `task_set` admission inputs. Performs no IO and never mutates runtime state.

use crate::orchestration::authority::WriteScope;
use crate::orchestration::graph::Pattern;
use crate::orchestration::run::{ClaimScope, ClaimSnapshot, TaskKey, valid_direct_task_id};
use crate::rpc::RpcError;
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet, VecDeque};

#[derive(Serialize, Deserialize, JsonSchema, Clone, Copy, Debug, Default, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum DispatchTopology {
    #[default]
    SerialSameAgent,
    ParallelDisjointWorktrees,
}

#[derive(Serialize, Deserialize, JsonSchema, Clone, Debug, PartialEq)]
#[serde(tag = "source", rename_all = "snake_case")]
pub enum MemberSpec {
    #[serde(rename = "openspec")]
    OpenSpec {
        change: String,
        leaf_id: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        claim: Option<ClaimSnapshot>,
    },
    Direct {
        task_id: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        title: Option<String>,
        claim: ClaimSnapshot,
    },
}

#[derive(Serialize, Deserialize, Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct ScopeEdge {
    pub from: TaskKey,
    pub to: TaskKey,
}

#[derive(Serialize, Deserialize, Clone, Debug, PartialEq)]
pub struct ResolvedMember {
    pub key: TaskKey,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub title: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub claim: Option<ClaimSnapshot>,
    pub topology: DispatchTopology,
}

#[derive(Serialize, Deserialize, Clone, Debug, PartialEq)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum DispatchScope {
    Task(ResolvedMember),
    TaskSet { topology: DispatchTopology, members: Vec<ResolvedMember>, edges: Vec<ScopeEdge> },
    Change { change: String, topology: DispatchTopology },
}

impl DispatchScope {
    pub fn topology(&self) -> DispatchTopology {
        match self {
            DispatchScope::Task(member) => member.topology,
            DispatchScope::TaskSet { topology, .. } | DispatchScope::Change { topology, .. } => *topology,
        }
    }

    pub fn requires_distinct_worktrees(&self) -> bool {
        matches!(self.topology(), DispatchTopology::ParallelDisjointWorktrees)
    }

    pub fn member_keys(&self) -> Vec<TaskKey> {
        match self {
            DispatchScope::Task(member) => vec![member.key.clone()],
            DispatchScope::TaskSet { members, .. } => members.iter().map(|m| m.key.clone()).collect(),
            DispatchScope::Change { .. } => Vec::new(),
        }
    }
}

#[derive(Serialize, Deserialize, Clone, Debug, Default, PartialEq)]
pub struct DispatchScopeRequest {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub change: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub leaf_id: Option<String>,
    #[serde(default)]
    pub direct: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub task_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub title: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub claim: Option<ClaimSnapshot>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub dependencies: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub task_set: Option<Vec<MemberSpec>>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub edges: Vec<ScopeEdge>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub topology: Option<DispatchTopology>,
}

/// Why a task's declared write scope falls outside an agent's write grant.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum WriteScopeViolation {
    UnscopedTask,
    WholeRepositoryRequired,
    NoWriteGrant,
    OutOfScope { pattern: String },
}

impl WriteScopeViolation {
    pub fn kind(&self) -> &'static str {
        "write_scope_out_of_scope"
    }
}

impl std::fmt::Display for WriteScopeViolation {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            WriteScopeViolation::UnscopedTask => {
                write!(f, "task declares no write scope; only a whole_repository write grant can claim it")
            }
            WriteScopeViolation::WholeRepositoryRequired => {
                write!(f, "task declares the whole repository; a whole_repository write grant is required")
            }
            WriteScopeViolation::NoWriteGrant => write!(f, "agent holds no code:write allow grant for this task"),
            WriteScopeViolation::OutOfScope { pattern } => {
                write!(f, "task file {pattern} is outside the agent write scope")
            }
        }
    }
}

/// Whether `agent`'s write scope covers everything `task` declares to write.
pub fn write_scope_covers(agent: &WriteScope, task: &ClaimSnapshot) -> Result<(), WriteScopeViolation> {
    match (&task.scope, agent) {
        (ClaimScope::Unscoped, WriteScope::WholeRepository) => Ok(()),
        (ClaimScope::Unscoped, WriteScope::Patterns(_) | WriteScope::Empty) => Err(WriteScopeViolation::UnscopedTask),
        (ClaimScope::WholeRepository | ClaimScope::Proven, WriteScope::WholeRepository) => Ok(()),
        (ClaimScope::WholeRepository | ClaimScope::Proven, WriteScope::Empty) => Err(WriteScopeViolation::NoWriteGrant),
        (ClaimScope::WholeRepository, WriteScope::Patterns(_)) => Err(WriteScopeViolation::WholeRepositoryRequired),
        (ClaimScope::Proven, WriteScope::Patterns(scopes)) => {
            let agent_patterns: Vec<Pattern> = scopes.iter().filter_map(|scope| Pattern::parse(scope)).collect();
            for file in &task.files {
                let covered = Pattern::parse(file).is_some_and(|file_pattern| {
                    agent_patterns.iter().any(|agent_pattern| agent_pattern.covers(&file_pattern))
                });
                if !covered {
                    return Err(WriteScopeViolation::OutOfScope { pattern: file.clone() });
                }
            }
            Ok(())
        }
    }
}

fn check_write_scope(agent: &WriteScope, claim: &ClaimSnapshot) -> Result<(), RpcError> {
    write_scope_covers(agent, claim).map_err(|violation| {
        RpcError::new(violation.kind(), violation.to_string(), "widen the agent write scope or pick a task inside it")
    })
}

pub fn parse(req: DispatchScopeRequest) -> Result<DispatchScope, RpcError> {
    parse_with_write_scope(req, &WriteScope::WholeRepository)
}

/// Parses a dispatch request for an agent holding `write_scope`, refusing direct and
/// `task_set` claims that name files outside it before any run is created.
pub fn parse_with_write_scope(req: DispatchScopeRequest, write_scope: &WriteScope) -> Result<DispatchScope, RpcError> {
    let has_task_set = req.task_set.is_some();
    let has_direct_single = req.direct
        || req.task_id.is_some()
        || req.title.is_some()
        || req.claim.is_some()
        || !req.dependencies.is_empty();
    let has_change = req.change.is_some();
    let has_leaf = req.leaf_id.is_some();
    let topology = req.topology.unwrap_or_default();

    if has_task_set {
        let mut conflicts = Vec::new();
        if has_change {
            conflicts.push("change");
        }
        if has_leaf {
            conflicts.push("leaf_id");
        }
        if req.direct {
            conflicts.push("direct");
        }
        if req.task_id.is_some() {
            conflicts.push("task_id");
        }
        if req.title.is_some() {
            conflicts.push("title");
        }
        if req.claim.is_some() {
            conflicts.push("claim");
        }
        if !req.dependencies.is_empty() {
            conflicts.push("dependencies");
        }
        if !conflicts.is_empty() {
            return Err(RpcError::invalid_params(format!(
                "task_set refuses single-task or change fields: {}",
                conflicts.join(", ")
            )));
        }
        let specs = req.task_set.unwrap_or_default();
        return parse_task_set(specs, req.edges, topology, write_scope);
    }

    if has_direct_single {
        if has_change || has_leaf {
            return Err(RpcError::invalid_params(
                "direct single-task mode refuses change and leaf_id; pass direct with task_id and claim",
            ));
        }
        if !req.edges.is_empty() {
            return Err(RpcError::invalid_params(
                "direct single-task mode refuses task_set edges; use task_set for ordered members",
            ));
        }
        if !req.dependencies.is_empty() {
            return Err(RpcError::invalid_params(
                "direct single-task mode refuses dependency flags; use task_set for ordered members",
            ));
        }
        if !req.direct {
            return Err(RpcError::invalid_params(
                "direct single-task fields require direct=true; do not mix unflagged direct fields with other modes",
            ));
        }
        let task_id =
            req.task_id.ok_or_else(|| RpcError::invalid_params("direct single-task mode requires task_id"))?;
        if !valid_direct_task_id(&task_id) {
            return Err(RpcError::invalid_params(format!(
                "task_id {task_id:?} must be 1 to 128 ASCII bytes starting with a letter or digit, then letters, digits, dots, underscores, or hyphens"
            )));
        }
        let claim = req.claim.ok_or_else(|| {
            RpcError::invalid_params("direct single-task mode requires an explicit write scope claim")
        })?;
        validate_direct_claim(&claim)?;
        check_write_scope(write_scope, &claim)?;
        return Ok(DispatchScope::Task(ResolvedMember {
            key: TaskKey::Direct(task_id),
            title: req.title,
            claim: Some(claim),
            topology,
        }));
    }

    if !req.edges.is_empty() {
        return Err(RpcError::invalid_params("edges are valid only with task_set"));
    }

    if has_change {
        let change = req.change.unwrap_or_default();
        validate_openspec_token("change", &change)?;
        if has_leaf {
            let leaf_id = req.leaf_id.unwrap_or_default();
            validate_openspec_token("leaf_id", &leaf_id)?;
            return Ok(DispatchScope::Task(ResolvedMember {
                key: TaskKey::OpenSpec(change, leaf_id),
                title: None,
                claim: None,
                topology,
            }));
        }
        return Ok(DispatchScope::Change { change, topology });
    }

    if has_leaf {
        return Err(RpcError::invalid_params("leaf_id requires change"));
    }

    Err(RpcError::invalid_params(
        "dispatch scope requires one of: change, task (change+leaf_id or direct), or task_set",
    ))
}

fn parse_task_set(
    specs: Vec<MemberSpec>,
    edges: Vec<ScopeEdge>,
    topology: DispatchTopology,
    write_scope: &WriteScope,
) -> Result<DispatchScope, RpcError> {
    if specs.is_empty() {
        return Err(RpcError::invalid_params("task_set cannot be empty; declare at least one member"));
    }
    let mut seen_keys = BTreeSet::new();
    let mut members = Vec::with_capacity(specs.len());
    for spec in specs {
        let member = match spec {
            MemberSpec::OpenSpec { change, leaf_id, claim } => {
                validate_openspec_token("change", &change)?;
                validate_openspec_token("leaf_id", &leaf_id)?;
                if let Some(claim) = &claim {
                    claim.validate().map_err(RpcError::invalid_params)?;
                    check_write_scope(write_scope, claim)?;
                }
                ResolvedMember { key: TaskKey::OpenSpec(change, leaf_id), title: None, claim, topology }
            }
            MemberSpec::Direct { task_id, title, claim } => {
                if !valid_direct_task_id(&task_id) {
                    return Err(RpcError::invalid_params(format!(
                        "task_id {task_id:?} must be 1 to 128 ASCII bytes starting with a letter or digit, then letters, digits, dots, underscores, or hyphens"
                    )));
                }
                validate_direct_claim(&claim)?;
                check_write_scope(write_scope, &claim)?;
                ResolvedMember { key: TaskKey::Direct(task_id), title, claim: Some(claim), topology }
            }
        };
        if !seen_keys.insert(member.key.clone()) {
            return Err(RpcError::invalid_params(format!("task_set contains duplicate member {:?}", member.key)));
        }
        members.push(member);
    }

    let ordered_indices = validate_edges(&members, &seen_keys, &edges)?;
    let ordered_members = if edges.is_empty() {
        members
    } else {
        let mut by_index: Vec<Option<ResolvedMember>> = members.into_iter().map(Some).collect();
        ordered_indices.into_iter().filter_map(|idx| by_index[idx].take()).collect()
    };

    Ok(DispatchScope::TaskSet { topology, members: ordered_members, edges })
}

fn validate_edges(
    members: &[ResolvedMember],
    member_keys: &BTreeSet<TaskKey>,
    edges: &[ScopeEdge],
) -> Result<Vec<usize>, RpcError> {
    if edges.is_empty() {
        return Ok((0..members.len()).collect());
    }
    let key_to_index: BTreeMap<&TaskKey, usize> =
        members.iter().enumerate().map(|(index, member)| (&member.key, index)).collect();
    let mut seen_edges = BTreeSet::new();
    let mut indegree = vec![0usize; members.len()];
    let mut outgoing: Vec<Vec<usize>> = vec![Vec::new(); members.len()];

    for edge in edges {
        if edge.from == edge.to {
            return Err(RpcError::invalid_params(format!("task_set edge {:?} cannot reference itself", edge.from)));
        }
        if !member_keys.contains(&edge.from) {
            return Err(RpcError::invalid_params(format!(
                "task_set edge source {:?} is not a member of the task_set",
                edge.from
            )));
        }
        if !member_keys.contains(&edge.to) {
            return Err(RpcError::invalid_params(format!(
                "task_set edge target {:?} is not a member of the task_set",
                edge.to
            )));
        }
        if !seen_edges.insert(edge) {
            return Err(RpcError::invalid_params(format!(
                "task_set contains duplicate edge {:?} -> {:?}",
                edge.from, edge.to
            )));
        }
        let from_idx = key_to_index[&edge.from];
        let to_idx = key_to_index[&edge.to];
        outgoing[from_idx].push(to_idx);
        indegree[to_idx] += 1;
    }

    let mut ready: VecDeque<usize> =
        indegree.iter().enumerate().filter_map(|(index, deg)| (*deg == 0).then_some(index)).collect();
    let mut ordered = Vec::with_capacity(members.len());
    while let Some(index) = ready.pop_front() {
        ordered.push(index);
        for &next in &outgoing[index] {
            indegree[next] -= 1;
            if indegree[next] == 0 {
                ready.push_back(next);
            }
        }
    }
    if ordered.len() != members.len() {
        return Err(RpcError::invalid_params("task_set edges contain a cycle"));
    }
    Ok(ordered)
}

fn validate_direct_claim(claim: &ClaimSnapshot) -> Result<(), RpcError> {
    if matches!(claim.scope, ClaimScope::Unscoped) {
        return Err(RpcError::invalid_params(
            "direct tasks require an explicit write scope: proven files or whole_repository",
        ));
    }
    claim.validate().map_err(RpcError::invalid_params)
}

fn validate_openspec_token(field: &str, value: &str) -> Result<(), RpcError> {
    if value.trim().is_empty() || value.contains('\0') {
        return Err(RpcError::invalid_params(format!("{field} {value:?} must be non-blank and carry no NUL")));
    }
    Ok(())
}

#[cfg(test)]
mod tests;
