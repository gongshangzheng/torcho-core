use super::*;
use crate::orchestration::roles::WorkRole;
use std::collections::BTreeSet;

#[derive(Clone, Debug)]
pub(super) struct ResolvedStep {
    pub(super) task: crate::orchestration::run::TaskRef,
    pub(super) claim: crate::orchestration::run::ClaimSnapshot,
    pub(super) acceptance: Vec<String>,
    pub(super) prompt: String,
}

#[derive(Clone, Debug)]
pub(super) struct RawChainStep {
    pub(super) leaf_id: Option<String>,
    pub(super) task_id: Option<String>,
    pub(super) title: Option<String>,
    pub(super) claim: Option<crate::orchestration::run::ClaimSnapshot>,
    pub(super) acceptance: Vec<String>,
    pub(super) prompt: Option<String>,
}

#[derive(Debug)]
pub(super) enum ParsedMode {
    OpenSpec { change: String, leaf_id: String },
    Direct { task_id: String, title: Option<String>, claim: crate::orchestration::run::ClaimSnapshot },
    Chain { direct: bool, change: Option<String>, raw: Vec<RawChainStep> },
}

impl ParsedMode {
    pub(super) fn label(&self) -> String {
        match self {
            ParsedMode::OpenSpec { change, .. } => format!("no leaf of {change} is admitted"),
            ParsedMode::Direct { task_id, .. } => format!("no direct task {task_id} is admitted"),
            ParsedMode::Chain { direct: true, .. } => "no direct chain is admitted".into(),
            ParsedMode::Chain { change, .. } => {
                format!("no leaf chain of {} is admitted", change.as_deref().unwrap_or_default())
            }
        }
    }
}

pub(super) enum DelegateMode {
    OpenSpec { change: String, leaf_id: String },
    Direct { task_id: String, title: Option<String>, claim: crate::orchestration::run::ClaimSnapshot },
    Chain { direct: bool, steps: Vec<ResolvedStep> },
}

impl DelegateMode {
    pub(super) fn task_key(&self) -> crate::orchestration::run::TaskKey {
        use crate::orchestration::run::TaskKey;
        match self {
            DelegateMode::OpenSpec { change, leaf_id } => TaskKey::OpenSpec(change.clone(), leaf_id.clone()),
            DelegateMode::Direct { task_id, .. } => TaskKey::Direct(task_id.clone()),
            DelegateMode::Chain { steps, .. } => steps[0].task.key(),
        }
    }
}

pub(super) fn resolve_leaf(leaves: &[graph::Leaf], selector: &str, change: &str) -> Result<graph::Leaf, RpcError> {
    let candidates = |matches: &[&graph::Leaf]| {
        matches.iter().map(|l| format!("{} (position {})", l.id, l.position)).collect::<Vec<_>>().join(", ")
    };
    let ambiguous = |matches: &[&graph::Leaf], why: &str| {
        RpcError::invalid_params(format!(
            "leaf selector {selector:?} is ambiguous in change {change} ({why}): {}",
            candidates(matches)
        ))
        .with_hint(format!(
            "leaf_id accepts a full id, a position, or a unique id prefix of at least 4 characters; run `torcho graph {change}` to list the change's leaves"
        ))
    };
    let by_id: Vec<&graph::Leaf> = leaves.iter().filter(|l| l.id == selector).collect();
    match by_id.len() {
        1 => return Ok(by_id[0].clone()),
        0 => {}
        _ => return Err(ambiguous(&by_id, "duplicate id")),
    }
    let by_position: Vec<&graph::Leaf> = leaves.iter().filter(|l| l.position == selector).collect();
    match by_position.len() {
        1 => return Ok(by_position[0].clone()),
        0 => {}
        _ => return Err(ambiguous(&by_position, "duplicate position")),
    }
    if selector.chars().count() >= 4 {
        let by_prefix: Vec<&graph::Leaf> = leaves.iter().filter(|l| l.id.starts_with(selector)).collect();
        match by_prefix.len() {
            1 => return Ok(by_prefix[0].clone()),
            0 => {}
            _ => return Err(ambiguous(&by_prefix, "id prefix matches more than one leaf")),
        }
    }
    Err(RpcError::new(
        "not_found",
        format!("no leaf {selector} in change {change}"),
        format!(
            "leaf_id accepts a full id, a position, or a unique id prefix of at least 4 characters; run `torcho graph {change}` for the full leaf list"
        ),
    ))
}

fn parse_direct_claim(
    files: Option<&Vec<String>>,
    whole_repo: bool,
    resources: &[String],
    label: &str,
) -> Result<crate::orchestration::run::ClaimSnapshot, RpcError> {
    use crate::orchestration::run::{ClaimScope, ClaimSnapshot};
    for token in resources {
        if token.trim().is_empty() || token.contains('\0') {
            return Err(RpcError::invalid_params(format!(
                "{label} resources token {token:?} must be non-blank and carry no NUL"
            )));
        }
    }
    let (scope, parsed_files) = if whole_repo && files.is_some() {
        return Err(RpcError::invalid_params(format!(
            "{label} files and whole_repo are mutually exclusive; declare files patterns or whole_repo"
        )));
    } else if whole_repo {
        (ClaimScope::WholeRepository, Vec::new())
    } else if let Some(files) = files {
        if files.is_empty() {
            return Err(RpcError::invalid_params(format!(
                "{label} files is empty; declare at least one repository-relative pattern or set whole_repo"
            )));
        }
        let parsed = files
            .iter()
            .map(|file| {
                crate::orchestration::graph::Pattern::parse(file).map(|pattern| pattern.text).ok_or_else(|| {
                    RpcError::invalid_params(format!(
                        "{label} files pattern {file:?} cannot be proven inside the repository"
                    ))
                })
            })
            .collect::<Result<Vec<_>, _>>()?;
        (ClaimScope::Proven, parsed)
    } else {
        return Err(RpcError::invalid_params(format!(
            "{label} requires files or whole_repo: no write scope was declared"
        )));
    };
    let claim = ClaimSnapshot { scope, files: parsed_files, resources: resources.to_vec(), position: None };
    claim.validate().map_err(RpcError::invalid_params)?;
    Ok(claim)
}

fn validate_chain_acceptance(accept: &[String], index: usize) -> Result<(), RpcError> {
    use crate::orchestration::run::CHAIN_ACCEPTANCE_MAX;
    if accept.is_empty() || accept.len() > CHAIN_ACCEPTANCE_MAX {
        return Err(RpcError::invalid_params(format!(
            "chain step {} must declare 1 to {CHAIN_ACCEPTANCE_MAX} acceptance commands",
            index + 1
        )));
    }
    for command in accept {
        if command.trim().is_empty() || command.contains('\0') {
            return Err(RpcError::invalid_params(format!(
                "chain step {} acceptance command {command:?} must be non-blank and carry no NUL",
                index + 1
            )));
        }
    }
    Ok(())
}

fn validate_chain_prompt(prompt: Option<&str>, index: usize) -> Result<(), RpcError> {
    use crate::orchestration::run::CHAIN_PROMPT_MAX_BYTES;
    let Some(prompt) = prompt else { return Ok(()) };
    if prompt.trim().is_empty() {
        return Err(RpcError::invalid_params(format!("chain step {} prompt must not be blank", index + 1)));
    }
    if prompt.len() > CHAIN_PROMPT_MAX_BYTES {
        return Err(RpcError::invalid_params(format!(
            "chain step {} prompt exceeds {CHAIN_PROMPT_MAX_BYTES} bytes",
            index + 1
        )));
    }
    Ok(())
}

fn chain_prompt_text(text: String) -> String {
    use crate::orchestration::run::CHAIN_PROMPT_MAX_BYTES;
    if text.len() <= CHAIN_PROMPT_MAX_BYTES {
        return text;
    }
    let mut end = CHAIN_PROMPT_MAX_BYTES;
    while end > 0 && !text.is_char_boundary(end) {
        end -= 1;
    }
    text[..end].to_string()
}

fn direct_step_prompt(task_id: &str, title: Option<&str>, claim: &crate::orchestration::run::ClaimSnapshot) -> String {
    use crate::orchestration::run::ClaimScope;
    let title = title.filter(|t| !t.trim().is_empty()).unwrap_or(task_id);
    let scope = match claim.scope {
        ClaimScope::Proven => format!("files {}", claim.files.join(", ")),
        ClaimScope::WholeRepository => "whole repository".to_string(),
        ClaimScope::Unscoped => "unscoped".to_string(),
    };
    chain_prompt_text(format!(
        "Work on direct task {task_id} ({title}). Write scope: {scope}. Complete this task, then report done."
    ))
}

fn openspec_step_prompt(change: &str, leaf: &graph::Leaf) -> String {
    chain_prompt_text(format!(
        "Work on OpenSpec change {change}, task {} ({}) - {}. Complete this task, then report done.",
        leaf.position, leaf.id, leaf.title
    ))
}

pub(super) fn parse_mode(p: &DelegateParams) -> Result<ParsedMode, RpcError> {
    use crate::orchestration::run::{CHAIN_STEPS_MAX, valid_direct_task_id};
    if !p.steps.is_empty() {
        if p.steps.len() < 2 || p.steps.len() > CHAIN_STEPS_MAX {
            return Err(RpcError::invalid_params(format!(
                "a chain needs 2 to {CHAIN_STEPS_MAX} steps; got {}",
                p.steps.len()
            )));
        }
        if p.direct {
            let mut top_fields = Vec::new();
            if p.change.is_some() {
                top_fields.push("change");
            }
            if p.leaf_id.is_some() {
                top_fields.push("leaf_id");
            }
            if p.task_id.is_some() {
                top_fields.push("task_id");
            }
            if p.title.is_some() {
                top_fields.push("title");
            }
            if p.files.is_some() {
                top_fields.push("files");
            }
            if p.whole_repo {
                top_fields.push("whole_repo");
            }
            if !p.resources.is_empty() {
                top_fields.push("resources");
            }
            if !p.accept.is_empty() {
                top_fields.push("accept");
            }
            if p.prompt.is_some() {
                top_fields.push("prompt");
            }
            if !top_fields.is_empty() {
                return Err(RpcError::invalid_params(format!(
                    "direct chain refuses top-level fields {}; declare them on each step",
                    top_fields.join(", ")
                )));
            }
            let mut raw = Vec::with_capacity(p.steps.len());
            let mut task_ids = BTreeSet::new();
            for (index, step) in p.steps.iter().enumerate() {
                if step.leaf_id.is_some() {
                    return Err(RpcError::invalid_params(format!("direct chain step {} refuses leaf_id", index + 1)));
                }
                let Some(task_id) = step.task_id.as_deref() else {
                    return Err(RpcError::invalid_params(format!("direct chain step {} requires task_id", index + 1)));
                };
                if !valid_direct_task_id(task_id) {
                    return Err(RpcError::invalid_params(format!(
                        "direct chain step {} task_id {task_id:?} must be 1 to 128 ASCII bytes starting with a letter or digit, then letters, digits, dots, underscores, or hyphens",
                        index + 1
                    )));
                }
                if !task_ids.insert(task_id.to_string()) {
                    return Err(RpcError::invalid_params(format!(
                        "direct chain step {} repeats task_id {task_id:?}",
                        index + 1
                    )));
                }
                validate_chain_acceptance(&step.accept, index)?;
                validate_chain_prompt(step.prompt.as_deref(), index)?;
                let claim = parse_direct_claim(
                    step.files.as_ref(),
                    step.whole_repo,
                    &step.resources,
                    &format!("direct chain step {}", index + 1),
                )?;
                raw.push(RawChainStep {
                    leaf_id: None,
                    task_id: Some(task_id.to_string()),
                    title: step.title.clone(),
                    claim: Some(claim),
                    acceptance: step.accept.clone(),
                    prompt: step.prompt.clone(),
                });
            }
            return Ok(ParsedMode::Chain { direct: true, change: None, raw });
        }
        let mut top_fields = Vec::new();
        if p.leaf_id.is_some() {
            top_fields.push("leaf_id");
        }
        if p.task_id.is_some() {
            top_fields.push("task_id");
        }
        if p.title.is_some() {
            top_fields.push("title");
        }
        if p.files.is_some() {
            top_fields.push("files");
        }
        if p.whole_repo {
            top_fields.push("whole_repo");
        }
        if !p.resources.is_empty() {
            top_fields.push("resources");
        }
        if !p.accept.is_empty() {
            top_fields.push("accept");
        }
        if p.prompt.is_some() {
            top_fields.push("prompt");
        }
        if !top_fields.is_empty() {
            return Err(RpcError::invalid_params(format!(
                "OpenSpec chain refuses top-level fields {}; declare leaf_id, accept, and prompt on each step",
                top_fields.join(", ")
            )));
        }
        let change = p.change.clone().ok_or_else(|| RpcError::invalid_params("OpenSpec chain requires change"))?;
        let mut raw = Vec::with_capacity(p.steps.len());
        for (index, step) in p.steps.iter().enumerate() {
            let mut disallowed = Vec::new();
            if step.task_id.is_some() {
                disallowed.push("task_id");
            }
            if step.title.is_some() {
                disallowed.push("title");
            }
            if step.files.is_some() {
                disallowed.push("files");
            }
            if step.whole_repo {
                disallowed.push("whole_repo");
            }
            if !step.resources.is_empty() {
                disallowed.push("resources");
            }
            if !disallowed.is_empty() {
                return Err(RpcError::invalid_params(format!(
                    "OpenSpec chain step {} refuses direct fields {}",
                    index + 1,
                    disallowed.join(", ")
                )));
            }
            let Some(leaf_id) = step.leaf_id.as_deref() else {
                return Err(RpcError::invalid_params(format!("OpenSpec chain step {} requires leaf_id", index + 1)));
            };
            validate_chain_acceptance(&step.accept, index)?;
            validate_chain_prompt(step.prompt.as_deref(), index)?;
            raw.push(RawChainStep {
                leaf_id: Some(leaf_id.to_string()),
                task_id: None,
                title: None,
                claim: None,
                acceptance: step.accept.clone(),
                prompt: step.prompt.clone(),
            });
        }
        return Ok(ParsedMode::Chain { direct: false, change: Some(change), raw });
    }
    if p.direct {
        if p.change.is_some() || p.leaf_id.is_some() {
            return Err(RpcError::invalid_params(
                "direct delegation refuses change and leaf_id; pass --direct with --task-id and a write scope",
            ));
        }
        let Some(task_id) = p.task_id.as_deref() else {
            return Err(RpcError::invalid_params("direct delegation requires task_id (--task-id)"));
        };
        if !valid_direct_task_id(task_id) {
            return Err(RpcError::invalid_params(format!(
                "task_id {task_id:?} must be 1 to 128 ASCII bytes starting with a letter or digit, then letters, digits, dots, underscores, or hyphens"
            )));
        }
        let claim = parse_direct_claim(p.files.as_ref(), p.whole_repo, &p.resources, "direct delegation")?;
        Ok(ParsedMode::Direct { task_id: task_id.to_string(), title: p.title.clone(), claim })
    } else {
        let mut direct_fields = Vec::new();
        if p.task_id.is_some() {
            direct_fields.push("task_id");
        }
        if p.title.is_some() {
            direct_fields.push("title");
        }
        if p.files.is_some() {
            direct_fields.push("files");
        }
        if p.whole_repo {
            direct_fields.push("whole_repo");
        }
        if !p.resources.is_empty() {
            direct_fields.push("resources");
        }
        if !direct_fields.is_empty() {
            return Err(RpcError::invalid_params(format!(
                "OpenSpec delegation refuses direct fields: {}",
                direct_fields.join(", ")
            )));
        }
        let change = p.change.clone().ok_or_else(|| RpcError::invalid_params("OpenSpec delegation requires change"))?;
        let leaf_id =
            p.leaf_id.clone().ok_or_else(|| RpcError::invalid_params("OpenSpec delegation requires leaf_id"))?;
        Ok(ParsedMode::OpenSpec { change, leaf_id })
    }
}

pub(super) fn resolve_direct_chain(raw: Vec<RawChainStep>) -> Result<Vec<ResolvedStep>, RpcError> {
    use crate::orchestration::run::TaskRef;
    let mut steps = Vec::with_capacity(raw.len());
    for (index, raw) in raw.into_iter().enumerate() {
        let task_id = raw
            .task_id
            .ok_or_else(|| RpcError::invalid_params(format!("direct chain step {} is missing task_id", index + 1)))?;
        let claim = raw
            .claim
            .ok_or_else(|| RpcError::invalid_params(format!("direct chain step {} is missing claim", index + 1)))?;
        let title = raw.title;
        let prompt = raw.prompt.unwrap_or_else(|| direct_step_prompt(&task_id, title.as_deref(), &claim));
        steps.push(ResolvedStep { task: TaskRef::direct(&task_id, title), claim, acceptance: raw.acceptance, prompt });
    }
    Ok(steps)
}

pub(super) fn resolve_openspec_chain(
    leaves: &[graph::Leaf],
    change: &str,
    raw: Vec<RawChainStep>,
    explicit_role: bool,
) -> Result<(Vec<ResolvedStep>, Option<WorkRole>), RpcError> {
    use crate::orchestration::run::{ClaimSnapshot, TaskRef};
    let mut selected: Vec<(RawChainStep, graph::Leaf)> = Vec::with_capacity(raw.len());
    for (index, step) in raw.into_iter().enumerate() {
        let selector = step
            .leaf_id
            .as_deref()
            .ok_or_else(|| RpcError::invalid_params(format!("OpenSpec chain step {} is missing leaf_id", index + 1)))?;
        let leaf = resolve_leaf(leaves, selector, change)?;
        if leaf.state != "TODO" || leaf.delivery.closed {
            return Err(RpcError::invalid_params(format!(
                "OpenSpec chain step {} leaf {} is {} (closed={}); chain steps must be open TODO leaves",
                index + 1,
                leaf.id,
                leaf.state,
                leaf.delivery.closed
            )));
        }
        selected.push((step, leaf));
    }
    let mut positions: BTreeMap<String, usize> = BTreeMap::new();
    for (index, (_, leaf)) in selected.iter().enumerate() {
        if let Some(previous) = positions.insert(leaf.id.clone(), index) {
            return Err(RpcError::invalid_params(format!(
                "OpenSpec chain step {} repeats leaf {} already at step {}",
                index + 1,
                leaf.id,
                previous + 1
            )));
        }
    }
    for (index, (_, leaf)) in selected.iter().enumerate() {
        for dependency in &leaf.dependencies {
            match positions.get(dependency) {
                Some(dep_index) if *dep_index < index => {}
                Some(dep_index) => {
                    return Err(RpcError::invalid_params(format!(
                        "OpenSpec chain step {} leaf {} depends on later chain step {} leaf {}",
                        index + 1,
                        leaf.id,
                        dep_index + 1,
                        dependency
                    )));
                }
                None => {
                    let Some(external) = leaves.iter().find(|candidate| candidate.id == *dependency) else {
                        return Err(RpcError::invalid_params(format!(
                            "OpenSpec chain step {} leaf {} depends on unknown leaf {}",
                            index + 1,
                            leaf.id,
                            dependency
                        )));
                    };
                    if external.state != "DONE" {
                        return Err(RpcError::invalid_params(format!(
                            "OpenSpec chain step {} leaf {} depends on external leaf {} which is {}, not a terminal DONE dependency",
                            index + 1,
                            leaf.id,
                            dependency,
                            external.state
                        )));
                    }
                }
            }
        }
        for blocker in &leaf.entry.blocked_by {
            let earlier = positions.get(&blocker.dependency).is_some_and(|dependency_index| *dependency_index < index);
            if !(earlier && blocker.reason == "not_delivered") {
                return Err(RpcError::invalid_params(format!(
                    "OpenSpec chain step {} leaf {} is blocked by dependency {} ({})",
                    index + 1,
                    leaf.id,
                    blocker.dependency,
                    blocker.reason
                )));
            }
        }
        if !leaf.entry.ready && leaf.entry.blocked_by.is_empty() {
            return Err(RpcError::invalid_params(format!(
                "OpenSpec chain step {} leaf {} entry gate is not ready",
                index + 1,
                leaf.id
            )));
        }
    }
    let mut hints: BTreeMap<&'static str, WorkRole> = BTreeMap::new();
    for (index, (_, leaf)) in selected.iter().enumerate() {
        if let Some(raw_role) = leaf.task_role.as_deref() {
            match WorkRole::parse(raw_role) {
                Ok(role) => {
                    hints.insert(role.name(), role);
                }
                Err(_) if explicit_role => {}
                Err(_) => {
                    return Err(RpcError::invalid_params(format!(
                        "OpenSpec chain step {} leaf {} carries invalid role hint {raw_role:?}; pass --role to unify the chain",
                        index + 1,
                        leaf.id
                    )));
                }
            }
        }
    }
    let suggestion = if explicit_role {
        None
    } else if hints.len() > 1 {
        return Err(RpcError::invalid_params(format!(
            "OpenSpec chain leaves carry different role hints ({}); pass --role to unify the whole chain",
            hints.keys().copied().collect::<Vec<_>>().join(", ")
        )));
    } else {
        hints.into_values().next()
    };
    let mut steps = Vec::with_capacity(selected.len());
    for (raw, leaf) in selected {
        let claim = ClaimSnapshot::from_graph(&graph::Claim::of(&leaf));
        let mut task = TaskRef::openspec(change, &leaf.id);
        task.title = (!leaf.title.trim().is_empty()).then(|| leaf.title.clone());
        let prompt = raw.prompt.unwrap_or_else(|| openspec_step_prompt(change, &leaf));
        steps.push(ResolvedStep { task, claim, acceptance: raw.acceptance, prompt });
    }
    Ok((steps, suggestion))
}
