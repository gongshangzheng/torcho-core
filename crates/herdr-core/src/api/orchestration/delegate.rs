use super::window;
use super::*;
use crate::orchestration::roles::{
    KIND_ROLE_DENIED, WorkRole, delegation_permission_refusal, delegation_refusal, may_delegate_work_role,
};

pub(super) async fn plan_target(
    core: &Core,
    checkout: &Path,
    change: &str,
    source: &Result<graph::GraphFacts, RpcError>,
) -> Result<(crate::orchestration::admission::TargetResult, Vec<crate::orchestration::admission::LiveRun>), RpcError> {
    let common = crate::orchestration::git::common_dir(checkout).await.ok();
    let repo_id = {
        let st = core.lock();
        common
            .as_deref()
            .and_then(|c| st.orchestration.workspaces.repo_by_common_dir(c))
            .map(|r| r.repo_id)
            .unwrap_or_default()
    };
    let now = now_ms();
    let (facts, live_terminals) = {
        let st = core.lock();
        let facts =
            crate::orchestration::admission::Facts::gather(&st, core.startup_reconciled(), now, BTreeMap::new());
        let live = facts.live_run_terminals();
        (facts, live)
    };
    let sample = crate::orchestration::admission::sample::local_async(live_terminals, now).await;
    let mut graphs: crate::orchestration::admission::Graphs = BTreeMap::new();
    graphs.insert(change.to_string(), source.clone());
    let plan = {
        let _held = core.lock();
        crate::orchestration::admission::plan(
            &[crate::orchestration::admission::Target {
                repo_id: repo_id.clone(),
                checkout: checkout.to_path_buf(),
                change: change.to_string(),
            }],
            &facts,
            &graphs,
            &[],
            &sample,
        )
    };
    let target = plan.targets.into_iter().find(|t| t.change == change).unwrap_or_else(|| {
        crate::orchestration::admission::TargetResult {
            repo_id,
            change: change.to_string(),
            capacity: None,
            ready: Vec::new(),
            not_admitted: Vec::new(),
            refusal: None,
        }
    });
    Ok((target, plan.runs))
}

async fn park_step(core: &Core, run_id: &str, attempt: u32, step: &str, err: &RpcError) {
    {
        let mut st = core.lock();
        let observed = Observed {
            park_kind: Some(crate::orchestration::run::ParkKind::Blocked),
            park_detail: format!("{step}: {}", err.message),
            park_release: format!("{step} succeeds"),
            now_ms: now_ms(),
            ..Observed::default()
        };
        let _ = crate::orchestration::run::transition::apply(
            &mut st.orchestration.runs,
            run_id,
            attempt,
            Event::Park,
            &observed,
        );
    }
    let _ = save(core).await;
}

#[derive(Clone)]
struct ResolvedStep {
    task: crate::orchestration::run::TaskRef,
    claim: crate::orchestration::run::ClaimSnapshot,
    acceptance: Vec<String>,
    prompt: String,
}

#[derive(Clone)]
struct RawChainStep {
    leaf_id: Option<String>,
    task_id: Option<String>,
    title: Option<String>,
    claim: Option<crate::orchestration::run::ClaimSnapshot>,
    acceptance: Vec<String>,
    prompt: Option<String>,
}

enum ParsedMode {
    OpenSpec { change: String, leaf_id: String },
    Direct { task_id: String, title: Option<String>, claim: crate::orchestration::run::ClaimSnapshot },
    Chain { direct: bool, change: Option<String>, raw: Vec<RawChainStep> },
}

impl ParsedMode {
    fn label(&self) -> String {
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

enum DelegateMode {
    OpenSpec { change: String, leaf_id: String },
    Direct { task_id: String, title: Option<String>, claim: crate::orchestration::run::ClaimSnapshot },
    Chain { direct: bool, change: Option<String>, steps: Vec<ResolvedStep> },
}

impl DelegateMode {
    fn task_key(&self) -> crate::orchestration::run::TaskKey {
        use crate::orchestration::run::TaskKey;
        match self {
            DelegateMode::OpenSpec { change, leaf_id } => TaskKey::OpenSpec(change.clone(), leaf_id.clone()),
            DelegateMode::Direct { task_id, .. } => TaskKey::Direct(task_id.clone()),
            DelegateMode::Chain { steps, .. } => steps[0].task.key(),
        }
    }

    fn label(&self) -> String {
        match self {
            DelegateMode::OpenSpec { change, .. } => format!("no leaf of {change} is admitted"),
            DelegateMode::Direct { task_id, .. } => format!("no direct task {task_id} is admitted"),
            DelegateMode::Chain { direct: true, .. } => "no direct chain is admitted".into(),
            DelegateMode::Chain { change, .. } => {
                format!("no leaf chain of {} is admitted", change.as_deref().unwrap_or_default())
            }
        }
    }
}

fn resolve_leaf(leaves: &[graph::Leaf], selector: &str, change: &str) -> Result<graph::Leaf, RpcError> {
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
                crate::orchestration::graph::Pattern::parse(file)
                    .map(|pattern| pattern.text)
                    .ok_or_else(|| {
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

fn direct_step_prompt(
    task_id: &str,
    title: Option<&str>,
    claim: &crate::orchestration::run::ClaimSnapshot,
) -> String {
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

fn parse_mode(p: &DelegateParams) -> Result<ParsedMode, RpcError> {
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
                    return Err(RpcError::invalid_params(format!(
                        "direct chain step {} refuses leaf_id",
                        index + 1
                    )));
                }
                let Some(task_id) = step.task_id.as_deref() else {
                    return Err(RpcError::invalid_params(format!(
                        "direct chain step {} requires task_id",
                        index + 1
                    )));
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
        if !top_fields.is_empty() {
            return Err(RpcError::invalid_params(format!(
                "OpenSpec chain refuses top-level fields {}; declare leaf_id, accept, and prompt on each step",
                top_fields.join(", ")
            )));
        }
        let change = p
            .change
            .clone()
            .ok_or_else(|| RpcError::invalid_params("OpenSpec chain requires change"))?;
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
                return Err(RpcError::invalid_params(format!(
                    "OpenSpec chain step {} requires leaf_id",
                    index + 1
                )));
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

fn resolve_direct_chain(raw: Vec<RawChainStep>) -> Result<Vec<ResolvedStep>, RpcError> {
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
        let prompt = raw
            .prompt
            .unwrap_or_else(|| direct_step_prompt(&task_id, title.as_deref(), &claim));
        steps.push(ResolvedStep {
            task: TaskRef::direct(&task_id, title),
            claim,
            acceptance: raw.acceptance,
            prompt,
        });
    }
    Ok(steps)
}

fn resolve_openspec_chain(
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
            let earlier = positions
                .get(&blocker.dependency)
                .is_some_and(|dependency_index| *dependency_index < index);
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
        steps.push(ResolvedStep {
            task,
            claim,
            acceptance: raw.acceptance,
            prompt,
        });
    }
    Ok((steps, suggestion))
}

pub(in crate::api) async fn run_delegate(core: Ctx<'_>, p: DelegateParams) -> Result<DelegateResult, RpcError> {
    use crate::orchestration::run::{ReclaimPolicy, Survival, TaskRef};
    let caller_role = gate(
        core,
        p.coordinator_token.as_deref(),
        p.run_capability.as_deref(),
        p.run_generation,
        p.caller.as_deref(),
        Operation::Delegate,
    )?;
    let caller_work_role = {
        let st = core.lock();
        run_work_role_from_capability(&st, p.run_capability.as_deref(), p.run_generation)?
    };
    if p.workspace_id.is_some() && caller_role != Role::Coordinator {
        return Err(RpcError::new(
            KIND_ROLE_DENIED,
            format!(
                "{} may not delegate with --workspace; reusing an existing workspace is coordinator-only",
                caller_role.name()
            ),
            "omit --workspace so delegate creates a fresh isolated workspace, or ask a coordinator to hand over the workspace",
        ));
    }
    if p.program.is_empty() {
        return Err(RpcError::invalid_params(
            "delegate needs a program to run in the run terminal: torcho delegate <spec> -- <program...>",
        ));
    }
    let window = window::Window::parse(p.window.as_deref())?;
    let survival = match p.survival.as_deref() {
        None => None,
        Some("ephemeral_parent") => Some(Survival::EphemeralParent),
        Some("independent") => Some(Survival::Independent),
        Some(other) => {
            return Err(RpcError::invalid_params(format!("survival {other:?} is not ephemeral_parent or independent")));
        }
    };
    let reclaim_policy = match p.reclaim_policy.as_deref() {
        None => None,
        Some("when_done") => Some(ReclaimPolicy::WhenDone),
        Some("never") => Some(ReclaimPolicy::Never),
        Some(other) => {
            return Err(RpcError::invalid_params(format!("reclaim_policy {other:?} is not when_done or never")));
        }
    };
    let requested_role = p.role.as_deref().map(WorkRole::parse).transpose()?;
    let explicit_role = requested_role.is_some();
    let parsed = parse_mode(&p)?;
    let request_ms = now_ms();
    let mode_label = parsed.label();

    if !core.startup_reconciled() {
        let detail = core.lock().orchestration.startup_error().map(|e| format!(": {e}")).unwrap_or_default();
        return Err(RpcError::new(
            crate::orchestration::admission::KIND_STARTUP,
            format!("the startup reconcile of run records has not run, so {mode_label}{detail}"),
            "run `torcho doctor` to inspect startup errors or clear the recovery barrier",
        ));
    }

    let configured_root = crate::config::resolve_worktree_root(&core.paths.config)?;
    let root = crate::orchestration::workspace::canonicalize_with_ancestor(&configured_root)?;

    let checkout = PathBuf::from(&p.checkout);
    if crate::orchestration::git::is_bare(&checkout).await? {
        return Err(RpcError::new(
            crate::orchestration::workspace::KIND_BARE,
            format!("{} is a bare repository; torcho workspaces need a working tree", checkout.display()),
            "register a working checkout of the repository instead: merging and editing both need files on disk"
                .to_string(),
        ));
    }
    let common = crate::orchestration::git::common_dir(&checkout).await?;

    let (mode, graphs, suggestion, role_title, role_id) = match parsed {
        ParsedMode::OpenSpec { change, leaf_id } => {
            let target = graph::Target { checkout: &checkout, change: &change };
            let leaves = graph::read_async_cached(&target).await?;
            let leaf = resolve_leaf(&leaves, &leaf_id, &change)?;
            if !graph::startable(&leaf) {
                return Err(RpcError::new(
                    "leaf_not_startable",
                    format!(
                        "leaf {} is {} and is not startable (dependencies: {})",
                        leaf.id,
                        leaf.state,
                        if leaf.dependencies.is_empty() { "none".to_string() } else { leaf.dependencies.join(", ") }
                    ),
                    format!("finish its dependencies first; `torcho graph {change}` names what blocks it"),
                ));
            }
            let suggestion =
                leaf.task_role.as_deref().and_then(|r| crate::orchestration::roles::WorkRole::parse(r).ok());
            let source = Ok(graph::GraphFacts { leaves, accepted: graph::accepted_async_cached(&target).await });
            let mut graphs: crate::orchestration::admission::Graphs = BTreeMap::new();
            graphs.insert(change.clone(), source);
            (
                DelegateMode::OpenSpec { change, leaf_id: leaf.id.clone() },
                graphs,
                suggestion,
                leaf.title.clone(),
                leaf.id.clone(),
            )
        }
        ParsedMode::Direct { task_id, title, claim } => {
            let registered = {
                let st = core.lock();
                st.orchestration.workspaces.repo_by_common_dir(&common).map(|repo| repo.repo_id)
            };
            if registered.is_none() {
                return Err(RpcError::new(
                    crate::orchestration::workspace::KIND_NOT_REGISTERED,
                    format!("repository for {} is not registered", checkout.display()),
                    "run `torcho workspace create <checkout> <name> <branch> <base>` to register it first",
                ));
            }
            let role_title = title.clone().unwrap_or_else(|| task_id.clone());
            (
                DelegateMode::Direct { task_id: task_id.clone(), title, claim },
                BTreeMap::new(),
                None,
                role_title,
                task_id,
            )
        }
        ParsedMode::Chain { direct: true, raw, .. } => {
            let registered = {
                let st = core.lock();
                st.orchestration.workspaces.repo_by_common_dir(&common).map(|repo| repo.repo_id)
            };
            if registered.is_none() {
                return Err(RpcError::new(
                    crate::orchestration::workspace::KIND_NOT_REGISTERED,
                    format!("repository for {} is not registered", checkout.display()),
                    "run `torcho workspace create <checkout> <name> <branch> <base>` to register it first",
                ));
            }
            let steps = resolve_direct_chain(raw)?;
            let first = &steps[0];
            let role_title = first.task.title.clone().unwrap_or_else(|| first.task.leaf.clone());
            let role_id = first.task.leaf.clone();
            (
                DelegateMode::Chain { direct: true, change: None, steps },
                BTreeMap::new(),
                None,
                role_title,
                role_id,
            )
        }
        ParsedMode::Chain { direct: false, change: Some(change), raw } => {
            let target = graph::Target { checkout: &checkout, change: &change };
            let leaves = graph::read_async_cached(&target).await?;
            graph::accepted_async_cached(&target).await?;
            let (steps, suggestion) = resolve_openspec_chain(&leaves, &change, raw, explicit_role)?;
            let role_title = steps[0]
                .task
                .title
                .clone()
                .unwrap_or_else(|| steps[0].task.leaf.clone());
            let role_id = steps[0].task.leaf.clone();
            (
                DelegateMode::Chain { direct: false, change: Some(change), steps },
                BTreeMap::new(),
                suggestion,
                role_title,
                role_id,
            )
        }
        ParsedMode::Chain { direct: false, change: None, .. } => {
            return Err(RpcError::invalid_params("OpenSpec chain requires change"));
        }
    };
    let work_role = crate::orchestration::roles::resolve_work_role(requested_role, suggestion);
    let roots = crate::orchestration::role_config::Roots::from_env(&checkout);
    let profile = crate::orchestration::role_config::resolve(work_role, &roots)?;
    let role_source = if requested_role.is_some() {
        "explicit --role"
    } else if suggestion == Some(work_role) {
        "leaf :ROLE: hint"
    } else {
        "the default role"
    };
    if !may_delegate_work_role(caller_role, caller_work_role, work_role) {
        return Err(delegation_refusal(caller_role, work_role, role_source));
    }
    if profile.permission.rank() > caller_role.rank() {
        return Err(delegation_permission_refusal(
            caller_role,
            caller_work_role,
            work_role,
            profile.permission,
            role_source,
        ));
    }
    let caller_space = window::caller_space(core, p.caller.as_deref());
    let desktop_space = window::desktop_space(window, work_role, p.caller.as_deref(), caller_space.as_deref())?;
    let task_key = mode.task_key();

    let sample_now = now_ms();
    let live_terminals = {
        let st = core.lock();
        crate::orchestration::admission::Facts::gather(&st, core.startup_reconciled(), sample_now, BTreeMap::new())
            .live_run_terminals()
    };
    let sample = crate::orchestration::admission::sample::local_async(live_terminals, sample_now).await;

    let run_id = crate::platform::random_hex();
    let attempt = 1;

    let (reused_workspace, stale_leases, mut reserve_guard) = {
        let mut st = core.lock();
        if !core.startup_reconciled() {
            let detail = st.orchestration.startup_error().map(|e| format!(": {e}")).unwrap_or_default();
            return Err(RpcError::new(
                crate::orchestration::admission::KIND_STARTUP,
                format!("the startup reconcile of run records has not run, so {mode_label}{detail}"),
                "run `torcho doctor` to inspect startup errors or clear the recovery barrier",
            ));
        }
        let unreadable = st.orchestration.unreadable_tables();
        if !unreadable.is_empty() {
            return Err(RpcError::new(
                "unavailable",
                format!("orchestration records cannot be read: {}", unreadable.join("; ")),
                "inspect `torcho doctor` before delegating",
            ));
        }
        let (admitted_repo_id, admitted_claim, _) = match &mode {
            DelegateMode::OpenSpec { change, leaf_id } => {
                let repo = st.orchestration.workspaces.register_repository_with_common_dir(&common, now_ms())?;
                let now = now_ms();
                let facts = crate::orchestration::admission::Facts::gather(&st, true, now, BTreeMap::new());
                let plan = crate::orchestration::admission::plan(
                    &[crate::orchestration::admission::Target {
                        repo_id: repo.repo_id,
                        checkout: checkout.clone(),
                        change: change.clone(),
                    }],
                    &facts,
                    &graphs,
                    &[],
                    &sample,
                );
                let target_result = plan.targets.into_iter().next().expect("single target");
                if let Some(refusal) = &target_result.refusal {
                    return Err(RpcError {
                        code: -32000,
                        kind: refusal.kind.clone(),
                        message: refusal.message.clone(),
                        hint: refusal.hint.clone(),
                    });
                }
                let key = crate::orchestration::run::TaskKey::OpenSpec(change.clone(), leaf_id.clone());
                let admitted = target_result.ready.iter().find(|a| a.key == key).cloned();
                let Some(admitted) = admitted else {
                    let detail = target_result
                        .not_admitted
                        .iter()
                        .find(|h| h.key == key)
                        .map(|h| h.detail.clone())
                        .unwrap_or_else(|| "the admission plan did not admit this leaf".to_string());
                    return Err(RpcError::new(
                        "leaf_held",
                        format!("leaf {leaf_id} is held by admission: {detail}"),
                        format!("run `torcho graph {change}` to see why, and retry when it admits"),
                    ));
                };
                if st.orchestration.runs.runs.values().any(|r| r.state.holds_claim() && r.holds_task(&key)) {
                    return Err(RpcError::new(
                        "leaf_held",
                        format!("leaf {leaf_id} already has an active run"),
                        format!("run `torcho ls` to inspect active runs for {change}"),
                    ));
                }
                (admitted.repo_id, admitted.claim, suggestion)
            }
            DelegateMode::Direct { task_id, claim, .. } => {
                let Some(repo_id) = st.orchestration.workspaces.repo_by_common_dir(&common).map(|repo| repo.repo_id)
                else {
                    return Err(RpcError::new(
                        crate::orchestration::workspace::KIND_NOT_REGISTERED,
                        format!("repository for {} is not registered", checkout.display()),
                        "run `torcho workspace create <checkout> <name> <branch> <base>` to register it first",
                    ));
                };
                if st.orchestration.runs.runs.values().any(|r| r.state.holds_claim() && r.holds_task(&task_key)) {
                    return Err(RpcError::new(
                        "leaf_held",
                        format!("direct task {task_id} already has an active run"),
                        "run `torcho ls` and `torcho get` to inspect active runs",
                    ));
                }
                let now = now_ms();
                let facts = crate::orchestration::admission::Facts::gather(&st, true, now, BTreeMap::new());
                let candidate = crate::orchestration::admission::DirectCandidate {
                    repo_id,
                    task_id: task_id.clone(),
                    claim: claim.clone(),
                    ready_since: request_ms,
                    workspace_name: format!("run-{}", &run_id[..run_id.len().min(12)]),
                };
                let empty_graphs = BTreeMap::new();
                let plan = crate::orchestration::admission::plan(&[], &facts, &empty_graphs, &[candidate], &sample);
                if let Some(held) = plan.direct_not_admitted.iter().find(|h| h.key == task_key) {
                    return Err(RpcError::new(
                        "leaf_held",
                        format!("direct task {task_id} is held by admission ({}): {}", held.reason.name(), held.detail),
                        "run `torcho ls` and `torcho get` to see the holding run, and retry when it is released",
                    ));
                }
                let Some(admitted) = plan.direct_ready.iter().find(|a| a.key == task_key) else {
                    return Err(RpcError::new(
                        "leaf_held",
                        format!("direct task {task_id} was not admitted by the plan"),
                        "run `torcho ls` and `torcho get` to inspect runs",
                    ));
                };
                (admitted.repo_id.clone(), admitted.claim.clone(), suggestion)
            }
            DelegateMode::Chain { direct, steps, .. } => {
                let repo_id = if *direct {
                    st.orchestration
                        .workspaces
                        .repo_by_common_dir(&common)
                        .map(|repo| repo.repo_id)
                        .ok_or_else(|| {
                            RpcError::new(
                                crate::orchestration::workspace::KIND_NOT_REGISTERED,
                                format!("repository for {} is not registered", checkout.display()),
                                "run `torcho workspace create <checkout> <name> <branch> <base>` to register it first",
                            )
                        })?
                } else {
                    st.orchestration.workspaces.register_repository_with_common_dir(&common, now_ms())?.repo_id
                };
                let now = now_ms();
                let facts = crate::orchestration::admission::Facts::gather(&st, true, now, BTreeMap::new());
                let claims: Vec<crate::orchestration::admission::ChainClaim> = steps
                    .iter()
                    .map(|step| crate::orchestration::admission::ChainClaim {
                        key: step.task.key(),
                        leaf: step.task.leaf.clone(),
                        position: step.claim.position.clone().unwrap_or_else(|| step.task.leaf.clone()),
                        claim: step.claim.clone(),
                    })
                    .collect();
                if let Some((index, run_id, attempt)) =
                    crate::orchestration::admission::chain_active_key(&claims, &facts)
                {
                    return Err(RpcError::new(
                        "leaf_held",
                        format!(
                            "chain step {}/{} {} already has an active run {run_id} attempt {attempt}",
                            index + 1,
                            steps.len(),
                            steps[index].task.leaf
                        ),
                        "run `torcho ls` and `torcho get` to inspect active runs",
                    ));
                }
                if let Some((index, conflict)) =
                    crate::orchestration::admission::chain_conflict(&repo_id, &claims, &facts)
                {
                    let kind = match conflict.crash {
                        graph::Crash::Resource { .. } => graph::KIND_RESOURCE,
                        _ => graph::KIND_WRITE_DOMAIN,
                    };
                    let hint = match (&conflict.wait, &conflict.cancel) {
                        (Some(wait), Some(cancel)) => format!(
                            "wait for the holding run with `{wait}`, or end it with `{cancel}`; do not retry until the chain claim union is free"
                        ),
                        _ => "wait for the holding run to release its claim, then retry the chain".to_string(),
                    };
                    return Err(RpcError::new(
                        kind,
                        format!("chain step {}/{} conflict: {}", index + 1, steps.len(), conflict.detail()),
                        hint,
                    ));
                }
                let probe = crate::orchestration::admission::DirectCandidate {
                    repo_id: repo_id.clone(),
                    task_id: steps[0].task.leaf.clone(),
                    claim: steps[0].claim.clone(),
                    ready_since: request_ms,
                    workspace_name: format!("run-{}", &run_id[..run_id.len().min(12)]),
                };
                let empty_graphs = BTreeMap::new();
                let plan = crate::orchestration::admission::plan(&[], &facts, &empty_graphs, &[probe], &sample);
                if let Some(held) = plan.direct_not_admitted.first() {
                    return Err(RpcError::new(
                        "leaf_held",
                        format!("chain is held by admission ({}): {}", held.reason.name(), held.detail),
                        "wait for resources to free, then retry the chain delegation",
                    ));
                }
                (repo_id, steps[0].claim.clone(), suggestion)
            }
        };
        let now = now_ms();
        let mut handover_claim_change = None;
        let (reused_ws, stale_leases, guard) = if let Some(ws_id) = p.workspace_id.as_deref() {
            let ws = st
                .orchestration
                .workspaces
                .workspaces
                .get(ws_id)
                .cloned()
                .ok_or_else(|| not_found("workspace", ws_id))?;
            if !Path::new(&ws.path).is_dir() {
                return Err(RpcError::new(
                    crate::orchestration::workspace::KIND_NOT_FOUND,
                    format!("workspace {ws_id} path {} does not exist on disk", ws.path),
                    "inspect `torcho workspace ls`",
                ));
            }
            let common_ws = crate::orchestration::workspace::canonical_or_self(Path::new(&ws.common_dir));
            if common_ws != crate::orchestration::workspace::canonical_or_self(&common) {
                return Err(RpcError::new(
                    crate::orchestration::workspace::KIND_MISMATCH,
                    format!("workspace {ws_id} belongs to repository {}, not {}", ws.common_dir, common.display()),
                    "pass a workspace belonging to the target repository checkout",
                ));
            }
            if st.orchestration.workspaces.reserving_workspaces.contains(ws_id)
                || st.orchestration.workspaces.removing_workspaces.contains(ws_id)
            {
                return Err(RpcError::new(
                    "workspace_busy",
                    format!("workspace {ws_id} is currently reserved by another operation"),
                    "retry after the concurrent workspace operation completes",
                ));
            }
            if let Some(held) = st.orchestration.leases.leases.values().find(|l| {
                l.workspace_id == ws_id
                    && l.mode == LeaseMode::Write
                    && matches!(l.verification, Verification::Active | Verification::Blocked)
            }) {
                return Err(RpcError::new(
                    "workspace_busy",
                    format!("workspace {ws_id} holds a {} write lease {}", wire(&held.verification), held.lease_id),
                    "wait for the active lease to end or inspect blocked leases with `torcho doctor`",
                ));
            }
            if let Some(pred) = st.orchestration.runs.runs.values().find(|run| {
                run.workspace_id.as_deref() == Some(ws_id)
                    && run.chain.as_ref().is_some_and(|chain| chain.completed_ms.is_none())
            }).cloned() {
                let total = pred.chain.as_ref().map_or(0, |chain| chain.steps.len());
                return Err(RpcError::new(
                    "workspace_busy",
                    format!(
                        "workspace {ws_id} is bound to incomplete chain run {} attempt {} ({} of {total} steps verified); an incomplete chain is not taken over",
                        pred.run_id,
                        pred.attempt,
                        pred.chain_verified_count()
                    ),
                    "finish or abort the predecessor chain and use a new workspace; the incomplete chain cannot be adopted",
                ));
            }
            if let DelegateMode::Direct { task_id, .. } = &mode {
                let pending: Vec<Run> = st
                    .orchestration
                    .runs
                    .runs
                    .values()
                    .filter(|r| {
                        r.workspace_id.as_deref() == Some(ws_id)
                            && crate::orchestration::run::is_pending_handover(r, &st.orchestration.workspaces)
                    })
                    .cloned()
                    .collect();
                if !pending.is_empty() {
                    let Some(pred) = pending.into_iter().find(|r| r.task.key() == task_key) else {
                        return Err(RpcError::new(
                            crate::orchestration::workspace::KIND_MISMATCH,
                            format!("workspace {ws_id} has no pending handover for direct task {task_id}"),
                            "pass the workspace retained by the terminated run for this task id, or omit --workspace",
                        ));
                    };
                    let old_claim = pred.claim.clone().unwrap_or_else(|| {
                        crate::orchestration::run::ClaimSnapshot::whole_repository(Vec::new(), Vec::new())
                    });
                    if old_claim != admitted_claim {
                        handover_claim_change = Some(crate::orchestration::run::HandoverClaimChange {
                            workspace_id: ws_id.to_string(),
                            predecessor_run_id: pred.run_id,
                            predecessor_attempt: pred.attempt,
                            recorded_ms: now,
                            claim: old_claim,
                        });
                    }
                }
            }
            let stale: Vec<(String, Option<TerminalFacts>)> = st
                .orchestration
                .leases
                .leases
                .values()
                .filter(|l| {
                    l.workspace_id == ws_id && l.mode == LeaseMode::Write && l.verification == Verification::Stale
                })
                .map(|l| (l.lease_id.clone(), terminal_facts(&st, &l.terminal)))
                .collect();
            st.orchestration.workspaces.reserving_workspaces.insert(ws_id.to_string());
            let guard = WorkspaceReservation::new(core.core.clone(), ReservationKind::Reserving, ws_id.to_string());
            (Some(ws), stale, Some(guard))
        } else {
            (None, Vec::new(), None)
        };

        let (record_task, record_acceptance, record_claim, record_chain) = match &mode {
            DelegateMode::OpenSpec { change, leaf_id } => (
                TaskRef::openspec(change, leaf_id),
                p.accept.clone(),
                Some(admitted_claim),
                None,
            ),
            DelegateMode::Direct { task_id, title, .. } => (
                TaskRef::direct(task_id, title.clone()),
                p.accept.clone(),
                Some(admitted_claim),
                None,
            ),
            DelegateMode::Chain { steps, .. } => {
                use crate::orchestration::run::{ChainStep, StepState, TaskChain};
                let first = &steps[0];
                let chain_steps = steps
                    .iter()
                    .enumerate()
                    .map(|(index, step)| ChainStep {
                        task: step.task.clone(),
                        claim: step.claim.clone(),
                        acceptance: step.acceptance.clone(),
                        prompt: step.prompt.clone(),
                        state: if index == 0 { StepState::Active } else { StepState::Pending },
                        evidence: Default::default(),
                        outcomes: Vec::new(),
                        prompt_sent_ms: None,
                        final_text: String::new(),
                    })
                    .collect();
                (
                    first.task.clone(),
                    Vec::new(),
                    Some(first.claim.clone()),
                    Some(TaskChain {
                        steps: chain_steps,
                        current: 0,
                        completed_ms: None,
                        workspace_path: None,
                        branch: None,
                    }),
                )
            }
        };
        let mut record = Run {
            run_id: run_id.clone(),
            attempt,
            state: RunState::Admitted,
            parked_from: None,
            park_reason: None,
            reclaim_policy: ReclaimPolicy::WhenDone,
            survival: Survival::EphemeralParent,
            role: "worker".into(),
            work_role: None,
            task: record_task,
            acceptance: record_acceptance,
            machine: None,
            terminal: None,
            workspace_id: None,
            repo_id: Some(admitted_repo_id),
            claim: record_claim,
            handover_claim_change,
            lease_id: None,
            parent_terminal: p.caller.clone(),
            parent_exited_ms: None,
            handover: None,
            evidence: Default::default(),
            report: Default::default(),
            last_exit: Default::default(),
            outcome: None,
            rounds: Vec::new(),
            chain: record_chain,
            created_ms: now,
            updated_ms: now,
            history: Vec::new(),
        };
        crate::orchestration::roles::apply_admission_role(&mut record, work_role, profile.permission)?;
        crate::orchestration::run::policy::apply_admission_policy(&mut record, reclaim_policy, survival)?;
        st.orchestration.runs.put(record)?;
        st.orchestration.save_dirty();
        crate::orchestration::docs::publish(core, &mut st);
        (reused_ws, stale_leases, guard)
    };

    // Durable barrier: Admitted must be flushed to runs.json before any worktree or terminal is created.
    core.flush_saved().await?;

    let short = &run_id[..12];
    let workspace = if let Some(existing) = reused_workspace {
        for (stale_id, tf) in stale_leases {
            let req = crate::orchestration::leases::AuditedReleaseParams {
                lease_id: stale_id.clone(),
                action: "release",
                discretionary: false,
                reason: None,
                now_ms: now_ms(),
                owner_auth: None,
                run_decide: true,
            };
            let released =
                crate::orchestration::leases::release_audited_async(core, req, tf).await.and_then(|outcome| {
                    match outcome {
                        crate::orchestration::leases::ReleaseOutcome::Released => Ok(()),
                        crate::orchestration::leases::ReleaseOutcome::Kept(reason) => Err(RpcError::new(
                            "write_lease_not_verified_released",
                            format!("stale lease {stale_id} was not released: {reason}"),
                            "inspect `torcho lease list`",
                        )),
                    }
                });
            if let Err(err) = released {
                park_step(core, &run_id, attempt, "stale lease release", &err).await;
                return Err(err);
            }
        }
        existing
    } else {
        let ws_name = format!("run-{short}");
        let ws_branch = format!("torcho/{short}");
        let workspace_result: Result<crate::orchestration::types::WorkspaceRecord, RpcError> = async {
            use crate::orchestration::workspace::{
                CreatePlan, commit_create, create_worktree_git, prepare_create, rollback_worktree_git,
            };
            let (repo, target_path, target_text, guard) = {
                let mut st = core.lock();
                let repo = st.orchestration.workspaces.register_repository_with_common_dir(&common, now_ms())?;
                match prepare_create(&st.orchestration.workspaces, &root, &repo, &ws_name, &ws_branch, "HEAD")? {
                    CreatePlan::Reused(record) => return Ok(record),
                    CreatePlan::Create { target, target_text } => {
                        st.orchestration.workspaces.creating_workspaces.insert(target_text.clone());
                        let guard = WorkspaceReservation::new(
                            core.core.clone(),
                            ReservationKind::Creating,
                            target_text.clone(),
                        );
                        (repo, target, target_text, guard)
                    }
                }
            };
            let created_common = create_worktree_git(&checkout, &target_path, &ws_branch, "HEAD").await?;
            let committed = {
                let mut st = core.lock();
                let res = commit_create(
                    &mut st.orchestration.workspaces,
                    &repo,
                    target_text,
                    &ws_name,
                    &ws_branch,
                    &created_common,
                    now_ms(),
                );
                guard.release(&mut st);
                res
            };
            match committed {
                Ok(outcome) => Ok(outcome.record),
                Err(e) => {
                    rollback_worktree_git(&checkout, &target_path).await;
                    Err(e)
                }
            }
        }
        .await;
        match workspace_result {
            Ok(record) => record,
            Err(err) => {
                park_step(core, &run_id, attempt, "workspace creation", &err).await;
                return Err(err);
            }
        }
    };
    {
        let mut st = core.lock();
        let mut current = get_run(&st, &run_id, attempt)?;
        current.workspace_id = Some(workspace.workspace_id.clone());
        if let Some(chain) = current.chain.as_mut() {
            chain.workspace_path = Some(workspace.path.clone());
            chain.branch = Some(workspace.branch.clone());
        }
        st.orchestration.runs.put(current)?;
    }
    let role_mount =
        match super::role_mount::RoleMount::prepare(&core.paths.state, &run_id, &profile, &role_title, &role_id) {
            Ok(mount) => mount,
            Err(err) => {
                park_step(core, &run_id, attempt, "role mount", &err).await;
                return Err(err);
            }
        };
    let mut role_file_guard = super::role_mount::RoleFileGuard::new(role_mount.role_file.as_deref());
    // Step: capability mint, before the terminal starts (token-order seam).
    let (token, digest) = crate::orchestration::leases::mint_capability();
    let token_hex: String = token.iter().map(|b| format!("{b:02x}")).collect();
    let (flags, next_generation) = {
        let st = core.lock();
        let flags = crate::orchestration::run::hooks::spawn_flags(&get_run(&st, &run_id, attempt)?);
        let generation = st.orchestration.leases.peek_next_generation(&workspace.workspace_id);
        (flags, generation)
    };
    // Step: terminal start, token and monotonic generation in the spawn environment.
    let mut env: BTreeMap<String, String> = BTreeMap::new();
    env.insert("TORCHO_LEASE_TOKEN".into(), token_hex);
    env.insert("TORCHO_LEASE_GENERATION".into(), next_generation.to_string());
    role_mount.insert_env(&mut env, work_role, profile.permission, &run_id, &profile);
    let mut labels = role_mount.labels(work_role, profile.permission, &run_id);
    if let Some(space) = desktop_space {
        labels.push(crate::api::types::Label(window::SPACE_LABEL.into(), space));
    }
    let run_params = RunParams {
        argv: p.program.clone(),
        line: None,
        size: None,
        display: None,
        name: Some(super::role_mount::terminal_name(work_role, &run_id)),
        cwd: Some(workspace.path.clone()),
        on: None,
        env,
        labels,
        parent: p.caller.clone(),
        no_parent: p.caller.is_none(),
        no_notify: false,
        outlive_parent: !flags.die_with_parent,
        rm: false,
        keep: true,
        wait: false,
        bg: true,
        timeout: None,
        caller: p.caller.clone(),
    };
    let role = crate::api::run::RoleCarrier {
        body: profile.body.clone(),
        skills: profile.skills.clone(),
        role_file: role_mount.role_file.clone(),
    };
    let started = match crate::api::run::terminal_run_with_role(core, run_params, role).await {
        Ok(result) => result.terminal.0,
        Err(err) => {
            park_step(core, &run_id, attempt, "terminal start", &err).await;
            return Err(err);
        }
    };
    let address = started.address.clone();
    {
        let mut st = core.lock();
        if let Some(terminal) = st.reg.terminals.values_mut().find(|t| t.address == address) {
            terminal.die_with_parent = flags.die_with_parent;
        }
        let mut current = get_run(&st, &run_id, attempt)?;
        current.terminal = Some(address.clone());
        st.orchestration.runs.put(current)?;
    }
    // Step: lease acquisition through Store::apply, supplied digest.
    let store = store(core);
    let lease_result = {
        let mut st = core.lock();
        let terminal = st
            .reg
            .terminals
            .values()
            .find(|t| t.address == address)
            .cloned()
            .ok_or_else(|| RpcError::internal(format!("terminal {address} vanished after start")))?;
        crate::orchestration::run::provision::acquire_for_run(
            &mut st.orchestration.leases,
            &store,
            &workspace,
            &terminal,
            now_ms(),
            Some(digest),
        )
        .map(|(lease, _token)| lease)
    };
    let lease = match lease_result {
        Ok(lease) => lease,
        Err(err) => {
            park_step(core, &run_id, attempt, "lease acquisition", &err).await;
            return Err(err);
        }
    };
    // Step: Provisioned.
    {
        let mut st = core.lock();
        let mut current = get_run(&st, &run_id, attempt)?;
        current.lease_id = Some(lease.lease_id.clone());
        st.orchestration.runs.put(current)?;
        let now = now_ms();
        if p.workspace_id.is_some() {
            let state = &mut *st;
            if matches!(mode, DelegateMode::Direct { .. }) {
                crate::orchestration::run::orphan::supersede_handover_for_key(
                    &mut state.orchestration.runs,
                    &state.orchestration.workspaces,
                    &workspace.workspace_id,
                    &run_id,
                    &task_key,
                    now,
                );
            } else {
                crate::orchestration::run::orphan::supersede_pending_handovers(
                    &mut state.orchestration.runs,
                    &state.orchestration.workspaces,
                    &workspace.workspace_id,
                    &run_id,
                    now,
                );
            }
        }
        if let Some(guard) = reserve_guard.take() {
            guard.release(&mut st);
        }
        let observed = Observed {
            workspace_created: true,
            terminal_live_with_pid: true,
            lease_held_for_run: true,
            now_ms: now,
            ..Observed::default()
        };
        crate::orchestration::run::transition::apply(
            &mut st.orchestration.runs,
            &run_id,
            attempt,
            Event::Provision,
            &observed,
        )?;
    }
    // Step: Executing, on the observed program start (the only timer is
    // the start timeout, event-driven on Core.changed).
    let spawn_ms = std::env::var("HC_SPAWN_MS").ok().and_then(|v| v.parse().ok()).unwrap_or(10_000);
    let deadline = std::time::Instant::now() + Duration::from_millis(spawn_ms);
    let terminal_now = loop {
        let found = {
            let st = core.lock();
            st.reg.terminals.values().find(|t| t.address == address).cloned()
        };
        match &found {
            Some(terminal) if crate::orchestration::run::provision::program_start_observed(terminal) => break found,
            _ if std::time::Instant::now() >= deadline => break found,
            _ => {
                let remaining = deadline.saturating_duration_since(std::time::Instant::now());
                let _ = tokio::time::timeout(remaining, core.changed.notified()).await;
            }
        }
    };
    let executed = {
        let mut st = core.lock();
        match &terminal_now {
            Some(terminal) => crate::orchestration::run::provision::mark_executing(
                &mut st.orchestration.runs,
                &run_id,
                attempt,
                terminal,
                now_ms(),
            )?,
            None => {
                let err = RpcError::new(
                    "precondition_unmet",
                    format!("terminal {address} vanished before its program start was observed"),
                    "run `torcho get` to see the run, and `torcho recover` to classify it",
                );
                drop(st);
                park_step(core, &run_id, attempt, "program start", &err).await;
                return Err(err);
            }
        }
    };
    save(core).await?;
    if executed.chain.is_some() {
        core.changed.notify_waiters();
    }
    role_file_guard.disarm();
    let view = run_view_in_state(Some(&core.lock()), &executed);
    Ok(DelegateResult {
        run: view,
        terminal: address,
        workspace_id: workspace.workspace_id.clone(),
        lease_id: lease.lease_id.clone(),
    })
}

#[cfg(test)]
mod tests;
