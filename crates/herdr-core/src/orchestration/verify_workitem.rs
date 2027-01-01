//! Pure boundary connecting Core principal enforcement to `tspec` task
//! verification (`TODO` claiming, `VERIFY` work-item creation, independent
//! `accept`/`reject` invocation, and explicit re-dispatch after rejection).
//! Every gate fails before invoking `tspec`; reuses
//! [`KIND_SELF_VERIFICATION_DENIED`] and [`graph::Runner`].

use crate::orchestration::authority::{AuthorityDomain, AuthorityStore, KIND_SELF_VERIFICATION_DENIED, Principal};
use crate::orchestration::graph::{self, Invocation, KIND_UNAVAILABLE, KIND_UNREADABLE, Leaf, Runner, Target};
use crate::rpc::RpcError;
use serde::Deserialize;

const ACCEPT_HINT: &str = "fix the tspec failure or authorization error before retrying acceptance";

/// Verified claim tying a `TODO` leaf to the authenticated `driver_principal`
/// whose label must be written to `:DRIVER:`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DriverClaim {
    pub change: String,
    pub leaf_id: String,
    pub driver_principal: Principal,
    pub driver_property: String,
}

/// Independent verification work item created when Core observes a leaf in `VERIFY`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct VerifyWorkItem {
    pub change: String,
    pub leaf_id: String,
    pub driver_principal: Principal,
    pub verifier_principal: Principal,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum TaskAcceptanceAction {
    Accept,
    Reject { criterion_slug: String, reason: String },
    /// Direct completion request; refused so `VERIFY -> DONE` stays independent.
    Done,
}

pub struct TaskAcceptanceRequest<'a> {
    pub authority: &'a AuthorityStore,
    pub node_id: &'a str,
    pub target: &'a Target<'a>,
    pub leaf: &'a Leaf,
    pub driver_principal: &'a Principal,
    pub verifier_principal: &'a Principal,
    pub scope: &'a str,
    pub domain: AuthorityDomain,
    pub now_ms: u64,
    pub action: TaskAcceptanceAction,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum TaskAcceptanceOutcome {
    Accepted {
        leaf_id: String,
        state: String,
        verifier_principal: Principal,
    },
    Rejected {
        leaf_id: String,
        state: String,
        criterion_slug: String,
        reason: String,
        verifier_principal: Principal,
        redispatch_required: bool,
    },
}

#[derive(Deserialize)]
struct MutationResponse {
    #[serde(default)]
    applied: Option<bool>,
    #[serde(default)]
    status: Vec<graph::StatusEntry>,
    #[serde(default)]
    details: Option<serde_json::Value>,
}

fn require_non_empty(value: &str, label: &str) -> Result<String, RpcError> {
    let trimmed = value.trim();
    if trimmed.is_empty() {
        return Err(RpcError::invalid_params(format!("{label} must not be empty")));
    }
    if trimmed.chars().any(char::is_control) {
        return Err(RpcError::invalid_params(format!("{label} must not contain control characters")));
    }
    Ok(trimmed.to_string())
}

fn require_criterion_slug(slug: &str) -> Result<String, RpcError> {
    let trimmed = require_non_empty(slug, "criterion slug")?;
    if trimmed.chars().any(char::is_whitespace) {
        return Err(RpcError::invalid_params("criterion slug must not contain whitespace"));
    }
    Ok(trimmed)
}

/// Verify that `leaf` carries a non-blank `:DRIVER:` matching `driver_principal.label()`.
pub fn require_leaf_driver(leaf: &Leaf, driver_principal: &Principal) -> Result<String, RpcError> {
    driver_principal.validate()?;
    let expected = driver_principal.label();
    let Some(raw) = leaf.driver.as_deref().map(str::trim).filter(|value| !value.is_empty()) else {
        return Err(RpcError::invalid_params(format!("task {} is missing a non-empty :DRIVER: property", leaf.id)));
    };
    if raw != expected {
        return Err(RpcError::invalid_params(format!(
            "task {} :DRIVER: {raw:?} does not match driver_principal {expected:?}",
            leaf.id
        )));
    }
    Ok(expected)
}

/// Register `driver_principal` when claiming a startable `TODO` leaf.
/// If `:DRIVER:` is already present on the leaf, it must match `driver_principal`.
pub fn claim_todo_leaf(change: &str, leaf: &Leaf, driver_principal: &Principal) -> Result<DriverClaim, RpcError> {
    let change = require_non_empty(change, "change name")?;
    let leaf_id = require_non_empty(&leaf.id, "leaf id")?;
    driver_principal.validate()?;
    graph::validate_task_state(&leaf.state)?;
    if !graph::startable(leaf) {
        return Err(RpcError::invalid_params(format!(
            "task {leaf_id} is {} (ready={}, closed={}) and cannot be claimed as TODO",
            leaf.state, leaf.entry.ready, leaf.delivery.closed
        )));
    }
    let driver_property = driver_principal.label();
    if let Some(existing) = leaf.driver.as_deref().map(str::trim).filter(|value| !value.is_empty())
        && existing != driver_property
    {
        return Err(RpcError::invalid_params(format!(
            "task {leaf_id} :DRIVER: {existing:?} conflicts with claiming driver_principal {driver_property:?}"
        )));
    }
    Ok(DriverClaim { change, leaf_id, driver_principal: driver_principal.clone(), driver_property })
}

/// Create an independent verification work item when a leaf is observed in `VERIFY`.
pub fn create_verify_workitem(
    change: &str,
    leaf: &Leaf,
    driver_principal: &Principal,
    verifier_principal: &Principal,
) -> Result<VerifyWorkItem, RpcError> {
    let change = require_non_empty(change, "change name")?;
    let leaf_id = require_non_empty(&leaf.id, "leaf id")?;
    driver_principal.validate()?;
    verifier_principal.validate()?;
    graph::validate_task_state(&leaf.state)?;
    if leaf.state != "VERIFY" {
        return Err(RpcError::invalid_params(format!(
            "task {leaf_id} is {} and cannot create a VERIFY work item",
            leaf.state
        )));
    }
    require_leaf_driver(leaf, driver_principal)?;
    if verifier_principal == driver_principal {
        return Err(RpcError::new(
            KIND_SELF_VERIFICATION_DENIED,
            format!(
                "principal {} drove task {leaf_id} and cannot be assigned its verification work item",
                verifier_principal.label()
            ),
            "assign an independent verifier principal distinct from driver_principal",
        ));
    }
    Ok(VerifyWorkItem {
        change,
        leaf_id,
        driver_principal: driver_principal.clone(),
        verifier_principal: verifier_principal.clone(),
    })
}

/// Build `tspec task accept id:<leaf_id> --change <change> --json` without
/// self-reported `--recorder` or `--attempt` flags.
pub fn build_accept_args(change: &str, leaf_id: &str) -> Result<Vec<String>, RpcError> {
    let change = require_non_empty(change, "change name")?;
    let leaf_id = require_non_empty(leaf_id, "leaf id")?;
    Ok(vec!["task".into(), "accept".into(), format!("id:{leaf_id}"), "--change".into(), change, "--json".into()])
}

/// Build `tspec task reject id:<leaf_id> --change <change> --criterion <slug> --reason <text> --json`
/// without self-reported `--recorder` or `--attempt` flags.
pub fn build_reject_args(
    change: &str,
    leaf_id: &str,
    criterion_slug: &str,
    reason: &str,
) -> Result<Vec<String>, RpcError> {
    let change = require_non_empty(change, "change name")?;
    let leaf_id = require_non_empty(leaf_id, "leaf id")?;
    let criterion_slug = require_criterion_slug(criterion_slug)?;
    let reason = require_non_empty(reason, "rejection reason")?;
    Ok(vec![
        "task".into(),
        "reject".into(),
        format!("id:{leaf_id}"),
        "--change".into(),
        change,
        "--criterion".into(),
        criterion_slug,
        "--reason".into(),
        reason,
        "--json".into(),
    ])
}

fn parse_mutation_state(run: &graph::Run, expected_state: &str) -> Result<String, RpcError> {
    if run.status != Some(0) {
        let said = if !run.stderr.trim().is_empty() { run.stderr.trim() } else { run.stdout.trim() };
        return Err(RpcError::new(
            KIND_UNAVAILABLE,
            format!(
                "`{}` failed with {}: {said}",
                run.command,
                run.status.map_or_else(|| "no exit status".into(), |s| format!("exit status {s}"))
            ),
            ACCEPT_HINT,
        ));
    }
    let response: MutationResponse = serde_json::from_str(&run.stdout).map_err(|e| {
        RpcError::new(
            KIND_UNREADABLE,
            format!("`{}` answered unreadable JSON: {e}", run.command),
            ACCEPT_HINT,
        )
    })?;
    if let Some(entry) = response.status.iter().find(|entry| entry.severity == "error") {
        return Err(RpcError::new(
            KIND_UNREADABLE,
            format!("`{}` reported {}: {}", run.command, entry.code, entry.message),
            ACCEPT_HINT,
        ));
    }
    if response.applied == Some(false) {
        return Err(RpcError::new(
            KIND_UNREADABLE,
            format!("`{}` did not apply the requested task transition", run.command),
            ACCEPT_HINT,
        ));
    }
    if let Some(actual) = response.details.as_ref().and_then(|d| d.get("state")).and_then(serde_json::Value::as_str)
        && actual != expected_state
    {
        return Err(RpcError::new(
            KIND_UNREADABLE,
            format!("`{}` transitioned task to {actual:?}, expected {expected_state:?}", run.command),
            ACCEPT_HINT,
        ));
    }
    Ok(expected_state.to_string())
}

/// Authorize and execute an independent `accept` or `reject` transition against
/// `tspec`. Every self-verification, missing `:DRIVER:`, direct `done`, and
/// wrong-state refusal returns before `runner` is called.
pub fn execute_acceptance(
    req: &TaskAcceptanceRequest<'_>,
    runner: &Runner<'_>,
) -> Result<TaskAcceptanceOutcome, RpcError> {
    req.driver_principal.validate()?;
    req.verifier_principal.validate()?;
    if matches!(req.action, TaskAcceptanceAction::Done) {
        if req.verifier_principal == req.driver_principal {
            return Err(RpcError::new(
                KIND_SELF_VERIFICATION_DENIED,
                format!(
                    "principal {} drove task {} and cannot mark it DONE directly",
                    req.verifier_principal.label(),
                    req.leaf.id
                ),
                "submit the task to VERIFY and route acceptance to an independent principal",
            ));
        }
        return Err(RpcError::invalid_params(
            "direct task done is retired; submit to VERIFY and use task accept or task reject",
        ));
    }
    req.authority.check_independent_task_verification(
        req.node_id,
        req.driver_principal,
        req.verifier_principal,
        req.scope,
        req.domain,
        req.now_ms,
    )?;
    require_leaf_driver(req.leaf, req.driver_principal)?;
    graph::validate_task_state(&req.leaf.state)?;
    if req.leaf.state != "VERIFY" {
        return Err(RpcError::invalid_params(format!(
            "task {} is {} and cannot run acceptance outside VERIFY",
            req.leaf.id, req.leaf.state
        )));
    }
    match &req.action {
        TaskAcceptanceAction::Accept => {
            let args = build_accept_args(req.target.change, &req.leaf.id)?;
            let run = runner(req.target.checkout, &Invocation::Tspec(args));
            let state = parse_mutation_state(&run, "DONE")?;
            Ok(TaskAcceptanceOutcome::Accepted {
                leaf_id: req.leaf.id.clone(),
                state,
                verifier_principal: req.verifier_principal.clone(),
            })
        }
        TaskAcceptanceAction::Reject { criterion_slug, reason } => {
            let args = build_reject_args(req.target.change, &req.leaf.id, criterion_slug, reason)?;
            let run = runner(req.target.checkout, &Invocation::Tspec(args));
            let state = parse_mutation_state(&run, "DOING")?;
            Ok(TaskAcceptanceOutcome::Rejected {
                leaf_id: req.leaf.id.clone(),
                state,
                criterion_slug: criterion_slug.trim().to_string(),
                reason: reason.trim().to_string(),
                verifier_principal: req.verifier_principal.clone(),
                redispatch_required: true,
            })
        }
        TaskAcceptanceAction::Done => unreachable!("handled above"),
    }
}

/// Gate re-dispatch of a rejected `DOING` leaf. Background passes call this with
/// `explicit = false` and never auto-redispatch; callers must pass `explicit = true`.
pub fn plan_explicit_redispatch(
    leaf: &Leaf,
    driver_principal: &Principal,
    explicit: bool,
) -> Result<bool, RpcError> {
    graph::validate_task_state(&leaf.state)?;
    if leaf.state == "VERIFY" {
        return Err(RpcError::invalid_params(format!(
            "task {} is VERIFY and cannot be redispatched while awaiting independent verification",
            leaf.id
        )));
    }
    if leaf.state != "DOING" {
        return Err(RpcError::invalid_params(format!(
            "task {} is {}; explicit redispatch applies only to rejected DOING tasks",
            leaf.id, leaf.state
        )));
    }
    if !explicit {
        return Ok(false);
    }
    require_leaf_driver(leaf, driver_principal)?;
    Ok(true)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::orchestration::authority::{
        ACTION_CODE_WRITE, ACTION_VERIFICATION_PASSED, GrantStatus, PermissionGrant, PermissionRule, PermissionTier,
    };
    use crate::orchestration::graph::{Delivery, Entry};
    use std::cell::RefCell;
    use std::path::Path;

    fn agent(id: &str) -> Principal {
        Principal::Agent(id.into())
    }

    fn grant_verifier(store: &mut AuthorityStore, id: &str, grantee: Principal) {
        store
            .insert_root_grant(PermissionGrant {
                grant_id: id.into(),
                parent_grant_id: None,
                issuer: Principal::Human("owner".into()),
                grantee,
                domain: AuthorityDomain::ProjectAuthority,
                rules: vec![
                    PermissionRule::new(ACTION_CODE_WRITE, "crates", PermissionTier::Allow),
                    PermissionRule::new(ACTION_VERIFICATION_PASSED, "crates", PermissionTier::Allow),
                ],
                expires_at_ms: Some(10_000),
                budget_limit: Some(100),
                revocation_epoch: 0,
                one_time: false,
                consumed: false,
                status: GrantStatus::Active,
                bound_params_digest: None,
                preset: Some("Verifier".into()),
                source: Some("builtin".into()),
                content_digest: None,
            })
            .unwrap();
    }

    fn sample_leaf(state: &str, driver: Option<&str>) -> Leaf {
        Leaf {
            id: "leaf-1".into(),
            position: "1.1".into(),
            title: "Task".into(),
            state: state.into(),
            driver: driver.map(str::to_string),
            entry: Entry { ready: true, blocked_by: Vec::new() },
            delivery: Delivery::default(),
            ..Default::default()
        }
    }

    fn ok_json(state: &str) -> graph::Run {
        graph::Run {
            command: "tspec".into(),
            status: Some(0),
            stdout: format!(r#"{{"applied":true,"details":{{"state":"{state}"}}}}"#),
            stderr: String::new(),
        }
    }

    #[test]
    fn claim_todo_binds_driver_principal_and_rejects_mismatch() {
        let driver = agent("driver-1");
        let claim = claim_todo_leaf("chg", &sample_leaf("TODO", None), &driver).unwrap();
        assert_eq!(claim.driver_property, "agent:driver-1");
        assert_eq!(claim.driver_principal, driver);

        claim_todo_leaf("chg", &sample_leaf("TODO", Some("agent:driver-1")), &driver).unwrap();
        let mismatch = claim_todo_leaf("chg", &sample_leaf("TODO", Some("agent:other")), &driver).unwrap_err();
        assert_eq!(mismatch.kind, "invalid_params");

        let verify_err = claim_todo_leaf("chg", &sample_leaf("VERIFY", Some("agent:driver-1")), &driver).unwrap_err();
        assert_eq!(verify_err.kind, "invalid_params");
    }

    #[test]
    fn verify_workitem_requires_driver_and_independent_verifier_principal() {
        let driver = agent("driver-1");
        let verifier = agent("verifier-2");
        let leaf = sample_leaf("VERIFY", Some("agent:driver-1"));
        assert!(!graph::startable(&leaf), "VERIFY leaf must stay out of dispatch candidates");

        let item = create_verify_workitem("chg", &leaf, &driver, &verifier).unwrap();
        assert_eq!(item.driver_principal, driver);
        assert_eq!(item.verifier_principal, verifier);

        let self_err = create_verify_workitem("chg", &leaf, &driver, &driver).unwrap_err();
        assert_eq!(self_err.kind, KIND_SELF_VERIFICATION_DENIED);

        let missing_driver =
            create_verify_workitem("chg", &sample_leaf("VERIFY", None), &driver, &verifier).unwrap_err();
        assert_eq!(missing_driver.kind, "invalid_params");

        let wrong_state =
            create_verify_workitem("chg", &sample_leaf("DOING", Some("agent:driver-1")), &driver, &verifier)
                .unwrap_err();
        assert_eq!(wrong_state.kind, "invalid_params");
    }

    #[test]
    fn self_verification_direct_done_and_missing_driver_never_invoke_tspec() {
        let driver = agent("driver-1");
        let verifier = agent("verifier-2");
        let mut store = AuthorityStore::new();
        grant_verifier(&mut store, "g-driver", driver.clone());
        grant_verifier(&mut store, "g-verifier", verifier.clone());
        let calls = RefCell::new(Vec::<Vec<String>>::new());
        let runner: &Runner<'_> = &|_, invocation| {
            if let Invocation::Tspec(args) = invocation {
                calls.borrow_mut().push(args.clone());
            }
            ok_json("DONE")
        };
        let target = Target { checkout: Path::new("/tmp"), change: "chg" };
        let verify_leaf = sample_leaf("VERIFY", Some("agent:driver-1"));

        for action in [
            TaskAcceptanceAction::Accept,
            TaskAcceptanceAction::Reject { criterion_slug: "entry-1".into(), reason: "needs fix".into() },
            TaskAcceptanceAction::Done,
        ] {
            let err = execute_acceptance(
                &TaskAcceptanceRequest {
                    authority: &store,
                    node_id: "node-1",
                    target: &target,
                    leaf: &verify_leaf,
                    driver_principal: &driver,
                    verifier_principal: &driver,
                    scope: "crates/herdr-core",
                    domain: AuthorityDomain::ProjectAuthority,
                    now_ms: 1_000,
                    action,
                },
                runner,
            )
            .unwrap_err();
            assert_eq!(err.kind, KIND_SELF_VERIFICATION_DENIED);
        }

        let no_driver_leaf = sample_leaf("VERIFY", None);
        let err = execute_acceptance(
            &TaskAcceptanceRequest {
                authority: &store,
                node_id: "node-1",
                target: &target,
                leaf: &no_driver_leaf,
                driver_principal: &driver,
                verifier_principal: &verifier,
                scope: "crates/herdr-core",
                domain: AuthorityDomain::ProjectAuthority,
                now_ms: 1_000,
                action: TaskAcceptanceAction::Accept,
            },
            runner,
        )
        .unwrap_err();
        assert_eq!(err.kind, "invalid_params");
        let bad_reject = execute_acceptance(
            &TaskAcceptanceRequest {
                authority: &store,
                node_id: "node-1",
                target: &target,
                leaf: &verify_leaf,
                driver_principal: &driver,
                verifier_principal: &verifier,
                scope: "crates/herdr-core",
                domain: AuthorityDomain::ProjectAuthority,
                now_ms: 1_000,
                action: TaskAcceptanceAction::Reject { criterion_slug: "bad slug".into(), reason: "  ".into() },
            },
            runner,
        )
        .unwrap_err();
        assert_eq!(bad_reject.kind, "invalid_params");
        assert!(calls.borrow().is_empty(), "denied requests must not invoke tspec");
    }

    #[test]
    fn accept_reject_repeat_after_reject_and_explicit_redispatch_contract() {
        let driver = agent("driver-1");
        let verifier = agent("verifier-2");
        let mut store = AuthorityStore::new();
        grant_verifier(&mut store, "g-verifier", verifier.clone());
        let calls = RefCell::new(Vec::<Vec<String>>::new());
        let target = Target { checkout: Path::new("/tmp"), change: "chg" };
        let verify_leaf = sample_leaf("VERIFY", Some("agent:driver-1"));

        let accept_runner: &Runner<'_> = &|_, invocation| {
            if let Invocation::Tspec(args) = invocation {
                calls.borrow_mut().push(args.clone());
            }
            ok_json("DONE")
        };
        let accepted = execute_acceptance(
            &TaskAcceptanceRequest {
                authority: &store,
                node_id: "node-1",
                target: &target,
                leaf: &verify_leaf,
                driver_principal: &driver,
                verifier_principal: &verifier,
                scope: "crates/herdr-core",
                domain: AuthorityDomain::ProjectAuthority,
                now_ms: 1_000,
                action: TaskAcceptanceAction::Accept,
            },
            accept_runner,
        )
        .unwrap();
        assert_eq!(
            accepted,
            TaskAcceptanceOutcome::Accepted {
                leaf_id: "leaf-1".into(),
                state: "DONE".into(),
                verifier_principal: verifier.clone(),
            }
        );
        assert_eq!(
            calls.borrow()[0],
            vec!["task", "accept", "id:leaf-1", "--change", "chg", "--json"]
        );

        let reject_runner: &Runner<'_> = &|_, invocation| {
            if let Invocation::Tspec(args) = invocation {
                calls.borrow_mut().push(args.clone());
            }
            ok_json("DOING")
        };
        let rejected = execute_acceptance(
            &TaskAcceptanceRequest {
                authority: &store,
                node_id: "node-1",
                target: &target,
                leaf: &verify_leaf,
                driver_principal: &driver,
                verifier_principal: &verifier,
                scope: "crates/herdr-core",
                domain: AuthorityDomain::ProjectAuthority,
                now_ms: 1_000,
                action: TaskAcceptanceAction::Reject {
                    criterion_slug: "entry-11".into(),
                    reason: "missing test".into(),
                },
            },
            reject_runner,
        )
        .unwrap();
        assert_eq!(
            rejected,
            TaskAcceptanceOutcome::Rejected {
                leaf_id: "leaf-1".into(),
                state: "DOING".into(),
                criterion_slug: "entry-11".into(),
                reason: "missing test".into(),
                verifier_principal: verifier.clone(),
                redispatch_required: true,
            }
        );
        assert_eq!(
            calls.borrow()[1],
            vec![
                "task",
                "reject",
                "id:leaf-1",
                "--change",
                "chg",
                "--criterion",
                "entry-11",
                "--reason",
                "missing test",
                "--json",
            ]
        );
        assert!(
            calls.borrow().iter().flatten().all(|arg| arg != "--recorder" && arg != "--attempt"),
            "core-driven accept/reject never emits --recorder or --attempt"
        );

        let doing_leaf = sample_leaf("DOING", Some("agent:driver-1"));
        assert!(!graph::startable(&doing_leaf));
        assert!(!plan_explicit_redispatch(&doing_leaf, &driver, false).unwrap());
        assert!(plan_explicit_redispatch(&doing_leaf, &driver, true).unwrap());
        assert!(plan_explicit_redispatch(&verify_leaf, &driver, true).is_err());

        let count_before = calls.borrow().len();
        let repeat_err = execute_acceptance(
            &TaskAcceptanceRequest {
                authority: &store,
                node_id: "node-1",
                target: &target,
                leaf: &doing_leaf,
                driver_principal: &driver,
                verifier_principal: &verifier,
                scope: "crates/herdr-core",
                domain: AuthorityDomain::ProjectAuthority,
                now_ms: 1_000,
                action: TaskAcceptanceAction::Accept,
            },
            accept_runner,
        )
        .unwrap_err();
        assert_eq!(repeat_err.kind, "invalid_params");
        assert_eq!(calls.borrow().len(), count_before, "rejected DOING leaf must not invoke tspec on repeat accept");
    }
}
