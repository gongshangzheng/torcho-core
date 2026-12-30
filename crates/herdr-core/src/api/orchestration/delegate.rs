use super::window;
use super::*;
use crate::orchestration::roles::{
    DelegationVerdict, KIND_ROLE_DENIED, WorkRole, delegation_denied_refusal, delegation_permission_refusal,
    delegation_verdict,
};
mod modes;
pub(super) mod retarget;

use modes::{DelegateMode, ParsedMode, parse_mode, resolve_direct_chain, resolve_leaf, resolve_openspec_chain};

/// Loads the `[experimental].reuse_idle_agent_by_write_scope` switch from the
/// torcho config beside the coordinator token; a missing file keeps it off.
pub(super) fn reuse_idle_switch_from_config(config_path: Option<&Path>) -> Result<bool, RpcError> {
    let Some(path) = config_path else { return Ok(false) };
    Ok(crate::orchestration::config::load_torcho_config(path)?.experimental.reuse_idle_agent_by_write_scope)
}

pub(super) fn load_reuse_idle_switch(core: &Core) -> Result<bool, RpcError> {
    let path =
        core.paths.coordinator_token_path.parent().map(|dir| dir.join(crate::orchestration::config::CONFIG_FILE_NAME));
    reuse_idle_switch_from_config(path.as_deref())
}

pub(super) fn apply_reuse_idle_switch(facts: &mut crate::orchestration::admission::Facts, enabled: bool) {
    facts.reuse_idle_agent_by_write_scope = enabled;
}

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
    let authority = load_authority_store(&orch_dir(core))?;
    let reuse_switch = load_reuse_idle_switch(core)?;
    let (facts, live_terminals) = {
        let st = core.lock();
        let mut facts = crate::orchestration::admission::Facts::gather(
            &st,
            core.startup_reconciled(),
            now,
            BTreeMap::new(),
            &authority,
        );
        apply_reuse_idle_switch(&mut facts, reuse_switch);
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
            agent_scopes: BTreeMap::new(),
        }
    });
    Ok((target, plan.runs))
}

async fn park_step(core: &Core, run_id: &str, attempt: u32, step: &str, err: &RpcError) {
    {
        let mut st = core.lock();
        let now = now_ms();
        let observed = crate::orchestration::run::transition::Observed::cancel(
            now,
            crate::orchestration::run::Outcome::Aborted,
            format!("{step}: {}", err.message),
        );
        let _ = crate::orchestration::run::transition::apply(
            &mut st.orchestration.core,
            run_id,
            attempt,
            crate::orchestration::core_sm::NodeEvent::Cancel,
            &observed,
        );
        let _ = st.orchestration.core.close_verifier_assignment_for_run(run_id, now, "dispatch_failed");
    }
    let _ = save(core).await;
}

mod fork;
mod mode;
pub(in crate::api::orchestration) mod placement;
mod run_delegate;
mod sandbox;
mod validation;

pub(in crate::api) use fork::{derive_fork_grant, persist_fork_grant, prepare_fork_launch, resolve_fork};
use mode::resolve_delegate_mode;
pub(in crate::api) use run_delegate::run_delegate;
pub(in crate::api) use sandbox::prepare_verifier_sandbox_plan;
use sandbox::*;
use validation::{ValidatedDelegateRequest, validate_delegate_request};
#[cfg(test)]
mod tests;

#[cfg(test)]
mod sandbox_tests {
    use super::*;
    use crate::orchestration::sandbox::{KIND_SANDBOX_POLICY_INVALID, SandboxMode};

    #[test]
    fn parse_sandbox_mode_accepts_known_modes_and_rejects_unknown() {
        assert_eq!(parse_sandbox_mode(None).unwrap(), SandboxMode::Disabled);
        assert_eq!(parse_sandbox_mode(Some("disabled")).unwrap(), SandboxMode::Disabled);
        assert_eq!(parse_sandbox_mode(Some("readonly")).unwrap(), SandboxMode::ReadOnly);
        assert_eq!(parse_sandbox_mode(Some("read-only")).unwrap(), SandboxMode::ReadOnly);
        assert_eq!(parse_sandbox_mode(Some("workspace-write-offline")).unwrap(), SandboxMode::WorkspaceWriteOffline);
        let err = parse_sandbox_mode(Some("unrestricted")).unwrap_err();
        assert_eq!(err.kind, KIND_SANDBOX_POLICY_INVALID);
    }

    #[test]
    fn sandbox_tmpdir_guard_removes_on_drop_unless_disarmed() {
        let base = crate::test_tmp().join(format!("hc-sbx-guard-{}", crate::platform::random_hex()));
        let keep = base.join("keep");
        let drop_me = base.join("drop");
        std::fs::create_dir_all(&keep).unwrap();
        std::fs::create_dir_all(&drop_me).unwrap();
        {
            let mut g_keep = SandboxTmpdirGuard::new(Some(keep.clone()));
            let _g_drop = SandboxTmpdirGuard::new(Some(drop_me.clone()));
            g_keep.disarm();
        }
        assert!(keep.exists());
        assert!(!drop_me.exists());
        std::fs::remove_dir_all(base).unwrap();
    }
}
