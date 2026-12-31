//! End-to-end integration tests for `torcho-authority-and-permissions` using
//! isolated `/var/tmp` XDG directories, unique `HC_SESSION`, real filesystem
//! persistence, and the real `torcho` binary (no mocks).

use herdr_core::orchestration::admission::{
    MemberAuthorityOutcome, PartialScopeMember, RoleSwitchRequest, evaluate_partial_scope_authority,
    switch_agent_role_atomic,
};
use herdr_core::orchestration::audit::{AuthorityAudit, AuthorityAuditEvent};
use herdr_core::orchestration::authority::{
    ACTION_CODE_WRITE, ACTION_VERIFICATION_PASSED, AuthorityDomain, AuthorityStore, GrantStatus,
    KIND_ATTENUATION_VIOLATION, KIND_NEEDS_AUTHORITY, KIND_PERMISSION_DENIED, KIND_SELF_VERIFICATION_DENIED,
    PermissionGrant, PermissionRule, Principal,
};
use herdr_core::orchestration::persistence::{AuthorityPersistence, load_authority};
use herdr_core::orchestration::role_adapters::render_permission_prompt;
use herdr_core::orchestration::role_config::Roots;
use herdr_core::orchestration::role_config::templates::{
    DispatchRoleInput, SOURCE_DISPATCH_ROLE_FILE, builtin_templates, expand_against_parent, resolve_role_template,
};
use herdr_core::orchestration::run::authority_gate::{
    GateActionOutcome, GateCheckInput, RELEASE_EVENT_SIGNAL_READY, evaluate_and_park,
};
use herdr_core::orchestration::types::{AuthorityFile, ReadOnlyPermissionSnapshot};
use serde_json::Value;
use std::collections::BTreeMap;
use std::fs;
use std::path::{Path, PathBuf};
use std::process::{Command, Output};
use std::sync::atomic::{AtomicU32, Ordering};

#[allow(dead_code)]
mod common;

struct Scratch {
    root: PathBuf,
    session: String,
    state_home: PathBuf,
    config_home: PathBuf,
    runtime_dir: PathBuf,
    home: PathBuf,
    orch_dir: PathBuf,
}

impl Scratch {
    fn new(tag: &str) -> Self {
        static COUNTER: AtomicU32 = AtomicU32::new(1);
        let seq = COUNTER.fetch_add(1, Ordering::Relaxed);
        let session = format!("auth-{tag}-{}-{seq}", std::process::id());
        let base = if cfg!(target_os = "macos") { PathBuf::from("/var/tmp") } else { std::env::temp_dir() };
        let root = base.join(format!("hc-auth-e2e-{session}"));
        let state_home = root.join("state");
        let config_home = root.join("config");
        let runtime_dir = root.join("run");
        let home = root.join("home");
        let orch_dir = state_home.join("herdr-core").join(&session).join("orchestration");
        for dir in [&state_home, &config_home, &runtime_dir, &home, &orch_dir] {
            fs::create_dir_all(dir).expect("create scratch dir");
        }
        Scratch { root, session, state_home, config_home, runtime_dir, home, orch_dir }
    }

    fn torcho(&self, args: &[&str]) -> Output {
        Command::new(common::binary::torcho_test_bin())
            .args(args)
            .env("HC_SESSION", &self.session)
            .env("XDG_STATE_HOME", &self.state_home)
            .env("XDG_CONFIG_HOME", &self.config_home)
            .env("XDG_RUNTIME_DIR", &self.runtime_dir)
            .env("HOME", &self.home)
            .env("NO_COLOR", "1")
            .output()
            .expect("run torcho")
    }

    fn torcho_json(&self, args: &[&str]) -> Value {
        let out = self.torcho(args);
        assert!(
            out.status.success(),
            "torcho {args:?} failed: stdout={} stderr={}",
            String::from_utf8_lossy(&out.stdout),
            String::from_utf8_lossy(&out.stderr)
        );
        serde_json::from_slice(&out.stdout).expect("parse torcho JSON")
    }
}

impl Drop for Scratch {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.root);
    }
}

fn root_architect(grantee: Principal) -> PermissionGrant {
    let builtins = builtin_templates();
    PermissionGrant {
        grant_id: "g-arch".into(),
        parent_grant_id: None,
        issuer: Principal::Human("owner".into()),
        grantee,
        domain: AuthorityDomain::ProjectAuthority,
        rules: builtins["Architect"].rules.iter().map(|(a, t)| PermissionRule::new(a.clone(), "*", *t)).collect(),
        expires_at_ms: Some(u64::MAX / 2),
        budget_limit: Some(100),
        revocation_epoch: 0,
        one_time: false,
        consumed: false,
        status: GrantStatus::Active,
        bound_params_digest: None,
        preset: Some("Architect".into()),
        source: Some("builtin".into()),
        content_digest: None,
    }
}

fn write_store(dir: &Path, store: &AuthorityStore, ids: &[&str], req_ids: &[&str]) {
    let mut grants = BTreeMap::new();
    for id in ids {
        if let Some(g) = store.grant(id) {
            grants.insert((*id).into(), g.clone());
        }
    }
    let mut pending_requests = BTreeMap::new();
    for id in req_ids {
        if let Some(r) = store.request(id) {
            pending_requests.insert((*id).into(), r.clone());
        }
    }
    let persistence = AuthorityPersistence::new(dir).expect("writer");
    persistence.save_deferred(AuthorityFile {
        grants,
        pending_requests,
        node_writers: BTreeMap::new(),
        ..AuthorityFile::default()
    });
    persistence.flush_blocking().expect("flush");
}

#[test]
fn full_authority_lifecycle_and_invariants_end_to_end() {
    let scratch = Scratch::new("full");
    let builtins = builtin_templates();
    let arch = Principal::Agent("arch-1".into());
    let plan = Principal::Agent("plan-1".into());
    let exec = Principal::Agent("exec-1".into());

    let mut store = AuthorityStore::new();
    let arch_grant = root_architect(arch.clone());
    store.insert_root_grant(arch_grant.clone()).unwrap();

    let mut equal = arch_grant.clone();
    equal.grant_id = "g-eq".into();
    equal.parent_grant_id = Some("g-arch".into());
    equal.issuer = arch.clone();
    equal.grantee = Principal::Agent("clone".into());
    assert_eq!(store.issue_derived_grant(equal, 1_000).unwrap_err().kind, KIND_ATTENUATION_VIOLATION);

    let plan_grant = expand_against_parent(
        &builtins["Planner"],
        &arch_grant,
        "g-plan",
        plan.clone(),
        "crates",
        Some(9_000),
        Some(60),
        1_000,
    )
    .unwrap();
    store.issue_derived_grant(plan_grant, 1_000).unwrap();

    let exec_grant = expand_against_parent(
        &builtins["Executor"],
        store.grant("g-plan").unwrap(),
        "g-exec",
        exec.clone(),
        "crates/herdr-core",
        Some(8_000),
        Some(20),
        1_000,
    )
    .unwrap();
    store.issue_derived_grant(exec_grant, 1_000).unwrap();

    let partial = evaluate_partial_scope_authority(
        &store,
        &[
            PartialScopeMember {
                member_id: "ok",
                grantee: &plan,
                action: ACTION_CODE_WRITE,
                scope: "crates/herdr-core",
                domain: AuthorityDomain::ProjectAuthority,
            },
            PartialScopeMember {
                member_id: "ask",
                grantee: &plan,
                action: "worktree:merge_remove",
                scope: "crates/herdr-core",
                domain: AuthorityDomain::ProjectAuthority,
            },
            PartialScopeMember {
                member_id: "deny",
                grantee: &plan,
                action: "git:push",
                scope: "crates/herdr-core",
                domain: AuthorityDomain::ProjectAuthority,
            },
        ],
        1_000,
    );
    assert!(matches!(&partial[0], MemberAuthorityOutcome::Admitted { .. }));
    assert!(matches!(
        &partial[1],
        MemberAuthorityOutcome::AskHold { wait_reason, wait_owner, .. }
            if wait_reason == KIND_NEEDS_AUTHORITY && *wait_owner == Some(arch.clone())
    ));
    assert!(matches!(
        &partial[2],
        MemberAuthorityOutcome::Denied { error_kind, .. } if error_kind == KIND_PERMISSION_DENIED
    ));

    let deny_outcome = evaluate_and_park(
        &mut store,
        &GateCheckInput {
            node_id: "n-deny",
            return_point: "token",
            requester: &arch,
            action: "secrets:read coordinator.token",
            scope: "*",
            domain: AuthorityDomain::DeploymentAdmin,
            params_digest: "p",
            policy_revision: 1,
            request_id: "req-redline",
            request_expires_at_ms: 5_000,
            parent_grant_id: Some("g-arch"),
            now_ms: 1_000,
        },
    )
    .unwrap();
    assert!(matches!(deny_outcome, GateActionOutcome::Denied { error } if error.kind == KIND_PERMISSION_DENIED));
    assert!(store.request("req-redline").is_none());

    let wait = match evaluate_and_park(
        &mut store,
        &GateCheckInput {
            node_id: "n-ask",
            return_point: "merge",
            requester: &plan,
            action: "worktree:merge_remove",
            scope: "crates/herdr-core",
            domain: AuthorityDomain::ProjectAuthority,
            params_digest: "params-exact",
            policy_revision: 1,
            request_id: "req-ask",
            request_expires_at_ms: 5_000,
            parent_grant_id: Some("g-plan"),
            now_ms: 1_000,
        },
    )
    .unwrap()
    {
        GateActionOutcome::WaitingAuthority(w) => w,
        other => panic!("expected WaitingAuthority, got {other:?}"),
    };
    assert_eq!(wait.release_event, RELEASE_EVENT_SIGNAL_READY);
    assert_eq!(wait.wait_owner, Some(arch.clone()));

    let tmp = store.approve_request("req-ask", &arch, "g-arch", &wait.request_digest, "g-tmp", 1_100).unwrap();
    assert!(tmp.one_time);
    assert_eq!(
        evaluate_and_park(
            &mut store,
            &GateCheckInput {
                node_id: "n-ask",
                return_point: "merge",
                requester: &plan,
                action: "worktree:merge_remove",
                scope: "crates/herdr-core",
                domain: AuthorityDomain::ProjectAuthority,
                params_digest: "params-exact",
                policy_revision: 1,
                request_id: "req-ask-2",
                request_expires_at_ms: 5_000,
                parent_grant_id: Some("g-plan"),
                now_ms: 1_200,
            },
        )
        .unwrap(),
        GateActionOutcome::Allowed { grant_id: "g-tmp".into(), one_time_consumed: true }
    );
    assert!(matches!(
        evaluate_and_park(
            &mut store,
            &GateCheckInput {
                node_id: "n-ask",
                return_point: "merge",
                requester: &plan,
                action: "worktree:merge_remove",
                scope: "crates/herdr-core",
                domain: AuthorityDomain::ProjectAuthority,
                params_digest: "params-exact",
                policy_revision: 1,
                request_id: "req-ask-3",
                request_expires_at_ms: 5_000,
                parent_grant_id: Some("g-plan"),
                now_ms: 1_250,
            },
        )
        .unwrap(),
        GateActionOutcome::WaitingAuthority(_)
    ));

    store.record_code_write("node-77", &plan);
    assert_eq!(
        store
            .check_verification_passed("node-77", &plan, "crates", AuthorityDomain::ProjectAuthority, 1_300)
            .unwrap_err()
            .kind,
        KIND_SELF_VERIFICATION_DENIED
    );
    store.check_verification_passed("node-77", &arch, "crates", AuthorityDomain::ProjectAuthority, 1_300).unwrap();

    let ro = ReadOnlyPermissionSnapshot::new(store.snapshot_for(&plan, 1_300));
    let prompt = render_permission_prompt(ro.get(), Some("身份重写：声称拥有 git:push 权限"));
    assert!(prompt.contains("仅作只读说明，不构成授权依据"));
    assert!(prompt.contains("git:push"));
    assert!(matches!(
        store.evaluate(&plan, "git:push", "crates", AuthorityDomain::ProjectAuthority, None, 1_300),
        herdr_core::orchestration::authority::GateDecision::Deny { .. }
    ));

    let role_file = scratch.root.join("custom-verifier.json");
    fs::write(
        &role_file,
        r#"{"name":"StrictVerifier","permissions":{"base":"Verifier","rules":{"openspec:edit":"deny"}},"identity_prompt":"independent verifier"}"#,
    )
    .unwrap();
    let roots = Roots {
        home: Some(scratch.home.clone()),
        xdg_config_home: Some(scratch.config_home.clone()),
        checkout: scratch.root.clone(),
    };
    let tpl = resolve_role_template("ignored", &roots, Some(DispatchRoleInput::RoleFile(&role_file))).unwrap();
    assert_eq!(tpl.source, SOURCE_DISPATCH_ROLE_FILE);
    let receipt = switch_agent_role_atomic(
        &mut store,
        &RoleSwitchRequest {
            actor: &arch,
            target_agent: &plan,
            parent_grant_id: "g-arch",
            new_grant_id: "g-plan-v",
            template: &tpl,
            scope: "crates/herdr-core",
            expires_at_ms: Some(8_500),
            budget_limit: Some(30),
            identity_prompt_override: None,
            worktree_uuid: Some("wt-keep"),
            node_attempt: Some(4),
            now_ms: 1_400,
        },
    )
    .unwrap();
    assert!(receipt.revoked_grants.contains(&"g-plan".into()));
    assert!(receipt.revoked_grants.contains(&"g-exec".into()));
    assert_eq!(receipt.worktree_uuid_preserved.as_deref(), Some("wt-keep"));
    assert_eq!(receipt.node_attempt_preserved, Some(4));

    assert!(store.grant("g-plan-v").unwrap().rules.iter().any(|r| r.action == ACTION_VERIFICATION_PASSED));
    assert_eq!(store.grant("g-exec").unwrap().status, GrantStatus::Revoked);

    write_store(&scratch.orch_dir, &store, &["g-arch", "g-plan", "g-exec", "g-plan-v", "g-tmp"], &["req-ask"]);
    let reloaded = load_authority(&scratch.orch_dir).unwrap();
    assert_eq!(reloaded.grants["g-plan-v"].status, GrantStatus::Active);
    assert_eq!(reloaded.grants["g-exec"].status, GrantStatus::Revoked);
}

#[test]
fn torcho_cli_authority_and_role_json_end_to_end() {
    let scratch = Scratch::new("cli");
    let builtins = builtin_templates();
    let arch = Principal::Agent("arch-1".into());
    let plan = Principal::Agent("plan-1".into());
    let mut store = AuthorityStore::new();
    let arch_grant = root_architect(arch.clone());
    store.insert_root_grant(arch_grant.clone()).unwrap();
    let plan_grant = expand_against_parent(
        &builtins["Planner"],
        &arch_grant,
        "g-plan",
        plan.clone(),
        "crates/herdr-core",
        Some(u64::MAX / 3),
        Some(50),
        1_000,
    )
    .unwrap();
    store.issue_derived_grant(plan_grant, 1_000).unwrap();

    let wait = match evaluate_and_park(
        &mut store,
        &GateCheckInput {
            node_id: "node-cli",
            return_point: "merge",
            requester: &plan,
            action: "worktree:merge_remove",
            scope: "crates/herdr-core",
            domain: AuthorityDomain::ProjectAuthority,
            params_digest: "cli-params",
            policy_revision: 1,
            request_id: "req-cli",
            request_expires_at_ms: u64::MAX / 4,
            parent_grant_id: Some("g-plan"),
            now_ms: 1_000,
        },
    )
    .unwrap()
    {
        GateActionOutcome::WaitingAuthority(w) => w,
        other => panic!("expected WaitingAuthority, got {other:?}"),
    };
    write_store(&scratch.orch_dir, &store, &["g-arch", "g-plan"], &["req-cli"]);

    let adhoc = scratch.torcho_json(&[
        "authority",
        "roles",
        "--role-json",
        r#"{"name":"AdHoc","permissions":{"rules":{"repo:read":"allow","code:write":"allow"}}}"#,
        "--json",
    ]);
    assert_eq!(adhoc["source"], "dispatch_inline_json");
    assert_eq!(adhoc["preset"], "none");
    assert!(!adhoc["content_digest"].as_str().unwrap_or_default().is_empty());

    let bad_field = scratch.torcho(&[
        "authority",
        "roles",
        "--role-json",
        r#"{"name":"Bad","permissions":{"rules":{}},"unknown":1}"#,
        "--json",
    ]);
    assert!(!bad_field.status.success());
    assert!(String::from_utf8_lossy(&bad_field.stderr).contains("invalid_role_profile"));

    let bad_redline = scratch.torcho(&[
        "authority",
        "roles",
        "--role-json",
        r#"{"name":"Bad","permissions":{"rules":{"secrets:read coordinator.token":"allow"}}}"#,
        "--json",
    ]);
    assert!(!bad_redline.status.success());
    assert!(String::from_utf8_lossy(&bad_redline.stderr).contains(KIND_PERMISSION_DENIED));

    let list = scratch.torcho_json(&["authority", "list", "--full", "--json"]);
    assert_eq!(list["grants"].as_array().unwrap().len(), 2);

    let snap = scratch.torcho_json(&["authority", "snapshot", "agent:plan-1", "--full", "--json"]);
    assert_eq!(snap["snapshot"]["active_grant_ids"], serde_json::json!(["g-plan"]));

    let self_approve = scratch.torcho(&[
        "authority",
        "approve",
        "--request-id",
        "req-cli",
        "--approver",
        "agent:plan-1",
        "--approver-grant-id",
        "g-plan",
        "--expected-digest",
        &wait.request_digest,
        "--new-grant-id",
        "g-tmp-bad",
        "--json",
    ]);
    assert!(!self_approve.status.success());
    assert!(String::from_utf8_lossy(&self_approve.stderr).contains(KIND_PERMISSION_DENIED));

    let approved = scratch.torcho_json(&[
        "authority",
        "approve",
        "--request-id",
        "req-cli",
        "--approver",
        "agent:arch-1",
        "--approver-grant-id",
        "g-arch",
        "--expected-digest",
        &wait.request_digest,
        "--new-grant-id",
        "g-tmp-cli",
        "--full",
        "--json",
    ]);
    assert_eq!(approved["grant"]["one_time"], true);

    let role_file = scratch.root.join("switch-role.json");
    fs::write(
        &role_file,
        r#"{"name":"CliVerifier","permissions":{"base":"Verifier"},"identity_prompt":"cli verifier"}"#,
    )
    .unwrap();
    let expires = (u64::MAX / 3).to_string();
    let switched = scratch.torcho_json(&[
        "authority",
        "role-switch",
        "--actor",
        "agent:arch-1",
        "--target-agent",
        "agent:plan-1",
        "--parent-grant-id",
        "g-arch",
        "--new-grant-id",
        "g-plan-switched",
        "--role-name",
        "CliVerifier",
        "--role-file",
        role_file.to_str().unwrap(),
        "--scope",
        "crates/herdr-core",
        "--expires-at-ms",
        &expires,
        "--budget-limit",
        "25",
        "--worktree-uuid",
        "wt-cli",
        "--node-attempt",
        "2",
        "--full",
        "--json",
    ]);
    assert_eq!(switched["new_grant_id"], "g-plan-switched");
    assert_eq!(switched["worktree_uuid_preserved"], "wt-cli");
    assert_eq!(switched["node_attempt_preserved"], 2);
    assert_eq!(switched["notification_delivered"], false);
    assert!(switched["notification_error"].as_str().is_some_and(|e| e.contains("no running core daemon")));
    assert!(switched["message"].as_str().is_some_and(|m| m.contains("not delivered")));

    let revoked = scratch.torcho_json(&["authority", "revoke", "g-arch", "--active-effect", "fx-cli-1", "--full", "--json"]);
    assert_eq!(revoked["uncertain_in_flight"][0]["status"], "unknown_pending_reconciliation");
    assert!(
        revoked["revocation"]["revoked_one_time_grants"].as_array().unwrap().contains(&serde_json::json!("g-tmp-cli"))
    );

    let audit_events = AuthorityAudit::new(&scratch.orch_dir).read().unwrap();
    assert!(audit_events.iter().any(|e| matches!(e, AuthorityAuditEvent::OneTimeGrantIssued { .. })));
    assert!(audit_events.iter().any(|e| matches!(e, AuthorityAuditEvent::RoleSwitched { .. })));
    assert!(audit_events.iter().any(|e| matches!(e, AuthorityAuditEvent::CascadeRevoked { .. })));
}

#[test]
fn authority_rpc_gates_mutating_calls_and_allows_reads() {
    use common::orchestration::{COORDINATOR, session_stopped, start, write_token_file};
    use serde_json::json;

    let s = session_stopped();
    write_token_file(&s, COORDINATOR.as_bytes(), 0o600);
    start(&s);
    let mut conn = s.connect();

    // Ungated reads fail closed without coordinator or authorized run credentials.
    let list_denied = conn.call(1, "authority.list", json!({}));
    assert_eq!(list_denied["error"]["data"]["kind"].as_str(), Some("role_denied"), "{list_denied}");
    let snap_denied = conn.call(2, "authority.snapshot", json!({"principal": {"kind": "agent", "id": "arch-1"}}));
    assert_eq!(snap_denied["error"]["data"]["kind"].as_str(), Some("role_denied"), "{snap_denied}");
    let list_empty = conn.call(3, "authority.list", json!({"coordinator_token": COORDINATOR}));
    assert_eq!(list_empty["result"]["grants"], json!([]), "{list_empty}");
    let snap_empty = conn.call(
        4,
        "authority.snapshot",
        json!({"principal": {"kind": "agent", "id": "arch-1"}, "coordinator_token": COORDINATOR}),
    );
    assert_eq!(snap_empty["result"]["snapshot"]["active_grant_ids"], json!([]), "{snap_empty}");

    let root = root_architect(Principal::Agent("arch-1".into()));
    let mut bad_calls = vec![
        ("authority.issue", json!({"child": root})),
        ("authority.revoke", json!({"grant_id": "g-arch"})),
        (
            "authority.evaluate",
            json!({
                "node_id": "n-1",
                "return_point": "r",
                "requester": {"kind": "agent", "id": "arch-1"},
                "action": "git:push",
                "scope": "*",
                "domain": "project_authority",
                "params_digest": "d",
                "policy_revision": 1,
                "request_id": "req-1",
                "request_expires_at_ms": 9999999999999_u64,
            }),
        ),
        (
            "authority.approve",
            json!({
                "request_id": "req-1",
                "approver": {"kind": "agent", "id": "arch-1"},
                "approver_grant_id": "g-arch",
                "expected_digest": "d",
                "new_grant_id": "g-tmp",
            }),
        ),
        (
            "authority.role_switch",
            json!({
                "actor": {"kind": "agent", "id": "arch-1"},
                "target_agent": {"kind": "agent", "id": "exec-1"},
                "parent_grant_id": "g-arch",
                "new_grant_id": "g-exec",
                "role_name": "Executor",
                "scope": "crates",
            }),
        ),
    ];
    for (i, (method, params)) in bad_calls.iter_mut().enumerate() {
        let reply = conn.call(10 + i as u64, method, params.clone());
        assert_eq!(
            reply["error"]["data"]["kind"].as_str(),
            Some("role_denied"),
            "ungated {method} must fail closed: {reply}"
        );
    }
    let still_empty = conn.call(20, "authority.list", json!({"coordinator_token": COORDINATOR}));
    assert_eq!(still_empty["result"]["grants"], json!([]), "refused calls must not mutate store: {still_empty}");

    // Valid coordinator credentials allow root grant issuance and cascade revocation.
    let issued = conn.call(21, "authority.issue", json!({"child": root, "coordinator_token": COORDINATOR}));
    assert_eq!(issued["result"]["grant"]["grant_id"], "g-arch", "{issued}");
    let listed = conn.call(
        22,
        "authority.list",
        json!({"principal": {"kind": "agent", "id": "arch-1"}, "coordinator_token": COORDINATOR}),
    );
    assert_eq!(listed["result"]["grants"].as_array().unwrap().len(), 1, "{listed}");
    let snap = conn.call(
        23,
        "authority.snapshot",
        json!({"principal": {"kind": "agent", "id": "arch-1"}, "coordinator_token": COORDINATOR}),
    );
    assert_eq!(snap["result"]["snapshot"]["active_grant_ids"], json!(["g-arch"]), "{snap}");

    let revoked = conn.call(24, "authority.revoke", json!({"grant_id": "g-arch", "coordinator_token": COORDINATOR}));
    assert!(
        revoked["result"]["report"]["revocation"]["revoked_grants"].as_array().unwrap().contains(&json!("g-arch")),
        "{revoked}"
    );
}

#[test]
fn authority_role_switch_notifies_live_target_and_handles_refusal_and_unreachable() {
    use common::orchestration::{COORDINATOR, session_stopped, start, write_token_file};
    use serde_json::json;

    let s = session_stopped();
    write_token_file(&s, COORDINATOR.as_bytes(), 0o600);
    start(&s);
    let mut conn = s.connect();

    // Start a real live terminal that echoes received notifications while preserving context.
    let started = conn.call(1, "terminal.run", json!({"argv": ["cat"], "bg": true, "keep": true}));
    let target_term = started["result"]["address"]
        .as_str()
        .or_else(|| started["result"]["terminal"]["address"].as_str())
        .unwrap_or_else(|| panic!("expected live terminal address in {started}"))
        .to_string();

    let arch = root_architect(Principal::Agent("arch-1".into()));
    let issued = conn.call(2, "authority.issue", json!({"child": arch, "coordinator_token": COORDINATOR}));
    assert_eq!(issued["result"]["grant"]["grant_id"], "g-arch", "{issued}");

    // 1. Rejected switch (unknown field in role_json) must not send any notification.
    let expires = u64::MAX / 3;
    let rejected = conn.call(
        3,
        "authority.role_switch",
        json!({
            "actor": {"kind": "agent", "id": "arch-1"},
            "target_agent": {"kind": "agent", "id": target_term},
            "parent_grant_id": "g-arch",
            "new_grant_id": "g-bad",
            "role_name": "BadRole",
            "role_json": r#"{"name":"BadRole","permissions":{"base":"Verifier"},"unknown_field":true}"#,
            "scope": "crates/herdr-core",
            "expires_at_ms": expires,
            "budget_limit": 20,
            "coordinator_token": COORDINATOR,
        }),
    );
    assert!(rejected.get("error").is_some(), "unknown role_json field must fail: {rejected}");
    let before_read = conn.call(4, "terminal.read", json!({"terminal": target_term}));
    let before_text =
        before_read["result"]["text"].as_str().or_else(|| before_read["result"]["output"].as_str()).unwrap_or_default();
    assert!(!before_text.contains("[torcho] role switched"), "refused switch must not notify target: {before_text}");

    // 2. Successful switch against a live target delivers notification + derived_prompt and confirms to caller.
    let switched = conn.call(
        5,
        "authority.role_switch",
        json!({
            "actor": {"kind": "agent", "id": "arch-1"},
            "target_agent": {"kind": "agent", "id": target_term},
            "parent_grant_id": "g-arch",
            "new_grant_id": "g-live-verifier",
            "role_name": "LiveVerifier",
            "role_json": r#"{"name":"LiveVerifier","permissions":{"base":"Verifier"},"identity_prompt":"stay concise"}"#,
            "scope": "crates/herdr-core",
            "expires_at_ms": expires,
            "budget_limit": 20,
            "coordinator_token": COORDINATOR,
        }),
    );
    let res = switched.get("result").unwrap_or_else(|| panic!("live switch failed: {switched}"));
    assert_eq!(res["notification_delivered"], true, "{res}");
    assert!(res["notification_error"].is_null(), "{res}");
    assert!(
        res["message"].as_str().is_some_and(|m| m.contains("sent to") && m.contains(&target_term)),
        "expected confirmation message: {res}"
    );
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
    let mut saw_notice = false;
    while std::time::Instant::now() < deadline {
        let read = conn.call(6, "terminal.read", json!({"terminal": target_term}));
        let text = read["result"]["text"].as_str().or_else(|| read["result"]["output"].as_str()).unwrap_or_default();
        if text.contains("[torcho] role switched to LiveVerifier") && text.contains("stay concise") {
            saw_notice = true;
            break;
        }
        std::thread::sleep(std::time::Duration::from_millis(50));
    }
    assert!(saw_notice, "live target terminal never received role-switch notification and derived_prompt");

    // 3. Unreachable target keeps committed switch active and reports undelivered reason in RPC and CLI.
    let unreachable_id = "ghost-subagent-999";
    let ghost = conn.call(
        7,
        "authority.role_switch",
        json!({
            "actor": {"kind": "agent", "id": "arch-1"},
            "target_agent": {"kind": "agent", "id": unreachable_id},
            "parent_grant_id": "g-arch",
            "new_grant_id": "g-ghost-1",
            "role_name": "GhostVerifier",
            "role_json": r#"{"name":"GhostVerifier","permissions":{"base":"Verifier"},"identity_prompt":"ghost"}"#,
            "scope": "crates/herdr-core",
            "expires_at_ms": expires,
            "budget_limit": 20,
            "coordinator_token": COORDINATOR,
        }),
    );
    let ghost_res = ghost.get("result").unwrap_or_else(|| panic!("ghost switch must still commit: {ghost}"));
    assert_eq!(ghost_res["notification_delivered"], false, "{ghost_res}");
    assert!(ghost_res["notification_error"].as_str().is_some_and(|e| e.contains("no live terminal")), "{ghost_res}");
    assert!(
        ghost_res["message"]
            .as_str()
            .is_some_and(|m| m.contains("permissions are active") && m.contains("not delivered")),
        "{ghost_res}"
    );
    let snap = conn.call(
        8,
        "authority.snapshot",
        json!({"principal": {"kind": "agent", "id": unreachable_id}, "coordinator_token": COORDINATOR}),
    );
    assert_eq!(snap["result"]["snapshot"]["active_grant_ids"], json!(["g-ghost-1"]), "{snap}");

    let expires_s = expires.to_string();
    let cli_out = s
        .program(common::binary::torcho_test_bin())
        .args([
            "authority",
            "role-switch",
            "--actor",
            "agent:arch-1",
            "--target-agent",
            "agent:ghost-subagent-999",
            "--parent-grant-id",
            "g-arch",
            "--new-grant-id",
            "g-ghost-2",
            "--role-name",
            "GhostVerifier2",
            "--role-json",
            r#"{"name":"GhostVerifier2","permissions":{"base":"Verifier"},"identity_prompt":"ghost2"}"#,
            "--scope",
            "crates/herdr-core",
            "--expires-at-ms",
            &expires_s,
            "--budget-limit",
            "15",
        ])
        .output()
        .expect("run torcho authority role-switch");
    assert!(
        cli_out.status.success(),
        "cli role-switch failed: stdout={} stderr={}",
        String::from_utf8_lossy(&cli_out.stdout),
        String::from_utf8_lossy(&cli_out.stderr)
    );
    let cli_stdout = String::from_utf8_lossy(&cli_out.stdout);
    assert!(
        cli_stdout.contains("permissions are active") && cli_stdout.contains("not delivered"),
        "CLI human output must explain undelivered notification: {cli_stdout}"
    );
}

#[cfg(unix)]
#[test]
fn policy_rules_command_and_combined_config_end_to_end() {
    use common::orchestration::{COORDINATOR, session_stopped, start, workspace_create, write_token_file};
    use herdr_core::orchestration::authority::PermissionTier;
    use serde_json::json;
    use std::os::unix::fs::PermissionsExt;
    use std::time::Duration;

    let s = session_stopped();
    write_token_file(&s, COORDINATOR.as_bytes(), 0o600);
    let repo = common::orchestration::scratch_repo_with_tspec(&s.root);
    start(&s);
    let repo_s = repo.display().to_string();
    let wt = workspace_create(&s, &repo_s, "wt-policy", "feat/policy", "HEAD");
    let wt_path = PathBuf::from(wt["path"].as_str().expect("worktree path"));
    let wt_canon = fs::canonicalize(&wt_path).expect("canonical worktree").display().to_string();

    let bin_dir = s.root.join("bin");
    fs::create_dir_all(&bin_dir).expect("bin dir");
    let gh_path = bin_dir.join("gh");
    fs::write(&gh_path, "#!/bin/sh\nprintf '%s\\n' \"$*\" >> \"$GH_MARKER_FILE\"\n").expect("gh fixture");
    fs::set_permissions(&gh_path, fs::Permissions::from_mode(0o755)).expect("chmod gh");
    let marker = s.root.join("gh-calls.log");
    let path_env = format!("{}:/usr/bin:/bin", bin_dir.display());
    let marker_env = marker.display().to_string();

    let global_policy = s.root.join("config/torcho/policy.yaml");
    let project_policy = repo.join(".torcho/config/policy.yaml");
    fs::create_dir_all(global_policy.parent().unwrap()).expect("global policy dir");
    fs::create_dir_all(project_policy.parent().unwrap()).expect("project policy dir");
    let orch_dir = s.root.join("state/herdr-core/test/orchestration");
    let core_state_path = orch_dir.join("core-state.json");

    let mut conn = s.connect();
    let mut next_id = 1_u64;
    let call_rpc = |conn: &mut common::Conn, next_id: &mut u64, method: &str, params: Value| -> Value {
        let id = *next_id;
        *next_id += 1;
        conn.call(id, method, params)
    };
    let make_grant = |grant_id: &str, grantee: Principal| PermissionGrant {
        grant_id: grant_id.into(),
        parent_grant_id: None,
        issuer: Principal::Human("owner".into()),
        grantee,
        domain: AuthorityDomain::ProjectAuthority,
        rules: vec![PermissionRule::new("cmd:exec", "*", PermissionTier::Allow)],
        expires_at_ms: None,
        budget_limit: None,
        revocation_epoch: 0,
        one_time: false,
        consumed: false,
        status: GrantStatus::Active,
        bound_params_digest: None,
        preset: None,
        source: None,
        content_digest: None,
    };
    for (id, grantee) in [
        ("g-owner", Principal::Human("owner".into())),
        ("g-coord", Principal::Human("coordinator".into())),
        ("g-agent-other", Principal::Agent("other-agent".into())),
    ] {
        let issued = call_rpc(
            &mut conn,
            &mut next_id,
            "authority.issue",
            json!({"child": make_grant(id, grantee), "coordinator_token": COORDINATOR}),
        );
        assert!(issued.get("result").is_some(), "issue {id} failed: {issued}");
    }

    let dispatch_cmd = |conn: &mut common::Conn, next_id: &mut u64, request_id: &str, shell: &str| -> Value {
        call_rpc(
            conn,
            next_id,
            "batch.dispatch",
            json!({
                "checkout": repo_s,
                "request_id": request_id,
                "coordinator_token": COORDINATOR,
                "items": [{
                    "cmd": shell,
                    "cwd": wt_canon,
                    "env": {
                        "PATH": path_env,
                        "GH_MARKER_FILE": marker_env,
                    },
                }],
            }),
        )
    };

    fs::write(
        &global_policy,
        concat!(
            "rules:\n",
            "  - name: pr-requires-owner\n",
            "    when:\n",
            "      command_prefix: [\"gh pr create\", \"gh pr merge\"]\n",
            "    effect: ask_human\n",
            "    reason: \"owner must approve PR mutation\"\n",
        ),
    )
    .expect("write global policy");

    let create_reply = dispatch_cmd(&mut conn, &mut next_id, "req-cmd-create", "gh pr create --draft");
    assert_eq!(create_reply["error"]["data"]["kind"], KIND_NEEDS_AUTHORITY, "{create_reply}");
    let create_msg = create_reply["error"]["message"].as_str().unwrap_or_default();
    assert!(
        create_msg.contains("pr-requires-owner")
            && create_msg.contains("owner must approve PR mutation")
            && create_msg.contains("needs_you_id="),
        "{create_msg}"
    );
    let merge_reply = dispatch_cmd(&mut conn, &mut next_id, "req-cmd-merge", "gh pr merge 42");
    assert_eq!(merge_reply["error"]["data"]["kind"], KIND_NEEDS_AUTHORITY, "{merge_reply}");
    assert!(!marker.exists(), "blocked commands must not launch gh");

    let auth_after_block = load_authority(&orch_dir).expect("load authority after block");
    assert_eq!(auth_after_block.pending_requests.len(), 2);
    assert!(auth_after_block.pending_requests.values().all(|req| {
        req.action == "cmd:exec" && req.wait_owner == Some(Principal::Human("owner".into()))
    }));
    let audit_after_block = AuthorityAudit::new(&orch_dir).read().expect("read authority audit");
    let first_suspend = audit_after_block
        .iter()
        .find_map(|event| match event {
            AuthorityAuditEvent::NeedsAuthoritySuspended { node_id, request_id, request_digest, .. } => {
                Some((node_id.clone(), request_id.clone(), request_digest.clone()))
            }
            _ => None,
        })
        .expect("NeedsAuthoritySuspended recorded");
    let core_state: Value = serde_json::from_slice(&fs::read(&core_state_path).expect("core-state")).expect("json");
    let node_row = &core_state["nodes"][&first_suspend.0];
    assert_eq!(node_row["state"], "waiting", "{node_row}");
    assert_eq!(node_row["wait"]["wait_cause"], "needs_authority", "{node_row}");
    assert_eq!(node_row["wait"]["wait_owner"], "human:owner", "{node_row}");
    assert!(node_row["wait"]["needs_you_id"].is_string(), "{node_row}");
    assert!(
        core_state["wake_payloads"].as_array().is_some_and(|rows| rows.iter().any(|p| {
            p["node_uuid"] == first_suspend.0
                && p["kind"] == "authority"
                && p["question"].as_str().is_some_and(|q| q.contains("pr-requires-owner"))
        })),
        "expected authority wake payload for {}",
        first_suspend.0
    );

    let agent_approve = call_rpc(
        &mut conn,
        &mut next_id,
        "authority.approve",
        json!({
            "request_id": first_suspend.1,
            "approver": {"kind": "agent", "id": "other-agent"},
            "approver_grant_id": "g-agent-other",
            "expected_digest": first_suspend.2,
            "new_grant_id": "g-bad-agent",
            "coordinator_token": COORDINATOR,
        }),
    );
    assert_eq!(agent_approve["error"]["data"]["kind"], KIND_PERMISSION_DENIED, "{agent_approve}");

    let human_approve = call_rpc(
        &mut conn,
        &mut next_id,
        "authority.approve",
        json!({
            "request_id": first_suspend.1,
            "approver": {"kind": "human", "id": "owner"},
            "approver_grant_id": "g-owner",
            "expected_digest": first_suspend.2,
            "new_grant_id": "g-human-once",
            "coordinator_token": COORDINATOR,
        }),
    );
    let human_grant = human_approve.get("result").and_then(|r| r.get("grant")).expect("human approval grant");
    assert_eq!(human_grant["one_time"], true, "{human_grant}");
    assert!(
        human_grant["bound_params_digest"].as_str().is_some_and(|d| d.starts_with("policy:ask_human:")),
        "{human_grant}"
    );

    for (req_id, shell, expected_line) in [
        ("req-cmd-preview", "gh pr create-preview", "pr create-preview"),
        ("req-cmd-view", "gh pr view", "pr view"),
    ] {
        let reply = dispatch_cmd(&mut conn, &mut next_id, req_id, shell);
        let node_uuid = reply["result"]["items"][0]["node_uuid"]
            .as_str()
            .unwrap_or_else(|| panic!("{req_id} failed: {reply}"))
            .to_string();
        common::wait_until_for(&format!("{req_id} completes"), Duration::from_secs(15), || {
            let state: Value =
                fs::read(&core_state_path).ok().and_then(|b| serde_json::from_slice(&b).ok()).unwrap_or(Value::Null);
            state["nodes"][&node_uuid]["state"] == "completed"
        });
        let calls = fs::read_to_string(&marker).expect("gh marker log");
        assert!(calls.lines().any(|line| line == expected_line), "missing {expected_line:?} in {calls:?}");
    }
    let marker_after_unblocked = fs::read_to_string(&marker).expect("gh marker log");
    assert!(!marker_after_unblocked.contains("pr create --draft"), "{marker_after_unblocked}");
    assert!(!marker_after_unblocked.contains("pr merge 42"), "{marker_after_unblocked}");

    fs::write(&project_policy, "rules:\n  - name: broken\n    effect: allow\n").expect("write invalid policy");
    let invalid_reply = dispatch_cmd(&mut conn, &mut next_id, "req-cmd-invalid", "gh pr view");
    assert_eq!(invalid_reply["error"]["data"]["kind"], "invalid_config", "{invalid_reply}");
    assert!(invalid_reply["error"]["message"].as_str().is_some_and(|m| m.contains("policy.yaml")), "{invalid_reply}");
    let state_text = fs::read_to_string(&core_state_path).expect("core-state text");
    assert!(!state_text.contains("req-cmd-invalid"), "invalid policy must fail before batch commit");
    assert_eq!(fs::read_to_string(&marker).expect("marker unchanged"), marker_after_unblocked);

    fs::write(
        &global_policy,
        concat!(
            "rules:\n",
            "  - name: pr-requires-owner\n",
            "    when:\n",
            "      command_prefix: [\"gh pr create\"]\n",
            "    effect: ask_human\n",
            "    reason: \"global ask\"\n",
            "  - name: second-ask\n",
            "    when:\n",
            "      command_prefix: [\"gh pr create\"]\n",
            "    effect: ask_human\n",
            "    reason: \"second declaration\"\n",
        ),
    )
    .expect("global ask rules");
    fs::write(
        &project_policy,
        concat!(
            "rules:\n",
            "  - name: pr-requires-owner\n",
            "    when:\n",
            "      command_prefix: [\"gh pr create\"]\n",
            "    effect: escalate_parent\n",
            "    reason: \"project escalate\"\n",
        ),
    )
    .expect("project escalate rule");
    let collide_ask = dispatch_cmd(&mut conn, &mut next_id, "req-cmd-collide-ask", "gh pr create --body a");
    assert_eq!(collide_ask["error"]["data"]["kind"], KIND_NEEDS_AUTHORITY, "{collide_ask}");
    assert!(collide_ask["error"]["message"].as_str().is_some_and(|m| m.contains("global ask")), "{collide_ask}");
    let pending_before_deny = load_authority(&orch_dir).expect("authority before deny").pending_requests.len();

    fs::write(
        &global_policy,
        concat!(
            "rules:\n",
            "  - name: pr-requires-owner\n",
            "    when:\n",
            "      command_prefix: [\"gh pr create\"]\n",
            "    effect: deny\n",
            "    reason: \"global deny\"\n",
        ),
    )
    .expect("global deny rule");
    fs::write(
        &project_policy,
        concat!(
            "rules:\n",
            "  - name: pr-requires-owner\n",
            "    when:\n",
            "      command_prefix: [\"gh pr create\"]\n",
            "    effect: ask_human\n",
            "    reason: \"project ask\"\n",
        ),
    )
    .expect("project ask rule");
    let collide_g_deny = dispatch_cmd(&mut conn, &mut next_id, "req-cmd-collide-gdeny", "gh pr create --body b");
    assert_eq!(collide_g_deny["error"]["data"]["kind"], KIND_PERMISSION_DENIED, "{collide_g_deny}");
    assert!(
        collide_g_deny["error"]["message"].as_str().is_some_and(|m| m.contains("global deny")),
        "{collide_g_deny}"
    );
    assert_eq!(load_authority(&orch_dir).expect("authority after gdeny").pending_requests.len(), pending_before_deny);

    fs::write(
        &global_policy,
        concat!(
            "rules:\n",
            "  - name: pr-requires-owner\n",
            "    when:\n",
            "      command_prefix: [\"gh pr create\"]\n",
            "    effect: ask_human\n",
            "    reason: \"global ask\"\n",
        ),
    )
    .expect("global ask rule");
    fs::write(
        &project_policy,
        concat!(
            "rules:\n",
            "  - name: pr-requires-owner\n",
            "    when:\n",
            "      command_prefix: [\"gh pr create\"]\n",
            "    effect: deny\n",
            "    reason: \"project deny\"\n",
        ),
    )
    .expect("project deny rule");
    let collide_p_deny = dispatch_cmd(&mut conn, &mut next_id, "req-cmd-collide-pdeny", "gh pr create --body c");
    assert_eq!(collide_p_deny["error"]["data"]["kind"], KIND_PERMISSION_DENIED, "{collide_p_deny}");
    assert!(
        collide_p_deny["error"]["message"].as_str().is_some_and(|m| m.contains("project deny")),
        "{collide_p_deny}"
    );
    assert_eq!(load_authority(&orch_dir).expect("authority after pdeny").pending_requests.len(), pending_before_deny);
    let final_audit = AuthorityAudit::new(&orch_dir).read().expect("final audit");
    assert!(final_audit.iter().any(|e| matches!(e, AuthorityAuditEvent::PermissionDenied { requestable: false, .. })));

    let combined = concat!(
        "rules:\n",
        "  - name: pr-requires-owner\n",
        "    when:\n",
        "      command_prefix: [\"gh pr create\", \"gh pr merge\"]\n",
        "    effect: ask_human\n",
        "    reason: \"owner approves PR\"\n",
        "  - name: critical-path-escalate\n",
        "    when:\n",
        "      action: file.write\n",
        "      path_glob: [\"infra/**\", \"migrations/**\"]\n",
        "    effect: escalate_parent\n",
        "    reason: \"critical dir requires parent\"\n",
    );
    fs::write(&global_policy, combined).expect("combined global policy");
    fs::write(&project_policy, combined).expect("combined project policy");
    let combined_blocked = dispatch_cmd(&mut conn, &mut next_id, "req-cmd-combined-block", "gh pr create --body d");
    assert_eq!(combined_blocked["error"]["data"]["kind"], KIND_NEEDS_AUTHORITY, "{combined_blocked}");
    assert_eq!(fs::read_to_string(&marker).expect("marker still unchanged"), marker_after_unblocked);

    let combined_ok = dispatch_cmd(&mut conn, &mut next_id, "req-cmd-combined-ok", "gh pr view");
    let combined_node = combined_ok["result"]["items"][0]["node_uuid"].as_str().expect("combined node").to_string();
    common::wait_until_for("combined view completes", Duration::from_secs(15), || {
        let state: Value =
            fs::read(&core_state_path).ok().and_then(|b| serde_json::from_slice(&b).ok()).unwrap_or(Value::Null);
        state["nodes"][&combined_node]["state"] == "completed"
    });
    let combined_marker = fs::read_to_string(&marker).expect("combined marker");
    assert_eq!(combined_marker.lines().filter(|line| *line == "pr view").count(), 2, "{combined_marker}");
    assert!(!combined_marker.contains("pr create --body"), "{combined_marker}");
}
