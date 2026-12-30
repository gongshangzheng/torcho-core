#![cfg(unix)]

mod common;
#[path = "common/agent_ls.rs"]
mod agent_ls_common;

use agent_ls_common::*;
use common::Session;
use common::orchestration::{COORDINATOR, TOKEN, session_stopped, start, write_token_file};
use herdr_core::orchestration::authority::{
    AuthorityDomain, GrantStatus, PermissionGrant, PermissionRule, PermissionTier, Principal,
};
use herdr_core::orchestration::role_config::templates::builtin_templates;
use herdr_core::terminals::{NewTerminal, Registry};
use serde_json::{Value, json};

const ROLE_CHILD_UUID: &str = "a1111111-1111-4111-8111-a11111111111";
const FAILED_CHILD_UUID: &str = "a2222222-2222-4222-8222-a22222222222";

#[allow(clippy::too_many_arguments)]
fn test_grant(
    grant_id: &str,
    grantee: &str,
    preset: Option<&str>,
    source: Option<&str>,
    status: GrantStatus,
    expires_at_ms: Option<u64>,
    rules: Vec<PermissionRule>,
) -> PermissionGrant {
    PermissionGrant {
        grant_id: grant_id.into(),
        parent_grant_id: None,
        issuer: Principal::Human("test-seed".into()),
        grantee: Principal::Agent(grantee.into()),
        domain: AuthorityDomain::ProjectAuthority,
        rules,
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

fn seed_role_session(
    extra_agents: Vec<Value>,
    extra_runs: Vec<Value>,
    extra_batch_items: Vec<Value>,
    grants: Vec<PermissionGrant>,
    reviewer_label_terminal: bool,
) -> Session {
    let s = session_stopped();
    write_token_file(&s, COORDINATOR.as_bytes(), 0o600);
    start(&s);
    s.hc(&["server", "stop"]);

    let mut registry = Registry::default();
    for index in 0..2 {
        let mut labels = std::collections::BTreeMap::new();
        labels.insert("torcho.role".to_string(), "planner".to_string());
        let id = registry
            .create(
                NewTerminal {
                    argv: vec!["sh".into()],
                    cwd: "/var/tmp".into(),
                    labels,
                    ..Default::default()
                },
                1000,
            )
            .unwrap();
        let terminal = registry.terminals.get_mut(&id).unwrap();
        terminal.pid = Some(std::process::id());
        terminal.program_started_ms = Some(1000);
        assert_eq!(terminal.address, format!("t{}", index + 1));
    }
    if reviewer_label_terminal {
        let id = registry.terminals.iter().find(|(_, t)| t.address == "t2").map(|(id, _)| *id).unwrap();
        registry.terminals.get_mut(&id).unwrap().labels.insert("torcho.role".into(), "reviewer".into());
    }
    std::fs::write(state_file(&s, "terminals.json"), serde_json::to_vec(&registry).unwrap()).unwrap();

    let core_path = state_file(&s, "orchestration/core-state.json");
    let mut core_doc: Value = std::fs::read(&core_path)
        .ok()
        .and_then(|bytes| serde_json::from_slice(&bytes).ok())
        .unwrap_or_else(|| json!({"format_version": 6, "edges": []}));
    core_doc.as_object_mut().unwrap().remove("executions");
    core_doc["format_version"] = json!(6);
    if core_doc.get("edges").is_none() {
        core_doc["edges"] = json!([]);
    }
    core_doc["agents"][P_UUID] = agent_row(P_UUID, "planner-p", "active", None, None, Some("t1"), None);
    for agent in &extra_agents {
        core_doc["agents"][agent["agent_uuid"].as_str().unwrap()] = agent.clone();
    }
    let parent_run = run_row("run-role-parent", 1, "active", "planner", Some("t1"), Some("ws-role"), Some(TOKEN), Some(7), 100);
    seed_run(&mut core_doc, parent_run, P_UUID, "node-role-parent");
    for (index, run) in extra_runs.iter().enumerate() {
        let run_id = run["run_id"].as_str().unwrap();
        let terminal = run["terminal"].as_str();
        let agent_uuid = core_doc["agents"]
            .as_object()
            .unwrap()
            .values()
            .find(|a| a["agent_uuid"].as_str() == Some(run_id) || (terminal.is_some() && a["terminal_address"] == run["terminal"]))
            .and_then(|a| a["agent_uuid"].as_str())
            .unwrap_or_else(|| panic!("no seeded agent for extra run {run_id}"))
            .to_string();
        let node_uuid = format!("node-seed-{index}-{agent_uuid}");
        let mut seeded = run.clone();
        seeded["run_id"] = json!(format!("run-for-{run_id}"));
        seed_run(&mut core_doc, seeded, &agent_uuid, &node_uuid);
    }
    if !extra_batch_items.is_empty() {
        core_doc["batches"] = json!({
            "format_version": 1,
            "idempotency": {"4:core:5:store:req-role-seed": "batch-role-seed"},
            "records": {
                "batch-role-seed": {
                    "batch_id": "batch-role-seed",
                    "scope": {"core_id": "core", "store_id": "store", "request_id": "req-role-seed"},
                    "repo_id": "repo-role",
                    "changes": ["demo"],
                    "content_fingerprint": "00",
                    "status": "started",
                    "items": extra_batch_items,
                    "created_ms": 1000,
                    "updated_ms": 1000
                }
            }
        });
    }
    std::fs::write(&core_path, serde_json::to_vec_pretty(&core_doc).unwrap()).unwrap();

    if !grants.is_empty() {
        let mut grant_map = serde_json::Map::new();
        for grant in grants {
            grant_map.insert(grant.grant_id.clone(), serde_json::to_value(grant).unwrap());
        }
        std::fs::write(
            state_file(&s, "orchestration/authorities.json"),
            serde_json::to_vec_pretty(&json!({"grants": grant_map})).unwrap(),
        )
        .unwrap();
    }
    start(&s);
    s
}

fn role_child_env() -> [(&'static str, &'static str); 3] {
    [("HC_TERMINAL_ID", "t1"), ("TORCHO_LEASE_TOKEN", TOKEN), ("TORCHO_LEASE_GENERATION", "7")]
}

fn role_row<'a>(result: &'a Value, handle: &str) -> &'a Value {
    result["agents"]
        .as_array()
        .unwrap()
        .iter()
        .find(|row| row["handle"] == handle)
        .unwrap_or_else(|| panic!("missing handle {handle} in {result}"))
}

#[test]
fn role_switch_grant_overrides_stale_run_batch_and_label_roles() {
    let child = agent_row(ROLE_CHILD_UUID, "child-switch-role", "idle", Some(P_UUID), None, Some("t2"), None);
    let stale_run = run_row("run-stale-review", 1, "active", "reviewer", Some("t2"), Some("ws-role"), None, None, 120);
    let stale_batch = json!({
        "target": {"kind": "new"},
        "effective": {"role": "reviewer"},
        "node_uuid": "run-stale-review",
        "agent_uuid": ROLE_CHILD_UUID,
        "attempt": 1,
        "state": "started"
    });
    let s = seed_role_session(vec![child], vec![stale_run], vec![stale_batch], Vec::new(), true);

    let builtins = builtin_templates();
    let root_grant = PermissionGrant {
        grant_id: "g-role-root".into(),
        parent_grant_id: None,
        issuer: Principal::Human("owner".into()),
        grantee: Principal::Agent(P_UUID.into()),
        domain: AuthorityDomain::ProjectAuthority,
        rules: builtins["Architect"]
            .rules
            .iter()
            .map(|(action, tier)| PermissionRule::new(action.clone(), "*", *tier))
            .collect(),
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
    };
    rpc_ok(&s, "authority.issue", json!({"child": root_grant, "coordinator_token": COORDINATOR, "caller": null}));

    let switch = |grant_id: &str, role_name: &str, role_json: Option<&str>| -> Value {
        let mut params = json!({
            "actor": {"kind": "agent", "id": P_UUID},
            "target_agent": {"kind": "agent", "id": ROLE_CHILD_UUID},
            "parent_grant_id": "g-role-root",
            "new_grant_id": grant_id,
            "role_name": role_name,
            "scope": "crates/agent-switch",
            "expires_at_ms": 4_000_000_000_000_000u64,
            "budget_limit": 20,
            "coordinator_token": COORDINATOR,
            "caller": null,
        });
        if let Some(body) = role_json {
            params["role_json"] = json!(body);
        }
        let res = rpc_ok(&s, "authority.role_switch", params);
        assert_eq!(res["new_grant_id"], json!(grant_id), "{res}");
        res
    };

    let auth_path = state_file(&s, "orchestration/authorities.json");
    let env = role_child_env();

    switch("g-role-exec", "Executor", None);
    let listed = agent_list_children(&s, &env, &["--json"]);
    assert_eq!(
        role_row(&listed, "child-switch-role")["role"],
        json!("executor"),
        "current builtin Executor grant must beat stale Run work_role, batch role and terminal label"
    );
    let tty = run_tty(&s, &env, &["agent", "ls", "--children"]);
    let tty_row = tty.lines().find(|l| l.contains("child-switch-role")).unwrap_or_else(|| panic!("tty row: {tty}"));
    assert!(tty_row.split_whitespace().any(|col| col == "executor"), "tty ROLE shows executor: {tty}");
    assert!(!tty_row.split_whitespace().any(|col| col == "reviewer"), "tty ROLE hides stale reviewer: {tty}");

    switch("g-role-verifier", "Verifier", None);
    let listed = agent_list_children(&s, &env, &["--json"]);
    assert_eq!(
        role_row(&listed, "child-switch-role")["role"],
        Value::Null,
        "Verifier permission preset is ambiguous between reviewer preset and verifier work role"
    );

    switch(
        "g-role-custom",
        "CustomExec",
        Some(r#"{"name":"CustomExec","permissions":{"base":"Executor"}}"#),
    );
    let listed = agent_list_children(&s, &env, &["--json"]);
    assert_eq!(
        role_row(&listed, "child-switch-role")["role"],
        Value::Null,
        "custom template preset name is not a canonical work role"
    );

    let bare_res = switch(
        "g-role-bare",
        "ignored-caller-name",
        Some(r#"{"name":"BareRole","permissions":{"rules":{"repo:read":"allow"}}}"#),
    );
    assert_eq!(bare_res["role_name"], json!("BareRole"), "{bare_res}");
    assert!(bare_res["work_role"].is_null(), "{bare_res}");
    assert!(bare_res["permission"].is_null(), "{bare_res}");
    let snap = rpc_ok(
        &s,
        "authority.snapshot",
        json!({"principal": {"kind": "agent", "id": ROLE_CHILD_UUID}, "coordinator_token": COORDINATOR}),
    );
    assert_eq!(snap["snapshot"]["active_grant_ids"], json!(["g-role-bare"]), "{snap}");
    let rules = snap["snapshot"]["effective_rules"].as_array().unwrap();
    assert!(
        rules.iter().any(|r| r["action"] == "repo:read" && r["tier"] == "allow"),
        "expected repo:read=allow in {snap}"
    );
    assert!(
        rules.iter().any(|r| r["action"] == "secrets:read coordinator.token" && r["tier"] == "deny"),
        "expected global deny redline in {snap}"
    );
    assert!(
        !rules.iter().any(|r| r["action"] == "code:write"),
        "base-less custom role must not inherit code:write: {snap}"
    );
    let listed = agent_list_children(&s, &env, &["--json"]);
    assert_eq!(
        role_row(&listed, "child-switch-role")["role"],
        Value::Null,
        "base-less custom role grant has preset null and must not fall back to stale reviewer"
    );

    let auth_before = std::fs::read(&auth_path).unwrap();
    let _ = agent_list_children(&s, &env, &["--json"]);
    let _ = agent_list_children(&s, &env, &["--all", "--workspace", "--parent", "--run", "--json"]);
    let _ = rpc_ok(&s, "agent.list", json!({"coordinator_token": COORDINATOR, "children": true}));
    assert!(std::fs::read(&auth_path).unwrap() == auth_before, "agent.list never mutates authorities.json");
}

#[test]
fn inactive_or_ambiguous_role_grants_and_permission_tier_never_pose_as_current_role() {
    let specs = [
        ("revoked-role-child", "a4100000-0000-4000-8000-000000000001", "reviewer"),
        ("expired-role-child", "a4200000-0000-4000-8000-000000000002", "reviewer"),
        ("conflict-role-child", "a4300000-0000-4000-8000-000000000003", "reviewer"),
        ("user-preset-child", "a4400000-0000-4000-8000-000000000004", "reviewer"),
        ("fork-grant-child", "a4500000-0000-4000-8000-000000000005", "executor"),
        ("tier-only-child", "a4600000-0000-4000-8000-000000000006", ""),
        ("clean-fallback-child", "a4700000-0000-4000-8000-000000000007", "planner"),
    ];
    let agents: Vec<Value> = specs
        .iter()
        .map(|(handle, uuid, _)| agent_row(uuid, handle, "idle", Some(P_UUID), None, None, None))
        .collect();
    let mut runs: Vec<Value> = specs
        .iter()
        .enumerate()
        .map(|(i, (_, uuid, work_role))| {
            let mut r = run_row(uuid, 1, "active", work_role, None, None, None, None, 200 + i as u64);
            if work_role.is_empty() {
                r["role"] = json!("reviewer");
            }
            r
        })
        .collect();
    runs.shrink_to_fit();

    let rules = vec![PermissionRule::new("repo:read", "*", PermissionTier::Allow)];
    let future = Some(u64::MAX / 2);
    let grants = vec![
        test_grant(
            "g-revoked-exec",
            specs[0].1,
            Some("Executor"),
            Some("builtin"),
            GrantStatus::Revoked,
            future,
            rules.clone(),
        ),
        test_grant(
            "g-expired-plan",
            specs[1].1,
            Some("Planner"),
            Some("builtin"),
            GrantStatus::Active,
            Some(1),
            rules.clone(),
        ),
        test_grant(
            "g-conflict-exec",
            specs[2].1,
            Some("Executor"),
            Some("builtin"),
            GrantStatus::Active,
            future,
            rules.clone(),
        ),
        test_grant(
            "g-conflict-plan",
            specs[2].1,
            Some("Planner"),
            Some("builtin"),
            GrantStatus::Active,
            future,
            rules.clone(),
        ),
        test_grant(
            "g-user-exec",
            specs[3].1,
            Some("Executor"),
            Some("user_roles_json"),
            GrantStatus::Active,
            future,
            rules.clone(),
        ),
        test_grant("g-fork-arch", specs[4].1, Some("Architect"), Some("fork:g-root"), GrantStatus::Active, future, rules.clone()),
    ];

    let s = seed_role_session(agents, runs, Vec::new(), grants, false);
    let listed = agent_list_children(&s, &role_child_env(), &["--json"]);
    assert_eq!(role_row(&listed, "revoked-role-child")["role"], Value::Null, "revoked switch grant leaves no provable current role");
    assert_eq!(role_row(&listed, "expired-role-child")["role"], Value::Null, "expired switch grant leaves no provable current role");
    assert_eq!(role_row(&listed, "conflict-role-child")["role"], Value::Null, "conflicting active presets are ambiguous");
    assert_eq!(role_row(&listed, "user-preset-child")["role"], Value::Null, "non-builtin source preset is not trusted as canonical work role");
    assert_eq!(role_row(&listed, "fork-grant-child")["role"], json!("executor"), "fork inheritance grant is not a role assignment");
    assert_eq!(role_row(&listed, "tier-only-child")["role"], Value::Null, "Run.role permission tier is never a work role");
    assert_eq!(role_row(&listed, "clean-fallback-child")["role"], json!("planner"), "Run.work_role applies when no role grants exist");
}

#[test]
fn failed_child_follows_current_is_terminal_rule() {
    let failed = agent_row(FAILED_CHILD_UUID, "child-failed", "failed", Some(P_UUID), None, None, None);
    let retired = agent_row(R_UUID, "child-retired-only", "retired", Some(P_UUID), None, None, None);
    let s = seed_role_session(vec![failed, retired], Vec::new(), Vec::new(), Vec::new(), false);
    let env = role_child_env();

    let default = agent_list_children(&s, &env, &["--json"]);
    assert_eq!(agent_handles(&default), vec!["child-failed"]);
    assert_eq!(default["hidden"], json!(1), "only Retired is hidden by is_terminal()");
    assert_eq!(role_row(&default, "child-failed")["state"], json!("failed"));

    let all = agent_list_children(&s, &env, &["--all", "--json"]);
    assert_eq!(agent_handles(&all), vec!["child-failed", "child-retired-only"]);
    assert!(all.get("hidden").is_none(), "--all drops hidden count: {all}");

    let tty = run_tty(&s, &env, &["agent", "ls", "--children"]);
    assert!(tty.contains("child-failed"), "TTY lists non-terminal failed: {tty}");
    assert!(!tty.contains("child-retired-only"), "TTY hides retired by default: {tty}");
    assert!(tty.contains("1 hidden (--all)"), "TTY reports hidden count: {tty}");
}
