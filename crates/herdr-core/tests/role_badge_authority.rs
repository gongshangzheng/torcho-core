//! Isolated end-to-end tests for Slice 1: role catalog reads, run-capability
//! self checks, and live role-switch reflection with self-check commands.
//! Uses a temporary XDG tree, a unique `HC_SESSION`, a real core, and real PTYs.

#[allow(dead_code)]
mod common;

use common::orchestration::{COORDINATOR, TOKEN, seed, session_stopped, start, torcho_bin};
use herdr_core::orchestration::authority::{AuthorityDomain, GrantStatus, PermissionGrant, PermissionRule, Principal};
use herdr_core::orchestration::persistence::AuthorityPersistence;
use herdr_core::orchestration::role_config::templates::{builtin_templates, expand_against_parent};
use herdr_core::orchestration::roles::{Role, WorkRole};
use herdr_core::orchestration::types::{AuthorityFile, RoleGrant};
use serde_json::{Value, json};
use std::collections::BTreeMap;
use std::fs;
use std::path::PathBuf;
use std::process::Output;

fn architect_grant(grantee: Principal) -> PermissionGrant {
    let builtins = builtin_templates();
    PermissionGrant {
        grant_id: "g-arch".into(),
        parent_grant_id: None,
        issuer: Principal::Human("owner".into()),
        grantee,
        domain: AuthorityDomain::ProjectAuthority,
        rules: builtins["Architect"].rules.iter().map(|(a, t)| PermissionRule::new(a.clone(), "*", *t)).collect(),
        expires_at_ms: Some(u64::MAX / 4),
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

fn prepare_self_session() -> (common::Session, String) {
    let s = session_stopped();
    seed(&s, "active", &[]);
    s.json(&["server", "stop"]);
    let agent_uuid = rewrite_run(&s);
    let arch = architect_grant(Principal::Agent("arch-1".into()));
    let plan = expand_against_parent(
        &builtin_templates()["Planner"],
        &arch,
        "g-plan",
        Principal::Agent(agent_uuid.clone()),
        "crates/herdr-core",
        Some(u64::MAX / 8),
        Some(50),
        1,
    )
    .expect("planner grant");
    let mut grants = BTreeMap::new();
    grants.insert("g-arch".into(), arch);
    grants.insert("g-plan".into(), plan);
    let dir = s.root.join("state/herdr-core/test/orchestration");
    let persistence = AuthorityPersistence::new(&dir).expect("authority writer");
    persistence.save_deferred(AuthorityFile {
        grants,
        role_grants: BTreeMap::from([(
            "g-plan".into(),
            RoleGrant {
                role_name: "Planner".into(),
                work_role: "planner".into(),
                permission: Role::Planner,
                scope: "crates/herdr-core".into(),
                role_contract: herdr_core::orchestration::role_defaults::built_in_body(WorkRole::Planner),
            },
        )]),
        ..AuthorityFile::default()
    });
    persistence.flush_blocking().expect("authority flush");
    start(&s);
    (s, agent_uuid)
}

fn rewrite_run(s: &common::Session) -> String {
    let path = s.root.join("state/herdr-core/test/orchestration/core-state.json");
    let mut value: Value = serde_json::from_slice(&fs::read(&path).expect("core state")).expect("json");
    value["nodes"]["node-run2"]["state"] = json!("completed");
    let run = value["runs"]["run1"].as_object_mut().expect("run1");
    run.insert("role".into(), json!("planner"));
    run.insert("work_role".into(), json!("planner"));
    let agent_uuid = run["agent_uuid"].as_str().expect("run1 agent_uuid").to_string();
    fs::write(path, serde_json::to_vec(&value).expect("serialize core state")).expect("write core state");
    agent_uuid
}

fn torcho(s: &common::Session, args: &[&str]) -> Output {
    s.program(torcho_bin()).args(args).output().expect("torcho runs")
}

fn torcho_json(s: &common::Session, args: &[&str]) -> Value {
    let out = torcho(s, args);
    assert!(out.status.success(), "torcho {args:?}: {}", String::from_utf8_lossy(&out.stderr));
    serde_json::from_slice(&out.stdout).expect("torcho json")
}

fn write_user_roles(s: &common::Session, text: &str) {
    let path = s.root.join("config/torcho/roles.json");
    fs::create_dir_all(path.parent().unwrap()).unwrap();
    fs::write(path, text).unwrap();
}

fn checkout(s: &common::Session) -> PathBuf {
    let path = s.root.join("checkout");
    fs::create_dir_all(&path).unwrap();
    path
}

#[test]
fn role_catalog_tracks_add_update_remove_and_rejects_invalid_json() {
    let s = session_stopped();
    start(&s);
    let checkout = checkout(&s);
    write_user_roles(
        &s,
        r#"[{"name":"DocReviewer","permissions":{"rules":{"code:write":"deny","openspec:edit":"ask"}}}]"#,
    );
    let listed = torcho_json(&s, &["role", "catalog", "--checkout", checkout.to_str().unwrap(), "--json"]);
    let doc = listed["roles"].as_array().unwrap().iter().find(|r| r["name"] == "DocReviewer").unwrap();
    assert_eq!(doc["role_name"], "DocReviewer");
    assert!(doc["work_role"].is_null());
    assert!(doc["permission"].is_null());
    assert_eq!(doc["source"], "user_roles_json");
    assert_eq!(doc["rules"]["openspec:edit"], "ask");
    assert_eq!(doc["rules"]["code:write"], "deny");
    assert!(!listed["roles"].as_array().unwrap().iter().any(|r| r.get("identity_prompt").is_some()));

    write_user_roles(
        &s,
        r#"[{"name":"DocReviewer","permissions":{"base":"Executor","rules":{"openspec:edit":"deny"}}}]"#,
    );
    let updated = torcho_json(&s, &["role", "catalog", "--checkout", checkout.to_str().unwrap(), "--json"]);
    let doc = updated["roles"].as_array().unwrap().iter().find(|r| r["name"] == "DocReviewer").unwrap();
    assert_eq!(doc["work_role"], "executor");
    assert_eq!(doc["permission"], "worker");
    assert_eq!(doc["rules"]["code:write"], "allow");
    assert_eq!(doc["rules"]["openspec:edit"], "deny");

    write_user_roles(&s, "[]");
    let removed = torcho_json(&s, &["role", "catalog", "--checkout", checkout.to_str().unwrap(), "--json"]);
    assert!(!removed["roles"].as_array().unwrap().iter().any(|r| r["name"] == "DocReviewer"));

    write_user_roles(&s, "{not json");
    let out = torcho(&s, &["role", "catalog", "--checkout", checkout.to_str().unwrap(), "--json"]);
    assert!(!out.status.success());
    let error: Value = serde_json::from_slice(&out.stderr).expect("error json");
    assert_eq!(error["error"]["kind"], "invalid_role_profile");
    assert!(error["error"]["message"].as_str().unwrap().contains("roles.json"));
}

#[test]
fn role_self_requires_capability_and_reflects_live_role_switch() {
    let (s, agent_uuid) = prepare_self_session();
    let out = torcho(&s, &["role", "self", "--json"]);
    assert!(!out.status.success());
    let error: Value = serde_json::from_slice(&out.stderr).unwrap();
    assert_eq!(error["error"]["kind"], "permission_denied");
    assert!(!out.stderr.windows(TOKEN.len()).any(|w| w == TOKEN.as_bytes()));

    let repo = s.root.join("repo");
    let out = s
        .program(torcho_bin())
        .env("TORCHO_RUN_ID", "run1")
        .env("TORCHO_LEASE_TOKEN", TOKEN)
        .env("TORCHO_LEASE_GENERATION", "1")
        .args(["role", "self", "--checkout", repo.to_str().unwrap(), "--json"])
        .output()
        .expect("role self");
    assert!(out.status.success(), "{}", String::from_utf8_lossy(&out.stderr));
    let self_view: Value = serde_json::from_slice(&out.stdout).unwrap();
    assert_eq!(self_view["agent_uuid"], agent_uuid);
    assert_eq!(self_view["run_id"], "run1");
    assert_eq!(self_view["role_name"], "Planner");
    assert_eq!(self_view["work_role"], "planner");
    assert_eq!(self_view["permission"], "planner");
    assert_eq!(self_view["snapshot"]["active_grant_ids"], json!(["g-plan"]));
    assert!(self_view["role_contract"].as_str().unwrap().contains("## Role contract: planner"));
    assert!(self_view["derived_prompt"].as_str().unwrap().contains("仅作只读说明"));
    assert!(!out.stdout.windows(TOKEN.len()).any(|w| w == TOKEN.as_bytes()));

    let mut conn = s.connect();
    let switched = conn.call(
        1,
        "authority.role_switch",
        json!({
            "actor": {"kind": "agent", "id": "arch-1"},
            "target_agent": {"kind": "agent", "id": agent_uuid},
            "parent_grant_id": "g-arch",
            "new_grant_id": "g-verifier",
            "role_name": "Verifier",
            "role_json": r#"{"name":"Verifier","permissions":{"base":"Verifier"},"identity_prompt":"verify independently"}"#,
            "scope": "crates/herdr-core",
            "expires_at_ms": u64::MAX / 8,
            "budget_limit": 20,
            "checkout": repo.display().to_string(),
            "coordinator_token": COORDINATOR,
        }),
    );
    let result = switched.get("result").unwrap_or_else(|| panic!("role switch failed: {switched}"));
    assert_eq!(result["role_name"], "Verifier");
    assert_eq!(result["work_role"], "verifier");
    assert!(result["self_check_command"].as_str().unwrap().contains("torcho role self --checkout"));
    assert!(result["message"].as_str().unwrap().contains("torcho role self --checkout"));

    let snap = conn.call(2, "authority.snapshot", json!({"principal": {"kind": "agent", "id": agent_uuid}}));
    assert_eq!(snap["result"]["snapshot"]["active_grant_ids"], json!(["g-verifier"]));

    let out = s
        .program(torcho_bin())
        .env("TORCHO_RUN_ID", "run1")
        .env("TORCHO_LEASE_TOKEN", TOKEN)
        .env("TORCHO_LEASE_GENERATION", "1")
        .args(["role", "self", "--checkout", repo.to_str().unwrap(), "--json"])
        .output()
        .expect("role self after switch");
    assert!(out.status.success(), "{}", String::from_utf8_lossy(&out.stderr));
    let after: Value = serde_json::from_slice(&out.stdout).unwrap();
    assert_eq!(after["snapshot"]["active_grant_ids"], json!(["g-verifier"]));
    assert_eq!(after["role_name"], "Verifier");
    assert_eq!(after["work_role"], "verifier");
    assert!(after["role_contract"].as_str().unwrap().contains("## Role contract: verifier"));

    let denied = conn.call(
        3,
        "workspace.create",
        json!({
            "checkout": repo.display().to_string(),
            "name": "blocked-after-switch",
            "branch": "blocked/branch",
            "base": "HEAD",
            "run_capability": TOKEN,
            "run_generation": 1,
        }),
    );
    assert_eq!(denied["error"]["data"]["kind"], "permission_denied", "{denied}");
}

#[test]
fn grantless_legacy_run_is_refused_by_unified_authority_gate() {
    let s = session_stopped();
    seed(&s, "active", &[]);
    s.json(&["server", "stop"]);
    rewrite_run(&s);
    start(&s);

    let mut conn = s.connect();
    let refused = conn.call(
        1,
        "workspace.create",
        json!({
            "checkout": s.root.join("repo").display().to_string(),
            "name": "legacy-ws",
            "branch": "legacy/branch",
            "base": "HEAD",
            "run_capability": TOKEN,
            "run_generation": 1,
        }),
    );
    assert_eq!(refused["error"]["data"]["kind"], "permission_denied", "{refused}");
    assert!(refused["error"]["message"].as_str().unwrap().contains("no active authority grant"), "{refused}");
}

#[test]
fn role_self_runs_in_the_dispatched_terminal_and_reports_the_same_identity() {
    let (s, agent_uuid) = prepare_self_session();
    let token_file = s.root.join("lease-token");
    fs::write(&token_file, TOKEN).expect("lease token file");
    let mut conn = s.connect();
    let started = conn.call(
        1,
        "terminal.run",
        json!({
            "argv": ["sh", "-c", "stty -echo; printf 'READY\\n'; IFS= read -r line; eval \"$line\""],
            "bg": true,
            "keep": true,
            "cwd": s.root.join("repo").display().to_string(),
        }),
    );
    let address = started["result"]["address"].as_str().expect("live run terminal");
    common::wait_until("shell is ready to receive self check", || {
        conn.call(10, "terminal.read", json!({"terminal": address}))["result"]["text"]
            .as_str()
            .is_some_and(|text| text.contains("READY"))
    });
    let sent = conn.call(
        2,
        "terminal.send",
        json!({
            "terminal": address,
            "text": format!(
                "TORCHO_RUN_ID=run1 TORCHO_LEASE_TOKEN=\"$(cat {})\" TORCHO_LEASE_GENERATION=1 {} role self --checkout {} --json",
                token_file.display(),
                torcho_bin().display(),
                s.root.join("repo").display()
            ),
        }),
    );
    assert!(sent.get("error").is_none(), "{sent}");
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
    let mut text = String::new();
    while std::time::Instant::now() < deadline {
        let read = conn.call(3, "terminal.read", json!({"terminal": address}));
        text = read["result"]["text"].as_str().unwrap_or_default().to_string();
        if text.contains("self_check_command") {
            break;
        }
        std::thread::sleep(std::time::Duration::from_millis(50));
    }
    let compact: String = text.split_whitespace().collect();
    assert!(compact.contains("\"run_id\":\"run1\""), "{text}");
    assert!(compact.contains(&format!("\"agent_uuid\":\"{agent_uuid}\"")), "{text}");
    assert!(compact.contains("\"work_role\":\"planner\""), "{text}");
    assert!(compact.contains("g-plan"), "{text}");
    assert!(!compact.contains(TOKEN), "self check leaked the capability token: {text}");
}

#[test]
fn role_catalog_does_not_write_profiles_or_expose_prompts() {
    let s = session_stopped();
    start(&s);
    let checkout = checkout(&s);
    write_user_roles(
        &s,
        r#"[{"name":"PromptRole","permissions":{"base":"Verifier"},"identity_prompt":"TOP-SECRET-PROMPT"}]"#,
    );
    let profile = s.root.join("config/torcho/roles/verifier.md");
    fs::create_dir_all(profile.parent().unwrap()).unwrap();
    fs::write(&profile, "---\ninvalid: [\n---\nTOP-SECRET-PROFILE").unwrap();
    let before = fs::metadata(s.root.join("config/torcho/roles.json")).unwrap().len();
    let listed = torcho_json(&s, &["role", "catalog", "--checkout", checkout.to_str().unwrap(), "--json"]);
    let text = serde_json::to_string(&listed).unwrap();
    assert!(!text.contains("TOP-SECRET-PROMPT"));
    assert!(!text.contains("TOP-SECRET-PROFILE"));
    assert!(!text.contains(COORDINATOR));
    assert!(!text.contains(TOKEN));
    let after = fs::metadata(s.root.join("config/torcho/roles.json")).unwrap().len();
    assert_eq!(before, after);
    assert!(text.contains("PromptRole"));
}
