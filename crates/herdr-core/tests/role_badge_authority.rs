//! Isolated end-to-end tests for Slice 1: role catalog reads, run-capability
//! self checks, and live role-switch reflection with self-check commands.
//! Uses a temporary XDG tree, a unique `HC_SESSION`, a real core, and real PTYs.

#[allow(dead_code)]
mod common;

use common::orchestration::{COORDINATOR, TOKEN, seed, session_stopped, start, torcho_bin};
use herdr_core::orchestration::authority::{
    AuthorityDomain, GrantStatus, PermissionGrant, PermissionRule, PermissionTier, Principal,
};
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
                work_role: Some("planner".into()),
                permission: Some(Role::Planner),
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
    let path = s.root.join("config/torcho-core/templates/roles.json");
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

    let snap = conn.call(
        2,
        "authority.snapshot",
        json!({"principal": {"kind": "agent", "id": agent_uuid}, "coordinator_token": COORDINATOR}),
    );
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
fn role_switch_updates_labels_emits_event_and_queues_reminder_for_next_send() {
    let (s, agent_uuid) = prepare_self_session();
    let mut conn = s.connect();
    let started = conn.call(1, "terminal.run", json!({"argv": ["cat"], "bg": true, "keep": true}));
    let target = started["result"]["address"].as_str().unwrap().to_string();

    let mut sub = s.connect();
    let subscribed = sub.call(10, "events.subscribe", json!({"terminal": target}));
    assert!(subscribed.get("error").is_none(), "{subscribed}");

    let repo = s.root.join("repo");
    let switched = conn.call(
        2,
        "authority.role_switch",
        json!({
            "actor": {"kind": "agent", "id": "arch-1"},
            "target_agent": {"kind": "agent", "id": target},
            "parent_grant_id": "g-arch",
            "new_grant_id": "g-live-label",
            "role_name": "Verifier",
            "role_json": r#"{"name":"Verifier","permissions":{"base":"Verifier"},"identity_prompt":"verify labels"}"#,
            "scope": "crates/herdr-core",
            "expires_at_ms": u64::MAX / 8,
            "budget_limit": 20,
            "checkout": repo.display().to_string(),
            "coordinator_token": COORDINATOR,
        }),
    );
    assert!(switched.get("result").is_some(), "{switched}");
    let term = conn.call(3, "terminal.get", json!({"terminal": target}));
    assert_eq!(term["result"]["labels"]["torcho.permission_role"], "Verifier");
    assert_eq!(term["result"]["labels"]["torcho.role"], "verifier");
    assert_eq!(term["result"]["labels"]["torcho.perm"], "worker");

    let event = common::next_event(&mut sub, |ev| ev["params"]["type"] == "labels");
    assert_eq!(event["params"]["data"]["labels"]["torcho.permission_role"], "Verifier");

    // Unreachable target queues the reminder; attaching it to core-state and sending delivers it once.
    let unreachable = "offline-agent-1";
    let queued = conn.call(
        4,
        "authority.role_switch",
        json!({
            "actor": {"kind": "agent", "id": "arch-1"},
            "target_agent": {"kind": "agent", "id": unreachable},
            "parent_grant_id": "g-arch",
            "new_grant_id": "g-queued-1",
            "role_name": "Verifier",
            "role_json": r#"{"name":"Verifier","permissions":{"base":"Verifier"},"identity_prompt":"queued check"}"#,
            "scope": "crates/herdr-core",
            "expires_at_ms": u64::MAX / 8,
            "budget_limit": 20,
            "checkout": repo.display().to_string(),
            "coordinator_token": COORDINATOR,
        }),
    );
    assert_eq!(queued["result"]["notification_delivered"], false, "{queued}");
    let state_path = s.root.join("state/herdr-core/test/orchestration/core-state.json");
    let state: Value = serde_json::from_slice(&fs::read(&state_path).unwrap()).unwrap();
    let reminders = state["queued_notifications"][unreachable].as_array().expect("queued reminder persisted");
    assert!(reminders.iter().any(|r| {
        let text = r.as_str().unwrap_or_default();
        text.contains("torcho role self") && text.contains("torcho role catalog")
    }));

    // Verify pending intent reconciled at startup blocks protected operations.
    s.json(&["server", "stop"]);
    let mut state: Value = serde_json::from_slice(&fs::read(&state_path).unwrap()).unwrap();
    state["role_switch_intents"]["sw-crash"] = json!({
        "intent_id": "sw-crash",
        "agent_uuid": agent_uuid,
        "role_name": "Verifier",
        "status": "pending",
        "recorded_ms": 1,
    });
    fs::write(&state_path, serde_json::to_vec(&state).unwrap()).unwrap();
    start(&s);
    let mut conn2 = s.connect();
    let blocked = conn2.call(
        5,
        "workspace.create",
        json!({
            "checkout": repo.display().to_string(),
            "name": "blocked-by-intent",
            "branch": "blocked/intent",
            "base": "HEAD",
            "run_capability": TOKEN,
            "run_generation": 1,
        }),
    );
    assert_eq!(blocked["error"]["data"]["kind"], "recovery_required", "{blocked}");
}

#[test]
fn owner_can_migrate_legacy_grantless_run_idempotently() {
    let s = session_stopped();
    seed(&s, "active", &[]);
    s.json(&["server", "stop"]);
    let agent_uuid = rewrite_run(&s);
    start(&s);

    let mut conn = s.connect();
    let repo = s.root.join("repo");
    let refused = conn.call(
        1,
        "workspace.create",
        json!({
            "checkout": repo.display().to_string(),
            "name": "legacy-before-migrate",
            "branch": "legacy/before",
            "base": "HEAD",
            "run_capability": TOKEN,
            "run_generation": 1,
        }),
    );
    assert_eq!(refused["error"]["data"]["kind"], "permission_denied", "{refused}");

    let non_owner = conn.call(
        2,
        "authority.migrate_legacy",
        json!({
            "agent_uuid": agent_uuid,
            "run_capability": TOKEN,
            "run_generation": 1,
        }),
    );
    assert_eq!(non_owner["error"]["data"]["kind"], "permission_denied", "{non_owner}");

    let migrated = conn.call(
        3,
        "authority.migrate_legacy",
        json!({
            "agent_uuid": agent_uuid,
            "coordinator_token": COORDINATOR,
        }),
    );
    assert_eq!(migrated["result"]["migrated"].as_array().map(Vec::len), Some(1), "{migrated}");
    assert_eq!(migrated["result"]["migrated"][0]["agent_uuid"], agent_uuid);

    let self_view = conn.call(4, "authority.self", json!({"run_capability": TOKEN, "run_generation": 1}));
    assert_eq!(self_view["result"]["agent_uuid"], agent_uuid, "{self_view}");
    assert_eq!(self_view["result"]["work_role"], "planner", "{self_view}");

    let again = conn.call(
        5,
        "authority.migrate_legacy",
        json!({
            "agent_uuid": agent_uuid,
            "coordinator_token": COORDINATOR,
        }),
    );
    assert_eq!(again["result"]["migrated"], json!([]), "{again}");
    assert_eq!(again["result"]["skipped"], json!(1), "{again}");
}

#[test]
fn migrate_legacy_skips_revoked_and_expired_grants_and_rejects_granted_non_owner() {
    let s = session_stopped();
    seed(&s, "active", &[]);
    s.json(&["server", "stop"]);
    let agent_uuid = rewrite_run(&s);
    let dir = s.root.join("state/herdr-core/test/orchestration");
    let write_single = |grant: PermissionGrant| {
        let persistence = AuthorityPersistence::new(&dir).expect("authority writer");
        persistence.save_deferred(AuthorityFile {
            grants: BTreeMap::from([(grant.grant_id.clone(), grant)]),
            ..AuthorityFile::default()
        });
        persistence.flush_blocking().expect("authority flush");
    };

    for (grant_id, status, expires_at_ms) in [
        ("g-old-revoked".to_string(), GrantStatus::Revoked, Some(u64::MAX / 4)),
        ("g-old-expired".to_string(), GrantStatus::Active, Some(1)),
        (format!("g-admit-{agent_uuid}"), GrantStatus::Revoked, Some(u64::MAX / 4)),
        (format!("g-admit-{agent_uuid}"), GrantStatus::Active, Some(1)),
    ] {
        let mut grant = architect_grant(Principal::Agent(agent_uuid.clone()));
        grant.grant_id = grant_id.clone();
        grant.status = status;
        grant.expires_at_ms = expires_at_ms;
        write_single(grant);
        start(&s);
        let mut conn = s.connect();
        let res = conn.call(
            1,
            "authority.migrate_legacy",
            json!({"agent_uuid": agent_uuid, "coordinator_token": COORDINATOR}),
        );
        assert_eq!(res["result"]["migrated"], json!([]), "{grant_id} {status:?}: {res}");
        assert_eq!(res["result"]["skipped"], json!(1), "{grant_id} {status:?}: {res}");
        let file = herdr_core::orchestration::persistence::load_authority(&dir).unwrap();
        assert_eq!(file.grants.len(), 1, "must not re-issue alongside {grant_id}: {:?}", file.grants.keys());
        assert!(file.grants.contains_key(&grant_id));
        s.json(&["server", "stop"]);
    }

    // Granted non-coordinator caller holding operation:authority_issue=Allow is still refused.
    let mut granted = architect_grant(Principal::Agent(agent_uuid.clone()));
    granted.rules.retain(|r| r.action != "operation:authority_issue");
    granted.rules.push(PermissionRule::new("operation:authority_issue", "*", PermissionTier::Allow));
    write_single(granted);
    start(&s);
    let mut conn = s.connect();
    let refused = conn.call(
        2,
        "authority.migrate_legacy",
        json!({
            "agent_uuid": agent_uuid,
            "run_capability": TOKEN,
            "run_generation": 1,
        }),
    );
    assert_eq!(refused["error"]["data"]["kind"], "role_denied", "{refused}");
    assert_eq!(
        refused["error"]["message"],
        "authority.migrate_legacy requires coordinator credentials",
        "{refused}"
    );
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
    let profile = s.root.join("config/torcho-core/roles/verifier.md");
    fs::create_dir_all(profile.parent().unwrap()).unwrap();
    fs::write(&profile, "---\ninvalid: [\n---\nTOP-SECRET-PROFILE").unwrap();
    let before = fs::metadata(s.root.join("config/torcho-core/templates/roles.json")).unwrap().len();
    let listed = torcho_json(&s, &["role", "catalog", "--checkout", checkout.to_str().unwrap(), "--json"]);
    let text = serde_json::to_string(&listed).unwrap();
    assert!(!text.contains("TOP-SECRET-PROMPT"));
    assert!(!text.contains("TOP-SECRET-PROFILE"));
    assert!(!text.contains(COORDINATOR));
    assert!(!text.contains(TOKEN));
    let after = fs::metadata(s.root.join("config/torcho-core/templates/roles.json")).unwrap().len();
    assert_eq!(before, after);
    assert!(text.contains("PromptRole"));
}

#[test]
fn role_switch_accepts_baseless_inline_template_with_badge_authority_and_sandbox_tightening() {
    use herdr_core::orchestration::sandbox::{
        EnforcementState, SandboxMode, SandboxOptions, SandboxPlan, SandboxRuntimePaths,
    };
    use herdr_core::orchestration::types::ReadOnlyPermissionSnapshot;

    let (s, agent_uuid) = prepare_self_session();
    let repo = s.root.join("repo");
    let mut conn = s.connect();

    // Part 1: non-sandboxed switch updates badge label to template name, clears stale
    // work_role/permission labels, and keeps effective authority strictly to template rules.
    let switched = conn.call(
        1,
        "authority.role_switch",
        json!({
            "actor": {"kind": "agent", "id": "arch-1"},
            "target_agent": {"kind": "agent", "id": agent_uuid},
            "parent_grant_id": "g-arch",
            "new_grant_id": "g-read-badge",
            "role_name": "ignored-arg-name",
            "role_json": r#"{"name":"ReadBadge","permissions":{"rules":{"repo:read":"allow"}},"identity_prompt":"read only badge"}"#,
            "scope": "crates/herdr-core",
            "expires_at_ms": u64::MAX / 8,
            "budget_limit": 20,
            "checkout": repo.display().to_string(),
            "coordinator_token": COORDINATOR,
        }),
    );
    let res = switched.get("result").unwrap_or_else(|| panic!("base-less switch failed: {switched}"));
    assert_eq!(res["role_name"], "ReadBadge");
    assert!(res["work_role"].is_null(), "{res}");
    assert!(res["permission"].is_null(), "{res}");
    assert!(res["derived_prompt"].as_str().unwrap().contains("read only badge"), "{res}");

    let self_view = conn.call(
        2,
        "authority.self",
        json!({"checkout": repo.display().to_string(), "run_capability": TOKEN, "run_generation": 1}),
    );
    let sv = self_view.get("result").unwrap_or_else(|| panic!("authority.self failed: {self_view}"));
    assert_eq!(sv["role_name"], "ReadBadge");
    assert!(sv["work_role"].is_null(), "{sv}");
    assert!(sv["permission"].is_null(), "{sv}");
    assert_eq!(sv["delegation"]["can_delegate"], false, "{sv}");
    assert_eq!(sv["delegation"]["targets"], json!([]), "{sv}");
    assert_eq!(sv["snapshot"]["active_grant_ids"], json!(["g-read-badge"]), "{sv}");
    let rules = sv["snapshot"]["effective_rules"].as_array().unwrap();
    assert!(rules.iter().any(|r| r["action"] == "repo:read" && r["tier"] == "allow"), "{sv}");
    assert!(!rules.iter().any(|r| r["action"] == "code:write"), "{sv}");

    let denied = conn.call(
        3,
        "workspace.create",
        json!({
            "checkout": repo.display().to_string(),
            "name": "blocked-baseless",
            "branch": "blocked/baseless",
            "base": "HEAD",
            "run_capability": TOKEN,
            "run_generation": 1,
        }),
    );
    assert_eq!(denied["error"]["data"]["kind"], "permission_denied", "{denied}");

    // Part 2: enforced WorkspaceWriteOffline sandbox tightens to ReadOnly on base-less
    // read-only template switch, stopping the live terminal and failing closed without restart.
    let started = conn.call(4, "terminal.run", json!({"argv": ["cat"], "bg": true, "keep": true}));
    let target_term = started["result"]["address"].as_str().unwrap().to_string();

    s.json(&["server", "stop"]);
    let state_path = s.root.join("state/herdr-core/test/orchestration/core-state.json");
    let mut state: Value = serde_json::from_slice(&fs::read(&state_path).unwrap()).unwrap();
    let paths = SandboxRuntimePaths {
        workspace_dir: s.root.join("wt"),
        git_dir: s.root.join("wt/.git"),
        git_common_dir: s.root.join("wt/.git"),
        target_dir: s.root.join("target"),
        rustup_home: s.root.join("rustup"),
        cargo_home: s.root.join("cargo"),
        cargo_registry_dir: None,
        cargo_window_lock: None,
        sandbox_tmpdir: s.root.join("tmp"),
        state_root: s.root.join("state"),
        coordinator_token: s.root.join("coordinator.token"),
        role_file: s.root.join("role.md"),
        user_secret_dirs: Vec::new(),
    };
    let initial_snap = ReadOnlyPermissionSnapshot::new(herdr_core::orchestration::authority::EffectivePermissionSnapshot {
        principal: Principal::Agent(agent_uuid.clone()),
        active_grant_ids: vec!["g-read-badge".into()],
        max_revocation_epoch: 0,
        effective_rules: vec![PermissionRule::new("code:write", "*", PermissionTier::Allow)],
    });
    let initial_plan = SandboxPlan::project(
        &initial_snap,
        &SandboxOptions { mode: SandboxMode::WorkspaceWriteOffline, ..Default::default() },
        &paths,
    )
    .expect("initial workspace-write sandbox plan");
    assert_eq!(initial_plan.effective_mode, SandboxMode::WorkspaceWriteOffline);

    state["runs"]["run1"]["terminal"] = json!(target_term);
    state["agents"][&agent_uuid]["terminal_address"] = json!(target_term);
    state["agents"][&agent_uuid]["sandbox_state"] = serde_json::to_value(EnforcementState::Enforced {
        backend: "seatbelt".into(),
        max_revocation_epoch: 0,
        active_grant_ids: vec!["g-read-badge".into()],
        plan: Some(initial_plan),
    })
    .unwrap();
    fs::write(&state_path, serde_json::to_vec(&state).unwrap()).unwrap();
    start(&s);

    let mut conn2 = s.connect();
    let mut sub2 = s.connect();
    let subscribed = sub2.call(20, "events.subscribe", json!({"terminal": target_term}));
    assert!(subscribed.get("error").is_none(), "{subscribed}");
    let tightened = conn2.call(
        5,
        "authority.role_switch",
        json!({
            "actor": {"kind": "agent", "id": "arch-1"},
            "target_agent": {"kind": "agent", "id": agent_uuid},
            "parent_grant_id": "g-arch",
            "new_grant_id": "g-audit-ro",
            "role_name": "other-name",
            "role_json": r#"{"name":"AuditOnly","permissions":{"rules":{"repo:read":"allow"}},"identity_prompt":"audit"}"#,
            "scope": "crates/herdr-core",
            "expires_at_ms": u64::MAX / 8,
            "budget_limit": 20,
            "checkout": repo.display().to_string(),
            "coordinator_token": COORDINATOR,
        }),
    );
    let tres = tightened.get("result").unwrap_or_else(|| panic!("tightened switch failed: {tightened}"));
    assert_eq!(tres["role_name"], "AuditOnly");
    assert!(tres["work_role"].is_null(), "{tres}");
    assert!(tres["permission"].is_null(), "{tres}");
    assert_eq!(tres["notification_delivered"], false, "{tres}");
    assert!(
        tres["notification_error"]
            .as_str()
            .is_some_and(|e| e.contains("without a restart plan")),
        "expected fail-closed sandbox tightening error: {tres}"
    );
    let label_event = common::next_event(&mut sub2, |ev| ev["params"]["type"] == "labels");
    assert_eq!(label_event["params"]["data"]["labels"]["torcho.permission_role"], "AuditOnly", "{label_event}");
    assert!(label_event["params"]["data"]["labels"].get("torcho.role").is_none(), "{label_event}");
    assert!(label_event["params"]["data"]["labels"].get("torcho.perm").is_none(), "{label_event}");
    let after_state: Value = serde_json::from_slice(&fs::read(&state_path).unwrap()).unwrap();
    assert_eq!(after_state["agents"][&agent_uuid]["sandbox_state"]["state"], "failed_closed", "{after_state}");
    let intent_id = format!("switch:{agent_uuid}:g-audit-ro");
    assert_eq!(after_state["role_switch_intents"][&intent_id]["status"], "failed_closed", "{after_state}");
    let blocked = conn2.call(
        6,
        "workspace.create",
        json!({
            "checkout": repo.display().to_string(),
            "name": "blocked-tightened",
            "branch": "blocked/tightened",
            "base": "HEAD",
            "run_capability": TOKEN,
            "run_generation": 1,
        }),
    );
    assert_eq!(blocked["error"]["data"]["kind"], "recovery_required", "{blocked}");
}
