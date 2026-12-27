//! `torcho authority roles` runs offline: reads profiles, never connects to core,
//! reads no token, and writes nothing.

#[path = "common/binary.rs"]
mod binary;

use serde_json::{Value, json};
use std::fs;
use std::path::{Path, PathBuf};
use std::process::{Command, Output};
use std::sync::atomic::{AtomicU32, Ordering};

const TOKEN: &str = "sentinel-coordinator-token-must-not-appear";

fn scratch() -> PathBuf {
    static N: AtomicU32 = AtomicU32::new(0);
    let root = std::env::temp_dir().join(format!(
        "torcho-role-cli-{}-{}",
        std::process::id(),
        N.fetch_add(1, Ordering::Relaxed)
    ));
    let _ = fs::remove_dir_all(&root);
    for dir in ["home", "xdg", "checkout"] {
        fs::create_dir_all(root.join(dir)).expect("scratch dir");
    }
    root.canonicalize().expect("canonical scratch dir")
}

fn run(root: &Path, cwd: &Path, args: &[&str]) -> Output {
    Command::new(binary::torcho_test_bin())
        .current_dir(cwd)
        .env_clear()
        .env("HOME", root.join("home"))
        .env("XDG_CONFIG_HOME", root.join("xdg"))
        .env("XDG_STATE_HOME", root.join("state"))
        .env("XDG_RUNTIME_DIR", root.join("run"))
        .env("TMPDIR", std::env::temp_dir())
        .env("HC_SESSION", "role-cli-offline")
        .env("TORCHO_COORDINATOR_TOKEN", TOKEN)
        .args(args)
        .output()
        .expect("torcho runs")
}

fn write_profile(checkout: &Path, role: &str, text: &str) -> PathBuf {
    let path = checkout.join(".torcho/roles").join(format!("{role}.md"));
    fs::create_dir_all(path.parent().expect("parent")).expect("role dir");
    fs::write(&path, text).expect("role profile");
    path
}

fn json_stdout(out: &Output) -> Value {
    assert!(out.status.success(), "stderr: {}", String::from_utf8_lossy(&out.stderr));
    serde_json::from_slice(&out.stdout).expect("json stdout")
}

fn json_stderr(out: &Output) -> Value {
    assert!(out.stdout.is_empty(), "failed command printed stdout: {}", String::from_utf8_lossy(&out.stdout));
    serde_json::from_slice(&out.stderr).expect("json stderr")
}

#[test]
fn role_list_is_offline_lists_eight_roles_and_writes_nothing() {
    let root = scratch();
    let checkout = root.join("checkout");
    let token_file = root.join("xdg/torcho/coordinator.token");
    fs::create_dir_all(token_file.parent().expect("token dir")).expect("token dir");
    fs::write(&token_file, "file-coordinator-token-must-not-appear").expect("token file");
    let out = run(&root, &checkout, &["authority", "roles", "--json"]);
    let stdout = String::from_utf8(out.stdout.clone()).expect("utf8");
    let stderr = String::from_utf8(out.stderr.clone()).expect("utf8");
    for secret in [TOKEN, "file-coordinator-token-must-not-appear"] {
        assert!(!stdout.contains(secret) && !stderr.contains(secret), "token leaked into output");
    }
    let value = json_stdout(&out);
    assert_eq!(value["checkout"], std::path::absolute(&checkout).expect("abs").display().to_string());
    let roles = value["roles"].as_array().expect("roles");
    assert_eq!(roles.len(), 8);
    let names: Vec<&str> = roles.iter().map(|row| row["work_role"].as_str().expect("work_role")).collect();
    assert_eq!(
        names,
        ["architect", "planner", "executor", "reviewer", "explorer", "verifier", "writer", "researcher"]
    );
    for row in roles {
        if row["work_role"] == "planner" {
            assert_eq!(row["profile"]["level"], "user");
            assert_eq!(
                row["profile"]["source"],
                root.join("xdg/torcho-core/roles/planner.md").display().to_string()
            );
        } else {
            assert_eq!(row["profile"]["level"], "none");
            assert!(row["profile"]["source"].is_null());
        }
        assert!(row["profile"]["error"].is_null());
        assert_eq!(row["effective_permission"], row["default_permission"]);
    }
    assert!(!checkout.join(".torcho").exists(), "listing created a profile directory");
    assert!(!root.join("state").exists(), "listing wrote state");
    assert!(!root.join("run").exists(), "listing wrote runtime files");
    fs::remove_dir_all(root).expect("clean up");
}

#[test]
fn role_detail_shows_lowered_permission_project_profile_skills_and_lifecycle() {
    let root = scratch();
    let checkout = root.join("checkout");
    let profile = write_profile(
        &checkout,
        "planner",
        "---\npermission: reviewer\nskills: review-skill\n---\nPlan the change.\nCheck the edges.\n",
    );
    let skill = checkout.join(".agents/skills/review-skill");
    fs::create_dir_all(&skill).expect("skill dir");
    fs::write(skill.join("SKILL.md"), "---\nname: review-skill\n---\n").expect("skill");
    let out = run(&root, &checkout, &["authority", "roles", "planner", "--json"]);
    let value = json_stdout(&out);
    assert_eq!(value["work_role"], "planner");
    assert_eq!(value["default_permission"], "planner");
    assert_eq!(value["ceiling"], "planner");
    assert_eq!(value["effective_permission"], "reviewer");
    assert_eq!(value["permission_lowered"], true);
    assert_eq!(value["lifecycle"], json!({"reclaim_policy": "never", "survival": "independent"}));
    assert_eq!(value["profile"]["source"], profile.display().to_string());
    assert_eq!(value["profile"]["level"], "project");
    let body = value["profile"]["body"].as_str().expect("body");
    assert!(body.contains("## Role contract: planner"), "{body}");
    assert!(body.contains("## Report contract"), "{body}");
    assert!(body.ends_with("## Profile supplement\n\nPlan the change.\nCheck the edges."), "{body}");
    assert_eq!(body.matches("Conclusion:").count(), 1, "{body}");
    assert_eq!(value["profile"]["skill_entries"], json!(["review-skill"]));
    assert_eq!(value["profile"]["skills"], json!([skill.display().to_string()]));
    assert_eq!(
        value["operations"]["permitted"],
        json!(["workspace.preflight", "run.report (own attempt)", "swarm.post", "swarm.wait", "run.read"])
    );
    assert_eq!(value["operations"]["denied"].as_array().expect("denied").len(), 15);
    assert!(!root.join("state").exists(), "detail wrote state");
    fs::remove_dir_all(root).expect("clean up");
}

#[test]
fn role_default_planner_and_architect_permit_delegate() {
    let root = scratch();
    let checkout = root.join("checkout");
    for role in ["architect", "planner"] {
        let out = run(&root, &checkout, &["authority", "roles", role, "--json"]);
        let value = json_stdout(&out);
        assert_eq!(value["work_role"], role);
        assert_eq!(value["default_permission"], "planner");
        assert_eq!(
            value["operations"]["permitted"],
            json!([
                "delegate",
                "workspace.create",
                "workspace.preflight",
                "run.report (own attempt)",
                "swarm.post",
                "swarm.wait",
                "run.read"
            ]),
            "{role}: {value}"
        );
        let denied = value["operations"]["denied"].as_array().expect("denied");
        assert_eq!(denied.len(), 13, "{role}: {value}");
        assert!(!denied.iter().any(|operation| operation.as_str() == Some("delegate")), "{role}: {value}");
        let names = |field: &str| -> Vec<String> {
            value["delegation"][field]
                .as_array()
                .unwrap_or_else(|| panic!("{role}: missing delegation.{field}: {value}"))
                .iter()
                .filter_map(|value| value.as_str().map(str::to_string))
                .collect()
        };
        let mut targets = names("targets");
        targets.extend(names("delegation_targets"));
        targets.sort();
        assert_eq!(value["delegation"]["can_delegate"], true, "{role}: {value}");
        if role == "architect" {
            assert_eq!(value["delegation"]["can_grant_delegation"], true, "{role}: {value}");
            assert_eq!(
                targets,
                ["architect", "executor", "explorer", "planner", "researcher", "reviewer", "verifier", "writer"],
                "{role}: {value}"
            );
            let guidance = value["delegation"]["guidance"].as_str().expect("architect guidance");
            assert!(guidance.contains("prefer delegating a planner"), "{guidance}");
            assert!(guidance.contains("direct delegation of any allowed role is permitted"), "{guidance}");
            assert!(!guidance.contains("may not delegate"), "{guidance}");
        } else {
            assert_eq!(value["delegation"]["can_grant_delegation"], false, "{role}: {value}");
            assert_eq!(
                targets,
                ["executor", "explorer", "researcher", "reviewer", "verifier", "writer"],
                "{role}: {value}"
            );
            assert!(value["delegation"]["guidance"].is_null(), "{role}: {value}");
        }
    }
    fs::remove_dir_all(root).expect("clean up");
}

#[test]
fn researcher_role_is_a_read_only_subagent_with_no_delegate_or_write_lease_path() {
    let root = scratch();
    let checkout = root.join("checkout");
    let out = run(&root, &checkout, &["authority", "roles", "researcher", "--json"]);
    let value = json_stdout(&out);
    assert_eq!(value["work_role"], "researcher");
    assert_eq!(value["effective_permission"], "reviewer");
    assert_eq!(value["lifecycle"], json!({"reclaim_policy": "when_done", "survival": "ephemeral_parent"}));
    let body = value["profile"]["body"].as_str().expect("body");
    assert!(body.contains("## Role contract: researcher"), "{body}");
    assert!(body.contains("read-only"), "{body}");
    assert!(body.contains("Write no files"), "{body}");
    assert!(!body.contains("docs/research/**"), "{body}");
    assert!(body.contains("Conclusion:") && body.contains("Evidence:") && body.contains("Uncovered:"));
    let permitted = value["operations"]["permitted"].as_array().expect("permitted");
    let denied = value["operations"]["denied"].as_array().expect("denied");
    for operation in ["delegate", "workspace.create", "workspace.merge", "workspace.remove"] {
        assert!(denied.iter().any(|value| value.as_str() == Some(operation)), "researcher denied misses {operation}");
        assert!(!permitted.iter().any(|value| value.as_str() == Some(operation)), "researcher permits {operation}");
    }
    assert!(permitted.iter().any(|value| value.as_str() == Some("workspace.preflight")));
    assert_eq!(
        value["delegation"],
        json!({
            "can_delegate": false,
            "can_grant_delegation": false,
            "targets": [],
            "delegation_targets": [],
            "guidance": null
        })
    );
    fs::remove_dir_all(root).expect("clean up");
}

#[test]
fn role_detail_without_a_profile_shows_the_builtin_contract() {
    let root = scratch();
    let checkout = root.join("checkout");
    let out = run(&root, &checkout, &["authority", "roles", "architect", "--json"]);
    let value = json_stdout(&out);
    assert_eq!(value["work_role"], "architect");
    assert_eq!(value["effective_permission"], "planner");
    assert!(value["profile"]["source"].is_null());
    assert_eq!(value["profile"]["level"], "none");
    let body = value["profile"]["body"].as_str().expect("body");
    assert!(body.contains("## Role contract: architect"), "{body}");
    assert!(body.contains("AGENTS.md is the only repository file you may write"), "{body}");
    assert!(body.contains("## Report contract"), "{body}");
    assert!(body.contains("Conclusion:") && body.contains("Evidence:") && body.contains("Uncovered:"));
    assert_eq!(body.matches("Conclusion:").count(), 1, "{body}");
    assert!(!checkout.join(".torcho").exists(), "detail created a profile directory");
    assert!(!root.join("state").exists(), "detail wrote state");
    fs::remove_dir_all(root).expect("clean up");
}

#[test]
fn role_checkout_flag_reads_profiles_from_another_checkout() {
    let root = scratch();
    let cwd = root.join("checkout");
    let other = root.join("other");
    fs::create_dir_all(&other).expect("other checkout");
    let cwd_profile = write_profile(&cwd, "planner", "---\n---\ncwd body\n");
    let other_profile = write_profile(&other, "planner", "---\n---\nother body\n");
    let other_arg = other.to_str().expect("utf8 path");
    let out = run(&root, &cwd, &["authority", "roles", "planner", "--checkout", other_arg, "--json"]);
    let value = json_stdout(&out);
    assert_eq!(value["checkout"], std::path::absolute(&other).expect("abs").display().to_string());
    assert_eq!(value["profile"]["source"], other_profile.display().to_string());
    assert_eq!(value["profile"]["level"], "project");
    let body = value["profile"]["body"].as_str().expect("other body");
    assert!(body.contains("## Role contract: planner"));
    assert!(body.ends_with("## Profile supplement\n\nother body"), "{body}");
    let out = run(&root, &cwd, &["authority", "roles", "planner", "--json"]);
    let value = json_stdout(&out);
    assert_eq!(value["profile"]["source"], cwd_profile.display().to_string());
    let body = value["profile"]["body"].as_str().expect("cwd body");
    assert!(body.contains("## Role contract: planner"));
    assert!(body.ends_with("## Profile supplement\n\ncwd body"), "{body}");
    fs::remove_dir_all(root).expect("clean up");
}

#[test]
fn role_unknown_words_and_invalid_profiles_fail_with_typed_errors() {
    let root = scratch();
    let checkout = root.join("checkout");
    let out = run(&root, &checkout, &["authority", "roles", "supervisor", "--json"]);
    assert_eq!(out.status.code(), Some(6), "unknown role exits with invalid_params");
    let error = json_stderr(&out)["error"].clone();
    assert_eq!(error["kind"], "invalid_params");
    assert!(error["message"].as_str().unwrap().contains("supervisor"), "{error}");
    for word in ["architect", "planner", "executor", "reviewer", "explorer", "verifier", "writer", "researcher"] {
        assert!(error["hint"].as_str().unwrap().contains(word), "hint misses {word}: {error}");
    }
    for (role, text, kind, hint) in [
        ("verifier", "---\npermission: reviewer\n---\n", "invalid_role_profile", "frontmatter"),
        ("architect", "---\npermission: planner\n", "invalid_role_profile", "frontmatter"),
        ("executor", "---\nunknown: value\n---\n", "invalid_role_profile", "frontmatter"),
        ("reviewer", "---\nskills: absent-skill\n---\n", "role_skill_not_found", "skills entry"),
    ] {
        write_profile(&checkout, role, text);
        let out = run(&root, &checkout, &["authority", "roles", role, "--json"]);
        assert_eq!(out.status.code(), Some(1), "{role} profile error exits 1");
        let error = json_stderr(&out)["error"].clone();
        assert_eq!(error["kind"], kind, "{role}: {error}");
        assert!(error["hint"].as_str().unwrap().contains(hint), "{role}: {error}");
    }
    let out = run(&root, &checkout, &["authority", "roles", "--json"]);
    assert_eq!(out.status.code(), Some(1), "listing with an invalid profile exits 1");
    assert!(
        out.stderr.is_empty(),
        "listing reports invalid rows in its output: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    let value: Value = serde_json::from_slice(&out.stdout).expect("json stdout");
    let rows = value["roles"].as_array().expect("roles");
    assert_eq!(rows.len(), 8);
    for (role, kind) in [
        ("verifier", "invalid_role_profile"),
        ("architect", "invalid_role_profile"),
        ("executor", "invalid_role_profile"),
        ("reviewer", "role_skill_not_found"),
    ] {
        let row = rows.iter().find(|row| row["work_role"] == role).expect("role row");
        assert_eq!(row["profile"]["error"]["kind"], kind, "{role}: {row}");
        assert!(row["effective_permission"].is_null(), "{role}: {row}");
    }
    fs::remove_dir_all(root).expect("clean up");
}
