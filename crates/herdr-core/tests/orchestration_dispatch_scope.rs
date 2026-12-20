#![cfg(unix)]

mod common;

use common::orchestration::{COORDINATOR, session};
use serde_json::{Value, json};

fn call_delegate(s: &common::Session, id: u64, mut params: Value) -> Value {
    params["coordinator_token"] = json!(COORDINATOR);
    let mut conn = s.connect();
    conn.call(id, "run.delegate", params)
}

#[test]
fn delegate_rpc_rejects_legacy_fields_and_escalates_unapproved_whole_repo() {
    let s = session();
    let repo = s.root.join("repo");
    std::fs::create_dir_all(&repo).unwrap();

    for (id, key, val) in [
        (1, "panel", json!("observe")),
        (2, "survival", json!("independent")),
        (3, "reclaim_policy", json!("never")),
        (4, "needs_human", json!(true)),
    ] {
        let mut params = json!({
            "checkout": repo.display().to_string(),
            "direct": true,
            "task_id": "t-legacy",
            "files": ["README.md"],
            "program": ["true"],
        });
        params[key] = val;
        let reply = call_delegate(&s, id, params);
        assert_eq!(reply["error"]["data"]["kind"], "invalid_params", "{key}: {reply}");
        assert!(reply["error"]["message"].as_str().unwrap_or_default().contains(key), "{reply}");
    }

    let bad_domain = call_delegate(
        &s,
        5,
        json!({
            "checkout": repo.display().to_string(),
            "direct": true,
            "task_id": "t-bad-domain",
            "whole_repo": true,
            "authority_domain": "human_review",
            "program": ["true"],
        }),
    );
    assert_eq!(bad_domain["error"]["data"]["kind"], "needs_authority", "{bad_domain}");

    let whole_repo_hold = call_delegate(
        &s,
        6,
        json!({
            "checkout": repo.display().to_string(),
            "direct": true,
            "task_id": "t-whole",
            "whole_repo": true,
            "program": ["true"],
        }),
    );
    assert_eq!(whole_repo_hold["error"]["data"]["kind"], "needs_authority", "{whole_repo_hold}");
    assert!(whole_repo_hold["error"]["message"].as_str().unwrap_or_default().contains("project_authority"));
}

#[test]
fn delegate_rpc_validates_direct_dependencies_task_set_and_change_scopes() {
    let s = session();
    let repo = s.root.join("repo");
    std::fs::create_dir_all(&repo).unwrap();

    let dep_refused = call_delegate(
        &s,
        10,
        json!({
            "checkout": repo.display().to_string(),
            "direct": true,
            "task_id": "t-dep",
            "files": ["a.rs"],
            "dependencies": ["prev"],
            "program": ["true"],
        }),
    );
    assert_eq!(dep_refused["error"]["data"]["kind"], "invalid_params", "{dep_refused}");

    let empty_set = call_delegate(
        &s,
        11,
        json!({
            "checkout": repo.display().to_string(),
            "task_set": [],
            "program": ["true"],
        }),
    );
    assert_eq!(empty_set["error"]["data"]["kind"], "invalid_params", "{empty_set}");

    let valid_set = call_delegate(
        &s,
        12,
        json!({
            "checkout": repo.display().to_string(),
            "topology": "parallel_disjoint_worktrees",
            "task_set": [
                {
                    "source": "direct",
                    "task_id": "t1",
                    "claim": { "scope": "proven", "files": ["a.rs"], "resources": [] }
                },
                {
                    "source": "openspec",
                    "change": "demo",
                    "leaf_id": "t1"
                }
            ],
            "program": ["true"],
        }),
    );
    assert_eq!(valid_set["error"]["data"]["kind"], "invalid_params", "{valid_set}");
    assert!(valid_set["error"]["message"].as_str().unwrap_or_default().contains("task_set scope validated"));

    let change_scope = call_delegate(
        &s,
        13,
        json!({
            "checkout": repo.display().to_string(),
            "change": "demo",
            "program": ["true"],
        }),
    );
    assert_eq!(change_scope["error"]["data"]["kind"], "invalid_params", "{change_scope}");
    assert!(change_scope["error"]["message"].as_str().unwrap_or_default().contains("change scope validated"));
}
