//! `lease.release` against a real core: the capability token, not the caller
//! address, decides ownership (write-leases: "Role never substitutes for the
//! token").

mod common;

use common::Session;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::path::{Path, PathBuf};
use std::process::Command;

const TOKEN: &str = "00112233445566778899aabbccddeeff00112233445566778899aabbccddeeff";

fn digest(token_hex: &str) -> String {
    let bytes: Vec<u8> = (0..token_hex.len()).step_by(2).map(|i| u8::from_str_radix(&token_hex[i..i + 2], 16).unwrap()).collect();
    Sha256::digest(bytes).iter().map(|b| format!("{b:02x}")).collect()
}

fn scratch_repo(root: &Path) -> PathBuf {
    let repo = root.join("repo");
    std::fs::create_dir_all(&repo).unwrap();
    let run = |args: &[&str]| {
        let status = Command::new("git").args(args).current_dir(&repo).status().unwrap();
        assert!(status.success(), "git {args:?}");
    };
    run(&["init", "-q", "-b", "main", "."]);
    run(&["config", "user.email", "t@t.t"]);
    run(&["config", "user.name", "t"]);
    std::fs::write(repo.join("f.txt"), "hi\n").unwrap();
    run(&["add", "."]);
    run(&["commit", "-qm", "init"]);
    repo
}

struct Leased {
    s: Session,
    lease_id: String,
    terminal: String,
}

fn leased() -> Leased {
    let mut s = Session::new();
    // This host's launchd cannot hand a holder its detach connection; an SSH
    // mark starts the core and holder directly, as a remote launch does.
    s.env.push(("SSH_CONNECTION".into(), "127.0.0.1 40000 127.0.0.1 22".into()));
    let repo = scratch_repo(&s.root);
    let terminal = s.json(&["run", "--bg", "sleep", "120"])["address"].as_str().unwrap().to_string();
    let mut conn = s.connect();
    let ws = conn.call(
        1,
        "workspace.create",
        json!({"checkout": repo.display().to_string(), "name": "w", "branch": "b/w", "base": "HEAD", "role": "planner"}),
    );
    let workspace_id = ws["result"]["workspace_id"].as_str().unwrap_or_else(|| panic!("{ws}")).to_string();
    let lease = conn.call(
        2,
        "lease.acquire",
        json!({"workspace_id": workspace_id, "terminal": terminal, "mode": "write", "capability_digest": digest(TOKEN), "role": "coordinator"}),
    );
    let lease_id = lease["result"]["lease_id"].as_str().unwrap_or_else(|| panic!("{lease}")).to_string();
    drop(conn);
    Leased { s, lease_id, terminal }
}

fn lease_ids(l: &Leased) -> Vec<String> {
    let listed: Value = l.s.connect().call(9, "lease.list", json!({}));
    listed["result"]["leases"].as_array().unwrap().iter().map(|x| x["lease_id"].as_str().unwrap().to_string()).collect()
}

#[test]
fn a_caller_address_without_the_token_cannot_release_a_live_lease() {
    let l = leased();
    let reply = l.s.connect().call(
        3,
        "lease.release",
        json!({"lease_id": l.lease_id, "caller": l.terminal, "discretionary": true, "reason": "forged"}),
    );
    assert_eq!(reply["error"]["data"]["kind"], "role_denied", "{reply}");
    assert_eq!(lease_ids(&l), vec![l.lease_id.clone()]);
}

#[test]
fn the_owner_with_the_token_releases_its_lease() {
    let l = leased();
    let reply = l.s.connect().call(
        3,
        "lease.release",
        json!({"lease_id": l.lease_id, "caller": l.terminal, "capability_token": TOKEN, "generation": 1, "discretionary": true, "reason": "done"}),
    );
    assert!(reply.get("result").is_some(), "{reply}");
    assert!(lease_ids(&l).is_empty());
}

#[test]
fn a_wrong_token_is_refused_and_the_lease_stays() {
    let l = leased();
    let wrong = "ff".repeat(32);
    let reply = l.s.connect().call(
        3,
        "lease.release",
        json!({"lease_id": l.lease_id, "caller": l.terminal, "capability_token": wrong, "generation": 1, "discretionary": true, "reason": "guess"}),
    );
    assert!(reply.get("error").is_some(), "{reply}");
    assert_eq!(lease_ids(&l), vec![l.lease_id.clone()]);
}
