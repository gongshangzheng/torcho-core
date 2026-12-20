#![cfg(unix)]

mod common;

use common::orchestration::{
    COORDINATOR, LEAF_ID, TOKEN, attach_openspec_bin, digest, scratch_repo_with_openspec, session_stopped, start,
    torcho_bin,
};
use serde_json::{Value, json};
use std::time::Duration;

fn long_conn(s: &common::Session) -> common::Conn {
    let stream = std::os::unix::net::UnixStream::connect(s.socket()).expect("core socket");
    stream.set_read_timeout(Some(Duration::from_secs(60))).expect("read timeout");
    common::Conn { reader: std::io::BufReader::new(stream.try_clone().expect("clone")), writer: stream }
}

#[test]
fn runtime_parent_exit_converges_orphan_and_workspace_delegate_continues_with_incremented_generation() {
    let mut s = session_stopped();
    assert!(attach_openspec_bin(&mut s).is_some(), "openspec and working node required");
    start(&s);

    let repo = scratch_repo_with_openspec(&s.root);
    let parent_flag = s.root.join("exit-parent");
    let parent_addr = s.json(&[
        "run",
        "--bg",
        "sh",
        "-c",
        &format!("while [ ! -e '{}' ]; do sleep 0.05; done", parent_flag.display()),
    ])["address"]
        .as_str()
        .unwrap()
        .to_string();

    let verify_marker = s.root.join("verify-should-not-run");
    let child_started = s.root.join("child-started");
    let mut conn = long_conn(&s);
    let reply = common::orchestration::delegate_call(
        &mut conn,
        1,
        json!({
            "checkout": repo.display().to_string(),
            "change": "demo",
            "leaf_id": LEAF_ID,
            "caller": parent_addr,
            "survival": "ephemeral_parent",
            "accept": [format!("echo ran >> '{}'", verify_marker.display())],
            "coordinator_token": COORDINATOR,
            "program": [
                "sh",
                "-c",
                format!(
                    "echo orphan-tail-evidence; echo ready > '{}'; trap 'exit 0' TERM INT; sleep 60",
                    child_started.display()
                )
            ],
        }),
    );
    let result = reply.get("result").unwrap_or_else(|| panic!("delegate failed: {reply}"));
    let run1_id = result["run"]["run_id"].as_str().unwrap().to_string();
    let ws_id = result["workspace_id"].as_str().unwrap().to_string();
    assert_eq!(result["run"]["parent_terminal"], parent_addr, "{result}");

    common::wait_until("child process started", || child_started.exists());

    let workspaces = conn.call(2, "workspace.list", json!({}));
    let ws_entry = workspaces["result"]["workspaces"]
        .as_array()
        .unwrap()
        .iter()
        .find(|w| w["workspace_id"] == ws_id)
        .unwrap()
        .clone();
    let ws_path = std::path::PathBuf::from(ws_entry["path"].as_str().unwrap());
    let ws_branch = ws_entry["branch"].as_str().unwrap().to_string();

    std::fs::write(&parent_flag, "go").unwrap();

    common::wait_until_for("orphan run converges to terminated(orphaned)", Duration::from_secs(20), || {
        let got = s.connect().call(3, "run.get", json!({"run_id": run1_id}));
        got["result"]["state"] == "terminated" && got["result"]["outcome"] == "orphaned"
    });

    assert!(!verify_marker.exists(), "verify_loop must be skipped for parent-exited ephemeral_parent child");
    assert!(ws_path.exists(), "worktree directory must remain intact after orphan convergence");

    let run1 = conn.call(4, "run.get", json!({"run_id": run1_id}));
    assert_eq!(run1["result"]["report_status"], "preserved", "{run1}");
    let report_rel = run1["result"]["report_location"].as_str().expect("report_location");
    let report_path = s.root.join("state/herdr-core/test/orchestration").join(report_rel);
    let report_body = std::fs::read_to_string(&report_path).unwrap();
    assert!(report_body.contains("orphan-tail-evidence"), "trailing report body: {report_body}");

    let leases = conn.call(5, "lease.list", json!({"workspace_id": ws_id}));
    assert!(leases["result"]["leases"].as_array().unwrap().is_empty(), "write lease must be released: {leases}");

    let handover_out = s.program(torcho_bin()).args(["ls", "--handover", "--json"]).output().unwrap();
    assert!(handover_out.status.success(), "{}", String::from_utf8_lossy(&handover_out.stderr));
    let handover_ls: Value = serde_json::from_slice(&handover_out.stdout).unwrap();
    assert!(
        handover_ls["pending_handover"].as_array().is_some_and(|a| a.iter().any(|r| r["run_id"] == run1_id)),
        "orphaned run must appear in torcho ls --handover: {handover_ls}"
    );

    let board = conn.call(6, "doc.get", json!({"name": "torcho.board"}));
    assert_eq!(board["result"]["value"]["pending_handover_count"], 1, "{board}");
    assert_eq!(board["result"]["value"]["pending_handover"][0]["run_id"], run1_id, "{board}");
    assert_eq!(board["result"]["value"]["pending_handover"][0]["branch"], ws_branch, "{board}");

    let gen_file = s.root.join("successor-generation");
    let successor = conn.call(
        7,
        "run.delegate",
        json!({
            "checkout": repo.display().to_string(),
            "change": "demo",
            "leaf_id": LEAF_ID,
            "workspace_id": ws_id,
            "coordinator_token": COORDINATOR,
            "program": [
                "sh",
                "-c",
                format!("printf '%s' \"$TORCHO_LEASE_GENERATION\" > '{}'; sleep 30", gen_file.display())
            ],
        }),
    );
    let succ_res = successor.get("result").unwrap_or_else(|| panic!("successor delegate failed: {successor}"));
    let run2_id = succ_res["run"]["run_id"].as_str().unwrap().to_string();
    assert_eq!(succ_res["workspace_id"], ws_id, "{succ_res}");

    common::wait_until("successor writes TORCHO_LEASE_GENERATION", || gen_file.exists());
    assert_eq!(std::fs::read_to_string(&gen_file).unwrap(), "2", "generation must increment to 2");

    let run1_after = conn.call(8, "run.get", json!({"run_id": run1_id}));
    assert_eq!(run1_after["result"]["handover"]["superseded_by_run_id"], run2_id, "{run1_after}");

    let board_after = conn.call(9, "doc.get", json!({"name": "torcho.board"}));
    assert_eq!(board_after["result"]["value"]["pending_handover_count"], 0, "{board_after}");

    let _ = conn.call(10, "run.kill", json!({"run_id": run2_id, "coordinator_token": COORDINATOR}));
}

#[test]
fn pruned_parent_classifies_orphaned_on_recover_and_pre_exit_verified_stays_in_handover() {
    let s = session_stopped();
    let repo = scratch_repo_with_openspec(&s.root);
    let state_dir = s.root.join("state/herdr-core/test");
    let orch_dir = state_dir.join("orchestration");
    std::fs::create_dir_all(&orch_dir).unwrap();

    // Registry contains child terminals t1 and t2, while parent terminal t_parent was already pruned.
    let mut registry = herdr_core::terminals::Registry::default();
    for address in ["t1", "t2"] {
        let now = herdr_core::runtime::now_ms();
        let id = registry
            .create(
                herdr_core::terminals::NewTerminal {
                    argv: vec!["true".into()],
                    cwd: repo.display().to_string(),
                    ..Default::default()
                },
                now,
            )
            .unwrap();
        registry.terminals.get_mut(&id).unwrap().address = address.to_string();
        registry.finish(id, Some(0), None, "exited", now);
    }
    std::fs::write(state_dir.join("terminals.json"), serde_json::to_vec(&registry).unwrap()).unwrap();

    let ws1_path = s.root.join("worktrees/repo/repo/ws1");
    let ws2_path = s.root.join("worktrees/repo/repo/ws2");
    std::fs::create_dir_all(&ws1_path).unwrap();
    std::fs::create_dir_all(&ws2_path).unwrap();

    let run1 = json!({
        "run_id": "run-pruned-parent",
        "attempt": 1,
        "state": "executing",
        "reclaim_policy": "when_done",
        "survival": "ephemeral_parent",
        "role": "worker",
        "work_role": "worker",
        "claim": {"scope": "unscoped", "files": [], "resources": []},
        "task": {"change": "demo", "leaf": LEAF_ID, "source": "openspec"},
        "terminal": "t1",
        "workspace_id": "ws1",
        "lease_id": "lease1",
        "evidence": {"recorded": false},
        "report": {"status": "preserved", "location": "reports/run1-1.txt", "attempt": 1},
        "last_exit": {"code": 0, "observed_ms": 100},
        "acceptance": [],
        "parent_terminal": "t_parent",
        "created_ms": 1,
        "updated_ms": 1,
        "history": [],
    });
    let run2 = json!({
        "run_id": "run-verified-handover",
        "attempt": 1,
        "state": "verified",
        "reclaim_policy": "when_done",
        "survival": "ephemeral_parent",
        "role": "worker",
        "work_role": "worker",
        "claim": {"scope": "unscoped", "files": [], "resources": []},
        "task": {"change": "demo", "leaf": "33333333-3333-4333-8333-333333333333", "source": "openspec"},
        "terminal": "t2",
        "workspace_id": "ws2",
        "lease_id": "lease2",
        "evidence": {"recorded": true, "commit": "0000000000000000000000000000000000000000", "recorded_ms": 90},
        "report": {"status": "preserved", "location": "reports/run2-1.txt", "attempt": 1},
        "last_exit": {"code": 0, "observed_ms": 80},
        "acceptance": ["true"],
        "parent_terminal": "t_parent",
        "parent_exited_ms": 120,
        "handover": {
            "reason": "parent_exited_unreaped",
            "recorded_ms": 120,
            "workspace_path": ws2_path.display().to_string(),
            "branch": "topic/ws2",
        },
        "created_ms": 1,
        "updated_ms": 1,
        "history": [],
    });
    common::orchestration::write_runs(&orch_dir.join("runs.json"), &[run1, run2]).unwrap();
    std::fs::write(
        orch_dir.join("workspaces.json"),
        json!({
            "repos": {
                "repo1": {
                    "repo_id": "repo1", "name": "repo",
                    "common_dir": repo.join(".git").display().to_string(), "registered_ms": 1
                }
            },
            "workspaces": {
                "ws1": {
                    "workspace_id": "ws1", "generation": 1, "repo_id": "repo1",
                    "path": ws1_path.display().to_string(), "branch": "topic/ws1",
                    "created_ms": 1, "common_dir": repo.join(".git").display().to_string(), "name": "ws1"
                },
                "ws2": {
                    "workspace_id": "ws2", "generation": 1, "repo_id": "repo1",
                    "path": ws2_path.display().to_string(), "branch": "topic/ws2",
                    "created_ms": 1, "common_dir": repo.join(".git").display().to_string(), "name": "ws2"
                }
            }
        })
        .to_string(),
    )
    .unwrap();
    std::fs::write(
        orch_dir.join("leases.json"),
        json!({
            "leases": {
                "lease1": {
                    "lease_id": "lease1", "generation": 1, "capability_digest": digest(TOKEN),
                    "workspace_id": "ws1", "path": ws1_path.display().to_string(), "terminal": "t1",
                    "pid": 1, "started_ms": 1, "mode": "write", "created_ms": 1,
                    "expires_ms": 9999999999999_u64, "verification": "stale"
                }
            }
        })
        .to_string(),
    )
    .unwrap();

    start(&s);

    // Startup reconciliation classifies run-pruned-parent as orphaned despite t_parent being pruned,
    // releases lease1 via audited path, and preserves run-verified-handover in verified state.
    let got1 = s.connect().call(1, "run.get", json!({"run_id": "run-pruned-parent"}));
    assert_eq!(got1["result"]["state"], "terminated", "{got1}");
    assert_eq!(got1["result"]["outcome"], "orphaned", "{got1}");
    assert!(ws1_path.exists(), "ws1 directory must remain intact");

    let got2 = s.connect().call(2, "run.get", json!({"run_id": "run-verified-handover"}));
    assert_eq!(got2["result"]["state"], "verified", "pre-exit verified run must keep chain state: {got2}");

    let leases = s.connect().call(3, "lease.list", json!({}));
    assert!(leases["result"]["leases"].as_array().unwrap().is_empty(), "orphaned lease1 must be released: {leases}");

    let handover_out = s.program(torcho_bin()).args(["ls", "--handover", "--json"]).output().unwrap();
    assert!(handover_out.status.success(), "{}", String::from_utf8_lossy(&handover_out.stderr));
    let handover_ls: Value = serde_json::from_slice(&handover_out.stdout).unwrap();
    let pending = handover_ls["pending_handover"].as_array().unwrap();
    assert!(pending.iter().any(|r| r["run_id"] == "run-pruned-parent"), "{handover_ls}");
    assert!(pending.iter().any(|r| r["run_id"] == "run-verified-handover"), "{handover_ls}");

    let board = s.connect().call(4, "doc.get", json!({"name": "torcho.board"}));
    assert_eq!(board["result"]["value"]["pending_handover_count"], 2, "{board}");
}

#[test]
fn holder_lost_parks_needs_authority_with_blocked_lease_and_workspace_delegate_refuses_active_or_blocked() {
    let mut s = session_stopped();
    assert!(attach_openspec_bin(&mut s).is_some(), "openspec and working node required");
    let repo = scratch_repo_with_openspec(&s.root);
    let state_dir = s.root.join("state/herdr-core/test");
    let orch_dir = state_dir.join("orchestration");
    std::fs::create_dir_all(&orch_dir).unwrap();

    // Terminal t1 has no proven exit (holder_lost / still marked running in terminals.json with no live holder).
    let mut registry = herdr_core::terminals::Registry::default();
    let now = herdr_core::runtime::now_ms();
    let id1 = registry
        .create(
            herdr_core::terminals::NewTerminal {
                argv: vec!["sleep".into(), "60".into()],
                cwd: repo.display().to_string(),
                ..Default::default()
            },
            now,
        )
        .unwrap();
    registry.terminals.get_mut(&id1).unwrap().address = "t1".to_string();
    std::fs::write(state_dir.join("terminals.json"), serde_json::to_vec(&registry).unwrap()).unwrap();

    let ws_blocked = s.root.join("worktrees/repo/repo/ws-blocked");
    let ws_active = s.root.join("worktrees/repo/repo/ws-active");
    let ws_foreign = s.root.join("worktrees/foreign/foreign/ws-foreign");
    let foreign_common = s.root.join("foreign/.git");
    std::fs::create_dir_all(&ws_blocked).unwrap();
    std::fs::create_dir_all(&ws_active).unwrap();
    std::fs::create_dir_all(&ws_foreign).unwrap();
    std::fs::create_dir_all(&foreign_common).unwrap();

    let run_unknown = json!({
        "run_id": "run-holder-lost",
        "attempt": 1,
        "state": "executing",
        "reclaim_policy": "when_done",
        "survival": "ephemeral_parent",
        "role": "worker",
        "work_role": "worker",
        "claim": {"scope": "unscoped", "files": [], "resources": []},
        "task": {"change": "demo", "leaf": "44444444-4444-4444-8444-444444444444", "source": "openspec"},
        "terminal": "t1",
        "workspace_id": "ws-blocked",
        "lease_id": "lease-blocked",
        "evidence": {"recorded": false},
        "report": {"status": "unknown", "attempt": 1},
        "last_exit": {},
        "acceptance": [],
        "parent_terminal": "t_parent",
        "parent_exited_ms": 100,
        "created_ms": 1,
        "updated_ms": 1,
        "history": [],
    });
    common::orchestration::write_runs(&orch_dir.join("runs.json"), std::slice::from_ref(&run_unknown)).unwrap();
    std::fs::write(
        orch_dir.join("workspaces.json"),
        json!({
            "repos": {
                "repo1": {
                    "repo_id": "repo1", "name": "repo",
                    "common_dir": repo.join(".git").display().to_string(), "registered_ms": 1
                },
                "repo2": {
                    "repo_id": "repo2", "name": "foreign",
                    "common_dir": foreign_common.display().to_string(), "registered_ms": 1
                }
            },
            "workspaces": {
                "ws-blocked": {
                    "workspace_id": "ws-blocked", "generation": 1, "repo_id": "repo1",
                    "path": ws_blocked.display().to_string(), "branch": "topic/blocked",
                    "created_ms": 1, "common_dir": repo.join(".git").display().to_string(), "name": "ws-blocked"
                },
                "ws-active": {
                    "workspace_id": "ws-active", "generation": 1, "repo_id": "repo1",
                    "path": ws_active.display().to_string(), "branch": "topic/active",
                    "created_ms": 1, "common_dir": repo.join(".git").display().to_string(), "name": "ws-active"
                },
                "ws-foreign": {
                    "workspace_id": "ws-foreign", "generation": 1, "repo_id": "repo2",
                    "path": ws_foreign.display().to_string(), "branch": "topic/foreign",
                    "created_ms": 1, "common_dir": foreign_common.display().to_string(), "name": "ws-foreign"
                }
            }
        })
        .to_string(),
    )
    .unwrap();
    std::fs::write(
        orch_dir.join("leases.json"),
        json!({
            "leases": {
                "lease-blocked": {
                    "lease_id": "lease-blocked", "generation": 1, "capability_digest": digest(TOKEN),
                    "workspace_id": "ws-blocked", "path": ws_blocked.display().to_string(), "terminal": "t1",
                    "pid": 1, "started_ms": 1, "mode": "write", "created_ms": 1,
                    "expires_ms": 9999999999999_u64, "verification": "blocked", "blocked": "holder_lost"
                },
                "lease-active": {
                    "lease_id": "lease-active", "generation": 1, "capability_digest": digest(TOKEN),
                    "workspace_id": "ws-active", "path": ws_active.display().to_string(), "terminal": "t_live",
                    "pid": 1, "started_ms": 1, "mode": "write", "created_ms": 1,
                    "expires_ms": 9999999999999_u64, "verification": "active"
                }
            }
        })
        .to_string(),
    )
    .unwrap();

    start(&s);

    // Unproven holder_lost exit parks fail-closed in NeedsAuthority and keeps its Blocked lease.
    let got = s.connect().call(1, "run.get", json!({"run_id": "run-holder-lost"}));
    assert_eq!(got["result"]["state"], "needs_authority", "{got}");
    let blocked_leases = s.connect().call(2, "lease.list", json!({"workspace_id": "ws-blocked"}));
    assert_eq!(blocked_leases["result"]["leases"][0]["verification"], "blocked", "{blocked_leases}");

    // Successor --workspace delegation must refuse both Blocked and Active write leases fail-closed.
    for ws_id in ["ws-blocked", "ws-active"] {
        let reply = long_conn(&s).call(
            3,
            "run.delegate",
            json!({
                "checkout": repo.display().to_string(),
                "change": "demo",
                "leaf_id": LEAF_ID,
                "workspace_id": ws_id,
                "coordinator_token": COORDINATOR,
                "program": ["true"],
            }),
        );
        let kind = reply["error"]["data"]["kind"].as_str().unwrap_or_default();
        assert!(
            kind == "workspace_busy" || kind == "leaf_held",
            "{ws_id} must refuse fail-closed (workspace_busy, or leaf_held if host is under resource pressure): {reply}"
        );
        if kind == "workspace_busy" {
            assert!(reply["error"]["message"].as_str().is_some_and(|m| m.contains(ws_id)), "{reply}");
        }
    }

    // A workspace of another repository is refused as a mismatch, never reused.
    let foreign = long_conn(&s).call(
        4,
        "run.delegate",
        json!({
            "checkout": repo.display().to_string(),
            "change": "demo",
            "leaf_id": LEAF_ID,
            "workspace_id": "ws-foreign",
            "coordinator_token": COORDINATOR,
            "program": ["true"],
        }),
    );
    let foreign_kind = foreign["error"]["data"]["kind"].as_str().unwrap_or_default();
    assert!(
        foreign_kind == "workspace_mismatch" || foreign_kind == "leaf_held",
        "a workspace of another repository must refuse fail-closed: {foreign}"
    );
    if foreign_kind == "workspace_mismatch" {
        assert!(foreign["error"]["message"].as_str().is_some_and(|m| m.contains("ws-foreign")), "{foreign}");
    }
}
