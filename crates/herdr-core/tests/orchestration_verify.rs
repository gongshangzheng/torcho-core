#![cfg(unix)]

mod common;

use common::orchestration::{COORDINATOR, seed, session, start, stored};
use serde_json::json;

fn await_state(s: &common::Session, state: &str) {
    common::wait_until(&format!("run reaches {state}"), || {
        s.connect().call(1, "run.get", json!({"run_id":"run1"}))["result"]["state"] == state
    });
}

/// The snapshot is written by the ordered writer after the in-memory change:
/// wait for the stored record, never assume the write landed.
fn await_persisted(s: &common::Session, state: &str) {
    common::wait_until(&format!("stored run reaches {state}"), || stored(s)["state"] == state);
}

#[test]
fn startup_verifies_once_and_restart_preserves_completed_evidence() {
    let s = session();
    let marker = s.root.join("acceptance-count");
    seed(
        &s,
        "settled",
        &[format!(
            "test -z \"${{TORCHO_COORDINATOR_TOKEN+x}}\" && test -z \"${{HC_ORCH_COORDINATOR_TOKEN+x}}\" && echo pass >> '{}'",
            marker.display()
        )],
    );
    await_state(&s, "verified");
    await_persisted(&s, "verified");
    let before = stored(&s);
    assert_eq!(before["evidence"]["recorded"], true, "record: {before}");
    assert!(before["evidence"]["commit"].as_str().is_some_and(|v| v.len() == 40));
    assert_eq!(std::fs::read_to_string(&marker).unwrap(), "pass\n");
    s.json(&["server", "stop"]);
    start(&s);
    assert_eq!(stored(&s), before);
    assert_eq!(std::fs::read_to_string(&marker).unwrap(), "pass\n");
}

#[test]
fn failed_empty_and_changed_head_passes_park_until_explicit_retry() {
    for (command, detail) in [
        (None, "evidence_not_recorded"),
        (Some("echo failed >> ../attempts; exit 7"), "exit code 7"),
        (
            Some("git -c user.name=test -c user.email=test@test commit --allow-empty -qm moved"),
            "evidence_commit_matches_head",
        ),
    ] {
        let s = session();
        seed(&s, "settled", &command.map(str::to_string).into_iter().collect::<Vec<_>>());
        await_state(&s, "needs_authority");
        await_persisted(&s, "needs_authority");
        let before = stored(&s);
        assert_eq!(before["evidence"]["recorded"], false);
        assert!(before["evidence"]["recorded_ms"].is_number());
        assert!(before["park_reason"]["detail"].as_str().unwrap().contains(detail), "{before}");
        s.json(&["server", "stop"]);
        start(&s);
        assert_eq!(stored(&s), before);
        if command.is_some_and(|v| v.contains("exit 7")) {
            let refused = s.connect().call(
                2,
                "run.decide",
                json!({"run_id":"run1", "decision":"retry", "coordinator_token":COORDINATOR}),
            );
            assert!(refused.get("error").is_some(), "{refused}");
            assert_eq!(stored(&s), before, "a refused retry leaves the record untouched");
            let reply = s.connect().call(
                2,
                "run.decide",
                json!({"run_id":"run1", "decision":"retry",
                "reason":"retry acceptance", "coordinator_token":COORDINATOR}),
            );
            assert!(reply.get("result").is_some(), "{reply}");
            await_state(&s, "needs_authority");
            await_persisted(&s, "needs_authority");
            common::wait_until("the acceptance ran twice", || {
                std::fs::read_to_string(s.root.join("attempts")).unwrap_or_default() == "failed\nfailed\n"
            });
        }
    }
}

#[test]
fn acceptance_timeout_parks_with_the_reason() {
    let s = session();
    seed(&s, "settled", &["sleep 120".to_string()]);
    common::wait_until_for("run reaches needs_authority", std::time::Duration::from_secs(90), || {
        s.connect().call(1, "run.get", json!({"run_id":"run1"}))["result"]["state"] == "needs_authority"
    });
    await_persisted(&s, "needs_authority");
    let detail = stored(&s)["park_reason"]["detail"].as_str().unwrap().to_string();
    assert!(detail.contains("timed out"), "{detail}");
}

/// The chain the spec requires: delegate, settle, verify, reap, close with no
/// person in the loop.
#[test]
fn delegate_settle_verify_reap_and_close_run_without_a_person() {
    let mut s = common::orchestration::session_stopped();
    if common::orchestration::attach_openspec_bin(&mut s).is_none() {
        eprintln!("SKIP orchestration_verify: openspec or working node not found on PATH");
        return;
    }
    start(&s);
    let repo = common::orchestration::scratch_repo_with_openspec(&s.root);

    let params = json!({
        "checkout": repo.display().to_string(),
        "change": "demo",
        "leaf_id": common::orchestration::LEAF_ID,
        "coordinator_token": COORDINATOR,
        "accept": ["true"],
        "program": ["sh", "-c", "echo done; sleep 1"],
    });
    let mut conn = s.connect();
    let reply = common::orchestration::delegate_call(&mut conn, 1, params);
    let run_id = reply["result"]["run"]["run_id"].as_str().unwrap_or_else(|| panic!("{reply}")).to_string();
    let state = |s: &common::Session| -> String {
        s.connect().call(1, "run.get", json!({"run_id": run_id}))["result"]["state"].as_str().unwrap_or_default().into()
    };
    common::wait_until("the run settles or verifies", || {
        let st = state(&s);
        st == "settled" || st == "verified"
    });
    common::wait_until("the run verifies", || state(&s) == "verified");
    let reaped = s.connect().call(2, "run.reap", json!({"run_id": run_id, "coordinator_token": COORDINATOR}));
    assert_eq!(reaped["result"]["state"], "reaped", "{reaped}");
    let closed = s.connect().call(3, "run.close", json!({"run_id": run_id, "coordinator_token": COORDINATOR}));
    assert_eq!(closed["result"]["state"], "terminated", "{closed}");
}

#[test]
fn decide_accept_on_verification_park_is_refused_and_never_strands_settled() {
    for accept in [&["exit 7".to_string()][..], &[]] {
        let s = session();
        seed(&s, "settled", accept);
        await_state(&s, "needs_authority");
        await_persisted(&s, "needs_authority");
        let before = stored(&s);
        let refused = s.connect().call(
            2,
            "run.decide",
            json!({
                "run_id": "run1",
                "decision": "accept",
                "reason": "skip verify",
                "coordinator_token": COORDINATOR,
            }),
        );
        assert_eq!(refused["error"]["data"]["kind"], "illegal_transition", "{refused}");
        assert!(
            refused["error"]["message"].as_str().is_some_and(|m| m.contains("retry") && m.contains("abort")),
            "{refused}"
        );
        assert_eq!(stored(&s), before, "refused accept leaves record untouched");
        assert_eq!(s.connect().call(3, "run.get", json!({"run_id": "run1"}))["result"]["state"], "needs_authority");
        if !accept.is_empty() {
            let aborted = s.connect().call(
                4,
                "run.decide",
                json!({
                    "run_id": "run1",
                    "decision": "abort",
                    "reason": "stop failed run",
                    "basis": "verification did not pass",
                    "coordinator_token": COORDINATOR,
                }),
            );
            assert_eq!(aborted["result"]["state"], "terminated", "{aborted}");
            await_persisted(&s, "terminated");
        }
    }
}

fn git_in(dir: &std::path::Path, args: &[&str]) {
    let status = std::process::Command::new("git").args(args).current_dir(dir).status().unwrap();
    assert!(status.success(), "git {args:?}");
}

fn mark_seeded_settled(s: &common::Session) {
    let runs_path = s.root.join("state/herdr-core/test/orchestration/runs.json");
    let mut doc: serde_json::Value = serde_json::from_slice(&std::fs::read(&runs_path).unwrap()).unwrap();
    doc["runs"][0]["state"] = json!("settled");
    common::orchestration::write_runs(&runs_path, doc["runs"].as_array().unwrap()).unwrap();
}

#[test]
fn dirty_tracked_worktree_before_and_after_acceptance_parks_while_untracked_passes() {
    let s = session();
    let marker = s.root.join("marker");
    seed(&s, "executing", &[format!("echo ran >> '{}'", marker.display())]);
    s.json(&["server", "stop"]);
    let repo = s.root.join("repo");
    std::fs::write(repo.join("tracked.txt"), "v1\n").unwrap();
    git_in(&repo, &["add", "tracked.txt"]);
    git_in(&repo, &["-c", "user.name=test", "-c", "user.email=test@test", "commit", "-qm", "add tracked"]);
    std::fs::write(repo.join("tracked.txt"), "v2\n").unwrap();
    std::fs::write(repo.join("untracked.log"), "noise\n").unwrap();
    mark_seeded_settled(&s);
    start(&s);

    await_state(&s, "needs_authority");
    await_persisted(&s, "needs_authority");
    let parked = stored(&s);
    assert_eq!(parked["evidence"]["recorded"], false, "{parked}");
    assert!(parked["evidence"]["recorded_ms"].is_number(), "{parked}");
    let detail = parked["park_reason"]["detail"].as_str().unwrap();
    assert!(
        detail.contains("evidence_dirty_worktree")
            && detail.contains("before acceptance")
            && detail.contains("tracked.txt"),
        "{detail}"
    );
    assert!(!marker.exists(), "acceptance must not run on dirty tracked tree");

    let refused = s.connect().call(
        2,
        "run.decide",
        json!({"run_id": "run1", "decision": "accept", "reason": "skip dirty", "coordinator_token": COORDINATOR}),
    );
    assert_eq!(refused["error"]["data"]["kind"], "illegal_transition", "{refused}");
    assert_eq!(stored(&s), parked);

    git_in(&repo, &["add", "tracked.txt"]);
    git_in(&repo, &["-c", "user.name=test", "-c", "user.email=test@test", "commit", "-qm", "commit tracked"]);
    let retried = s.connect().call(
        3,
        "run.decide",
        json!({"run_id": "run1", "decision": "retry", "reason": "committed tracked changes", "coordinator_token": COORDINATOR}),
    );
    assert!(retried.get("result").is_some(), "{retried}");
    await_state(&s, "verified");
    await_persisted(&s, "verified");
    assert_eq!(stored(&s)["evidence"]["recorded"], true);
    assert_eq!(std::fs::read_to_string(&marker).unwrap(), "ran\n");

    let s2 = session();
    seed(&s2, "executing", &["sh -c 'echo dirty >> tracked.txt'".to_string()]);
    s2.json(&["server", "stop"]);
    let repo2 = s2.root.join("repo");
    std::fs::write(repo2.join("tracked.txt"), "v1\n").unwrap();
    git_in(&repo2, &["add", "tracked.txt"]);
    git_in(&repo2, &["-c", "user.name=test", "-c", "user.email=test@test", "commit", "-qm", "add tracked"]);
    mark_seeded_settled(&s2);
    start(&s2);

    await_state(&s2, "needs_authority");
    await_persisted(&s2, "needs_authority");
    let parked2 = stored(&s2);
    assert_eq!(parked2["evidence"]["recorded"], false, "{parked2}");
    assert!(parked2["evidence"]["recorded_ms"].is_number(), "{parked2}");
    let detail2 = parked2["park_reason"]["detail"].as_str().unwrap();
    assert!(
        detail2.contains("evidence_dirty_worktree")
            && detail2.contains("after acceptance")
            && detail2.contains("tracked.txt"),
        "{detail2}"
    );
}
