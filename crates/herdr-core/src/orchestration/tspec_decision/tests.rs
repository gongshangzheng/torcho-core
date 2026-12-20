use super::*;
use std::cell::RefCell;
use std::path::Path;

fn ok_run(command: &str, stdout: &str) -> Run {
    Run { command: command.into(), status: Some(0), stdout: stdout.into(), stderr: String::new() }
}

#[test]
fn maps_status_pending_decision_to_waiting_needs_authority_and_principal() {
    let stdout = r#"{
        "changeName": "demo-change",
        "next": "A decision is pending: Choose storage backend Answer it with one of: tspec decide sqlite-local --change \"demo-change\" --reason \"<why>\" — Use SQLite.",
        "pendingDecision": {
            "question": "Choose storage backend",
            "options": [
                { "slug": "sqlite-local", "summary": "Use local SQLite file" },
                { "slug": "postgres_pool", "summary": "Use shared Postgres pool" }
            ]
        }
    }"#;
    let target = Target { checkout: Path::new("/repo"), change: "demo-change" };
    let captured = RefCell::new(Vec::<String>::new());
    let runner = |_checkout: &Path, args: &[&str]| {
        *captured.borrow_mut() = args.iter().map(|s| (*s).to_string()).collect();
        ok_run("tspec status --change demo-change --json -C /repo", stdout)
    };

    let wait = inspect_pending_wait(&target, None, Principal::Human("owner-1".into()), &runner)
        .expect("maps cleanly")
        .expect("pending decision present");

    assert_eq!(*captured.borrow(), vec!["status", "--change", "demo-change", "--json"]);
    assert_eq!(wait.node_state, NodeState::Waiting);
    assert_eq!(wait.wait_reason, WaitReason::NeedsAuthority);
    assert_eq!(wait.wait_owner, Principal::Human("owner-1".into()));
    assert_eq!(wait.pending.question, "Choose storage backend");
    assert_eq!(wait.pending.options.len(), 2);
    assert_eq!(
        wait.release_command,
        "tspec decide sqlite-local --change \"demo-change\" --reason \"<why>\""
    );

    let json = serde_json::to_value(&wait).expect("serializes");
    assert_eq!(json["node_state"], "waiting");
    assert_eq!(json["waitReason"], "needs_authority");
    assert_eq!(json["waitOwner"], serde_json::json!({ "kind": "human", "id": "owner-1" }));
}

#[test]
fn maps_full_pending_shape_with_resume_state_and_suspends_active_node() {
    let stdout = r#"{
        "pending": {
            "id": "11111111-2222-3333-4444-555555555555",
            "question": "Keep existing API shape?",
            "reason": "Breaking change requires approval",
            "resume_state": "Revising",
            "options": [
                { "slug": "keep-shape", "summary": "Preserve compatibility" },
                { "slug": "break-shape", "summary": "Introduce v2 contract" }
            ],
            "created_at": "2026-12-21T05:00:00Z"
        }
    }"#;
    let run = ok_run("tspec status --change rev-change --json -C /repo", stdout);
    let snapshot = parse_status_output("rev-change", &run).expect("parses");
    let wait = map_pending_decision(&snapshot, Some("main-store"), Principal::Agent("coord".into()))
        .expect("maps")
        .expect("wait present");

    assert_eq!(wait.change, "rev-change");
    assert_eq!(wait.node_state, NodeState::Waiting);
    assert_eq!(wait.wait_reason, WaitReason::NeedsAuthority);
    assert_eq!(wait.wait_owner, Principal::Agent("coord".into()));
    assert_eq!(
        wait.release_command,
        "tspec decide keep-shape --change \"rev-change\" --store main-store --reason \"<why>\""
    );

    let mut node = NodeRow {
        node_uuid: "node-1".into(),
        handle: "node-1".into(),
        revision: 1,
        state: NodeState::Active,
        attempt: 1,
        queue_reservation: None,
        wait: None,
        acceptance_gate: None,
        code_writers: BTreeSet::new(),
        deterministic_receipt: None,
    };
    suspend_node(&mut node, &wait).expect("Active -> Waiting");
    assert_eq!(node.state, NodeState::Waiting);
    let info = node.wait.as_ref().expect("wait info set");
    assert_eq!(info.wait_reason, "needs_authority: Keep existing API shape? (Breaking change requires approval)");
    assert_eq!(info.wait_owner, "agent:coord");
    assert_eq!(info.release_event, "signal_ready");
    assert_eq!(info.return_point, "Revising");

    let err = suspend_node(&mut node, &wait).expect_err("cannot block already waiting node");
    assert_eq!(err.kind, "invalid_transition");
}

#[test]
fn absent_or_null_pending_returns_none() {
    let target = Target { checkout: Path::new("/repo"), change: "demo" };
    for stdout in [
        r#"{ "changeName": "demo", "next": "Run tspec instructions apply --change \"demo\" --json" }"#,
        r#"{ "changeName": "demo", "pendingDecision": null }"#,
    ] {
        let runner = |_: &Path, _: &[&str]| ok_run("tspec status", stdout);
        let wait = inspect_pending_wait(&target, None, Principal::Human("u1".into()), &runner).expect("ok");
        assert!(wait.is_none());
    }
}

#[test]
fn writes_back_through_tspec_decide_and_clears_wait_on_reread() {
    let target = Target { checkout: Path::new("/repo"), change: "demo" };
    let allowed = vec!["keep-shape".to_string(), "break-shape".to_string()];
    let calls = RefCell::new(Vec::<Vec<String>>::new());
    let decided = RefCell::new(false);

    let runner = |_: &Path, args: &[&str]| {
        calls.borrow_mut().push(args.iter().map(|s| (*s).to_string()).collect());
        if args.first() == Some(&"decide") {
            *decided.borrow_mut() = true;
            ok_run(
                "tspec decide keep-shape --change demo --reason ...",
                r#"{ "resume_state": "Revising", "next": "Resume revising design.org" }"#,
            )
        } else if *decided.borrow() {
            ok_run("tspec status --change demo --json", r#"{ "changeName": "demo", "pendingDecision": null }"#)
        } else {
            ok_run(
                "tspec status --change demo --json",
                r#"{ "changeName": "demo", "pendingDecision": { "question": "Pick one", "options": [{ "slug": "keep-shape", "summary": "Keep" }] } }"#,
            )
        }
    };

    assert!(inspect_pending_wait(&target, Some("s1"), Principal::Human("u".into()), &runner).unwrap().is_some());

    let req = TspecDecisionRequest {
        target: &target,
        slug: "keep-shape",
        reason: "Preserve public API",
        store_id: Some("s1"),
        allowed_slugs: Some(&allowed),
    };
    let result = write_decision(&req, &runner).expect("writeback succeeds");
    assert_eq!(result.selected_slug, "keep-shape");
    assert_eq!(result.reason, "Preserve public API");
    assert_eq!(result.resume_state.as_deref(), Some("Revising"));
    assert_eq!(result.next.as_deref(), Some("Resume revising design.org"));
    assert_eq!(
        calls.borrow()[1],
        vec!["decide", "keep-shape", "--change", "demo", "--reason", "Preserve public API", "--store", "s1"]
    );

    assert!(inspect_pending_wait(&target, Some("s1"), Principal::Human("u".into()), &runner).unwrap().is_none());
}

#[test]
fn plain_text_decide_exit_zero_succeeds() {
    let target = Target { checkout: Path::new("/repo"), change: "demo" };
    let runner = |_: &Path, _: &[&str]| ok_run("tspec decide", "Recorded decision use-sqlite for demo\n");
    let req = TspecDecisionRequest {
        target: &target,
        slug: "use-sqlite",
        reason: "Simple local deployment",
        store_id: None,
        allowed_slugs: None,
    };
    let result = write_decision(&req, &runner).expect("plain text exit 0 accepted");
    assert_eq!(result.resume_state, None);
    assert_eq!(result.next, None);
}

#[test]
fn rejects_invalid_slugs_empty_reason_unknown_slug_and_blank_principal() {
    let target = Target { checkout: Path::new("/repo"), change: "demo" };
    let invoked = RefCell::new(false);
    let runner = |_: &Path, _: &[&str]| {
        *invoked.borrow_mut() = true;
        ok_run("tspec", "{}")
    };

    for bad_slug in [
        "a",
        "A",
        "ab",
        "123-456",
        "keep-shape_now",
        "Keep-Shape",
        "keep--shape",
        "11111111-2222-3333-4444-555555555555",
        "11111111222233334444555555555555",
        " keep-shape",
    ] {
        let req = TspecDecisionRequest {
            target: &target,
            slug: bad_slug,
            reason: "valid reason",
            store_id: None,
            allowed_slugs: None,
        };
        assert_eq!(write_decision(&req, &runner).unwrap_err().kind, "invalid_params", "slug {bad_slug:?}");
    }

    let blank_reason = TspecDecisionRequest {
        target: &target,
        slug: "keep-shape",
        reason: "   \t ",
        store_id: None,
        allowed_slugs: None,
    };
    assert_eq!(write_decision(&blank_reason, &runner).unwrap_err().kind, KIND_REASON_REQUIRED);

    let allowed = vec!["keep-shape".to_string()];
    let unknown_slug = TspecDecisionRequest {
        target: &target,
        slug: "drop-shape",
        reason: "not allowed",
        store_id: None,
        allowed_slugs: Some(&allowed),
    };
    assert_eq!(write_decision(&unknown_slug, &runner).unwrap_err().kind, "invalid_params");

    assert_eq!(
        inspect_pending_wait(&target, None, Principal::Human("  ".into()), &runner).unwrap_err().kind,
        "invalid_params"
    );
    assert!(!*invoked.borrow(), "validation failures must never spawn tspec");
}

#[test]
fn rejects_unreadable_status_and_error_diagnostics() {
    let failed = Run { command: "tspec status".into(), status: Some(1), stdout: String::new(), stderr: "boom".into() };
    assert_eq!(parse_status_output("demo", &failed).unwrap_err().kind, KIND_UNAVAILABLE);

    let diag = ok_run(
        "tspec status",
        r#"{ "status": [{ "severity": "error", "code": "invalid_decisions", "message": "broken yaml" }] }"#,
    );
    assert_eq!(parse_status_output("demo", &diag).unwrap_err().kind, KIND_UNREADABLE);

    let dup_slug = ok_run(
        "tspec status",
        r#"{ "pendingDecision": { "question": "Q", "options": [{ "slug": "opt-one", "summary": "A" }, { "slug": "opt-one", "summary": "B" }] } }"#,
    );
    assert_eq!(parse_status_output("demo", &dup_slug).unwrap_err().kind, KIND_UNREADABLE);

    let bad_json = ok_run("tspec status", "not json");
    assert_eq!(parse_status_output("demo", &bad_json).unwrap_err().kind, KIND_UNREADABLE);

    let decide_diag = ok_run(
        "tspec decide",
        r#"{ "status": [{ "severity": "error", "code": "unknown_slug", "message": "nope" }] }"#,
    );
    assert_eq!(parse_decide_output("demo", "opt-one", "why", &decide_diag).unwrap_err().kind, KIND_UNREADABLE);
}
