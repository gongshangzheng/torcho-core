use super::*;

fn ok_run(command: &str, stdout: &str) -> Run {
    Run { command: command.into(), status: Some(0), stdout: stdout.into(), stderr: String::new() }
}

#[test]
fn parses_pending_snapshot_and_absent_pending() {
    let stdout = r#"{
        "changeName": "demo-change",
        "next": "Answer it with tspec decide sqlite-local",
        "pendingDecision": {
            "id": "11111111-2222-3333-4444-555555555555",
            "question": "Choose storage backend",
            "reason": "Needs owner input",
            "resume_state": "Revising",
            "options": [
                { "slug": "sqlite-local", "summary": "Use local SQLite file" },
                { "slug": "postgres_pool", "summary": "Use shared Postgres pool" }
            ],
            "created_at": "2026-12-21T05:00:00Z"
        }
    }"#;
    let snapshot = parse_status_output("fallback", &ok_run("tspec status", stdout)).expect("parses");
    assert_eq!(snapshot.change, "demo-change");
    assert_eq!(snapshot.next.as_deref(), Some("Answer it with tspec decide sqlite-local"));
    let pending = snapshot.pending.expect("pending present");
    assert_eq!(pending.question, "Choose storage backend");
    assert_eq!(pending.options.len(), 2);
    assert_eq!(pending.options[1].slug, "postgres_pool");

    for stdout in [
        r#"{ "changeName": "demo", "next": "Run tspec instructions apply" }"#,
        r#"{ "changeName": "demo", "pendingDecision": null }"#,
        r#"{ "changeName": "  ", "pending": null }"#,
    ] {
        let snapshot = parse_status_output("fallback", &ok_run("tspec status", stdout)).expect("parses");
        assert!(snapshot.pending.is_none());
    }
    let blank = parse_status_output("fallback", &ok_run("tspec status", r#"{ "changeName": "  " }"#)).unwrap();
    assert_eq!(blank.change, "fallback");
}

#[test]
fn rejects_invalid_pending_payload() {
    for stdout in [
        r#"{ "pendingDecision": { "question": "  ", "options": [] } }"#,
        r#"{ "pendingDecision": { "question": "Q", "options": [{ "slug": "A", "summary": "x" }] } }"#,
        r#"{ "pendingDecision": { "question": "Q", "options": [{ "slug": "opt-one", "summary": "  " }] } }"#,
        r#"{ "pendingDecision": { "question": "Q", "options": [{ "slug": "opt-one", "summary": "A" }, { "slug": "opt-one", "summary": "B" }] } }"#,
    ] {
        assert_eq!(
            parse_status_output("demo", &ok_run("tspec status", stdout)).unwrap_err().kind,
            KIND_UNREADABLE
        );
    }
}

#[test]
fn build_status_args_validates_change_and_store() {
    assert_eq!(
        build_status_args(" demo ", None).unwrap(),
        vec!["status", "--change", "demo", "--json"]
    );
    assert_eq!(
        build_status_args("demo", Some(" s1 ")).unwrap(),
        vec!["status", "--change", "demo", "--json", "--store", "s1"]
    );
    assert_eq!(build_status_args("  ", None).unwrap_err().kind, "invalid_params");
    assert_eq!(build_status_args("demo", Some(" ")).unwrap_err().kind, "invalid_params");
}

#[test]
fn build_decide_args_validates_slug_reason_and_allowed_slugs() {
    let allowed = vec!["keep-shape".to_string(), "break-shape".to_string()];
    assert_eq!(
        build_decide_args("demo", "keep-shape", " Preserve API ", Some("s1"), Some(&allowed)).unwrap(),
        vec!["decide", "keep-shape", "--change", "demo", "--reason", "Preserve API", "--store", "s1"]
    );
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
        assert_eq!(
            build_decide_args("demo", bad_slug, "why", None, None).unwrap_err().kind,
            "invalid_params",
            "slug {bad_slug:?}"
        );
    }
    assert_eq!(
        build_decide_args("demo", "keep-shape", "   ", None, None).unwrap_err().kind,
        KIND_REASON_REQUIRED
    );
    assert_eq!(
        build_decide_args("demo", "drop-shape", "why", None, Some(&allowed)).unwrap_err().kind,
        "invalid_params"
    );
    assert_eq!(
        build_decide_args("demo", "keep-shape", "why", Some(" "), None).unwrap_err().kind,
        "invalid_params"
    );
    assert_eq!(build_decide_args("  ", "keep-shape", "why", None, None).unwrap_err().kind, "invalid_params");
}

#[test]
fn parse_decide_output_accepts_json_and_plain_text() {
    let decided = ok_run(
        "tspec decide keep-shape --change demo --reason ...",
        r#"{ "resume_state": "Revising", "next": "Resume revising design.org" }"#,
    );
    let result = parse_decide_output("demo", "keep-shape", "Preserve public API", &decided).unwrap();
    assert_eq!(result.selected_slug, "keep-shape");
    assert_eq!(result.reason, "Preserve public API");
    assert_eq!(result.resume_state.as_deref(), Some("Revising"));
    assert_eq!(result.next.as_deref(), Some("Resume revising design.org"));

    let plain = ok_run("tspec decide", "Recorded decision use-sqlite for demo\n");
    let result = parse_decide_output("demo", "use-sqlite", "Simple local deployment", &plain).unwrap();
    assert_eq!(result.resume_state, None);
    assert_eq!(result.next, None);
}

#[test]
fn synthesizes_depth_one_continue_tree_from_pending_snapshot() {
    let snapshot = TspecDecisionSnapshot {
        change: "demo-change".into(),
        pending: Some(TspecPendingDecision {
            id: None,
            question: "  Choose storage backend  ".into(),
            reason: None,
            resume_state: None,
            options: vec![
                TspecDecisionOption { slug: "sqlite_local".into(), summary: "Use local SQLite".into() },
                TspecDecisionOption { slug: "postgres_pool".into(), summary: "Use shared Postgres".into() },
            ],
            created_at: None,
        }),
        next: None,
    };
    let tree = synthesize_decision_tree(&snapshot).expect("compiles");
    tree.validate().expect("compiled tree is valid");
    assert_eq!(tree.tree_id, "tspec:demo-change");
    assert_eq!(tree.root_id, "tspec_pending");
    assert_eq!(tree.max_depth, 1);
    assert_eq!(tree.timeout_action, LeafAction::Escalate);
    assert_eq!(tree.questions.len(), 1);
    let root = &tree.questions["tspec_pending"];
    assert_eq!(root.id, "tspec_pending");
    assert_eq!(root.prompt, "Choose storage backend");
    assert_eq!(root.options.len(), 2);
    assert_eq!(root.options["sqlite_local"], NextTarget::Leaf { action: LeafAction::Continue });
    assert_eq!(root.options["postgres_pool"], NextTarget::Leaf { action: LeafAction::Continue });
}

#[test]
fn synthesis_rejects_missing_pending_empty_options_and_invalid_slugs() {
    let absent = TspecDecisionSnapshot { change: "demo".into(), pending: None, next: None };
    assert_eq!(synthesize_decision_tree(&absent).unwrap_err().kind, KIND_UNREADABLE);

    let snapshot_with = |change: &str, question: &str, options: Vec<TspecDecisionOption>| TspecDecisionSnapshot {
        change: change.into(),
        pending: Some(TspecPendingDecision {
            id: None,
            question: question.into(),
            reason: None,
            resume_state: None,
            options,
            created_at: None,
        }),
        next: None,
    };
    let empty_options = snapshot_with("demo", "Pick one", Vec::new());
    assert_eq!(synthesize_decision_tree(&empty_options).unwrap_err().kind, KIND_UNREADABLE);

    let bad_slug = snapshot_with(
        "demo",
        "Pick one",
        vec![TspecDecisionOption { slug: "A".into(), summary: "Bare label".into() }],
    );
    assert_eq!(synthesize_decision_tree(&bad_slug).unwrap_err().kind, KIND_UNREADABLE);

    let blank_change = snapshot_with(
        "  ",
        "Pick one",
        vec![TspecDecisionOption { slug: "sqlite_local".into(), summary: "Use local SQLite".into() }],
    );
    assert_eq!(synthesize_decision_tree(&blank_change).unwrap_err().kind, "invalid_params");
}

#[test]
fn builds_decide_args_from_cursor_chosen_path_and_reason() {
    let cursor = DecisionCursor {
        tree_id: "tspec:demo".into(),
        current_question_id: "tspec_pending".into(),
        chosen_path: vec!["sqlite_local".into(), "postgres_pool".into()],
        expires_at: 100,
    };
    assert_eq!(
        build_decide_args_for_cursor("demo", &cursor, " Use it ", Some("s1")).unwrap(),
        vec!["decide", "postgres_pool", "--change", "demo", "--reason", "Use it", "--store", "s1"]
    );

    let empty = DecisionCursor { chosen_path: Vec::new(), ..cursor.clone() };
    assert_eq!(build_decide_args_for_cursor("demo", &empty, "why", None).unwrap_err().kind, "invalid_params");
    assert_eq!(
        build_decide_args_for_cursor("demo", &cursor, "  ", None).unwrap_err().kind,
        KIND_REASON_REQUIRED
    );
}

#[test]
fn rejects_unreadable_status_and_error_diagnostics() {
    let failed = Run { command: "tspec status".into(), status: Some(1), stdout: String::new(), stderr: "boom".into() };
    assert_eq!(parse_status_output("demo", &failed).unwrap_err().kind, KIND_UNAVAILABLE);
    assert_eq!(parse_decide_output("demo", "opt-one", "why", &failed).unwrap_err().kind, KIND_UNAVAILABLE);

    let diag = ok_run(
        "tspec status",
        r#"{ "status": [{ "severity": "error", "code": "invalid_decisions", "message": "broken yaml" }] }"#,
    );
    assert_eq!(parse_status_output("demo", &diag).unwrap_err().kind, KIND_UNREADABLE);

    let bad_json = ok_run("tspec status", "not json");
    assert_eq!(parse_status_output("demo", &bad_json).unwrap_err().kind, KIND_UNREADABLE);

    let decide_diag = ok_run(
        "tspec decide",
        r#"{ "status": [{ "severity": "error", "code": "unknown_slug", "message": "nope" }] }"#,
    );
    assert_eq!(parse_decide_output("demo", "opt-one", "why", &decide_diag).unwrap_err().kind, KIND_UNREADABLE);
}
