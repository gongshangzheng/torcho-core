use super::codex::{admitted_items, verify_session_ref, verify_thread};
use super::*;
use crate::orchestration::role_adapters::SessionRef;
use serde_json::json;

fn query() -> SearchQuery {
    SearchQuery {
        query: None,
        start_ms: None,
        end_ms: None,
        role: None,
        author: None,
        member: None,
        kind: None,
        source: None,
        limit: DEFAULT_LIMIT,
        order: Order::Descending,
    }
}

fn message(seq: u64, ts_ms: u64, author: &str, kind: &str, body: &str) -> GroupMessageView {
    GroupMessageView {
        board_id: "board-1".into(),
        seq,
        ts_ms,
        author: author.into(),
        kind: kind.into(),
        body: body.into(),
    }
}

#[test]
fn scope_and_order_parsing_reject_unknown_values() {
    assert_eq!(Scope::parse("group").unwrap(), Scope::Group);
    assert_eq!(Scope::parse("subagent").unwrap(), Scope::Subagent);
    assert_eq!(Scope::parse("all").unwrap_err().kind, "invalid_params");
    assert_eq!(Order::parse("desc").unwrap(), Order::Descending);
    assert_eq!(Order::parse("asc").unwrap(), Order::Ascending);
    assert_eq!(Order::parse("newest").unwrap_err().kind, "invalid_params");
}

#[test]
fn query_validation_rejects_scope_specific_filters_and_bad_ranges() {
    let mut group_role = query();
    group_role.role = Some("user".into());
    assert_eq!(group_role.validate_for(Scope::Group).unwrap_err().kind, "invalid_params");

    let mut group_author = query();
    group_author.author = Some("writer".into());
    assert!(group_author.validate_for(Scope::Group).is_ok());

    let mut subagent_author = query();
    subagent_author.author = Some("writer".into());
    assert_eq!(subagent_author.validate_for(Scope::Subagent).unwrap_err().kind, "invalid_params");

    let mut bad_limit = query();
    bad_limit.limit = MAX_LIMIT + 1;
    assert_eq!(bad_limit.validate_for(Scope::Group).unwrap_err().kind, "invalid_params");

    let mut bad_range = query();
    bad_range.start_ms = Some(20);
    bad_range.end_ms = Some(10);
    assert_eq!(bad_range.validate_for(Scope::Group).unwrap_err().kind, "invalid_params");

    let mut unknown_source = query();
    unknown_source.source = Some("agy".into());
    assert_eq!(unknown_source.validate_for(Scope::Subagent).unwrap_err().kind, KIND_UNSUPPORTED);
}

#[test]
fn summary_and_snippet_respect_unicode_character_limit() {
    let body = "é".repeat(MAX_SUMMARY_CHARS + 10);
    let (summary, truncated) = summarize(&body);
    assert!(truncated);
    assert_eq!(summary.chars().count(), MAX_SUMMARY_CHARS);
    assert!(summary.ends_with('…'));

    let body = format!("{}needle{}", "a".repeat(200), "b".repeat(200));
    let terms = matched_terms(Some("needle"), &body);
    assert_eq!(terms, vec!["needle".to_string()]);
    let (snippet, truncated) = snippet_for(&body, &terms);
    assert!(truncated);
    assert!(snippet.contains("needle"));
    assert!(snippet.chars().count() <= MAX_SUMMARY_CHARS);
}

#[test]
fn lexical_match_is_conjunctive_across_terms() {
    let body = "Alpha beta gamma";
    assert!(match_text(Some("alpha gamma"), body));
    assert!(!match_text(Some("alpha delta"), body));
    let terms = matched_terms(Some("alpha delta alpha"), body);
    assert_eq!(terms, vec!["alpha".to_string()]);
}

#[test]
fn group_selection_filters_then_orders_stably() {
    let messages = vec![
        message(1, 1000, "a", "note", "first alpha"),
        message(2, 2000, "b", "claim", "second alpha"),
        message(3, 2000, "a", "note", "third beta"),
    ];
    let mut query = query();
    query.query = Some("alpha".into());
    query.author = Some("a".into());
    let selected = select_group_messages(&messages, &query);
    assert_eq!(selected.iter().map(|message| message.seq).collect::<Vec<_>>(), vec![1]);

    let mut query = self::query();
    query.kind = Some("note".into());
    query.order = Order::Ascending;
    let selected = select_group_messages(&messages, &query);
    assert_eq!(selected.iter().map(|message| message.seq).collect::<Vec<_>>(), vec![1, 3]);
}

#[test]
fn watermark_denies_prejoin_reads_without_grant() {
    let messages = vec![message(1, 10, "a", "note", "pre"), message(2, 20, "a", "note", "visible")];
    let visible = filter_by_watermark(messages.clone(), 1, false, false).unwrap();
    assert_eq!(visible.iter().map(|message| message.seq).collect::<Vec<_>>(), vec![2]);

    let denied = filter_by_watermark(messages.clone(), 1, true, false).unwrap_err();
    assert_eq!(denied.kind, crate::orchestration::swarm::KIND_HISTORICAL_READ_DENIED);

    let granted = filter_by_watermark(messages, 1, true, true).unwrap();
    assert_eq!(granted.len(), 2);
}

#[test]
fn cursor_is_bound_to_query_target_source_and_caller() {
    let mut query = query();
    query.query = Some("needle".into());
    let cursor = CursorState {
        scope: "group".into(),
        target: "g1".into(),
        signature: query.signature(),
        source_version: "v1".into(),
        caller: "agent:a1".into(),
        authorization: "watermark=0;granted=true;board=board-1".into(),
        offset: 20,
    };
    let decoded = CursorState::decode(&cursor.encode()).unwrap();
    assert_eq!(
        decoded
            .check_binding(
                Scope::Group,
                "g1",
                &query,
                "v1",
                "agent:a1",
                "watermark=0;granted=true;board=board-1",
            )
            .unwrap(),
        20
    );
    assert_eq!(
        decoded.check_binding(Scope::Group, "g2", &query, "v1", "agent:a1", "watermark=0;granted=true;board=board-1").unwrap_err().kind,
        "invalid_params"
    );
    assert_eq!(
        decoded.check_binding(Scope::Group, "g1", &query, "v2", "agent:a1", "watermark=0;granted=true;board=board-1").unwrap_err().kind,
        KIND_STALE_CURSOR
    );
    assert_eq!(
        decoded.check_binding(Scope::Group, "g1", &query, "v1", "agent:a2", "watermark=0;granted=true;board=board-1").unwrap_err().kind,
        "invalid_params"
    );
    assert_eq!(CursorState::decode("not-a-cursor").unwrap_err().kind, "invalid_params");
}

#[test]
fn locators_round_trip_and_reject_malformed_values() {
    let item = message(7, 10, "a", "note", "hello");
    assert_eq!(parse_group_locator(&item.locator()).unwrap(), ("board-1".to_string(), 7));
    assert_eq!(parse_group_locator("group:bad/board:7").unwrap_err().kind, KIND_INVALID_LOCATOR);
    assert_eq!(parse_group_locator("group:board-1:x").unwrap_err().kind, KIND_INVALID_LOCATOR);
}

#[test]
fn codex_session_and_thread_checks_fail_closed() {
    let session = SessionRef::codex("0199b3c0-0000-7000-8000-000000000001", "openai", "gpt-5", "/tmp/codex");
    let verified = verify_session_ref(&session).unwrap();
    assert_eq!(verified.thread_id, session.native_session_id);

    let claude = SessionRef {
        agent: "claude".into(),
        native_session_id: "sess-1".into(),
        provider: "anthropic".into(),
        model: "claude".into(),
        account_home: "/tmp/claude".into(),
    };
    assert_eq!(verify_session_ref(&claude).unwrap_err().kind, KIND_UNSUPPORTED);

    let bad_uuid = SessionRef::codex("sess-1", "openai", "gpt-5", "/tmp/codex");
    assert_eq!(verify_session_ref(&bad_uuid).unwrap_err().kind, KIND_UNRESOLVED);

    let legacy = json!({
        "id": "0199b3c0-0000-7000-8000-000000000001",
        "historyMode": "legacy",
        "modelProvider": "openai",
        "model": "gpt-5",
        "cwd": "/tmp",
    });
    assert_eq!(verify_thread(&legacy).unwrap_err().kind, KIND_UNSUPPORTED);

    let thread = json!({
        "id": "0199b3c0-0000-7000-8000-000000000001",
        "historyMode": "paginated",
        "modelProvider": "openai",
        "model": "gpt-5",
        "cwd": "/tmp",
    });
    assert_eq!(verify_thread(&thread).unwrap().model_provider, "openai");
}

#[test]
fn codex_message_admission_excludes_incomplete_and_unknown_phase_items() {
    let turn = json!({
        "id": "turn-1",
        "status": "completed",
        "startedAt": 1,
        "completedAt": 2,
        "items": [
            {"type": "userMessage", "id": "item-1", "content": [{"type": "text", "text": "hello"}]},
            {"type": "agentMessage", "id": "item-2", "text": "partial", "phase": "commentary"},
            {"type": "agentMessage", "id": "item-3", "text": "unknown phase"},
            {"type": "agentMessage", "id": "item-4", "text": "final", "phase": "final_answer"},
            {"type": "contextCompaction", "id": "item-5"}
        ]
    });
    let admitted = admitted_items("thread-1", &turn).unwrap();
    assert_eq!(admitted.iter().map(|message| message.item_id.as_str()).collect::<Vec<_>>(), vec!["item-1", "item-4"]);
    assert_eq!(admitted[0].ts_ms, Some(2000));

    let running = json!({"id": "turn-2", "status": "inProgress", "items": []});
    assert!(admitted_items("thread-1", &running).unwrap().is_empty());
}
