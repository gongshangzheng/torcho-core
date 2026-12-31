#[cfg(unix)]
use super::codex::{CodexServer, bind_thread_with_program, read_thread_messages};
use super::codex::remote_wrapper_script;
use super::codex::bind_dispatch_argv;
use super::codex::{admitted_items, parse_codex_locator, verify_session_ref, verify_thread};
use super::*;
use crate::orchestration::role_adapters::SessionRef;
use serde_json::json;

const CODEX_THREAD_ID: &str = "0199b3c0-0000-7000-8000-000000000001";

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
    assert_eq!(
        decoded
            .check_binding(Scope::Subagent, "g1", &query, "v1", "agent:a1", "watermark=0;granted=true;board=board-1")
            .unwrap_err()
            .kind,
        "invalid_params"
    );
    let mut different_query = query.clone();
    different_query.limit = 5;
    assert_eq!(
        decoded
            .check_binding(
                Scope::Group,
                "g1",
                &different_query,
                "v1",
                "agent:a1",
                "watermark=0;granted=true;board=board-1"
            )
            .unwrap_err()
            .kind,
        "invalid_params"
    );
    assert_eq!(
        decoded
            .check_binding(Scope::Group, "g1", &query, "v1", "agent:a1", "watermark=1;granted=false;board=board-1")
            .unwrap_err()
            .kind,
        KIND_STALE_CURSOR
    );
    assert_eq!(CursorState::decode("not-a-cursor").unwrap_err().kind, "invalid_params");
}

#[test]
fn locators_round_trip_and_reject_malformed_values() {
    let item = message(7, 10, "a", "note", "hello");
    assert_eq!(parse_group_locator(&item.locator()).unwrap(), ("board-1".to_string(), 7));
    assert_eq!(parse_group_locator("group:bad/board:7").unwrap_err().kind, KIND_INVALID_LOCATOR);
    assert_eq!(parse_group_locator("group:board-1:x").unwrap_err().kind, KIND_INVALID_LOCATOR);

    let codex = format!("codex:{}:turn-1:item-1", "0199b3c0-0000-7000-8000-000000000001");
    assert_eq!(
        parse_codex_locator(&codex).unwrap(),
        ("0199b3c0-0000-7000-8000-000000000001".to_string(), "turn-1".to_string(), "item-1".to_string())
    );
    for bad in [
        "group:0199b3c0-0000-7000-8000-000000000001:turn-1:item-1",
        "codex:thread:turn",
        "codex::turn:item",
        "codex:thread::item",
    ] {
        assert_eq!(parse_codex_locator(bad).unwrap_err().kind, KIND_INVALID_LOCATOR, "{bad}");
    }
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

    for provider in ["agy", "claude", "pi", "opencode", "acp"] {
        let session = SessionRef {
            agent: provider.into(),
            native_session_id: "sess-1".into(),
            provider: "openai".into(),
            model: "gpt-5".into(),
            account_home: "/tmp/provider".into(),
        };
        assert_eq!(verify_session_ref(&session).unwrap_err().kind, KIND_UNSUPPORTED, "{provider}");
    }
    let unknown = SessionRef {
        agent: "custom".into(),
        native_session_id: "sess-1".into(),
        provider: "openai".into(),
        model: "gpt-5".into(),
        account_home: "/tmp/custom".into(),
    };
    assert_eq!(verify_session_ref(&unknown).unwrap_err().kind, KIND_UNRESOLVED);
    for (provider, model, home) in
        [("", "gpt-5", "/tmp/codex"), ("openai", "", "/tmp/codex"), ("openai", "gpt-5", "relative")]
    {
        let invalid = SessionRef::codex("0199b3c0-0000-7000-8000-000000000001", provider, model, home);
        assert_eq!(verify_session_ref(&invalid).unwrap_err().kind, KIND_UNRESOLVED, "{provider}/{model}/{home}");
    }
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

    let failed = json!({"id": "turn-3", "status": "failed", "items": [
        {"type": "agentMessage", "id": "item-6", "text": "failed", "phase": "final_answer"}
    ]});
    assert!(admitted_items("thread-1", &failed).unwrap().is_empty());

    let edge_cases = json!({
        "id": "turn-4",
        "status": "completed",
        "startedAt": 3,
        "items": [
            {"type": "userMessage", "content": [{"type": "text", "text": "missing id"}]},
            {"type": "userMessage", "id": "item-7", "content": [
                {"type": "text", "text": "first"},
                {"type": "image", "url": "https://example.invalid/x"},
                {"type": "text", "text": "second"}
            ]},
            {"type": "agentMessage", "id": "item-8", "text": "partial", "phase": "partial_answer"},
            {"type": "agentMessage", "id": "item-9", "text": "unknown phase"},
            {"type": "agentMessage", "id": "item-10", "text": "", "phase": "final_answer"},
            {"type": "agentMessage", "id": "item-11", "text": "missing phase"},
            {"type": "toolCall", "id": "item-12", "text": "tool output"}
        ]
    });
    let admitted = admitted_items("thread-1", &edge_cases).unwrap();
    assert_eq!(admitted.iter().map(|message| message.item_id.as_str()).collect::<Vec<_>>(), vec!["item-7"]);
    assert_eq!(admitted[0].body, "first\nsecond");
    assert_eq!(admitted[0].ts_ms, Some(3000));

    let no_turn_id = json!({"status": "completed", "items": []});
    assert_eq!(admitted_items("thread-1", &no_turn_id).unwrap_err().kind, KIND_UNRESOLVED);
}

#[test]
fn summary_boundaries_keep_full_short_text_and_bound_long_text() {
    let exact = "x".repeat(MAX_SUMMARY_CHARS);
    assert_eq!(summarize(&exact), (exact.clone(), false));

    let overflow = format!("{exact}y");
    let (summary, truncated) = summarize(&overflow);
    assert!(truncated);
    assert_eq!(summary.chars().count(), MAX_SUMMARY_CHARS);
    assert!(summary.ends_with('…'));

    let body = format!("{}needle{}", "a".repeat(400), "z".repeat(400));
    let terms = matched_terms(Some("needle"), &body);
    let (snippet, truncated) = snippet_for(&body, &terms);
    assert!(truncated);
    assert!(snippet.contains("needle"));
    assert!(snippet.chars().count() <= MAX_SUMMARY_CHARS);
    assert!(snippet.starts_with('…'));
    assert!(snippet.ends_with('…'));

    let unmatched = snippet_for(&body, &[]);
    assert!(unmatched.1);
    assert!(unmatched.0.chars().count() <= MAX_SUMMARY_CHARS);
}

#[cfg(unix)]
fn valid_codex_thread() -> serde_json::Value {
    json!({
        "id": CODEX_THREAD_ID,
        "historyMode": "paginated",
        "modelProvider": "openai",
        "model": "gpt-5",
        "cwd": "/tmp",
    })
}

#[cfg(unix)]
fn codex_config() -> serde_json::Value {
    json!({
        "thread": valid_codex_thread(),
        "turn_pages": [{
            "data": [{"id": "turn-1", "status": "completed", "startedAt": 10, "completedAt": 11}],
            "itemsRevision": "rev-1",
            "nextCursor": null,
        }],
        "item_pages": [{
            "data": [{"turnId": "turn-1", "item": {"id": "item-1"}}],
            "nextCursor": null,
        }],
        "item_reads": {
            "turn-1/item-1": {"data": [{
                "turnId": "turn-1",
                "item": {"type": "userMessage", "id": "item-1", "content": [{"type": "text", "text": "hello"}]}
            }]}
        },
    })
}

#[cfg(unix)]
fn write_codex_config(script: &std::path::Path, config: &serde_json::Value) {
    let dir = script.parent().expect("fake codex directory");
    std::fs::write(dir.join("config.json"), serde_json::to_vec(config).expect("config json")).expect("write config");
}

#[cfg(unix)]
fn fake_codex(root: &std::path::Path, config: serde_json::Value) -> std::path::PathBuf {
    use std::os::unix::fs::PermissionsExt;
    let dir = root.join(format!("codex-{}", crate::platform::random_hex()));
    std::fs::create_dir_all(&dir).unwrap();
    let script = dir.join("codex");
    std::fs::write(&script, include_str!("../../../tests/fixtures/fake_codex.py")).unwrap();
    std::fs::set_permissions(&script, std::fs::Permissions::from_mode(0o755)).unwrap();
    std::fs::create_dir_all(dir.join("home")).unwrap();
    write_codex_config(&script, &config);
    script
}

#[cfg(unix)]
fn verified_codex_session(codex_home: &std::path::Path) -> super::codex::VerifiedSession {
    verify_session_ref(&SessionRef::codex(CODEX_THREAD_ID, "openai", "gpt-5", codex_home.display().to_string()))
        .unwrap()
}

#[cfg(unix)]
#[test]
fn codex_app_server_reads_paginated_history_and_excludes_non_admitted_items() {
    let root = std::env::temp_dir().join(format!("hc-conversation-codex-{}", crate::platform::random_hex()));
    std::fs::create_dir_all(&root).unwrap();
    let config = json!({
        "thread": valid_codex_thread(),
        "turn_pages": [
            {
                "data": [
                    {"id": "turn-1", "status": "completed", "startedAt": 100, "completedAt": 101},
                    {"id": "turn-2", "status": "inProgress", "startedAt": 102},
                ],
                "itemsRevision": "rev-1",
                "nextCursor": "turns-2",
            },
            {
                "data": [{"id": "turn-3", "status": "completed", "startedAt": 200, "completedAt": 201}],
                "itemsRevision": "rev-1",
                "nextCursor": null,
            },
        ],
        "item_pages": [
            {
                "data": [
                    {"turnId": "turn-1", "item": {"id": "item-1"}},
                    {"turnId": "turn-1", "item": {"id": "item-2"}},
                    {"turnId": "turn-1", "item": {"id": "item-3"}},
                    {"turnId": "turn-1", "item": {"id": "item-4"}},
                ],
                "nextCursor": "items-2",
            },
            {
                "data": [
                    {"turnId": "turn-2", "item": {"id": "item-5"}},
                    {"turnId": "turn-3", "item": {"id": "item-6"}},
                ],
                "nextCursor": null,
            },
        ],
        "item_reads": {
            "turn-1/item-1": {"data": [{
                "turnId": "turn-1",
                "item": {"type": "userMessage", "id": "item-1", "content": [{"type": "text", "text": "hello needle"}]}
            }]},
            "turn-1/item-2": {"data": [{
                "turnId": "turn-1",
                "item": {"type": "agentMessage", "id": "item-2", "text": "final needle", "phase": "final_answer"}
            }]},
            "turn-1/item-3": {"data": [{
                "turnId": "turn-1",
                "item": {"type": "agentMessage", "id": "item-3", "text": "commentary needle", "phase": "commentary"}
            }]},
            "turn-1/item-4": {"data": [{
                "turnId": "turn-1",
                "item": {"type": "contextCompaction", "id": "item-4"}
            }]},
            "turn-2/item-5": {"data": [{
                "turnId": "turn-2",
                "item": {"type": "userMessage", "id": "item-5", "content": [{"type": "text", "text": "in progress"}]}
            }]},
            "turn-3/item-6": {"data": [{
                "turnId": "turn-3",
                "item": {"type": "agentMessage", "id": "item-6", "text": "third turn", "phase": "final_answer"}
            }]},
        },
    });
    let script = fake_codex(&root, config);
    let home = script.parent().unwrap().join("home");
    let home_text = home.display().to_string();
    let session = verified_codex_session(&home);
    let mut server = CodexServer::start_program(script.to_str().unwrap(), &home).unwrap();
    let initialized = server.initialize().unwrap();
    assert_eq!(initialized["codexHome"].as_str(), Some(home_text.as_str()));

    let (snapshot, messages) = read_thread_messages(&mut server, &session).unwrap();
    assert_eq!(snapshot.verified.id, CODEX_THREAD_ID);
    assert_eq!(snapshot.items_revision, Some(json!("rev-1")));
    assert_eq!(
        messages.iter().map(|message| message.item_id.as_str()).collect::<Vec<_>>(),
        vec!["item-1", "item-2", "item-6"]
    );
    assert_eq!(messages[0].ts_ms, Some(101_000));
    assert_eq!(messages[0].role, "user");
    assert_eq!(messages[0].body, "hello needle");
    assert_eq!(messages[1].role, "assistant");
    assert_eq!(messages[1].body, "final needle");
    assert_eq!(messages[2].role, "assistant");
    assert_eq!(messages[2].body, "third turn");
    assert_eq!(messages[2].ts_ms, Some(201_000));
    std::fs::remove_dir_all(root).unwrap();
}

#[cfg(unix)]
#[test]
fn codex_app_server_reads_fail_closed_on_revision_item_and_capability_faults() {
    let root = std::env::temp_dir().join(format!("hc-conversation-faults-{}", crate::platform::random_hex()));
    std::fs::create_dir_all(&root).unwrap();
    let script = fake_codex(&root, codex_config());
    let home = script.parent().unwrap().join("home");
    let session = verified_codex_session(&home);
    let cases = [
        ("missing_revision", KIND_UNAVAILABLE),
        ("changing_revision", KIND_STALE_CURSOR),
        ("missing_item", KIND_UNAVAILABLE),
        ("output_deferred", KIND_UNAVAILABLE),
        ("duplicate_cursor", KIND_INCOMPLETE),
        ("missing_turn", KIND_INCOMPLETE),
        ("method_missing", KIND_UNSUPPORTED),
        ("legacy_history", KIND_UNSUPPORTED),
        ("model_mismatch", KIND_UNRESOLVED),
        ("provider_mismatch", KIND_UNRESOLVED),
        ("thread_id_mismatch", KIND_UNRESOLVED),
    ];
    for (name, expected) in cases {
        let mut config = codex_config();
        match name {
            "missing_revision" => config["turn_pages"][0]["itemsRevision"] = serde_json::Value::Null,
            "changing_revision" => {
                config["turn_pages"] = json!([
                    {
                        "data": [{"id": "turn-1", "status": "completed", "startedAt": 10, "completedAt": 11}],
                        "itemsRevision": "rev-1",
                        "nextCursor": null,
                    },
                    {
                        "data": [{"id": "turn-1", "status": "completed", "startedAt": 10, "completedAt": 11}],
                        "itemsRevision": "rev-2",
                        "nextCursor": null,
                    },
                ]);
            }
            "missing_item" => config["item_reads"]["turn-1/item-1"] = json!({"data": []}),
            "output_deferred" => {
                config["item_reads"]["turn-1/item-1"] = json!({"data": [{
                    "turnId": "turn-1",
                    "outputDeferred": true,
                    "item": {"type": "userMessage", "id": "item-1", "content": [{"type": "text", "text": "hello"}]}
                }]});
            }
            "duplicate_cursor" => {
                config["item_pages"] = json!([
                    {"data": [{"turnId": "turn-1", "item": {"id": "item-1"}}], "nextCursor": "same"},
                    {"data": [{"turnId": "turn-1", "item": {"id": "item-2"}}], "nextCursor": "same"},
                ]);
                config["item_reads"]["turn-1/item-2"] = json!({"data": [{
                    "turnId": "turn-1",
                    "item": {"type": "userMessage", "id": "item-2", "content": [{"type": "text", "text": "second"}]}
                }]});
            }
            "missing_turn" => {
                config["item_pages"] = json!([
                    {"data": [{"turnId": "turn-2", "item": {"id": "item-1"}}], "nextCursor": null},
                ]);
            }
            "method_missing" => config["fail_methods"] = json!(["thread/items/read"]),
            "legacy_history" => config["thread"]["historyMode"] = json!("legacy"),
            "model_mismatch" => config["thread"]["model"] = json!("gpt-4"),
            "provider_mismatch" => config["thread"]["modelProvider"] = json!("other"),
            "thread_id_mismatch" => config["thread"]["id"] = json!("0199b3c0-0000-7000-8000-000000000002"),
            other => panic!("unknown case {other}"),
        }
        write_codex_config(&script, &config);
        let mut server = CodexServer::start_program(script.to_str().unwrap(), &home).unwrap();
        server.initialize().unwrap();
        let error = match read_thread_messages(&mut server, &session) {
            Ok(_) => panic!("{name} unexpectedly succeeded"),
            Err(error) => error,
        };
        assert_eq!(error.kind, expected, "{name}: {error:?}");
    }
    std::fs::remove_dir_all(root).unwrap();
}

#[cfg(unix)]
#[test]
fn codex_bind_thread_merges_response_identity_and_rejects_mismatches() {
    let root = std::env::temp_dir().join(format!("hc-conversation-bind-{}", crate::platform::random_hex()));
    let work = root.join("work");
    std::fs::create_dir_all(&work).unwrap();
    let work_text = work.display().to_string();
    let start_response = json!({
        "thread": {
            "id": CODEX_THREAD_ID,
            "historyMode": "paginated",
            "model": null,
            "modelProvider": null,
            "cwd": null,
        },
        "model": "gpt-5",
        "modelProvider": "openai",
        "cwd": work_text.clone(),
    });
    let script = fake_codex(&root, json!({"start_response": start_response.clone()}));
    let home = script.parent().unwrap().join("home");
    let home_text = home.display().to_string();
    let session = bind_thread_with_program(script.to_str().unwrap(), &home, &work, Some("gpt-5"), Some("openai"), None)
        .expect("bind start");
    assert_eq!(session.agent, "codex");
    assert_eq!(session.native_session_id, CODEX_THREAD_ID);
    assert_eq!(session.provider, "openai");
    assert_eq!(session.model, "gpt-5");
    assert_eq!(session.account_home, home_text);

    write_codex_config(
        &script,
        &json!({
            "resume_response": {
                "thread": {
                    "id": "0199b3c0-0000-7000-8000-000000000002",
                    "historyMode": "paginated",
                    "model": "gpt-5",
                    "modelProvider": "openai",
                    "cwd": work_text.clone(),
                }
            }
        }),
    );
    let mismatch =
        bind_thread_with_program(script.to_str().unwrap(), &home, &work, Some("gpt-5"), Some("openai"), Some(&session))
            .unwrap_err();
    assert_eq!(mismatch.kind, KIND_UNRESOLVED);

    write_codex_config(
        &script,
        &json!({
            "resume_response": {
                "thread": {
                    "id": CODEX_THREAD_ID,
                    "historyMode": "paginated",
                    "model": "gpt-5",
                    "modelProvider": "azure",
                    "cwd": work_text.clone(),
                }
            }
        }),
    );
    let provider_mismatch =
        bind_thread_with_program(script.to_str().unwrap(), &home, &work, None, None, Some(&session)).unwrap_err();
    assert_eq!(provider_mismatch.kind, KIND_UNRESOLVED);

    write_codex_config(
        &script,
        &json!({
            "resume_response": {
                "thread": {
                    "id": CODEX_THREAD_ID,
                    "historyMode": "paginated",
                    "model": "gpt-4",
                    "modelProvider": "openai",
                    "cwd": work_text.clone(),
                }
            }
        }),
    );
    let model_mismatch =
        bind_thread_with_program(script.to_str().unwrap(), &home, &work, None, None, Some(&session)).unwrap_err();
    assert_eq!(model_mismatch.kind, KIND_UNRESOLVED);

    write_codex_config(
        &script,
        &json!({
            "start_response": {
                "thread": {
                    "id": CODEX_THREAD_ID,
                    "historyMode": "paginated",
                    "model": "gpt-5",
                    "modelProvider": "openai",
                    "cwd": work_text.clone(),
                },
                "model": "gpt-4",
                "modelProvider": "openai",
                "cwd": work_text.clone(),
            }
        }),
    );
    let conflicting_model =
        bind_thread_with_program(script.to_str().unwrap(), &home, &work, None, None, None).unwrap_err();
    assert_eq!(conflicting_model.kind, KIND_UNRESOLVED);

    write_codex_config(
        &script,
        &json!({
            "start_response": {
                "thread": {
                    "id": CODEX_THREAD_ID,
                    "historyMode": "paginated",
                    "model": "",
                    "modelProvider": "openai",
                    "cwd": work_text.clone(),
                },
                "model": null,
                "modelProvider": "openai",
                "cwd": work_text.clone(),
            }
        }),
    );
    let empty_model = bind_thread_with_program(script.to_str().unwrap(), &home, &work, None, None, None).unwrap_err();
    assert_eq!(empty_model.kind, KIND_UNRESOLVED);

    let wrong_home = root.join("other-home").display().to_string();
    write_codex_config(
        &script,
        &json!({
            "start_response": start_response.clone(),
            "codex_home_override": wrong_home.clone(),
        }),
    );
    let wrong_home =
        bind_thread_with_program(script.to_str().unwrap(), &home, &work, Some("gpt-5"), Some("openai"), None)
            .unwrap_err();
    assert_eq!(wrong_home.kind, KIND_UNRESOLVED);

    write_codex_config(&script, &json!({"start_response": start_response, "omit_codex_home": true}));
    let missing_home =
        bind_thread_with_program(script.to_str().unwrap(), &home, &work, Some("gpt-5"), Some("openai"), None)
            .unwrap_err();
    assert_eq!(missing_home.kind, KIND_UNRESOLVED);
    std::fs::remove_dir_all(root).unwrap();
}

#[cfg(unix)]
#[test]
fn codex_resume_verifies_the_saved_thread_and_reuses_its_reference() {
    let root = std::env::temp_dir().join(format!("hc-conversation-resume-{}", crate::platform::random_hex()));
    let work = root.join("work");
    std::fs::create_dir_all(&work).unwrap();
    let work_text = work.display().to_string();
    let resume_response = json!({
        "thread": {
            "id": CODEX_THREAD_ID,
            "historyMode": "paginated",
            "model": "gpt-5",
            "modelProvider": "openai",
            "cwd": work_text.clone(),
        }
    });
    let script = fake_codex(&root, json!({"resume_response": resume_response}));
    let home = script.parent().unwrap().join("home");
    let saved = SessionRef::codex(CODEX_THREAD_ID, "openai", "gpt-5", home.display().to_string());

    let restored = bind_thread_with_program(
        script.to_str().unwrap(),
        &home,
        &work,
        None,
        None,
        Some(&saved),
    )
    .expect("resume verifies the same thread");
    assert_eq!(restored, saved, "a verified restore keeps the same native thread reference");
    std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn codex_remote_wrapper_associates_the_terminal_with_the_verified_thread() {
    let script = remote_wrapper_script(
        "codex",
        std::path::Path::new("/home/tester/.codex"),
        std::path::Path::new("/run/torcho/codex/abc.sock"),
        CODEX_THREAD_ID,
        std::path::Path::new("/repo/checkout"),
        &["--model".to_string(), "gpt-5".to_string()],
    );
    assert!(script.contains("export CODEX_HOME='/home/tester/.codex'"), "{script}");
    assert!(script.contains("cd '/repo/checkout'"), "{script}");
    assert!(script.contains("kill -0 $srv 2>/dev/null"), "{script}");
    assert!(script.contains("app-server --listen unix://'/run/torcho/codex/abc.sock'"), "{script}");
    assert!(script.contains(&format!("resume '{CODEX_THREAD_ID}' '--model' 'gpt-5' --remote unix://'/run/torcho/codex/abc.sock'")), "{script}");
    assert!(script.contains("trap 'kill $srv 2>/dev/null' EXIT INT TERM"), "{script}");
}

#[cfg(unix)]
#[test]
fn codex_initialize_rejects_disabled_experimental_api_and_malformed_capabilities() {
    let root = std::env::temp_dir().join(format!("hc-conversation-caps-{}", crate::platform::random_hex()));
    let work = root.join("work");
    std::fs::create_dir_all(&work).unwrap();
    let work_text = work.display().to_string();
    let start_response = json!({
        "thread": {
            "id": CODEX_THREAD_ID,
            "historyMode": "paginated",
            "model": "gpt-5",
            "modelProvider": "openai",
            "cwd": work_text,
        }
    });
    let script = fake_codex(
        &root,
        json!({"start_response": start_response.clone(), "capabilities": {"experimentalApi": false}}),
    );
    let home = script.parent().unwrap().join("home");
    let disabled = bind_thread_with_program(script.to_str().unwrap(), &home, &work, None, None, None).unwrap_err();
    assert_eq!(disabled.kind, KIND_UNSUPPORTED, "{disabled:?}");

    write_codex_config(&script, &json!({"start_response": start_response, "capabilities": "malformed"}));
    let malformed = bind_thread_with_program(script.to_str().unwrap(), &home, &work, None, None, None).unwrap_err();
    assert_eq!(malformed.kind, KIND_UNSUPPORTED, "{malformed:?}");
    std::fs::remove_dir_all(root).unwrap();
}

#[cfg(unix)]
#[test]
fn codex_malformed_json_output_fails_unavailable() {
    let root = std::env::temp_dir().join(format!("hc-conversation-badjson-{}", crate::platform::random_hex()));
    std::fs::create_dir_all(&root).unwrap();
    let script = fake_codex(&root, json!({"raw_stdout": "{truncated"}));
    let home = script.parent().unwrap().join("home");
    let mut server = CodexServer::start_program(script.to_str().unwrap(), &home).unwrap();
    let error = server.initialize().unwrap_err();
    assert_eq!(error.kind, KIND_UNAVAILABLE, "{error:?}");
    std::fs::remove_dir_all(root).unwrap();
}

#[cfg(unix)]
#[test]
fn codex_dispatch_binding_returns_none_for_other_programs_and_fails_without_a_reference() {
    let root = std::env::temp_dir().join(format!("hc-conversation-dispatch-{}", crate::platform::random_hex()));
    std::fs::create_dir_all(&root).unwrap();
    let work = root.join("work");
    std::fs::create_dir_all(&work).unwrap();

    let pi = vec!["pi".to_string(), "--model".to_string(), "x".to_string()];
    assert!(bind_dispatch_argv(&pi, &work, &root).unwrap().is_none(), "only codex is bound");

    let work_text = work.display().to_string();
    let script = fake_codex(
        &root,
        json!({"start_response": {"thread": {
            "id": CODEX_THREAD_ID,
            "historyMode": "paginated",
            "model": "gpt-4",
            "modelProvider": "openai",
            "cwd": work_text,
        }}}),
    );
    let requested_model = vec![script.display().to_string(), "--model".to_string(), "gpt-5".to_string()];
    let error = bind_dispatch_argv(&requested_model, &work, &root).unwrap_err();
    assert_eq!(
        error.kind, KIND_UNRESOLVED,
        "a failed or mismatched dispatch handshake yields no session reference: {error:?}"
    );
    std::fs::remove_dir_all(root).unwrap();
}

#[cfg(unix)]
#[test]
fn codex_original_item_is_identical_before_and_after_compaction() {
    let root = std::env::temp_dir().join(format!("hc-conversation-compact-{}", crate::platform::random_hex()));
    std::fs::create_dir_all(&root).unwrap();
    let base = json!({
        "thread": valid_codex_thread(),
        "turn_pages": [{
            "data": [{"id": "turn-1", "status": "completed", "startedAt": 10, "completedAt": 11}],
            "itemsRevision": "rev-1",
            "nextCursor": null,
        }],
        "item_pages": [{
            "data": [
                {"turnId": "turn-1", "item": {"id": "item-1"}},
                {"turnId": "turn-1", "item": {"id": "item-4"}},
            ],
            "nextCursor": null,
        }],
        "item_reads": {
            "turn-1/item-1": {"data": [{
                "turnId": "turn-1",
                "item": {"type": "userMessage", "id": "item-1", "content": [{"type": "text", "text": "hello needle"}]}
            }]},
            "turn-1/item-4": {"data": [{
                "turnId": "turn-1",
                "item": {"type": "contextCompaction", "id": "item-4"}
            }]}
        },
    });
    let script = fake_codex(&root, base.clone());
    let home = script.parent().unwrap().join("home");
    let session = verified_codex_session(&home);

    let read_once = |script: &std::path::Path| {
        let mut server = CodexServer::start_program(script.to_str().unwrap(), &home).unwrap();
        server.initialize().unwrap();
        read_thread_messages(&mut server, &session).unwrap().1
    };
    let before = read_once(&script);
    let original = before.iter().find(|message| message.item_id == "item-1").cloned().expect("item-1");

    let mut compacted = base;
    compacted["item_reads"]["turn-1/item-4"] = json!({"data": [{
        "turnId": "turn-1",
        "item": {"type": "contextCompaction", "id": "item-4", "summary": "compressed needle"}
    }]});
    write_codex_config(&script, &compacted);
    let after = read_once(&script);
    let same = after.iter().find(|message| message.item_id == "item-1").cloned().expect("item-1 still present");
    assert_eq!(same, original, "compaction must not change the original item identity or body");
    assert!(after.iter().all(|message| message.item_id != "item-4"), "compaction event is never history");
    std::fs::remove_dir_all(root).unwrap();
}

#[cfg(unix)]
#[test]
fn codex_missing_original_after_compaction_fails_closed() {
    let root = std::env::temp_dir().join(format!("hc-conversation-compact-gone-{}", crate::platform::random_hex()));
    std::fs::create_dir_all(&root).unwrap();
    let mut config = codex_config();
    config["item_reads"]["turn-1/item-1"] = json!({"data": []});
    let script = fake_codex(&root, config);
    let home = script.parent().unwrap().join("home");
    let session = verified_codex_session(&home);
    let mut server = CodexServer::start_program(script.to_str().unwrap(), &home).unwrap();
    server.initialize().unwrap();
    let error = read_thread_messages(&mut server, &session).unwrap_err();
    assert_eq!(error.kind, KIND_UNAVAILABLE, "missing original must not fall back to a summary: {error:?}");
    std::fs::remove_dir_all(root).unwrap();
}
