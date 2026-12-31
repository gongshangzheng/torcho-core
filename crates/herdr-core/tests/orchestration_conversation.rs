#![cfg(unix)]

mod common;

use common::orchestration::{COORDINATOR, TOKEN, prepend_path, seed, session, start, torcho_bin};
use common::{Conn, Session, wait_until};
use serde_json::{Value, json};
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::process::Output;

const CODEX_THREAD_ID: &str = "0199b3c0-0000-7000-8000-000000000001";

fn torcho(s: &Session, args: &[&str]) -> Output {
    s.program(torcho_bin()).args(args).output().expect("torcho runs")
}

fn torcho_json(s: &Session, args: &[&str]) -> Value {
    let mut full: Vec<&str> = vec!["--json"];
    full.extend_from_slice(args);
    let out = torcho(s, &full);
    assert!(
        out.status.success(),
        "torcho {args:?} failed: {}\n{}",
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );
    serde_json::from_slice(&out.stdout)
        .unwrap_or_else(|error| panic!("torcho {args:?}: bad json ({error}): {}", String::from_utf8_lossy(&out.stdout)))
}

fn torcho_error(s: &Session, args: &[&str]) -> Value {
    let mut full: Vec<&str> = vec!["--json"];
    full.extend_from_slice(args);
    let out = torcho(s, &full);
    assert!(!out.status.success(), "torcho {args:?} unexpectedly succeeded: {}", String::from_utf8_lossy(&out.stdout));
    let value: Value = serde_json::from_slice(&out.stderr).unwrap_or_else(|error| {
        panic!("torcho {args:?}: bad json error ({error}): {}", String::from_utf8_lossy(&out.stderr))
    });
    value["error"].clone()
}

fn rpc_result(conn: &mut Conn, id: u64, method: &str, params: Value) -> Value {
    let reply = conn.call(id, method, params);
    reply.get("result").cloned().unwrap_or_else(|| panic!("{method} failed: {reply}"))
}

fn rpc_error(conn: &mut Conn, id: u64, method: &str, params: Value) -> Value {
    let reply = conn.call(id, method, params);
    assert!(reply.get("result").is_none(), "{method} unexpectedly succeeded: {reply}");
    reply["error"].clone()
}

fn assert_kind(error: &Value, kind: &str, context: &str) {
    assert_eq!(error["data"]["kind"], kind, "{context}: {error}");
}

fn merge_params(params: &mut Value, extra: Value) {
    let object = params.as_object_mut().expect("params object");
    let Some(extra) = extra.as_object() else { return };
    for (key, value) in extra {
        object.insert(key.clone(), value.clone());
    }
}

fn coordinator_params(scope: &str, target: &str, extra: Value) -> Value {
    let mut params = json!({"scope": scope, "target": target, "coordinator_token": COORDINATOR});
    merge_params(&mut params, extra);
    params
}

fn run_params(scope: &str, target: &str, extra: Value) -> Value {
    let mut params = json!({
        "scope": scope,
        "target": target,
        "run_capability": TOKEN,
        "run_generation": 1,
        "coordinator_token": null,
    });
    merge_params(&mut params, extra);
    params
}

fn coordinator_show(target: &str, locator: &str, extra: Value) -> Value {
    let mut params =
        json!({"scope": "subagent", "target": target, "locator": locator, "coordinator_token": COORDINATOR});
    merge_params(&mut params, extra);
    params
}

fn state_file(s: &Session, name: &str) -> PathBuf {
    s.root.join("state/herdr-core/test/orchestration").join(name)
}

fn read_json(path: &Path) -> Value {
    serde_json::from_slice(&std::fs::read(path).unwrap_or_else(|error| panic!("read {}: {error}", path.display())))
        .unwrap_or_else(|error| panic!("json {}: {error}", path.display()))
}

fn write_json(path: &Path, value: &Value) {
    std::fs::write(path, serde_json::to_vec_pretty(value).expect("serialize json")).expect("write json");
}

fn stop_core(s: &Session) {
    s.json(&["server", "stop"]);
    wait_until("isolated core stops", || !s.connect_ok());
}

fn add_agent(doc: &mut Value, uuid: &str, handle: &str, parent: Option<&str>, session: Option<Value>) {
    let mut row = json!({
        "agent_uuid": uuid,
        "handle": handle,
        "display_name": uuid,
        "revision": 0,
        "state": "ready",
        "window_mode": "visible",
    });
    if let Some(parent) = parent {
        row["parent_agent_uuid"] = json!(parent);
    }
    if let Some(session) = session {
        row["session"] = session;
    }
    doc["agents"][uuid] = row;
}

fn session_ref(agent: &str, native: &str, provider: &str, model: &str, home: &str) -> Value {
    json!({
        "agent": agent,
        "native_session_id": native,
        "provider": provider,
        "model": model,
        "account_home": home,
    })
}

fn stored_swarm(s: &Session) -> Value {
    read_json(&state_file(s, "swarm.json"))
}

fn seqs(value: &Value) -> Vec<u64> {
    value.as_array().into_iter().flatten().map(|item| item["seq"].as_u64().expect("seq")).collect()
}

fn item_ids(value: &Value) -> Vec<String> {
    value.as_array().into_iter().flatten().map(|item| item["item_id"].as_str().expect("item id").to_string()).collect()
}

fn baseline_codex(long_final: &str) -> Value {
    json!({
        "thread": {
            "id": CODEX_THREAD_ID,
            "historyMode": "paginated",
            "modelProvider": "openai",
            "model": "gpt-5",
            "cwd": "/tmp",
        },
        "turn_pages": [{
            "data": [{"id": "turn-1", "status": "completed", "startedAt": 100, "completedAt": 101}],
            "itemsRevision": "rev-1",
            "nextCursor": null,
        }],
        "item_pages": [{
            "data": [
                {"turnId": "turn-1", "item": {"id": "item-1"}},
                {"turnId": "turn-1", "item": {"id": "item-2"}},
                {"turnId": "turn-1", "item": {"id": "item-3"}},
                {"turnId": "turn-1", "item": {"id": "item-4"}},
                {"turnId": "turn-1", "item": {"id": "item-5"}},
            ],
            "nextCursor": null,
        }],
        "item_reads": {
            "turn-1/item-1": {"data": [{
                "turnId": "turn-1",
                "item": {"type": "userMessage", "id": "item-1", "content": [{"type": "text", "text": "hello needle"}]}
            }]},
            "turn-1/item-2": {"data": [{
                "turnId": "turn-1",
                "item": {"type": "agentMessage", "id": "item-2", "text": long_final, "phase": "final_answer"}
            }]},
            "turn-1/item-3": {"data": [{
                "turnId": "turn-1",
                "item": {"type": "agentMessage", "id": "item-3", "text": "commentary needle", "phase": "commentary"}
            }]},
            "turn-1/item-4": {"data": [{
                "turnId": "turn-1",
                "item": {"type": "contextCompaction", "id": "item-4"}
            }]},
            "turn-1/item-5": {"data": [{
                "turnId": "turn-1",
                "item": {"type": "userMessage", "id": "item-5", "content": [{"type": "text", "text": "second message"}]}
            }]},
        },
        "occurrence_pages": [{
            "data": [
                {
                    "turnId": "turn-1",
                    "itemId": "item-1",
                    "turnCursor": "tc1",
                    "snippet": "hello needle",
                    "snippetMatchRange": {"start": 6, "end": 12},
                },
                {
                    "turnId": "turn-1",
                    "itemId": "item-2",
                    "turnCursor": "tc1",
                    "snippet": "final needle",
                    "snippetMatchRange": {"start": 6, "end": 12},
                },
                {
                    "turnId": "turn-1",
                    "itemId": "item-3",
                    "turnCursor": "tc1",
                    "snippet": "commentary needle",
                    "snippetMatchRange": {"start": 11, "end": 17},
                },
                {
                    "turnId": "turn-1",
                    "itemId": "item-4",
                    "turnCursor": "tc1",
                    "snippet": "compressed needle",
                    "snippetMatchRange": {"start": 11, "end": 17},
                },
            ],
            "nextCursor": null,
        }],
    })
}

fn write_codex_config(dir: &Path, config: &Value) {
    write_json(&dir.join("config.json"), config);
}

fn issue_historical_read_grant(conn: &mut Conn, id: u64, grant_id: &str, grantee: &str, board: &str, expires_at_ms: u64) {
    let reply = conn.call(
        id,
        "authority.issue",
        json!({
            "coordinator_token": COORDINATOR,
            "child": {
                "grant_id": grant_id,
                "parent_grant_id": null,
                "issuer": {"kind": "human", "id": "owner"},
                "grantee": {"kind": "agent", "id": grantee},
                "domain": "scoped_grant",
                "rules": [
                    {"action": "swarm:historical_read", "scope": board, "tier": "allow"}
                ],
                "expires_at_ms": expires_at_ms,
                "budget_limit": null,
                "revocation_epoch": 0,
                "one_time": false,
                "consumed": false,
                "status": "active",
                "bound_params_digest": null,
                "preset": null,
                "source": null,
                "content_digest": null
            }
        }),
    );
    assert!(reply.get("error").is_none(), "authority.issue {grant_id} failed: {reply}");
}

fn revoke_grant(conn: &mut Conn, id: u64, grant_id: &str) {
    let reply = conn.call(id, "authority.revoke", json!({"grant_id": grant_id, "coordinator_token": COORDINATOR}));
    assert!(reply.get("error").is_none(), "authority.revoke {grant_id} failed: {reply}");
}

fn index_files(s: &Session) -> Vec<PathBuf> {
    let dir = state_file(s, "conversation-index");
    let Ok(entries) = std::fs::read_dir(&dir) else { return Vec::new() };
    let mut files: Vec<PathBuf> = entries
        .filter_map(Result::ok)
        .map(|entry| entry.path())
        .filter(|path| path.extension().and_then(|ext| ext.to_str()) == Some("json"))
        .collect();
    files.sort();
    files
}

#[test]
fn group_search_enforces_watermark_permissions_cursors_and_show_bounds() {
    let s = session();
    seed(&s, "executing", &[]);
    stop_core(&s);
    let core_path = state_file(&s, "core-state.json");
    let mut core = read_json(&core_path);
    add_agent(&mut core, "owner", "owner", None, None);
    add_agent(&mut core, "outsider", "outsider", None, None);
    write_json(&core_path, &core);
    start(&s);

    let created = torcho_json(
        &s,
        &["group", "create", "--group", "team", "--mode", "hierarchical", "--owner", "owner", "--member", "agent-run1"],
    );
    let board = created["group"]["board_id"].as_str().expect("team board id").to_string();
    let other =
        torcho_json(&s, &["group", "create", "--group", "other", "--mode", "hierarchical", "--owner", "outsider"]);
    let other_board = other["group"]["board_id"].as_str().expect("other board id").to_string();

    for (author, kind, body) in
        [("owner", "note", "pre-alpha first".to_string()), ("owner", "report", "pre-beta second".to_string())]
    {
        torcho_json(&s, &["group", "send", &board, "--author", author, "--kind", kind, "--body", &body, "--no-wake"]);
    }
    torcho_json(&s, &["group", "join", &board, "--name", "reader", "--terminal", "t1"]);
    let long_visible = format!("visible gamma needle {} tail", "x".repeat(400));
    let long_delta = format!("visible delta {} tail", "y".repeat(400));
    for (author, kind, body) in [
        ("reader", "note", long_visible.clone()),
        ("owner", "report", long_delta.clone()),
        ("reader", "note", "visible epsilon fifth".to_string()),
    ] {
        torcho_json(&s, &["group", "send", &board, "--author", author, "--kind", kind, "--body", &body, "--no-wake"]);
    }
    torcho_json(&s, &["group", "send", &other_board, "--author", "outsider", "--body", "secret outsider", "--no-wake"]);

    let swarm_path = state_file(&s, "swarm.json");
    let swarm_before = std::fs::read(&swarm_path).expect("swarm bytes");
    let mut conn = s.connect();

    let first = rpc_result(
        &mut conn,
        1,
        "orchestration.conversation.search",
        coordinator_params("group", &board, json!({"limit": 2, "order": "asc"})),
    );
    assert_eq!(first["scope"], "group");
    assert_eq!(first["source"], "group");
    assert_eq!(first["target"], "team");
    assert_eq!(seqs(&first["items"]), vec![1, 2]);
    assert_eq!(first["has_more"], true);
    let cursor = first["next_cursor"].as_str().expect("next cursor").to_string();
    let second = rpc_result(
        &mut conn,
        2,
        "orchestration.conversation.search",
        coordinator_params("group", &board, json!({"limit": 2, "order": "asc", "cursor": &cursor})),
    );
    assert_eq!(seqs(&second["items"]), vec![3, 4]);
    assert_eq!(second["has_more"], true);
    let third = rpc_result(
        &mut conn,
        3,
        "orchestration.conversation.search",
        coordinator_params(
            "group",
            &board,
            json!({"limit": 2, "order": "asc", "cursor": second["next_cursor"].as_str().expect("second cursor")}),
        ),
    );
    assert_eq!(seqs(&third["items"]), vec![5]);
    assert_eq!(third["has_more"], false);
    assert!(third.get("next_cursor").is_none());

    let compact = rpc_result(
        &mut conn,
        4,
        "orchestration.conversation.search",
        coordinator_params("group", &board, json!({"query": "needle", "limit": 1})),
    );
    assert_eq!(seqs(&compact["items"]), vec![3]);
    assert_eq!(compact["items"][0]["locator"], format!("group:{board}:3"));
    assert_eq!(compact["items"][0]["truncated"], true);
    assert!(compact["items"][0]["snippet"].as_str().expect("snippet").chars().count() <= 240);
    assert!(compact["items"][0]["snippet"].as_str().expect("snippet").contains("needle"));
    assert!(!compact.to_string().contains(&long_visible), "search response leaked full body");

    let human = torcho(&s, &["group", "search", &board, "--query", "needle", "--limit", "1"]);
    assert!(human.status.success(), "{}", String::from_utf8_lossy(&human.stderr));
    let human_text = String::from_utf8_lossy(&human.stdout);
    assert!(human_text.contains(&format!("group:{board}:3")), "{human_text}");
    assert!(human_text.contains("needle"), "{human_text}");
    assert!(!human_text.contains(&long_visible), "human output leaked full body");

    let run_visible = rpc_result(
        &mut conn,
        5,
        "orchestration.conversation.search",
        run_params("group", &board, json!({"limit": 100, "order": "asc"})),
    );
    assert_eq!(seqs(&run_visible["items"]), vec![3, 4, 5]);

    let denied = rpc_error(
        &mut conn,
        6,
        "orchestration.conversation.search",
        run_params("group", &board, json!({"query": "pre-alpha"})),
    );
    assert_kind(&denied, "historical_read_denied", "pre-join search");
    assert_eq!(denied["data"].as_object().map(|data| data.len()), Some(2), "{denied}");
    assert!(!denied.to_string().contains("pre-alpha first"));

    let bare_flag = rpc_error(
        &mut conn,
        61,
        "orchestration.conversation.search",
        run_params("group", &board, json!({"query": "pre-alpha", "historical_read_grant": true})),
    );
    assert_kind(&bare_flag, "historical_read_denied", "bare historical_read_grant flag without authority grant");

    issue_historical_read_grant(&mut conn, 62, "g-conv-hist", "agent-run1", &board, u64::MAX / 8);

    let granted = rpc_result(
        &mut conn,
        7,
        "orchestration.conversation.search",
        run_params("group", &board, json!({"query": "pre-alpha", "historical_read_grant": true})),
    );
    assert_eq!(seqs(&granted["items"]), vec![1]);

    let run_page = rpc_result(
        &mut conn,
        8,
        "orchestration.conversation.search",
        run_params("group", &board, json!({"limit": 2, "order": "asc"})),
    );
    assert_eq!(seqs(&run_page["items"]), vec![3, 4]);
    assert_eq!(run_page["has_more"], true);
    let run_cursor = run_page["next_cursor"].as_str().expect("run cursor").to_string();
    let run_page_two = rpc_result(
        &mut conn,
        9,
        "orchestration.conversation.search",
        run_params("group", &board, json!({"limit": 2, "order": "asc", "cursor": &run_cursor})),
    );
    assert_eq!(seqs(&run_page_two["items"]), vec![5]);
    assert_eq!(run_page_two["has_more"], false);

    let cross_identity = rpc_error(
        &mut conn,
        10,
        "orchestration.conversation.search",
        coordinator_params("group", &board, json!({"limit": 2, "order": "asc", "cursor": &run_cursor})),
    );
    assert_kind(&cross_identity, "invalid_params", "cursor reused by coordinator");
    let changed_limit = rpc_error(
        &mut conn,
        11,
        "orchestration.conversation.search",
        run_params("group", &board, json!({"limit": 3, "order": "asc", "cursor": &run_cursor})),
    );
    assert_kind(&changed_limit, "invalid_params", "cursor bound to page size");
    let changed_grant = rpc_error(
        &mut conn,
        12,
        "orchestration.conversation.search",
        run_params(
            "group",
            &board,
            json!({"limit": 2, "order": "asc", "cursor": &run_cursor, "historical_read_grant": true}),
        ),
    );
    assert_kind(&changed_grant, "stale_cursor", "cursor bound to authorization state");

    let locator = format!("group:{board}:3");
    let shown = rpc_result(
        &mut conn,
        13,
        "orchestration.conversation.show",
        run_params("group", &board, json!({"locator": &locator})),
    );
    assert_eq!(shown["item"]["seq"], 3);
    assert_eq!(shown["item"]["body"], long_visible);
    assert_eq!(shown["item"]["truncated"], false);
    assert!(seqs(&shown["before"]).is_empty());
    assert!(seqs(&shown["after"]).is_empty());
    assert_eq!(shown["truncated_before"], true);
    assert_eq!(shown["truncated_after"], true);

    let windowed = rpc_result(
        &mut conn,
        14,
        "orchestration.conversation.show",
        run_params("group", &board, json!({"locator": &locator, "after": 2})),
    );
    assert_eq!(windowed["item"]["seq"], 3);
    assert!(seqs(&windowed["before"]).is_empty());
    assert_eq!(seqs(&windowed["after"]), vec![4, 5]);
    assert_eq!(windowed["truncated_before"], true);
    assert_eq!(windowed["truncated_after"], false);

    for (field, value) in [("before", 51), ("after", 51)] {
        let mut params = run_params("group", &board, json!({"locator": &locator}));
        params[field] = json!(value);
        let error = rpc_error(&mut conn, 14, "orchestration.conversation.show", params);
        assert_kind(&error, "invalid_params", "show windows are bounded at 50");
    }

    let hidden_locator = format!("group:{board}:2");
    let hidden_show = rpc_error(
        &mut conn,
        15,
        "orchestration.conversation.show",
        run_params("group", &board, json!({"locator": &hidden_locator})),
    );
    assert_kind(&hidden_show, "historical_read_denied", "show pre-join");
    let full_hidden = rpc_error(
        &mut conn,
        16,
        "orchestration.conversation.show",
        run_params("group", &board, json!({"locator": &hidden_locator, "full": true})),
    );
    assert_kind(&full_hidden, "historical_read_denied", "full must not bypass watermark");
    let granted_show = rpc_result(
        &mut conn,
        17,
        "orchestration.conversation.show",
        run_params("group", &board, json!({"locator": &hidden_locator, "historical_read_grant": true})),
    );
    assert_eq!(granted_show["item"]["body"], "pre-beta second");

    let before_security = rpc_result(
        &mut conn,
        18,
        "orchestration.conversation.show",
        run_params("group", &board, json!({"locator": &locator, "before": 1})),
    );
    assert!(seqs(&before_security["before"]).is_empty(), "hidden context leaked: {before_security}");
    assert_eq!(before_security["truncated_before"], true);
    let summarized_context = rpc_result(
        &mut conn,
        19,
        "orchestration.conversation.show",
        run_params("group", &board, json!({"locator": &locator, "after": 1})),
    );
    assert_eq!(summarized_context["after"][0]["truncated"], true);
    assert_eq!(summarized_context["after"][0]["snippet"].as_str().expect("snippet").chars().count(), 240);
    let full_context = rpc_result(
        &mut conn,
        20,
        "orchestration.conversation.show",
        run_params("group", &board, json!({"locator": &locator, "after": 1, "full": true})),
    );
    assert_eq!(full_context["after"][0]["truncated"], false);
    assert_eq!(full_context["after"][0]["snippet"], long_delta);

    let coordinator_context = rpc_result(
        &mut conn,
        21,
        "orchestration.conversation.show",
        coordinator_params("group", &board, json!({"locator": &locator, "before": 1, "after": 1})),
    );
    assert_eq!(seqs(&coordinator_context["before"]), vec![2]);
    assert_eq!(seqs(&coordinator_context["after"]), vec![4]);
    assert_eq!(coordinator_context["truncated_before"], true);
    assert_eq!(coordinator_context["truncated_after"], true);

    for (locator, kind, context) in [
        (format!("group:{other_board}:3"), "invalid_locator", "cross-board locator"),
        ("not-a-locator".to_string(), "invalid_locator", "malformed locator"),
        (format!("group:{board}:99"), "not_found", "missing seq"),
    ] {
        let error = rpc_error(
            &mut conn,
            22,
            "orchestration.conversation.show",
            run_params("group", &board, json!({"locator": locator})),
        );
        assert_kind(&error, kind, context);
    }

    let secret_by_uuid = rpc_error(
        &mut conn,
        23,
        "orchestration.conversation.search",
        run_params("group", "other", json!({"query": "secret"})),
    );
    assert_kind(&secret_by_uuid, "not_found", "unreadable group UUID");
    let secret_by_board = rpc_error(
        &mut conn,
        24,
        "orchestration.conversation.search",
        run_params("group", &other_board, json!({"query": "secret"})),
    );
    assert_kind(&secret_by_board, "not_found", "unreadable board id");
    let missing = rpc_error(
        &mut conn,
        25,
        "orchestration.conversation.search",
        run_params("group", "no-such-group", json!({"query": "secret"})),
    );
    assert_kind(&missing, "not_found", "missing group");
    assert_eq!(secret_by_board["data"].as_object().map(|data| data.len()), Some(2), "{secret_by_board}");
    assert!(!secret_by_board.to_string().contains("secret outsider"));
    let secret_show = rpc_error(
        &mut conn,
        26,
        "orchestration.conversation.show",
        run_params("group", &other_board, json!({"locator": format!("group:{other_board}:1")})),
    );
    assert_kind(&secret_show, "not_found", "unreadable show target");
    assert!(!secret_show.to_string().contains("secret outsider"));

    assert_eq!(std::fs::read(&swarm_path).expect("swarm bytes"), swarm_before, "conversation reads wrote swarm.json");

    stop_core(&s);
    let mut swarm = stored_swarm(&s);
    let member = swarm["boards"][board.as_str()]["members"]
        .as_array_mut()
        .expect("members")
        .iter_mut()
        .find(|member| member["name"] == "reader")
        .expect("reader member");
    member["joined_seq"] = json!(3);
    write_json(&swarm_path, &swarm);
    start(&s);
    let mut conn = s.connect();
    let stale = rpc_error(
        &mut conn,
        40,
        "orchestration.conversation.search",
        run_params("group", &board, json!({"limit": 2, "order": "asc", "cursor": &run_cursor})),
    );
    assert_kind(&stale, "stale_cursor", "cursor after watermark change");

    stop_core(&s);
    let mut swarm = stored_swarm(&s);
    swarm["boards"][board.as_str()]["members"]
        .as_array_mut()
        .expect("members")
        .retain(|member| member["name"] != "reader");
    write_json(&swarm_path, &swarm);
    start(&s);
    let mut conn = s.connect();
    let revoked = rpc_error(
        &mut conn,
        41,
        "orchestration.conversation.search",
        run_params("group", &board, json!({"limit": 2, "order": "asc", "cursor": &run_cursor})),
    );
    assert_kind(&revoked, "not_found", "revoked reader cursor");
    assert!(!revoked.to_string().contains("visible"), "{revoked}");
}

#[test]
fn group_search_rejects_target_ambiguity_orphans_and_preserves_waiting_archived_reads() {
    let s = session();
    seed(&s, "executing", &[]);
    stop_core(&s);
    let core_path = state_file(&s, "core-state.json");
    let mut core = read_json(&core_path);
    add_agent(&mut core, "owner", "owner", None, None);
    add_agent(&mut core, "outsider", "outsider", None, None);
    write_json(&core_path, &core);
    start(&s);

    let team_board = torcho_json(
        &s,
        &["group", "create", "--group", "team", "--mode", "hierarchical", "--owner", "owner", "--member", "agent-run1"],
    )["group"]["board_id"]
        .as_str()
        .expect("team board")
        .to_string();
    let other_board = torcho_json(
        &s,
        &["group", "create", "--group", "other", "--mode", "hierarchical", "--owner", "outsider"],
    )["group"]["board_id"]
        .as_str()
        .expect("other board")
        .to_string();
    let quiet_board = torcho_json(
        &s,
        &[
            "group",
            "create",
            "--group",
            "quiet",
            "--mode",
            "hierarchical",
            "--owner",
            "owner",
            "--member",
            "agent-run1",
        ],
    )["group"]["board_id"]
        .as_str()
        .expect("quiet board")
        .to_string();
    torcho_json(&s, &["group", "send", &team_board, "--author", "owner", "--body", "@watcher team probe", "--no-wake"]);
    torcho_json(&s, &["group", "join", &team_board, "--name", "reader", "--terminal", "t1"]);
    torcho_json(&s, &["group", "send", &team_board, "--author", "reader", "--body", "team after join", "--no-wake"]);
    torcho_json(&s, &["group", "send", &other_board, "--author", "outsider", "--body", "other secret", "--no-wake"]);
    torcho_json(
        &s,
        &["group", "send", &quiet_board, "--author", "owner", "--body", "alpha waiting probe", "--no-wake"],
    );
    torcho_json(&s, &["group", "join", &quiet_board, "--name", "quiet-reader", "--terminal", "t1"]);
    torcho_json(
        &s,
        &["group", "send", &quiet_board, "--author", "quiet-reader", "--body", "beta waiting probe", "--no-wake"],
    );

    stop_core(&s);
    let core_path = state_file(&s, "core-state.json");
    let mut core = read_json(&core_path);
    let team = core["groups"]["team"].clone();
    let mut team_copy = team;
    team_copy["group_uuid"] = json!("team-copy");
    core["groups"]["team-copy"] = team_copy;
    let other = core["groups"]["other"].clone();
    let mut other_copy = other;
    other_copy["group_uuid"] = json!("other-copy");
    core["groups"]["other-copy"] = other_copy;
    write_json(&core_path, &core);
    let swarm_path = state_file(&s, "swarm.json");
    let mut swarm = stored_swarm(&s);
    swarm["boards"]["orphan"] = json!({
        "board_id": "orphan",
        "updated_ms": 1,
        "group_state": "active",
        "revision": 0,
        "title": "",
        "description": "",
        "members": [],
        "messages": [],
    });
    swarm["boards"][quiet_board.as_str()]["group_state"] = json!("waiting");
    write_json(&swarm_path, &swarm);
    start(&s);

    let mut conn = s.connect();
    let coordinator_ambiguous = rpc_error(
        &mut conn,
        1,
        "orchestration.conversation.search",
        coordinator_params("group", &team_board, json!({})),
    );
    assert_kind(&coordinator_ambiguous, "invalid_binding", "duplicate board for coordinator");
    let member_ambiguous =
        rpc_error(&mut conn, 2, "orchestration.conversation.search", run_params("group", &team_board, json!({})));
    assert_kind(&member_ambiguous, "invalid_binding", "duplicate board for member");
    let other_ambiguous = rpc_error(
        &mut conn,
        3,
        "orchestration.conversation.search",
        coordinator_params("group", &other_board, json!({})),
    );
    assert_kind(&other_ambiguous, "invalid_binding", "duplicate other board for coordinator");
    let hidden_ambiguous =
        rpc_error(&mut conn, 4, "orchestration.conversation.search", run_params("group", &other_board, json!({})));
    assert_kind(&hidden_ambiguous, "not_found", "unreadable duplicate board");
    let orphan =
        rpc_error(&mut conn, 5, "orchestration.conversation.search", coordinator_params("group", "orphan", json!({})));
    assert_kind(&orphan, "unresolved", "orphan board");
    assert!(!orphan.to_string().contains("other secret"));

    let quiet_bytes = std::fs::read(&swarm_path).expect("quiet swarm bytes");
    let waiting = rpc_result(
        &mut conn,
        6,
        "orchestration.conversation.search",
        run_params("group", &quiet_board, json!({"query": "waiting", "order": "asc"})),
    );
    assert_eq!(seqs(&waiting["items"]), vec![2]);
    let waiting_show = rpc_result(
        &mut conn,
        7,
        "orchestration.conversation.show",
        run_params("group", &quiet_board, json!({"locator": format!("group:{quiet_board}:2")})),
    );
    assert_eq!(waiting_show["item"]["body"], "beta waiting probe");
    assert_eq!(std::fs::read(&swarm_path).expect("quiet swarm bytes"), quiet_bytes, "Waiting search wrote swarm.json");

    stop_core(&s);
    let mut swarm = stored_swarm(&s);
    swarm["boards"][quiet_board.as_str()]["group_state"] = json!("archived");
    write_json(&swarm_path, &swarm);
    start(&s);
    let mut conn = s.connect();
    let archived_bytes = std::fs::read(&swarm_path).expect("archived swarm bytes");
    let archived = rpc_result(
        &mut conn,
        10,
        "orchestration.conversation.search",
        run_params("group", &quiet_board, json!({"query": "waiting", "order": "asc"})),
    );
    assert_eq!(seqs(&archived["items"]), vec![2]);
    let archived_show = rpc_result(
        &mut conn,
        11,
        "orchestration.conversation.show",
        run_params("group", &quiet_board, json!({"locator": format!("group:{quiet_board}:2")})),
    );
    assert_eq!(archived_show["item"]["body"], "beta waiting probe");
    assert_eq!(
        std::fs::read(&swarm_path).expect("archived swarm bytes"),
        archived_bytes,
        "Archived search wrote swarm.json"
    );
    let archived_write =
        torcho_error(&s, &["group", "send", &quiet_board, "--author", "owner", "--body", "blocked", "--no-wake"]);
    assert_eq!(archived_write["kind"], "group_archived");
    assert_eq!(std::fs::read(&swarm_path).expect("archived swarm bytes"), archived_bytes);
}

#[test]
fn subagent_scope_enforces_owner_tree_and_provider_matrix() {
    let s = session();
    seed(&s, "executing", &[]);
    stop_core(&s);
    let core_path = state_file(&s, "core-state.json");
    let mut core = read_json(&core_path);
    add_agent(&mut core, "child", "shared", Some("agent-run1"), None);
    add_agent(&mut core, "grandchild", "grandchild", Some("child"), None);
    add_agent(&mut core, "sibling", "shared", None, None);
    add_agent(
        &mut core,
        "outsider",
        "outsider",
        None,
        Some(session_ref("claude", "sess-claude", "anthropic", "claude", "/tmp/claude")),
    );
    for (uuid, provider) in
        [("agy", "agy"), ("claude", "claude"), ("pi", "pi"), ("opencode", "opencode"), ("acp", "acp")]
    {
        add_agent(
            &mut core,
            uuid,
            uuid,
            Some("agent-run1"),
            Some(session_ref(provider, "sess-1", "openai", "gpt-5", "/tmp/provider")),
        );
    }
    add_agent(
        &mut core,
        "unknown-provider",
        "unknown-provider",
        None,
        Some(session_ref("custom", "sess-1", "openai", "gpt-5", "/tmp/custom")),
    );
    add_agent(
        &mut core,
        "bad-uuid",
        "bad-uuid",
        None,
        Some(session_ref("codex", "not-a-uuid", "openai", "gpt-5", "/tmp/codex")),
    );
    add_agent(
        &mut core,
        "relative-home",
        "relative-home",
        None,
        Some(session_ref("codex", CODEX_THREAD_ID, "openai", "gpt-5", "relative/codex")),
    );
    add_agent(&mut core, "no-session", "no-session", None, None);
    write_json(&core_path, &core);
    start(&s);

    let mut conn = s.connect();
    for (target, expected, context) in [
        ("agy", "unsupported", "agy provider"),
        ("claude", "unsupported", "claude provider"),
        ("pi", "unsupported", "pi provider"),
        ("opencode", "unsupported", "opencode provider"),
        ("acp", "unsupported", "acp provider"),
        ("unknown-provider", "unresolved", "unknown provider"),
        ("bad-uuid", "unresolved", "bad codex uuid"),
        ("relative-home", "unresolved", "relative account home"),
        ("no-session", "unresolved", "missing session reference"),
        ("child", "unresolved", "child without session"),
    ] {
        let error = rpc_error(
            &mut conn,
            1,
            "orchestration.conversation.search",
            coordinator_params("subagent", target, json!({"query": "x"})),
        );
        assert_kind(&error, expected, context);
    }
    let ambiguous = rpc_error(
        &mut conn,
        2,
        "orchestration.conversation.search",
        coordinator_params("subagent", "shared", json!({"query": "x"})),
    );
    assert_kind(&ambiguous, "invalid_params", "duplicate visible handle");

    let hidden_outside = rpc_error(
        &mut conn,
        3,
        "orchestration.conversation.search",
        run_params("subagent", "outsider", json!({"query": "x"})),
    );
    assert_kind(&hidden_outside, "not_found", "unowned subagent hides provider error");
    let hidden_sibling = rpc_error(
        &mut conn,
        4,
        "orchestration.conversation.search",
        run_params("subagent", "sibling", json!({"query": "x"})),
    );
    assert_kind(&hidden_sibling, "not_found", "unowned sibling");
    let visible_handle = rpc_error(
        &mut conn,
        5,
        "orchestration.conversation.search",
        run_params("subagent", "shared", json!({"query": "x"})),
    );
    assert_kind(&visible_handle, "unresolved", "handle ambiguity is filtered to visible agents");
    let descendant = rpc_error(
        &mut conn,
        6,
        "orchestration.conversation.search",
        run_params("subagent", "grandchild", json!({"query": "x"})),
    );
    assert_kind(&descendant, "unresolved", "descendant without session");
    let owned_provider = rpc_error(
        &mut conn,
        7,
        "orchestration.conversation.search",
        run_params("subagent", "agy", json!({"query": "x"})),
    );
    assert_kind(&owned_provider, "unsupported", "owned unsupported provider");
}

#[test]
fn codex_subagent_search_and_show_fail_closed_on_protocol_gaps() {
    let mut s = session();
    seed(&s, "executing", &[]);
    let fake_dir = s.root.join("fake-codex");
    let home = fake_dir.join("home");
    std::fs::create_dir_all(&home).unwrap();
    let script = fake_dir.join("codex");
    std::fs::write(&script, include_str!("fixtures/fake_codex.py")).unwrap();
    std::fs::set_permissions(&script, std::fs::Permissions::from_mode(0o755)).unwrap();
    let home_text = home.display().to_string();
    let long_final = format!("final needle {}", "z".repeat(400));
    write_codex_config(&fake_dir, &baseline_codex(&long_final));

    stop_core(&s);
    prepend_path(&mut s, &fake_dir);
    let core_path = state_file(&s, "core-state.json");
    let mut core = read_json(&core_path);
    add_agent(
        &mut core,
        "codex-agent",
        "codex-agent",
        None,
        Some(session_ref("codex", CODEX_THREAD_ID, "openai", "gpt-5", &home_text)),
    );
    write_json(&core_path, &core);
    start(&s);

    let mut conn = s.connect();
    let found = rpc_result(
        &mut conn,
        1,
        "orchestration.conversation.search",
        coordinator_params("subagent", "codex-agent", json!({"query": "needle", "order": "asc"})),
    );
    assert_eq!(found["source"], "codex");
    assert_eq!(found["target"], "codex-agent");
    assert_eq!(item_ids(&found["items"]), vec!["item-1", "item-2"]);
    assert_eq!(found["items"][1]["locator"], format!("codex:{CODEX_THREAD_ID}:turn-1:item-2"));
    assert_eq!(found["items"][1]["truncated"], true);
    assert!(found["items"][1]["snippet"].as_str().expect("snippet").chars().count() <= 240);
    assert!(!found.to_string().contains(&long_final), "search leaked full Codex body");
    assert!(found["source_version"].as_str().is_some_and(|version| !version.is_empty()));

    let all = rpc_result(
        &mut conn,
        2,
        "orchestration.conversation.search",
        coordinator_params("subagent", "codex-agent", json!({"order": "asc"})),
    );
    assert_eq!(item_ids(&all["items"]), vec!["item-1", "item-2", "item-5"]);
    let assistants = rpc_result(
        &mut conn,
        3,
        "orchestration.conversation.search",
        coordinator_params("subagent", "codex-agent", json!({"query": "needle", "role": "assistant"})),
    );
    assert_eq!(item_ids(&assistants["items"]), vec!["item-2"]);
    let future = rpc_result(
        &mut conn,
        4,
        "orchestration.conversation.search",
        coordinator_params("subagent", "codex-agent", json!({"time_start_ms": 101001})),
    );
    assert!(future["items"].as_array().is_none_or(Vec::is_empty));

    let locator_two = format!("codex:{CODEX_THREAD_ID}:turn-1:item-2");
    let shown = rpc_result(
        &mut conn,
        5,
        "orchestration.conversation.show",
        coordinator_show("codex-agent", &locator_two, json!({"before": 1, "after": 1})),
    );
    assert_eq!(shown["item"]["body"], long_final);
    assert_eq!(shown["item"]["truncated"], false);
    assert_eq!(item_ids(&shown["before"]), vec!["item-1"]);
    assert_eq!(item_ids(&shown["after"]), vec!["item-5"]);
    assert_eq!(shown["truncated_before"], false);
    assert_eq!(shown["truncated_after"], false);

    let locator_one = format!("codex:{CODEX_THREAD_ID}:turn-1:item-1");
    let summarized = rpc_result(
        &mut conn,
        6,
        "orchestration.conversation.show",
        coordinator_show("codex-agent", &locator_one, json!({"after": 1})),
    );
    assert_eq!(summarized["after"][0]["truncated"], true);
    assert!(summarized["after"][0]["snippet"].as_str().expect("snippet").chars().count() <= 240);
    let full = rpc_result(
        &mut conn,
        7,
        "orchestration.conversation.show",
        coordinator_show("codex-agent", &locator_one, json!({"after": 1, "full": true})),
    );
    assert_eq!(full["after"][0]["snippet"], long_final);
    assert_eq!(full["after"][0]["truncated"], false);
    let snippet = summarized["after"][0]["snippet"].as_str().expect("snippet").trim_end_matches('…');
    assert!(long_final.starts_with(snippet), "show body must match the searched original item");

    for (locator, kind, context) in [
        (format!("codex:{CODEX_THREAD_ID}:turn-1:item-3"), "not_found", "commentary is not history"),
        (format!("codex:{CODEX_THREAD_ID}:turn-1:item-4"), "not_found", "compaction is not history"),
        (
            format!("codex:0199b3c0-0000-7000-8000-000000000002:turn-1:item-1"),
            "invalid_locator",
            "cross-thread locator",
        ),
        ("not-a-locator".to_string(), "invalid_locator", "malformed locator"),
    ] {
        let error = rpc_error(
            &mut conn,
            8,
            "orchestration.conversation.show",
            coordinator_show("codex-agent", &locator, json!({})),
        );
        assert_kind(&error, kind, context);
    }

    let page = rpc_result(
        &mut conn,
        9,
        "orchestration.conversation.search",
        coordinator_params("subagent", "codex-agent", json!({"limit": 1, "order": "asc"})),
    );
    let codex_cursor = page["next_cursor"].as_str().expect("codex cursor").to_string();
    let mut changed_revision = baseline_codex(&long_final);
    changed_revision["turn_pages"][0]["itemsRevision"] = json!("rev-2");
    write_codex_config(&fake_dir, &changed_revision);
    let stale = rpc_error(
        &mut conn,
        10,
        "orchestration.conversation.search",
        coordinator_params("subagent", "codex-agent", json!({"limit": 1, "order": "asc", "cursor": &codex_cursor})),
    );
    assert_kind(&stale, "stale_cursor", "codex revision changed between pages");

    let failures = [
        ("missing_revision", "unavailable"),
        ("changing_revision", "stale_cursor"),
        ("occurrence_recheck", "stale_cursor"),
        ("output_deferred", "unavailable"),
        ("missing_item", "unavailable"),
        ("legacy_history", "unsupported"),
        ("missing_occurrences", "unsupported"),
        ("missing_item_read", "unsupported"),
        ("wrong_home", "unresolved"),
        ("model_mismatch", "unresolved"),
    ];
    for (name, expected) in failures {
        let mut config = baseline_codex(&long_final);
        match name {
            "missing_revision" => config["turn_pages"][0]["itemsRevision"] = Value::Null,
            "changing_revision" => {
                config["turn_pages"] = json!([
                    {
                        "data": [{"id": "turn-1", "status": "completed", "startedAt": 100, "completedAt": 101}],
                        "itemsRevision": "rev-1",
                        "nextCursor": null,
                    },
                    {
                        "data": [{"id": "turn-1", "status": "completed", "startedAt": 100, "completedAt": 101}],
                        "itemsRevision": "rev-2",
                        "nextCursor": null,
                    },
                ]);
            }
            "occurrence_recheck" => {
                config["turn_pages"] = json!([
                    {
                        "data": [{"id": "turn-1", "status": "completed", "startedAt": 100, "completedAt": 101}],
                        "itemsRevision": "rev-1",
                        "nextCursor": null,
                    },
                    {
                        "data": [{"id": "turn-1", "status": "completed", "startedAt": 100, "completedAt": 101}],
                        "itemsRevision": "rev-1",
                        "nextCursor": null,
                    },
                    {
                        "data": [{"id": "turn-1", "status": "completed", "startedAt": 100, "completedAt": 101}],
                        "itemsRevision": "rev-2",
                        "nextCursor": null,
                    },
                ]);
            }
            "output_deferred" => {
                config["item_reads"]["turn-1/item-1"] = json!({"data": [{
                    "turnId": "turn-1",
                    "outputDeferred": true,
                    "item": {
                        "type": "userMessage",
                        "id": "item-1",
                        "content": [{"type": "text", "text": "hello needle"}]
                    }
                }]});
            }
            "missing_item" => config["item_reads"]["turn-1/item-2"] = json!({"data": []}),
            "legacy_history" => config["thread"]["historyMode"] = json!("legacy"),
            "missing_occurrences" => config["fail_methods"] = json!(["thread/searchOccurrences"]),
            "missing_item_read" => config["fail_methods"] = json!(["thread/items/read"]),
            "wrong_home" => config["codex_home_override"] = json!("/tmp/wrong-codex-home"),
            "model_mismatch" => config["thread"]["model"] = json!("gpt-4"),
            other => panic!("unknown failure case {other}"),
        }
        write_codex_config(&fake_dir, &config);
        let mut search = coordinator_params("subagent", "codex-agent", json!({"query": "needle"}));
        if name == "missing_occurrences" {
            merge_params(&mut search, json!({"query": "needle"}));
        }
        let error = rpc_error(&mut conn, 11, "orchestration.conversation.search", search);
        assert_kind(&error, expected, name);
    }
}

#[test]
fn conversation_contract_rejects_bad_scope_cursor_and_locator_before_reads() {
    let s = session();
    seed(&s, "executing", &[]);
    stop_core(&s);
    let core_path = state_file(&s, "core-state.json");
    let mut core = read_json(&core_path);
    add_agent(&mut core, "owner", "owner", None, None);
    write_json(&core_path, &core);
    start(&s);
    let board = torcho_json(
        &s,
        &["group", "create", "--group", "team", "--mode", "hierarchical", "--owner", "owner", "--member", "agent-run1"],
    )["group"]["board_id"]
        .as_str()
        .expect("team board")
        .to_string();
    let mut conn = s.connect();

    let missing_scope = rpc_error(
        &mut conn,
        1,
        "orchestration.conversation.search",
        json!({"target": "team", "coordinator_token": COORDINATOR}),
    );
    assert_kind(&missing_scope, "invalid_params", "missing scope");
    let unknown_scope = rpc_error(
        &mut conn,
        2,
        "orchestration.conversation.search",
        json!({"scope": "all", "target": "team", "coordinator_token": COORDINATOR}),
    );
    assert_kind(&unknown_scope, "invalid_params", "unknown scope");
    let show_unknown_scope = rpc_error(
        &mut conn,
        3,
        "orchestration.conversation.show",
        json!({
            "scope": "all",
            "target": "team",
            "locator": "group:board-1:1",
            "coordinator_token": COORDINATOR,
        }),
    );
    assert_kind(&show_unknown_scope, "invalid_params", "unknown show scope");

    let bad_limit = rpc_error(
        &mut conn,
        4,
        "orchestration.conversation.search",
        coordinator_params("group", "team", json!({"limit": 0})),
    );
    assert_kind(&bad_limit, "invalid_params", "limit below range");
    let too_many = rpc_error(
        &mut conn,
        5,
        "orchestration.conversation.search",
        coordinator_params("group", "team", json!({"limit": 101})),
    );
    assert_kind(&too_many, "invalid_params", "limit above range");

    let bad_cursor = rpc_error(
        &mut conn,
        6,
        "orchestration.conversation.search",
        coordinator_params("group", &board, json!({"cursor": "not-a-cursor"})),
    );
    assert_kind(&bad_cursor, "invalid_params", "malformed cursor");

    let group_role = rpc_error(
        &mut conn,
        7,
        "orchestration.conversation.search",
        coordinator_params("group", &board, json!({"role": "assistant"})),
    );
    assert_kind(&group_role, "invalid_params", "group rejects role");
    let subagent_kind = rpc_error(
        &mut conn,
        8,
        "orchestration.conversation.search",
        coordinator_params("subagent", "some-agent", json!({"kind": "note"})),
    );
    assert_kind(&subagent_kind, "invalid_params", "subagent rejects kind");

    let unsupported_source = rpc_error(
        &mut conn,
        9,
        "orchestration.conversation.search",
        coordinator_params("subagent", "some-agent", json!({"source": "agy"})),
    );
    assert_kind(&unsupported_source, "unsupported", "unsupported provider source");

    let malformed_locator = rpc_error(
        &mut conn,
        10,
        "orchestration.conversation.show",
        coordinator_params("group", &board, json!({"locator": "team-name"})),
    );
    assert_kind(&malformed_locator, "invalid_locator", "show needs a stable locator");
}

#[test]
fn conversation_cursor_survives_restart_and_concurrent_appends_keep_one_snapshot() {
    let s = session();
    seed(&s, "executing", &[]);
    stop_core(&s);
    let core_path = state_file(&s, "core-state.json");
    let mut core = read_json(&core_path);
    add_agent(&mut core, "owner", "owner", None, None);
    write_json(&core_path, &core);
    start(&s);

    let board = torcho_json(
        &s,
        &["group", "create", "--group", "team", "--mode", "hierarchical", "--owner", "owner", "--member", "agent-run1"],
    )["group"]["board_id"]
        .as_str()
        .expect("team board")
        .to_string();
    for index in 1..=3 {
        torcho_json(
            &s,
            &["group", "send", &board, "--author", "owner", "--body", &format!("message {index}"), "--no-wake"],
        );
    }
    torcho_json(&s, &["group", "join", &board, "--name", "reader", "--terminal", "t1"]);
    torcho_json(
        &s,
        &["group", "send", &board, "--author", "reader", "--body", "message 4", "--no-wake"],
    );

    let mut conn = s.connect();
    let first = rpc_result(
        &mut conn,
        1,
        "orchestration.conversation.search",
        coordinator_params("group", &board, json!({"limit": 2, "order": "asc"})),
    );
    assert_eq!(seqs(&first["items"]), vec![1, 2]);
    let cursor = first["next_cursor"].as_str().expect("cursor").to_string();

    let second = rpc_result(
        &mut conn,
        2,
        "orchestration.conversation.search",
        coordinator_params("group", &board, json!({"limit": 2, "order": "asc", "cursor": &cursor})),
    );
    assert_eq!(seqs(&second["items"]), vec![3, 4]);

    let other_identity = rpc_error(
        &mut conn,
        3,
        "orchestration.conversation.search",
        run_params("group", &board, json!({"limit": 2, "order": "asc", "cursor": &cursor})),
    );
    assert_kind(&other_identity, "invalid_params", "cursor is bound to the authenticated caller");

    stop_core(&s);
    start(&s);
    let mut conn = s.connect();
    let after_restart = rpc_result(
        &mut conn,
        4,
        "orchestration.conversation.search",
        coordinator_params("group", &board, json!({"limit": 2, "order": "asc", "cursor": &cursor})),
    );
    assert_eq!(seqs(&after_restart["items"]), vec![3, 4], "an unchanged source version continues after restart");

    torcho_json(
        &s,
        &["group", "send", &board, "--author", "owner", "--body", "message 5", "--no-wake"],
    );
    let mutated = rpc_error(
        &mut conn,
        5,
        "orchestration.conversation.search",
        coordinator_params("group", &board, json!({"limit": 2, "order": "asc", "cursor": &cursor})),
    );
    assert_kind(&mutated, "stale_cursor", "a new append changes the source version");
    assert!(!mutated.to_string().contains("message 5"), "stale cursor leaks no new content");
}

#[test]
fn conversation_credentials_missing_and_invalid_are_indistinguishable() {
    let s = session();
    seed(&s, "executing", &[]);
    stop_core(&s);
    let core_path = state_file(&s, "core-state.json");
    let mut core = read_json(&core_path);
    add_agent(&mut core, "owner", "owner", None, None);
    write_json(&core_path, &core);
    start(&s);

    let board = torcho_json(
        &s,
        &["group", "create", "--group", "team", "--mode", "hierarchical", "--owner", "owner", "--member", "agent-run1"],
    )["group"]["board_id"]
        .as_str()
        .expect("team board")
        .to_string();
    torcho_json(&s, &["group", "send", &board, "--author", "owner", "--body", "credential probe", "--no-wake"]);
    let locator = format!("group:{board}:1");
    let mut conn = s.connect();
    let mut id = 1;
    for (method, missing_params) in [
        (
            "orchestration.conversation.search",
            json!({"scope": "group", "target": &board, "query": "credential"}),
        ),
        (
            "orchestration.conversation.show",
            json!({"scope": "group", "target": &board, "locator": &locator}),
        ),
    ] {
        let missing = rpc_error(&mut conn, id, method, missing_params.clone());
        id += 1;
        assert_kind(&missing, "role_denied", method);
        assert!(!missing.to_string().contains("credential probe"), "{missing}");
        for credential in [
            json!({"coordinator_token": "ff".repeat(32)}),
            json!({"coordinator_token": "short"}),
            json!({"run_capability": "ee".repeat(32), "run_generation": 1}),
        ] {
            let mut invalid_params = missing_params.clone();
            merge_params(&mut invalid_params, credential);
            let invalid = rpc_error(&mut conn, id, method, invalid_params);
            id += 1;
            assert_eq!(invalid, missing, "{method} exposed whether credentials were missing or invalid");
        }
    }

    let found = rpc_result(
        &mut conn,
        id,
        "orchestration.conversation.search",
        coordinator_params("group", &board, json!({"query": "credential"})),
    );
    assert_eq!(seqs(&found["items"]), vec![1]);
    let shown = rpc_result(
        &mut conn,
        id + 1,
        "orchestration.conversation.show",
        coordinator_params("group", &board, json!({"locator": &locator})),
    );
    assert_eq!(shown["item"]["body"], "credential probe");
}

#[test]
fn conversation_search_keyword_time_author_selects_message_for_show() {
    let s = session();
    seed(&s, "executing", &[]);
    stop_core(&s);
    let core_path = state_file(&s, "core-state.json");
    let mut core = read_json(&core_path);
    add_agent(&mut core, "owner", "owner", None, None);
    write_json(&core_path, &core);
    start(&s);

    let board = torcho_json(
        &s,
        &["group", "create", "--group", "team", "--mode", "hierarchical", "--owner", "owner", "--member", "agent-run1"],
    )["group"]["board_id"]
        .as_str()
        .expect("team board")
        .to_string();
    torcho_json(&s, &["group", "join", &board, "--name", "reader", "--terminal", "t1"]);
    for (author, body) in [
        ("owner", "needle before window"),
        ("owner", "needle selected target"),
        ("reader", "needle wrong author"),
        ("owner", "needle after window"),
        ("owner", "other keyword in window"),
    ] {
        torcho_json(&s, &["group", "send", &board, "--author", author, "--body", body, "--no-wake"]);
    }

    stop_core(&s);
    let swarm_path = state_file(&s, "swarm.json");
    let mut swarm = stored_swarm(&s);
    for (message, ts_ms) in swarm["boards"][board.as_str()]["messages"]
        .as_array_mut()
        .expect("messages")
        .iter_mut()
        .zip([1_000, 2_000, 2_000, 3_000, 2_000])
    {
        message["ts_ms"] = json!(ts_ms);
    }
    write_json(&swarm_path, &swarm);
    start(&s);

    let mut conn = s.connect();
    let found = rpc_result(
        &mut conn,
        1,
        "orchestration.conversation.search",
        coordinator_params(
            "group",
            &board,
            json!({
                "query": "needle",
                "time_start_ms": 2_000,
                "time_end_ms": 2_000,
                "author": "owner",
                "order": "asc",
            }),
        ),
    );
    assert_eq!(seqs(&found["items"]), vec![2]);
    assert_eq!(found["items"][0]["author"], "owner");
    assert_eq!(found["items"][0]["ts_ms"], 2_000);
    assert_eq!(found["has_more"], false);
    let locator = found["items"][0]["locator"].as_str().expect("selected locator");
    assert_eq!(locator, format!("group:{board}:2"));

    let shown = rpc_result(
        &mut conn,
        2,
        "orchestration.conversation.show",
        coordinator_params("group", &board, json!({"locator": locator})),
    );
    assert_eq!(shown["item"]["locator"], locator);
    assert_eq!(shown["item"]["seq"], 2);
    assert_eq!(shown["item"]["author"], "owner");
    assert_eq!(shown["item"]["ts_ms"], 2_000);
    assert_eq!(shown["item"]["body"], "needle selected target");
}

#[test]
fn group_historical_read_grant_revocation_expiry_and_narrowing_fail_closed() {
    let s = session();
    seed(&s, "executing", &[]);
    stop_core(&s);
    let core_path = state_file(&s, "core-state.json");
    let mut core = read_json(&core_path);
    add_agent(&mut core, "owner", "owner", None, None);
    add_agent(&mut core, "outsider", "outsider", None, None);
    write_json(&core_path, &core);
    start(&s);

    let board = torcho_json(
        &s,
        &["group", "create", "--group", "team", "--mode", "hierarchical", "--owner", "owner", "--member", "agent-run1"],
    )["group"]["board_id"]
        .as_str()
        .expect("team board")
        .to_string();
    let other_board = torcho_json(
        &s,
        &["group", "create", "--group", "other", "--mode", "hierarchical", "--owner", "outsider"],
    )["group"]["board_id"]
        .as_str()
        .expect("other board")
        .to_string();
    for body in ["pre-first secret", "pre-second secret"] {
        torcho_json(&s, &["group", "send", &board, "--author", "owner", "--body", body, "--no-wake"]);
    }
    torcho_json(&s, &["group", "join", &board, "--name", "reader", "--terminal", "t1"]);
    torcho_json(&s, &["group", "send", &board, "--author", "reader", "--body", "post-join", "--no-wake"]);

    let mut conn = s.connect();
    issue_historical_read_grant(&mut conn, 1, "g-hist-revoke", "agent-run1", &board, u64::MAX / 8);
    let first = rpc_result(
        &mut conn,
        2,
        "orchestration.conversation.search",
        run_params("group", &board, json!({"limit": 1, "order": "asc", "historical_read_grant": true})),
    );
    assert_eq!(seqs(&first["items"]), vec![1]);
    let cursor = first["next_cursor"].as_str().expect("cursor").to_string();

    revoke_grant(&mut conn, 3, "g-hist-revoke");
    let revoked = rpc_error(
        &mut conn,
        4,
        "orchestration.conversation.search",
        run_params(
            "group",
            &board,
            json!({"limit": 1, "order": "asc", "cursor": &cursor, "historical_read_grant": true}),
        ),
    );
    assert_kind(&revoked, "historical_read_denied", "revoked grant invalidates pagination");
    assert!(!revoked.to_string().contains("pre-second secret"));

    issue_historical_read_grant(&mut conn, 5, "g-hist-expired", "agent-run1", &board, 1);
    let expired = rpc_error(
        &mut conn,
        6,
        "orchestration.conversation.search",
        run_params("group", &board, json!({"query": "pre-first", "historical_read_grant": true})),
    );
    assert_kind(&expired, "historical_read_denied", "expired grant is denied");

    issue_historical_read_grant(&mut conn, 7, "g-hist-narrow", "agent-run1", &other_board, u64::MAX / 8);
    let narrowed = rpc_error(
        &mut conn,
        8,
        "orchestration.conversation.search",
        run_params("group", &board, json!({"query": "pre-first", "historical_read_grant": true})),
    );
    assert_kind(&narrowed, "historical_read_denied", "grant scoped to another board does not apply");
}

#[test]
fn codex_cross_turn_show_context_and_run_authorization() {
    let mut s = session();
    seed(&s, "executing", &[]);
    let fake_dir = s.root.join("fake-codex-turns");
    let home = fake_dir.join("home");
    std::fs::create_dir_all(&home).unwrap();
    let script = fake_dir.join("codex");
    std::fs::write(&script, include_str!("fixtures/fake_codex.py")).unwrap();
    std::fs::set_permissions(&script, std::fs::Permissions::from_mode(0o755)).unwrap();
    let home_text = home.display().to_string();
    write_codex_config(
        &fake_dir,
        &json!({
            "thread": {
                "id": CODEX_THREAD_ID,
                "historyMode": "paginated",
                "modelProvider": "openai",
                "model": "gpt-5",
                "cwd": "/tmp",
            },
            "turn_pages": [{
                "data": [
                    {"id": "turn-1", "status": "completed", "startedAt": 100, "completedAt": 101},
                    {"id": "turn-2", "status": "completed", "startedAt": 200, "completedAt": 201},
                ],
                "itemsRevision": "rev-1",
                "nextCursor": null,
            }],
            "item_pages": [{
                "data": [
                    {"turnId": "turn-1", "item": {"id": "item-1"}},
                    {"turnId": "turn-1", "item": {"id": "item-2"}},
                    {"turnId": "turn-2", "item": {"id": "item-3"}},
                    {"turnId": "turn-2", "item": {"id": "item-4"}},
                ],
                "nextCursor": null,
            }],
            "item_reads": {
                "turn-1/item-1": {"data": [{
                    "turnId": "turn-1",
                    "item": {"type": "userMessage", "id": "item-1", "content": [{"type": "text", "text": "turn one user"}]}
                }]},
                "turn-1/item-2": {"data": [{
                    "turnId": "turn-1",
                    "item": {"type": "agentMessage", "id": "item-2", "text": "turn one answer", "phase": "final_answer"}
                }]},
                "turn-2/item-3": {"data": [{
                    "turnId": "turn-2",
                    "item": {"type": "userMessage", "id": "item-3", "content": [{"type": "text", "text": "turn two user"}]}
                }]},
                "turn-2/item-4": {"data": [{
                    "turnId": "turn-2",
                    "item": {"type": "agentMessage", "id": "item-4", "text": "turn two answer", "phase": "final_answer"}
                }]},
            },
        }),
    );

    stop_core(&s);
    prepend_path(&mut s, &fake_dir);
    let core_path = state_file(&s, "core-state.json");
    let mut core = read_json(&core_path);
    add_agent(
        &mut core,
        "owned-codex",
        "owned-codex",
        Some("agent-run1"),
        Some(session_ref("codex", CODEX_THREAD_ID, "openai", "gpt-5", &home_text)),
    );
    add_agent(
        &mut core,
        "other-codex",
        "other-codex",
        None,
        Some(session_ref("codex", CODEX_THREAD_ID, "openai", "gpt-5", &home_text)),
    );
    write_json(&core_path, &core);
    start(&s);

    let mut conn = s.connect();
    let cross_turn = rpc_result(
        &mut conn,
        1,
        "orchestration.conversation.show",
        coordinator_show("owned-codex", &format!("codex:{CODEX_THREAD_ID}:turn-1:item-2"), json!({"before": 1, "after": 1})),
    );
    assert_eq!(item_ids(&cross_turn["before"]), vec!["item-1"]);
    assert_eq!(item_ids(&cross_turn["after"]), vec!["item-3"]);
    assert_eq!(cross_turn["truncated_before"], false);
    assert_eq!(cross_turn["truncated_after"], true);

    let owned = rpc_result(
        &mut conn,
        2,
        "orchestration.conversation.show",
        run_params(
            "subagent",
            "owned-codex",
            json!({"locator": format!("codex:{CODEX_THREAD_ID}:turn-2:item-3")}),
        ),
    );
    assert_eq!(owned["item"]["body"], "turn two user");

    let denied = rpc_error(
        &mut conn,
        3,
        "orchestration.conversation.show",
        run_params(
            "subagent",
            "other-codex",
            json!({"locator": format!("codex:{CODEX_THREAD_ID}:turn-2:item-3")}),
        ),
    );
    assert_kind(&denied, "not_found", "unrelated run cannot show another agent's Codex item");
    assert!(!denied.to_string().contains("turn two user"));
}

#[test]
fn codex_in_progress_occurrence_compaction_rpc_and_malformed_json() {
    let mut s = session();
    seed(&s, "executing", &[]);
    let fake_dir = s.root.join("fake-codex-compact");
    let home = fake_dir.join("home");
    std::fs::create_dir_all(&home).unwrap();
    let script = fake_dir.join("codex");
    std::fs::write(&script, include_str!("fixtures/fake_codex.py")).unwrap();
    std::fs::set_permissions(&script, std::fs::Permissions::from_mode(0o755)).unwrap();
    let home_text = home.display().to_string();
    let base = json!({
        "thread": {
            "id": CODEX_THREAD_ID,
            "historyMode": "paginated",
            "modelProvider": "openai",
            "model": "gpt-5",
            "cwd": "/tmp",
        },
        "turn_pages": [{
            "data": [
                {"id": "turn-1", "status": "completed", "startedAt": 100, "completedAt": 101},
                {"id": "turn-2", "status": "inProgress", "startedAt": 200},
            ],
            "itemsRevision": "rev-1",
            "nextCursor": null,
        }],
        "item_pages": [{
            "data": [
                {"turnId": "turn-1", "item": {"id": "item-1"}},
                {"turnId": "turn-1", "item": {"id": "item-2"}},
                {"turnId": "turn-2", "item": {"id": "item-3"}},
            ],
            "nextCursor": null,
        }],
        "item_reads": {
            "turn-1/item-1": {"data": [{
                "turnId": "turn-1",
                "item": {"type": "userMessage", "id": "item-1", "content": [{"type": "text", "text": "needle original"}]}
            }]},
            "turn-1/item-2": {"data": [{
                "turnId": "turn-1",
                "item": {"type": "contextCompaction", "id": "item-2"}
            }]},
            "turn-2/item-3": {"data": [{
                "turnId": "turn-2",
                "item": {"type": "userMessage", "id": "item-3", "content": [{"type": "text", "text": "needle running"}]}
            }]},
        },
        "occurrence_pages": [{
            "data": [
                {"turnId": "turn-1", "itemId": "item-1", "turnCursor": "tc1", "snippet": "needle original", "snippetMatchRange": {"start": 0, "end": 6}},
                {"turnId": "turn-1", "itemId": "item-2", "turnCursor": "tc1", "snippet": "needle compressed", "snippetMatchRange": {"start": 0, "end": 6}},
                {"turnId": "turn-2", "itemId": "item-3", "turnCursor": "tc2", "snippet": "needle running", "snippetMatchRange": {"start": 0, "end": 6}},
            ],
            "nextCursor": null,
        }],
    });
    write_codex_config(&fake_dir, &base);

    stop_core(&s);
    prepend_path(&mut s, &fake_dir);
    let core_path = state_file(&s, "core-state.json");
    let mut core = read_json(&core_path);
    add_agent(
        &mut core,
        "codex-compact",
        "codex-compact",
        None,
        Some(session_ref("codex", CODEX_THREAD_ID, "openai", "gpt-5", &home_text)),
    );
    write_json(&core_path, &core);
    start(&s);

    let mut conn = s.connect();
    let before = rpc_result(
        &mut conn,
        1,
        "orchestration.conversation.search",
        coordinator_params("subagent", "codex-compact", json!({"query": "needle"})),
    );
    assert_eq!(item_ids(&before["items"]), vec!["item-1"], "inProgress and compaction hits are excluded");
    assert_eq!(index_files(&s).len(), 1, "codex search writes a derived index");
    let locator = before["items"][0]["locator"].as_str().expect("locator").to_string();
    let show_before = rpc_result(&mut conn, 2, "orchestration.conversation.show", coordinator_show("codex-compact", &locator, json!({})));

    let mut compacted = base.clone();
    compacted["item_reads"]["turn-1/item-2"] = json!({"data": [{
        "turnId": "turn-1",
        "item": {"type": "contextCompaction", "id": "item-2", "summary": "needle compressed"}
    }]});
    write_codex_config(&fake_dir, &compacted);
    let after = rpc_result(
        &mut conn,
        3,
        "orchestration.conversation.search",
        coordinator_params("subagent", "codex-compact", json!({"query": "needle"})),
    );
    assert_eq!(after["items"], before["items"], "compaction must not change searchable original item");
    let show_after = rpc_result(&mut conn, 4, "orchestration.conversation.show", coordinator_show("codex-compact", &locator, json!({})));
    assert_eq!(show_after["item"], show_before["item"]);

    let mut missing_original = compacted;
    missing_original["item_reads"]["turn-1/item-1"] = json!({"data": []});
    write_codex_config(&fake_dir, &missing_original);
    let missing = rpc_error(
        &mut conn,
        5,
        "orchestration.conversation.search",
        coordinator_params("subagent", "codex-compact", json!({"query": "needle"})),
    );
    assert_kind(&missing, "unavailable", "stale derived index must not mask missing original");
    assert!(!missing.to_string().contains("needle original"));

    write_codex_config(&fake_dir, &json!({"raw_stdout": "{broken json"}));
    let malformed = rpc_error(
        &mut conn,
        6,
        "orchestration.conversation.search",
        coordinator_params("subagent", "codex-compact", json!({"query": "needle"})),
    );
    assert_kind(&malformed, "unavailable", "malformed codex stdout fails unavailable");
}

#[test]
fn group_index_delete_corrupt_rebuild_and_binding_change_invalidate_cursor() {
    let s = session();
    seed(&s, "executing", &[]);
    stop_core(&s);
    let core_path = state_file(&s, "core-state.json");
    let mut core = read_json(&core_path);
    add_agent(&mut core, "owner", "owner", None, None);
    write_json(&core_path, &core);
    start(&s);

    let board = torcho_json(
        &s,
        &["group", "create", "--group", "team", "--mode", "hierarchical", "--owner", "owner", "--member", "agent-run1"],
    )["group"]["board_id"]
        .as_str()
        .expect("team board")
        .to_string();
    for index in 1..=3 {
        torcho_json(
            &s,
            &["group", "send", &board, "--author", "owner", "--body", &format!("entry {index}"), "--no-wake"],
        );
    }
    let swarm_path = state_file(&s, "swarm.json");
    let swarm_before = std::fs::read(&swarm_path).expect("swarm bytes");
    let mut conn = s.connect();

    let first = rpc_result(
        &mut conn,
        1,
        "orchestration.conversation.search",
        coordinator_params("group", &board, json!({"limit": 2, "order": "asc"})),
    );
    let cursor = first["next_cursor"].as_str().expect("cursor").to_string();
    let files = index_files(&s);
    assert_eq!(files.len(), 1, "one derived index file created");
    assert_eq!(std::fs::read(&swarm_path).expect("swarm bytes"), swarm_before);

    std::fs::remove_file(&files[0]).expect("delete index");
    let after_delete = rpc_result(
        &mut conn,
        2,
        "orchestration.conversation.search",
        coordinator_params("group", &board, json!({"limit": 2, "order": "asc"})),
    );
    assert_eq!(after_delete["items"], first["items"]);
    assert_eq!(index_files(&s).len(), 1, "deleted index is rebuilt");
    assert_eq!(std::fs::read(&swarm_path).expect("swarm bytes"), swarm_before);

    std::fs::write(&files[0], b"{corrupt").expect("corrupt index");
    let after_corrupt = rpc_result(
        &mut conn,
        3,
        "orchestration.conversation.search",
        coordinator_params("group", &board, json!({"limit": 2, "order": "asc"})),
    );
    assert_eq!(after_corrupt["items"], first["items"]);
    let rebuilt_json: Value = read_json(&files[0]);
    assert_eq!(rebuilt_json["schema"], 1);
    assert_eq!(std::fs::read(&swarm_path).expect("swarm bytes"), swarm_before);

    stop_core(&s);
    let mut core = read_json(&core_path);
    core["groups"]["team"]["board_id"] = json!("rebound-board");
    write_json(&core_path, &core);
    start(&s);
    let mut conn = s.connect();
    let rebound = rpc_error(
        &mut conn,
        4,
        "orchestration.conversation.search",
        coordinator_params("group", "team", json!({"limit": 2, "order": "asc", "cursor": &cursor})),
    );
    assert!(
        matches!(rebound["data"]["kind"].as_str(), Some("unresolved" | "invalid_binding" | "stale_cursor")),
        "binding change must fail closed: {rebound}"
    );
    assert!(!rebound.to_string().contains("entry 3"));
}

#[test]
fn group_concurrent_append_and_search_keep_single_snapshot() {
    let s = session();
    seed(&s, "executing", &[]);
    stop_core(&s);
    let core_path = state_file(&s, "core-state.json");
    let mut core = read_json(&core_path);
    add_agent(&mut core, "owner", "owner", None, None);
    write_json(&core_path, &core);
    start(&s);

    let board = torcho_json(
        &s,
        &["group", "create", "--group", "team", "--mode", "hierarchical", "--owner", "owner", "--member", "agent-run1"],
    )["group"]["board_id"]
        .as_str()
        .expect("team board")
        .to_string();
    for index in 1..=3 {
        torcho_json(
            &s,
            &["group", "send", &board, "--author", "owner", "--body", &format!("seed {index}"), "--no-wake"],
        );
    }

    let mut conn = s.connect();
    std::thread::scope(|scope| {
        let session_ref = &s;
        let board_for_writer = board.as_str();
        let writer = scope.spawn(move || {
            for index in 4..=10 {
                torcho_json(
                    session_ref,
                    &[
                        "group",
                        "send",
                        board_for_writer,
                        "--author",
                        "owner",
                        "--body",
                        &format!("concurrent {index}"),
                        "--no-wake",
                    ],
                );
            }
        });
        for id in 1..=12 {
            let page = rpc_result(
                &mut conn,
                id,
                "orchestration.conversation.search",
                coordinator_params("group", &board, json!({"limit": 100, "order": "asc"})),
            );
            let observed = seqs(&page["items"]);
            let expected: Vec<u64> = (1..=observed.len() as u64).collect();
            assert_eq!(observed, expected, "snapshot must be contiguous without duplicates or gaps");
        }
        writer.join().expect("writer finishes");
    });

    let final_page = rpc_result(
        &mut conn,
        99,
        "orchestration.conversation.search",
        coordinator_params("group", &board, json!({"limit": 100, "order": "asc"})),
    );
    assert_eq!(seqs(&final_page["items"]), (1..=10).collect::<Vec<u64>>());
}
