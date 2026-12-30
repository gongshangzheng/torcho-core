#![cfg(unix)]

mod common;

use common::orchestration::{session, start, torcho_bin};
use common::{Session, wait_until};
use serde_json::{Value, json};
use std::process::{Output, Stdio};
use std::time::{Duration, Instant};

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
        .unwrap_or_else(|e| panic!("torcho {args:?}: bad json ({e}): {}", String::from_utf8_lossy(&out.stdout)))
}

fn torcho_error(s: &Session, args: &[&str]) -> Value {
    let mut full: Vec<&str> = vec!["--json"];
    full.extend_from_slice(args);
    let out = torcho(s, &full);
    assert!(!out.status.success(), "torcho {args:?} unexpectedly succeeded: {}", String::from_utf8_lossy(&out.stdout));
    let value: Value = serde_json::from_slice(&out.stderr)
        .unwrap_or_else(|e| panic!("torcho {args:?}: bad json error ({e}): {}", String::from_utf8_lossy(&out.stderr)));
    value["error"].clone()
}

fn torcho_worker(s: &Session, args: &[&str]) -> Output {
    let mut full: Vec<&str> = vec!["--json"];
    full.extend_from_slice(args);
    s.program(torcho_bin()).env_remove("TORCHO_COORDINATOR_TOKEN").args(&full).output().expect("torcho runs")
}

fn stored_swarm(s: &Session) -> Value {
    let path = s.root.join("state/herdr-core/test/orchestration/swarm.json");
    serde_json::from_slice(&std::fs::read(&path).expect("swarm.json persisted")).expect("swarm json")
}

/// Seed the owner Agent in the persisted core state and create a Group through
/// the authenticated `group.create` transaction. Returns its generated board_id.
fn seed_group(s: &Session, group: &str) -> String {
    s.json(&["server", "stop"]);
    wait_until("core stops before seeding an owner agent", || !s.connect_ok());
    let path = s.root.join("state/herdr-core/test/orchestration/core-state.json");
    let mut doc: Value = serde_json::from_slice(&std::fs::read(&path).expect("core-state.json exists")).unwrap();
    if doc.get("agents").and_then(Value::as_object).is_none_or(|agents| !agents.contains_key("owner")) {
        doc["agents"]["owner"] = json!({
            "agent_uuid": "owner",
            "handle": "owner",
            "display_name": "owner",
            "revision": 0,
            "state": "ready",
            "window_mode": "visible",
        });
        std::fs::write(&path, serde_json::to_vec_pretty(&doc).unwrap()).unwrap();
    }
    start(s);
    let created =
        torcho_json(s, &["group", "create", "--group", group, "--mode", "hierarchical", "--owner", "owner"]);
    created["group"]["board_id"].as_str().expect("group.create returns the persisted board_id").to_string()
}

/// Board messages live under the generated board_id; find the Board by its
/// owning Group.
fn stored_board<'a>(stored: &'a Value, group: &str) -> &'a Value {
    stored["boards"]
        .as_object()
        .and_then(|boards| boards.values().find(|board| board["group_uuid"] == group))
        .unwrap_or_else(|| panic!("no Board for Group {group} in {stored}"))
}

fn board_mut<'a>(stored: &'a mut Value, group: &str) -> &'a mut Value {
    let board_id = stored["boards"]
        .as_object()
        .and_then(|boards| boards.iter().find(|(_, board)| board["group_uuid"] == group).map(|(id, _)| id.clone()))
        .unwrap_or_else(|| panic!("no Board for Group {group}"));
    stored["boards"].get_mut(board_id.as_str()).expect("Board key exists")
}

fn read_text(s: &Session, terminal: &str) -> String {
    s.json(&["read", terminal, "--lines", "100"])["text"].as_str().unwrap_or_default().to_string()
}

fn wait_roster(s: &Session, board: &str, member: &str, state: &str, cursor: Option<u64>) {
    wait_until(&format!("{member} is {state} cursor {cursor:?}"), || {
        let roster = torcho_json(s, &["group", "roster", board]);
        roster["members"].as_array().into_iter().flatten().any(|entry| {
            entry["name"] == member
                && entry["state"] == state
                && entry.get("wait_cursor").and_then(Value::as_u64) == cursor
        })
    });
}

#[test]
fn roster_join_state_killed_and_restart_persistence() {
    let s = session();
    let board = seed_group(&s, "team");
    for (args, kind) in [
        (vec!["group", "join", &board, "--name", "all"], "invalid_member_name"),
        (vec!["group", "join", &board, "--name", "Bad"], "invalid_member_name"),
        (vec!["group", "join", "a/b", "--name", "writer"], "invalid_board"),
        (vec!["group", "join", &board, "--name", "writer", "--driver", "orca"], "invalid_member"),
        (vec!["group", "join", &board, "--name", "writer", "--state", "killed"], "invalid_member"),
    ] {
        let error = torcho_error(&s, &args);
        assert_eq!(error["kind"], kind, "{args:?}: {error}");
        assert!(!error["hint"].as_str().unwrap().is_empty(), "{error}");
    }

    let joined = torcho_json(
        &s,
        &[
            "group",
            "join",
            &board,
            "--name",
            "writer-a",
            "--role",
            "executor",
            "--terminal",
            "t9",
            "--worktree",
            "/wt",
            "--state",
            "waiting",
        ],
    );
    assert_eq!(joined["board_id"], board);
    assert_eq!(joined["member"]["name"], "writer-a");
    assert_eq!(joined["member"]["driver"], "torcho");
    assert_eq!(joined["member"]["state"], "waiting");
    assert_eq!(joined["member"]["role"], "executor");
    let registered = joined["member"]["registered_ms"].as_u64().unwrap();
    let updated = torcho_json(&s, &["group", "join", &board, "--name", "writer-a", "--terminal", "t9"]);
    assert_eq!(updated["member"]["registered_ms"].as_u64().unwrap(), registered);
    assert_eq!(updated["member"]["role"], "executor");
    assert_eq!(updated["member"]["state"], "working");

    let roster = torcho_json(&s, &["group", "roster", &board]);
    assert_eq!(roster["members"].as_array().unwrap().len(), 1);
    assert_eq!(roster["members"][0]["terminal"], "t9");

    let stopped = torcho_json(&s, &["group", "state", &board, "writer-a", "stopped"]);
    assert_eq!(stopped["member"]["state"], "stopped");
    let killed = torcho_json(&s, &["group", "state", &board, "writer-a", "killed"]);
    assert_eq!(killed["member"]["state"], "killed");
    for args in [
        vec!["group", "state", board.as_str(), "writer-a", "working"],
        vec!["group", "join", board.as_str(), "--name", "writer-a"],
    ] {
        let error = torcho_error(&s, &args);
        assert_eq!(error["kind"], "member_killed", "{args:?}: {error}");
    }

    for args in [
        vec!["group", "join", board.as_str(), "--name", "other"],
        vec!["group", "state", board.as_str(), "writer-a", "stopped"],
    ] {
        let out = torcho_worker(&s, &args);
        assert!(!out.status.success(), "{args:?}");
        let error: Value = serde_json::from_slice(&out.stderr).unwrap();
        assert_eq!(error["error"]["kind"], "role_denied", "{error}");
    }

    let stored = stored_swarm(&s);
    assert_eq!(stored_board(&stored, "team")["members"][0]["name"], "writer-a");
    assert_eq!(stored_board(&stored, "team")["members"][0]["state"], "killed");

    s.json(&["server", "stop"]);
    wait_until("core stops", || !s.connect_ok());
    start(&s);
    let after = torcho_json(&s, &["group", "roster", &board]);
    assert_eq!(after["members"][0]["name"], "writer-a");
    assert_eq!(after["members"][0]["state"], "killed");
    assert_eq!(torcho_error(&s, &["group", "join", &board, "--name", "writer-a"])["kind"], "member_killed");
    torcho_json(&s, &["group", "join", &board, "--name", "reader"]);
    torcho_json(&s, &["group", "join", &board, "--name", "recipient"]);
    torcho_json(&s, &["group", "send", &board, "--author", "reader", "--body", "@all before restart", "--no-wake"]);
    s.json(&["server", "stop"]);
    wait_until("core stops with persisted messages", || !s.connect_ok());
    start(&s);
    let continued =
        torcho_json(&s, &["group", "wait", &board, "--member", "reader", "--since", "0", "--timeout", "0"]);
    assert_eq!(continued["last_seq"], 1);
    assert_eq!(continued["timed_out"], true, "self-authored messages do not wake the reader");
    let resumed =
        torcho_json(&s, &["group", "wait", &board, "--member", "recipient", "--since", "0", "--timeout", "0"]);
    assert_eq!(resumed["matched_seqs"], json!([1]));
    assert_eq!(resumed["messages"][0]["body"], "@all before restart");
}

#[test]
fn post_persists_first_wakes_mentions_and_keeps_all_off_needs_authority() {
    let s = session();
    let board = seed_group(&s, "team");
    let terminal = common::run(&s, &["cat"]);
    torcho_json(&s, &["group", "join", &board, "--name", "verifier", "--terminal", &terminal]);
    torcho_json(&s, &["group", "join", &board, "--name", "writer-a"]);
    torcho_json(&s, &["group", "join", &board, "--name", "idle"]);
    torcho_json(&s, &["group", "state", &board, "idle", "stopped"]);
    torcho_json(&s, &["group", "join", &board, "--name", "dead"]);
    torcho_json(&s, &["group", "state", &board, "dead", "killed"]);

    let posted = torcho_json(
        &s,
        &[
            "group",
            "send",
            &board,
            "--author",
            "writer-a",
            "--kind",
            "report",
            "--worktree",
            "/wt",
            "--body",
            "@writer-a @verifier @ghost review #1",
        ],
    );
    assert_eq!(posted["persisted"], true);
    assert_eq!(posted["appended"], true);
    assert_eq!(posted["broadcast"], false);
    assert_eq!(posted["message"]["seq"], 1);
    assert_eq!(posted["message"]["mentions"], json!(["writer-a", "verifier", "ghost"]));
    assert_eq!(posted["targets"], json!(["verifier", "ghost"]));
    assert_eq!(posted["needs_authority"], true);
    assert_eq!(posted["authority_domain"], "project_authority");
    let deliveries = posted["deliveries"].as_array().unwrap();
    assert_eq!(deliveries.len(), 2);
    assert_eq!(deliveries[0]["member"], "verifier");
    assert_eq!(deliveries[0]["status"], "delivered");
    assert_eq!(deliveries[0]["reason"], "delivered");
    assert_eq!(deliveries[0]["explicit"], true);
    assert_eq!(deliveries[0]["terminal"], terminal);
    assert_eq!(deliveries[1]["member"], "ghost");
    assert_eq!(deliveries[1]["status"], "undelivered");
    assert_eq!(deliveries[1]["reason"], "member_not_found");
    assert_eq!(deliveries[1]["explicit"], true);

    wait_until("wake notice reaches the member terminal", || {
        read_text(&s, &terminal)
            .contains(&format!("[swarm] board {board} #1 from writer-a for @verifier"))
    });
    assert_eq!(stored_board(&stored_swarm(&s), "team")["messages"][0]["seq"], 1);

    let broadcast = torcho_json(
        &s,
        &["group", "send", &board, "--author", "writer-a", "--body", "@all sync status", "--worktree", "/wt"],
    );
    assert_eq!(broadcast["broadcast"], true);
    assert_eq!(broadcast["targets"], json!(["idle", "verifier"]));
    assert_eq!(broadcast["needs_authority"], false);
    let idle =
        broadcast["deliveries"].as_array().unwrap().iter().find(|delivery| delivery["member"] == "idle").unwrap();
    assert_eq!(idle["status"], "undelivered");
    assert_eq!(idle["reason"], "member_stopped");
    assert_eq!(idle["explicit"], false);

    let quiet =
        torcho_json(&s, &["group", "send", &board, "--author", "writer-a", "--body", "quiet note", "--no-wake"]);
    assert_eq!(quiet["message"]["seq"], 3);
    assert_eq!(quiet["targets"], json!([]));
    assert_eq!(quiet["deliveries"], json!([]));
    assert_eq!(quiet["needs_authority"], false);
    assert_eq!(stored_board(&stored_swarm(&s), "team")["messages"].as_array().unwrap().len(), 3);

    std::fs::write(s.root.join("worker-body.txt"), "worker progress\n").unwrap();
    let worker_post = torcho_worker(
        &s,
        &["group", "send", &board, "--author", "verifier", "--file", "worker-body.txt", "--worktree", "/wt"],
    );
    assert!(
        worker_post.status.success(),
        "worker post should be allowed: {}",
        String::from_utf8_lossy(&worker_post.stderr)
    );
    let worker_value: Value = serde_json::from_slice(&worker_post.stdout).unwrap();
    assert_eq!(worker_value["persisted"], true);
    assert_eq!(worker_value["message"]["seq"], 4);
    let killed = torcho_json(
        &s,
        &["group", "send", &board, "--author", "writer-a", "--body", "@dead ping", "--worktree", "/wt"],
    );
    assert_eq!(killed["message"]["seq"], 5);
    assert_eq!(killed["deliveries"][0]["member"], "dead");
    assert_eq!(killed["deliveries"][0]["reason"], "member_killed");
    assert_eq!(killed["needs_authority"], true);
    assert_eq!(killed["authority_domain"], "project_authority");
    assert_eq!(stored_board(&stored_swarm(&s), "team")["messages"].as_array().unwrap().len(), 5);
}

#[test]
fn send_mentions_ignore_quotes_and_keep_board_scope() {
    let s = session();
    let board = seed_group(&s, "team");
    let other = seed_group(&s, "other");
    let verifier_terminal = common::run(&s, &["cat"]);
    let bystander_terminal = common::run(&s, &["cat"]);
    torcho_json(&s, &["group", "join", &board, "--name", "verifier", "--terminal", &verifier_terminal]);
    torcho_json(&s, &["group", "join", &board, "--name", "bystander", "--terminal", &bystander_terminal]);
    torcho_json(&s, &["group", "join", &board, "--name", "writer"]);
    torcho_json(&s, &["group", "join", &other, "--name", "outsider"]);

    let body = concat!(
        "> @all quoted\n```\n@bystander code\n```\n",
        "user@example.com @verifier @verifier @outsider @writer review"
    );
    let posted = torcho_json(&s, &["group", "send", &board, "--author", "writer", "--body", body]);
    assert_eq!(posted["message"]["mentions"], json!(["verifier", "outsider", "writer"]));
    assert_eq!(posted["targets"], json!(["verifier", "outsider"]));
    assert_eq!(posted["broadcast"], false);
    assert_eq!(posted["needs_authority"], true);
    let deliveries = posted["deliveries"].as_array().unwrap();
    assert_eq!(deliveries.len(), 2);
    assert_eq!(deliveries[0]["member"], "verifier");
    assert_eq!(deliveries[0]["status"], "delivered");
    assert_eq!(deliveries[1]["member"], "outsider");
    assert_eq!(deliveries[1]["status"], "undelivered");
    assert_eq!(deliveries[1]["reason"], "member_not_found");
    wait_until("verifier receives direct mention", || {
        read_text(&s, &verifier_terminal)
            .contains(&format!("[swarm] board {board} #1 from writer for @verifier"))
    });
    assert!(!read_text(&s, &bystander_terminal).contains(&format!("[swarm] board {board} #1")));

    let broadcast = torcho_json(&s, &["group", "send", &board, "--author", "writer", "--body", "@all sync status"]);
    assert_eq!(broadcast["broadcast"], true);
    assert_eq!(broadcast["targets"], json!(["bystander", "verifier"]));
    wait_until("bystander receives broadcast", || {
        read_text(&s, &bystander_terminal)
            .contains(&format!("[swarm] board {board} #2 from writer for @bystander"))
    });

    let quiet = torcho_json(&s, &["group", "send", &board, "--author", "writer", "--body", "plain status"]);
    assert!(quiet["message"].get("mentions").is_none(), "{quiet}");
    assert_eq!(quiet["targets"], json!([]));
    assert_eq!(quiet["deliveries"], json!([]));

    let worker =
        torcho_worker(&s, &["group", "send", &board, "--author", "verifier", "--body", "@bystander worker note"]);
    assert!(worker.status.success(), "worker mention post allowed: {}", String::from_utf8_lossy(&worker.stderr));
    let denied = torcho_worker(&s, &["group", "state", &board, "bystander", "stopped"]);
    assert!(!denied.status.success());
    let error: Value = serde_json::from_slice(&denied.stderr).unwrap();
    assert_eq!(error["error"]["kind"], "role_denied", "{error}");
}

#[test]
fn send_to_waiting_group_persists_history_without_wake() {
    let s = session();
    let board = seed_group(&s, "team");
    torcho_json(&s, &["group", "join", &board, "--name", "writer"]);
    s.json(&["server", "stop"]);
    wait_until("core stops before waiting mutation", || !s.connect_ok());
    let swarm_path = s.root.join("state/herdr-core/test/orchestration/swarm.json");
    let mut stored: Value = serde_json::from_slice(&std::fs::read(&swarm_path).unwrap()).unwrap();
    board_mut(&mut stored, "team")["group_state"] = json!("waiting");
    std::fs::write(&swarm_path, serde_json::to_vec_pretty(&stored).unwrap()).unwrap();
    start(&s);
    let verifier_terminal = common::run(&s, &["cat"]);
    torcho_json(&s, &["group", "join", &board, "--name", "verifier", "--terminal", &verifier_terminal]);
    let waiting =
        torcho_json(&s, &["group", "send", &board, "--author", "writer", "--body", "@all @verifier while waiting"]);
    assert_eq!(waiting["persisted"], true);
    assert_eq!(waiting["message"]["seq"], 1);
    assert_eq!(waiting["message"]["mentions"], json!(["all", "verifier"]));
    assert_eq!(waiting["targets"], json!([]));
    assert_eq!(waiting["deliveries"], json!([]));
    assert_eq!(waiting["needs_authority"], false);
    let warnings = waiting["warnings"].as_array().unwrap();
    assert!(warnings.iter().any(|warning| warning.as_str().is_some_and(|text| text.contains("Waiting"))), "{waiting}");
    std::thread::sleep(Duration::from_millis(200));
    let quiet_waiting =
        torcho_json(&s, &["group", "send", &board, "--author", "writer", "--body", "@verifier quiet", "--no-wake"]);
    assert_eq!(quiet_waiting["persisted"], true);
    assert_eq!(quiet_waiting["message"]["seq"], 2);
    assert_eq!(quiet_waiting["targets"], json!([]));
    assert_eq!(quiet_waiting["deliveries"], json!([]));
    let quiet_warnings = quiet_waiting["warnings"].as_array().unwrap();
    assert!(
        quiet_warnings.iter().any(|warning| warning.as_str().is_some_and(|text| text.contains("Waiting"))),
        "{quiet_waiting}"
    );
    std::thread::sleep(Duration::from_millis(200));
    assert!(
        !read_text(&s, &verifier_terminal).contains(&format!("[swarm] board {board}")),
        "Waiting group must not wake terminals"
    );
}

#[test]
fn wait_blocks_on_commits_filters_mentions_and_restores_on_disconnect() {
    let s = session();
    let board = seed_group(&s, "team");
    torcho_json(&s, &["group", "join", &board, "--name", "verifier"]);
    torcho_json(&s, &["group", "join", &board, "--name", "writer-a"]);
    torcho_json(&s, &["group", "send", &board, "--author", "writer-a", "--body", "one", "--no-wake"]);
    torcho_json(&s, &["group", "send", &board, "--author", "writer-a", "--body", "two", "--no-wake"]);

    let mut child = s
        .program(torcho_bin())
        .args(["--json", "group", "wait", &board, "--member", "verifier", "--since", "2", "--timeout", "10"])
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    wait_roster(&s, &board, "verifier", "waiting", Some(2));

    torcho_json(&s, &["group", "send", &board, "--author", "writer-a", "--body", "unrelated @other", "--no-wake"]);
    std::thread::sleep(Duration::from_millis(150));
    assert!(child.try_wait().unwrap().is_none(), "unrelated message must not wake mentions-only wait");
    torcho_json(&s, &["group", "send", &board, "--author", "verifier", "--body", "self @verifier", "--no-wake"]);
    std::thread::sleep(Duration::from_millis(150));
    assert!(child.try_wait().unwrap().is_none(), "self message must not wake a wait");

    let started = Instant::now();
    torcho_json(
        &s,
        &["group", "send", &board, "--author", "writer-a", "--body", "@verifier please review", "--no-wake"],
    );
    let out = child.wait_with_output().unwrap();
    assert!(out.status.success(), "{}", String::from_utf8_lossy(&out.stderr));
    assert!(started.elapsed() < Duration::from_secs(3), "event wake should be immediate");
    let value: Value = serde_json::from_slice(&out.stdout).unwrap();
    assert_eq!(value["timed_out"], false);
    assert_eq!(value["aborted"], false);
    assert_eq!(value["mentions_only"], true);
    assert_eq!(value["matched_seqs"], json!([5]));
    assert_eq!(
        value["messages"].as_array().unwrap().iter().map(|m| m["seq"].as_u64().unwrap()).collect::<Vec<_>>(),
        vec![3, 4, 5]
    );
    assert_eq!(value["last_seq"], 5);
    assert_eq!(value["member_state"], "working");
    let roster = torcho_json(&s, &["group", "roster", &board]);
    let verifier = roster["members"].as_array().unwrap().iter().find(|m| m["name"] == "verifier").unwrap();
    assert_eq!(verifier["state"], "working");
    assert!(verifier.get("wait_cursor").is_none());
    assert!(verifier.get("wait_mentions_only").is_none());

    let all_child = s
        .program(torcho_bin())
        .args([
            "--json",
            "group",
            "wait",
            &board,
            "--member",
            "verifier",
            "--since",
            "5",
            "--all-messages",
            "--timeout",
            "10",
        ])
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    wait_roster(&s, &board, "verifier", "waiting", Some(5));
    let roster = torcho_json(&s, &["group", "roster", &board]);
    let verifier = roster["members"].as_array().unwrap().iter().find(|m| m["name"] == "verifier").unwrap();
    assert_eq!(verifier["wait_mentions_only"], false);
    torcho_json(&s, &["group", "send", &board, "--author", "writer-a", "--body", "plain status", "--no-wake"]);
    let out = all_child.wait_with_output().unwrap();
    assert!(out.status.success(), "{}", String::from_utf8_lossy(&out.stderr));
    let value: Value = serde_json::from_slice(&out.stdout).unwrap();
    assert_eq!(value["mentions_only"], false);
    assert_eq!(value["matched_seqs"], json!([6]));
    assert_eq!(value["messages"][0]["seq"], 6);

    let timed = Instant::now();
    let timeout =
        torcho_json(&s, &["group", "wait", &board, "--member", "verifier", "--since", "6", "--timeout", "0.3"]);
    assert!(timed.elapsed() >= Duration::from_millis(250), "timeout waits: {:?}", timed.elapsed());
    assert_eq!(timeout["timed_out"], true);
    assert_eq!(timeout["matched_seqs"], json!([]));
    assert_eq!(timeout["messages"], json!([]));
    assert_eq!(timeout["last_seq"], 6);
    assert_eq!(timeout["member_state"], "working");

    torcho_json(&s, &["group", "send", &board, "--author", "writer-a", "--body", "@verifier now", "--no-wake"]);
    let immediate =
        torcho_json(&s, &["group", "wait", &board, "--member", "verifier", "--since", "6", "--timeout", "1"]);
    assert_eq!(immediate["matched_seqs"], json!([7]));
    assert_eq!(immediate["messages"][0]["seq"], 7);
    assert_eq!(immediate["member_state"], "working");

    let mut cancelled = s
        .program(torcho_bin())
        .args(["--json", "group", "wait", &board, "--member", "verifier", "--since", "7", "--timeout", "30"])
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    wait_roster(&s, &board, "verifier", "waiting", Some(7));
    cancelled.kill().expect("kill waiting CLI");
    let _ = cancelled.wait();
    wait_roster(&s, &board, "verifier", "working", None);

    let missing = torcho_error(&s, &["group", "wait", &board, "--member", "ghost", "--timeout", "1"]);
    assert_eq!(missing["kind"], "member_not_found");
    torcho_json(&s, &["group", "state", &board, "writer-a", "killed"]);
    let killed = torcho_error(&s, &["group", "wait", &board, "--member", "writer-a", "--timeout", "1"]);
    assert_eq!(killed["kind"], "member_killed");

    let no_token =
        torcho_worker(&s, &["group", "wait", &board, "--member", "verifier", "--since", "7", "--timeout", "0.1"]);
    assert!(no_token.status.success(), "worker wait is allowed: {}", String::from_utf8_lossy(&no_token.stderr));
}

#[test]
fn monitor_is_read_only_unless_wake_and_wakes_only_one_target() {
    let s = session();
    let board = seed_group(&s, "team");
    let board_probe = seed_group(&s, "probe");
    let verifier_term = common::run(&s, &["cat"]);
    let coordinator_term = common::run(&s, &["cat"]);
    torcho_json(
        &s,
        &["group", "join", &board, "--name", "verifier", "--terminal", &verifier_term, "--state", "waiting"],
    );
    torcho_json(
        &s,
        &["group", "join", &board, "--name", "coordinator", "--terminal", &coordinator_term, "--state", "waiting"],
    );
    torcho_json(
        &s,
        &[
            "group",
            "send",
            &board,
            "--author",
            "coordinator",
            "--body",
            "@verifier the interface is frozen",
            "--no-wake",
        ],
    );
    let before = std::fs::read(s.root.join("state/herdr-core/test/orchestration/swarm.json")).unwrap();
    let verifier_before = read_text(&s, &verifier_term);
    let coordinator_before = read_text(&s, &coordinator_term);

    let read_only = torcho_json(&s, &["group", "monitor", &board]);
    assert_eq!(read_only["board_id"], board);
    assert_eq!(read_only["stalled"], true);
    assert_eq!(read_only["reason"], "unread_mention");
    assert_eq!(read_only["suggested_target"], "verifier");
    assert_eq!(read_only["head_seq"], 1);
    assert_eq!(read_only["waiting_members"][0]["name"], "verifier");
    assert_eq!(read_only["waiting_members"][0]["unread_seqs"], json!([1]));
    assert_eq!(read_only["waiting_members"][0]["unread_mentions"], true);
    assert!(read_only.get("nudge").is_none());
    assert!(torcho_worker(&s, &["group", "monitor", &board]).status.success());
    assert_eq!(std::fs::read(s.root.join("state/herdr-core/test/orchestration/swarm.json")).unwrap(), before);
    assert_eq!(read_text(&s, &verifier_term), verifier_before);
    assert_eq!(read_text(&s, &coordinator_term), coordinator_before);

    let out = torcho_worker(&s, &["group", "monitor", &board, "--wake"]);
    assert!(!out.status.success());
    let error: Value = serde_json::from_slice(&out.stderr).unwrap();
    assert_eq!(error["error"]["kind"], "role_denied");
    assert_eq!(std::fs::read(s.root.join("state/herdr-core/test/orchestration/swarm.json")).unwrap(), before);

    let nudged = torcho_json(&s, &["group", "monitor", &board, "--wake", "--worktree", "/wt"]);
    assert_eq!(nudged["stalled"], true);
    assert_eq!(nudged["reason"], "unread_mention");
    let nudge = &nudged["nudge"];
    assert_eq!(nudge["target"], "verifier");
    assert_eq!(nudge["anchor_seq"], 1);
    assert_eq!(nudge["persisted"], true);
    assert_eq!(nudge["needs_authority"], false);
    assert_eq!(nudge["message"]["seq"], 2);
    assert_eq!(nudge["message"]["author"], "swarm-monitor");
    assert_eq!(nudge["message"]["mentions"], json!(["verifier"]));
    let body = nudge["message"]["body"].as_str().unwrap();
    assert!(body.contains("@verifier"), "{body}");
    assert!(!body.contains("@all"), "{body}");
    assert_eq!(nudge["deliveries"].as_array().unwrap().len(), 1);
    assert_eq!(nudge["deliveries"][0]["member"], "verifier");
    assert_eq!(nudge["deliveries"][0]["status"], "delivered");
    assert_eq!(nudge["deliveries"][0]["explicit"], true);
    assert_eq!(stored_board(&stored_swarm(&s), "team")["messages"].as_array().unwrap().len(), 2);
    wait_until("only the target received the reminder", || {
        read_text(&s, &verifier_term)
            .contains(&format!("[swarm] board {board} #2 from swarm-monitor for @verifier"))
    });
    assert_eq!(read_text(&s, &coordinator_term), coordinator_before);

    torcho_json(&s, &["group", "state", &board, "verifier", "working"]);
    let healthy = torcho_json(&s, &["group", "monitor", &board, "--wake"]);
    assert_eq!(healthy["stalled"], false);
    assert_eq!(healthy["reason"], "active_members");
    assert!(healthy.get("nudge").is_none());
    assert_eq!(stored_board(&stored_swarm(&s), "team")["messages"].as_array().unwrap().len(), 2);

    torcho_json(&s, &["group", "state", &board, "verifier", "stopped"]);
    let idle = torcho_json(&s, &["group", "monitor", &board, "--idle-seconds", "0", "--wake", "--worktree", "/wt"]);
    assert_eq!(idle["stalled"], true, "{idle}");
    assert_eq!(idle["reason"], "idle_timeout");
    assert_eq!(idle["suggested_target"], "coordinator");
    assert_eq!(idle["nudge"]["target"], "coordinator");
    assert_eq!(idle["nudge"]["message"]["seq"], 3);
    assert_eq!(idle["nudge"]["deliveries"][0]["member"], "coordinator");
    assert_eq!(idle["nudge"]["deliveries"][0]["status"], "delivered");
    assert_eq!(stored_board(&stored_swarm(&s), "team")["messages"].as_array().unwrap().len(), 3);
    wait_until("idle reminder reaches only the suggested target", || {
        read_text(&s, &coordinator_term)
            .contains(&format!("[swarm] board {board} #3 from swarm-monitor for @coordinator"))
    });
    assert!(!read_text(&s, &verifier_term).contains("#3 from swarm-monitor"));

    let before_unknown = stored_swarm(&s);
    let unknown = torcho_error(&s, &["group", "monitor", "empty"]);
    assert_eq!(unknown["kind"], "not_found", "{unknown}");
    let unknown_wake = torcho_error(&s, &["group", "monitor", "empty", "--wake"]);
    assert_eq!(unknown_wake["kind"], "not_found", "{unknown_wake}");
    assert_eq!(stored_swarm(&s), before_unknown, "unknown board monitor must not create a Board");

    let finished = s.json(&["run", "--bg", "true"])["address"].as_str().unwrap().to_string();
    wait_until("short terminal finishes", || s.json(&["get", &finished])["state"] == "finished");
    torcho_json(&s, &["group", "join", &board_probe, "--name", "ghost", "--terminal", &finished]);
    let probed = torcho_json(&s, &["group", "roster", &board_probe, "--probe"]);
    assert_eq!(probed["probed"][0]["member"], "ghost");
    assert_eq!(probed["probed"][0]["status"], "stopped");
    assert_eq!(probed["probed"][0]["declared_state"], "working");
    assert_eq!(probed["members"][0]["state"], "working");
    let inspected = torcho_json(&s, &["group", "monitor", &board_probe, "--probe"]);
    assert_eq!(inspected["stopped_members"][0]["name"], "ghost");
    assert_eq!(inspected["stopped_members"][0]["observed"], "stopped");
    assert_eq!(torcho_json(&s, &["group", "roster", &board_probe])["members"][0]["state"], "working");
}

#[test]
fn concurrent_processes_join_and_post_are_serialized_by_the_core_writer() {
    let s = session();
    let board = seed_group(&s, "team");
    let children: Vec<_> = (0..6)
        .map(|index| {
            let name = format!("peer-{index}");
            s.program(torcho_bin())
                .args(["--json", "group", "join", &board, "--name", &name])
                .stdout(Stdio::piped())
                .stderr(Stdio::piped())
                .spawn()
                .unwrap()
        })
        .collect();
    for child in children {
        let out = child.wait_with_output().unwrap();
        assert!(out.status.success(), "{}", String::from_utf8_lossy(&out.stderr));
    }
    let roster = torcho_json(&s, &["group", "roster", &board]);
    let mut names: Vec<&str> =
        roster["members"].as_array().unwrap().iter().map(|member| member["name"].as_str().unwrap()).collect();
    names.sort();
    assert_eq!(names, vec!["peer-0", "peer-1", "peer-2", "peer-3", "peer-4", "peer-5"]);

    torcho_json(&s, &["group", "join", &board, "--name", "writer"]);
    let children: Vec<_> = (0..8)
        .map(|index| {
            let body = format!("message {index}");
            s.program(torcho_bin())
                .args(["--json", "group", "send", &board, "--author", "writer", "--body", &body, "--no-wake"])
                .stdout(Stdio::piped())
                .stderr(Stdio::piped())
                .spawn()
                .unwrap()
        })
        .collect();
    let mut seqs = Vec::new();
    for child in children {
        let out = child.wait_with_output().unwrap();
        assert!(out.status.success(), "{}", String::from_utf8_lossy(&out.stderr));
        let value: Value = serde_json::from_slice(&out.stdout).unwrap();
        seqs.push(value["message"]["seq"].as_u64().unwrap());
    }
    seqs.sort();
    assert_eq!(seqs, (1..=8).collect::<Vec<_>>());
    let stored = stored_swarm(&s);
    let messages = stored_board(&stored, "team")["messages"].as_array().unwrap();
    assert_eq!(messages.len(), 8);
    let mut stored_seqs: Vec<u64> = messages.iter().map(|message| message["seq"].as_u64().unwrap()).collect();
    stored_seqs.sort();
    assert_eq!(stored_seqs, (1..=8).collect::<Vec<_>>());
}

#[test]
fn wait_observes_only_commits_and_retry_commit_cannot_be_lost() {
    let s = session();
    let board_durable = seed_group(&s, "durable");
    let terminal = common::run(&s, &["cat"]);
    torcho_json(&s, &["group", "join", &board_durable, "--name", "reader", "--terminal", &terminal]);
    let mut waiting = s
        .program(torcho_bin())
        .args(["--json", "group", "wait", &board_durable, "--member", "reader", "--timeout", "10"])
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    wait_roster(&s, &board_durable, "reader", "waiting", Some(0));
    let path = s.root.join("state/herdr-core/test/orchestration/swarm.json");
    wait_until("wait cursor is committed", || stored_board(&stored_swarm(&s), "durable")["members"][0]["wait_cursor"] == 0);
    std::fs::rename(&path, path.with_extension("before")).unwrap();
    std::fs::create_dir(&path).unwrap();
    let failed = torcho_error(&s, &["group", "send", &board_durable, "--author", "writer", "--body", "@reader durable"]);
    assert_eq!(failed["kind"], "unavailable");
    std::thread::sleep(Duration::from_millis(100));
    assert!(waiting.try_wait().unwrap().is_none(), "an uncommitted post must not release the waiter");
    assert!(!read_text(&s, &terminal).contains("[swarm]"), "a failed post must not send a notice");
    std::fs::remove_dir(&path).unwrap();
    let output = waiting.wait_with_output().unwrap();
    assert!(output.status.success(), "{}", String::from_utf8_lossy(&output.stderr));
    let result: Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(result["matched_seqs"], json!([1]));
    assert_eq!(stored_board(&stored_swarm(&s), "durable")["messages"][0]["body"], "@reader durable");
    assert!(!read_text(&s, &terminal).contains("[swarm]"), "retrying storage must not retry terminal delivery");
}

#[test]
fn group_metadata_and_joined_seq_enforce_pre_join_history_denial() {
    let s = session();
    let board_meta = seed_group(&s, "meta");
    let missing_owner = torcho_error(&s, &["group", "join", &board_meta, "--name", "lead", "--title", "Item 128"]);
    assert_eq!(missing_owner["kind"], "invalid_binding");
    let missing_title = torcho_error(&s, &["group", "join", &board_meta, "--name", "lead", "--owner-agent-uuid", "owner-1"]);
    assert_eq!(missing_title["kind"], "invalid_binding");

    let created = torcho_json(&s, &["group", "join", &board_meta, "--name", "lead"]);
    assert_eq!(created["member"]["joined_seq"], 0);
    let stored = stored_swarm(&s);
    let board_meta_record = stored_board(&stored, "meta");
    assert_eq!(board_meta_record["group_uuid"], "meta");
    assert_eq!(board_meta_record["owner_agent_uuid"], "owner");
    assert_eq!(board_meta_record["group_state"], "active");

    for seq in 1..=3 {
        torcho_json(&s, &["group", "send", &board_meta, "--author", "lead", "--body", &format!("pre-{seq}"), "--no-wake"]);
    }

    let newcomer = torcho_json(&s, &["group", "join", &board_meta, "--name", "newcomer"]);
    assert_eq!(newcomer["member"]["joined_seq"], 3);

    let denied = torcho_error(&s, &["group", "wait", &board_meta, "--member", "newcomer", "--since", "1", "--all-messages"]);
    assert_eq!(denied["kind"], "historical_read_denied");

    let mut conn = s.connect();
    let granted = conn.call(
        10,
        "swarm.wait",
        json!({
            "board_id": board_meta.as_str(),
            "member": "newcomer",
            "since": 0,
            "all_messages": true,
            "timeout": 1.0,
            "historical_read_grant": true,
            "coordinator_token": common::orchestration::COORDINATOR,
        }),
    );
    assert_eq!(granted["result"]["matched_seqs"], json!([1, 2, 3]));
    assert_eq!(granted["result"]["messages"].as_array().unwrap().len(), 3);

    torcho_json(&s, &["group", "send", &board_meta, "--author", "lead", "--body", "post-4", "--no-wake"]);
    let visible =
        torcho_json(&s, &["group", "wait", &board_meta, "--member", "newcomer", "--all-messages", "--timeout", "1"]);
    assert_eq!(visible["matched_seqs"], json!([4]));
    assert_eq!(visible["messages"].as_array().unwrap().len(), 1);
    assert_eq!(visible["messages"][0]["body"], "post-4");
}

#[test]
fn group_create_is_the_only_board_creation_entry_point() {
    let s = session();
    let board = seed_group(&s, "team");
    let before = stored_swarm(&s);
    let implicit_join = torcho_error(
        &s,
        &["group", "join", &board, "--name", "writer", "--owner-agent-uuid", "owner", "--title", "Implicit"],
    );
    assert_eq!(implicit_join["kind"], "invalid_binding", "{implicit_join}");
    let unknown_post =
        torcho_error(&s, &["group", "send", "unknown-board", "--author", "writer", "--body", "hello"]);
    assert_eq!(unknown_post["kind"], "not_found", "{unknown_post}");
    assert_eq!(stored_swarm(&s), before, "refused join and post must not create or mutate a Board");

    let again =
        torcho_json(&s, &["group", "create", "--group", "team", "--mode", "hierarchical", "--owner", "owner"]);
    assert_eq!(again["group"]["board_id"], board);
    let empty = torcho_json(&s, &["group", "monitor", &board]);
    assert_eq!(empty["board_id"], board);
    assert_eq!(empty["reason"], "empty_roster");
    assert_eq!(empty["head_seq"], 0);
    let stored = stored_swarm(&s);
    assert_eq!(stored["boards"].as_object().unwrap().len(), 1);
    assert_eq!(stored_board(&stored, "team")["group_uuid"], "team");
    assert_eq!(stored["boards"][board.as_str()]["board_id"], board);
}

#[test]
fn monitor_revive_nudge_and_cadence_are_coordinator_gated() {
    let s = session();
    let board = seed_group(&s, "team");
    let worker_term = common::run(&s, &["cat"]);
    let dead_term = common::run(&s, &["cat"]);
    torcho_json(
        &s,
        &["group", "join", &board, "--name", "worker", "--terminal", &worker_term, "--state", "stopped"],
    );
    torcho_json(&s, &["group", "join", &board, "--name", "dead", "--terminal", &dead_term]);
    torcho_json(&s, &["group", "join", &board, "--name", "writer", "--state", "waiting"]);
    torcho_json(&s, &["group", "state", &board, "dead", "killed"]);
    torcho_json(
        &s,
        &["group", "send", &board, "--author", "writer", "--body", "@worker @dead please resume", "--no-wake"],
    );

    for flag in ["--revive", "--nudge", "--cadence"] {
        let out = torcho_worker(&s, &["group", "monitor", &board, flag]);
        assert!(!out.status.success(), "{flag} must require coordinator credentials");
        let error: Value = serde_json::from_slice(&out.stderr).unwrap();
        assert_eq!(error["error"]["kind"], "role_denied", "{flag}: {error}");
    }

    for (flag, field) in [
        ("--quiet-ms", "quiet_ms"),
        ("--repeat-ms", "repeat_ms"),
        ("--max-alerts", "max_alerts"),
    ] {
        let error = torcho_error(&s, &["group", "monitor", &board, "--cadence", flag, "0"]);
        assert_eq!(error["kind"], "invalid_params", "{field}: {error}");
        assert!(error["message"].as_str().unwrap().contains(field), "{field}: {error}");
    }

    let revived = torcho_json(&s, &["group", "monitor", &board, "--revive"]);
    let revive = &revived["revives"][0];
    assert_eq!(revive["member"], "worker");
    assert_eq!(revive["wake_seq"], 1);
    assert_eq!(revive["unread_seqs"], json!([1]));
    assert_eq!(revive["state_after"], "working");
    assert_eq!(revive["deliveries"][0]["status"], "delivered");
    assert_eq!(revived["revives"].as_array().unwrap().len(), 1);
    let stored = stored_swarm(&s);
    let stored_team = stored_board(&stored, "team");
    let member_state = |name: &str| {
        stored_team["members"].as_array().unwrap().iter().find(|m| m["name"] == name).unwrap()["state"].clone()
    };
    assert_eq!(member_state("worker"), "working");
    assert_eq!(stored_team["revives"][0]["member"], "worker");
    assert_eq!(stored_team["revives"][0]["state_after"], "working");
    assert_eq!(member_state("dead"), "killed");
    wait_until("revive notice reaches the worker terminal", || {
        read_text(&s, &worker_term).contains(&format!("[swarm] board {board} #1 from writer for @worker"))
    });

    torcho_json(&s, &["group", "state", &board, "worker", "stopped"]);
    let nudged = torcho_json(&s, &["group", "monitor", &board, "--nudge"]);
    let turn_nudge = &nudged["turn_nudges"][0];
    assert_eq!(turn_nudge["member"], "worker");
    assert_eq!(turn_nudge["wake_seq"], 1);
    assert_eq!(turn_nudge["deliveries"][0]["status"], "delivered");
    let again = torcho_json(&s, &["group", "monitor", &board, "--nudge"]);
    assert!(again["turn_nudges"].as_array().is_none_or(Vec::is_empty));
    assert_eq!(stored_board(&stored_swarm(&s), "team")["nudges"].as_array().unwrap().len(), 1);

    torcho_json(&s, &["group", "state", &board, "worker", "waiting"]);
    let cadence = torcho_json(&s, &["group", "monitor", &board, "--cadence"]);
    assert!(cadence["cadence"]["quiet_since_ms"].is_u64());
    assert_eq!(cadence["cadence"]["alert_count"], 0);
    assert!(cadence["cadence"]["last_alert_ms"].is_null());
    let stored_cadence = stored_board(&stored_swarm(&s), "team")["monitor_cadence"].clone();
    assert_eq!(stored_cadence["quiet_since_ms"], cadence["cadence"]["quiet_since_ms"]);

    let read_only = torcho_json(&s, &["group", "monitor", &board]);
    assert!(read_only.get("cadence").is_none());
    assert_eq!(stored_board(&stored_swarm(&s), "team")["monitor_cadence"], stored_cadence);
}

#[test]
fn monitor_cadence_alerts_at_most_three_times_and_clears_on_work() {
    let s = session();
    let board = seed_group(&s, "team");
    let worker_term = common::run(&s, &["cat"]);
    torcho_json(
        &s,
        &["group", "join", &board, "--name", "worker", "--terminal", &worker_term, "--state", "waiting"],
    );
    torcho_json(
        &s,
        &["group", "join", &board, "--name", "writer", "--state", "waiting"],
    );
    torcho_json(&s, &["group", "send", &board, "--author", "writer", "--body", "@worker stalled", "--no-wake"]);

    let first = torcho_json(&s, &["group", "monitor", &board, "--cadence", "--quiet-ms", "1", "--repeat-ms", "1"]);
    assert!(first["cadence"]["quiet_since_ms"].is_u64(), "{}", first["cadence"]);
    assert!(first["cadence"]["alert_count"].as_u64().unwrap() <= 1, "{}", first["cadence"]);

    let mut alerts = first["cadence"]["alert_count"].as_u64().unwrap();
    for _ in 0..5 {
        std::thread::sleep(Duration::from_millis(5));
        let result = torcho_json(&s, &["group", "monitor", &board, "--cadence", "--quiet-ms", "1", "--repeat-ms", "1"]);
        alerts = result["cadence"]["alert_count"].as_u64().unwrap();
    }
    assert_eq!(alerts, 3);
    assert_eq!(stored_board(&stored_swarm(&s), "team")["monitor_cadence"]["alert_count"], 3);

    torcho_json(&s, &["group", "state", &board, "worker", "working"]);
    let cleared = torcho_json(&s, &["group", "monitor", &board, "--cadence"]);
    assert!(cleared["cadence"]["quiet_since_ms"].is_null());
    assert_eq!(cleared["cadence"]["alert_count"], 0);
}

#[test]
fn monitor_revive_failure_keeps_stopped_state_and_rate_limits_retries() {
    let s = session();
    let board = seed_group(&s, "team");
    let finished = s.json(&["run", "--bg", "true"])["address"].as_str().unwrap().to_string();
    wait_until("short terminal finishes", || s.json(&["get", &finished])["state"] == "finished");
    torcho_json(
        &s,
        &["group", "join", &board, "--name", "worker", "--terminal", &finished, "--state", "stopped"],
    );
    torcho_json(&s, &["group", "join", &board, "--name", "writer"]);
    torcho_json(&s, &["group", "send", &board, "--author", "writer", "--body", "@worker resume", "--no-wake"]);

    let failed = torcho_json(&s, &["group", "monitor", &board, "--revive"]);
    let revive = &failed["revives"][0];
    assert_eq!(revive["member"], "worker");
    assert_eq!(revive["state_after"], "stopped");
    assert_eq!(revive["deliveries"][0]["status"], "undelivered");
    assert_eq!(revive["deliveries"][0]["reason"], "terminal_stopped");
    let stored = stored_swarm(&s);
    let board_record = stored_board(&stored, "team");
    assert_eq!(board_record["revives"][0]["status"], "undelivered");
    assert_eq!(board_record["revives"][0]["state_after"], "stopped");
    assert_eq!(
        board_record["members"].as_array().unwrap().iter().find(|m| m["name"] == "worker").unwrap()["state"],
        "stopped"
    );

    let retry = torcho_json(&s, &["group", "monitor", &board, "--revive"]);
    assert!(retry["revives"].as_array().is_none_or(Vec::is_empty), "revive is rate-limited: {retry}");
}

#[test]
fn swarm_roster_requires_gate_and_bound_run_verifies_identity_and_historical_grant() {
    let s = common::orchestration::session_stopped();
    common::orchestration::seed(&s, "executing", &[]);
    s.json(&["server", "stop"]);
    wait_until("core stops before patching bound run", || !s.connect_ok());

    let core_path = s.root.join("state/herdr-core/test/orchestration/core-state.json");
    let mut doc: Value = serde_json::from_slice(&std::fs::read(&core_path).unwrap()).unwrap();
    doc["agents"]["owner"] = json!({
        "agent_uuid": "owner",
        "handle": "owner",
        "display_name": "owner",
        "revision": 0,
        "state": "ready",
        "window_mode": "visible",
    });
    doc["runs"]["run1"]["role"] = json!("worker");
    doc["runs"]["run1"]["work_role"] = json!("executor");
    std::fs::write(&core_path, serde_json::to_vec_pretty(&doc).unwrap()).unwrap();
    start(&s);

    let board = torcho_json(&s, &["group", "create", "--group", "auth", "--mode", "hierarchical", "--owner", "owner"])
        ["group"]["board_id"]
        .as_str()
        .unwrap()
        .to_string();
    torcho_json(&s, &["group", "join", &board, "--name", "lead", "--terminal", "t-lead"]);
    torcho_json(&s, &["group", "send", &board, "--author", "lead", "--body", "pre-join-secret", "--no-wake"]);
    torcho_json(&s, &["group", "join", &board, "--name", "worker", "--terminal", "t1"]);

    let mut conn = s.connect();
    let roster_denied = conn.call(1, "swarm.roster", json!({"board_id": board}));
    assert_eq!(roster_denied["error"]["data"]["kind"], "role_denied", "{roster_denied}");
    let roster_ok = conn.call(
        2,
        "swarm.roster",
        json!({"board_id": board, "coordinator_token": common::orchestration::COORDINATOR}),
    );
    assert_eq!(roster_ok["result"]["members"].as_array().unwrap().len(), 2, "{roster_ok}");

    let grant_swarm = conn.call(
        3,
        "authority.issue",
        json!({
            "coordinator_token": common::orchestration::COORDINATOR,
            "child": {
                "grant_id": "g-swarm-worker",
                "parent_grant_id": null,
                "issuer": {"kind": "human", "id": "owner"},
                "grantee": {"kind": "agent", "id": "agent-run1"},
                "domain": "scoped_grant",
                "rules": [
                    {"action": "operation:swarm_post", "scope": "*", "tier": "allow"},
                    {"action": "operation:swarm_wait", "scope": "*", "tier": "allow"}
                ],
                "expires_at_ms": u64::MAX / 8,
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
    assert!(grant_swarm.get("error").is_none(), "{grant_swarm}");

    let bound_roster = conn.call(
        4,
        "swarm.roster",
        json!({
            "board_id": board,
            "run_capability": common::orchestration::TOKEN,
            "run_generation": 1
        }),
    );
    assert_eq!(bound_roster["result"]["members"].as_array().unwrap().len(), 2, "{bound_roster}");

    let spoof_post = conn.call(
        5,
        "swarm.post",
        json!({
            "board_id": board,
            "author": "lead",
            "body": "spoofed",
            "no_wake": true,
            "run_capability": common::orchestration::TOKEN,
            "run_generation": 1
        }),
    );
    assert_eq!(spoof_post["error"]["data"]["kind"], "permission_denied", "{spoof_post}");

    let own_post = conn.call(
        6,
        "swarm.post",
        json!({
            "board_id": board,
            "author": "worker",
            "body": "authentic",
            "no_wake": true,
            "run_capability": common::orchestration::TOKEN,
            "run_generation": 1
        }),
    );
    assert_eq!(own_post["result"]["message"]["author"], "worker", "{own_post}");

    let spoof_wait = conn.call(
        7,
        "swarm.wait",
        json!({
            "board_id": board,
            "member": "lead",
            "since": 0,
            "all_messages": true,
            "timeout": 0.2,
            "run_capability": common::orchestration::TOKEN,
            "run_generation": 1
        }),
    );
    assert_eq!(spoof_wait["error"]["data"]["kind"], "permission_denied", "{spoof_wait}");

    let denied_hist = conn.call(
        8,
        "swarm.wait",
        json!({
            "board_id": board,
            "member": "worker",
            "since": 0,
            "all_messages": true,
            "timeout": 0.2,
            "historical_read_grant": true,
            "run_capability": common::orchestration::TOKEN,
            "run_generation": 1
        }),
    );
    assert_eq!(denied_hist["error"]["data"]["kind"], "historical_read_denied", "{denied_hist}");

    let grant_hist = conn.call(
        9,
        "authority.issue",
        json!({
            "coordinator_token": common::orchestration::COORDINATOR,
            "child": {
                "grant_id": "g-swarm-hist",
                "parent_grant_id": null,
                "issuer": {"kind": "human", "id": "owner"},
                "grantee": {"kind": "agent", "id": "agent-run1"},
                "domain": "scoped_grant",
                "rules": [
                    {"action": "swarm:historical_read", "scope": board, "tier": "allow"}
                ],
                "expires_at_ms": u64::MAX / 8,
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
    assert!(grant_hist.get("error").is_none(), "{grant_hist}");

    let allowed_hist = conn.call(
        10,
        "swarm.wait",
        json!({
            "board_id": board,
            "member": "worker",
            "since": 0,
            "all_messages": true,
            "timeout": 0.2,
            "historical_read_grant": true,
            "run_capability": common::orchestration::TOKEN,
            "run_generation": 1
        }),
    );
    assert_eq!(allowed_hist["result"]["messages"][0]["body"], "pre-join-secret", "{allowed_hist}");
}
