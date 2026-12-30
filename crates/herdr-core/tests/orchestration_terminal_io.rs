#![cfg(unix)]

mod common;

use common::framed::Viewer;
use common::orchestration::{
    COORDINATOR, LEAF_ID, attach_tspec_bin, delegate_call, scratch_repo_with_tspec, session_stopped, start,
    torcho_bin,
};
use herdr_core::wire;
use serde_json::{Value, json};
use std::io::{BufRead, ErrorKind, Read, Write};
use std::time::Duration;

const PROGRAM: &str = r#"
    r() { printf '\033]7501;%s\033\\' "$1"; }
    echo old-history-marker
    i=0; while [ "$i" -lt 200 ]; do echo "row-$i"; i=$((i+1)); done
    echo ready-for-input
    r state=blocked:kind=permission
    while IFS= read -r line; do
        r state=working
        echo "received:$line"
        r state=done
        if [ "$line" = draft ]; then r state=blocked:kind=permission; else r state=idle; fi
    done
"#;

#[test]
fn run_terminal_io_uses_the_original_live_terminal_and_requires_send_authority() {
    let mut s = session_stopped();
    s.env.push(("HC_DRAFT_MS".into(), "10000".into()));
    s.env.push(("HC_QUIET_MS".into(), "300".into()));
    assert!(attach_tspec_bin(&mut s).is_some());
    start(&s);
    let repo = scratch_repo_with_tspec(&s.root);
    let mut conn = s.connect();
    conn.writer.set_read_timeout(Some(Duration::from_secs(60))).unwrap();
    let reply = delegate_call(
        &mut conn,
        1,
        json!({
            "checkout": repo, "change": "demo", "leaf_id": LEAF_ID,
            "coordinator_token": COORDINATOR, "accept": ["true"], "program": ["sh", "-c", PROGRAM],
        }),
    );
    let run_id = reply["result"]["run"]["run_id"].as_str().unwrap_or_else(|| panic!("{reply}"));
    let terminal = reply["result"]["terminal"].as_str().unwrap();
    common::wait_until("worker reports blocked", || common::get(&s, terminal)["status"]["state"] == "blocked");

    let call = |conn: &mut common::Conn, method, params| conn.call(2, method, params);
    let torcho = |args: &[&str]| -> Value {
        let output = s.program(torcho_bin()).args(args).output().unwrap();
        assert!(output.status.success(), "torcho {args:?}: {output:?}");
        serde_json::from_slice(&output.stdout).unwrap()
    };
    let unauth_out = s.program(torcho_bin()).env_remove("TORCHO_COORDINATOR_TOKEN").args(["read", run_id]).output().unwrap();
    assert!(unauth_out.status.success(), "torcho read without token: {unauth_out:?}");
    let unauth: Value = serde_json::from_slice(&unauth_out.stdout).unwrap();
    assert_eq!(unauth["id"], run_id, "{unauth}");
    assert_eq!(unauth["ok"], false, "{unauth}");
    assert!(unauth.get("text").is_none(), "{unauth}");
    assert_eq!(unauth["error"]["kind"], "permission_denied", "{unauth}");

    let batch_read = torcho(&["read", run_id, "--lines", "all"]);
    assert_eq!(batch_read["id"], run_id, "{batch_read}");
    assert_eq!(batch_read["ok"], true, "{batch_read}");
    assert!(batch_read["text"].as_str().unwrap().contains("ready-for-input"), "{batch_read}");

    let screen = call(&mut conn, "run.read", json!({"run_id": run_id, "lines": 0}))["result"].clone();
    assert_eq!(screen["how"], "screen", "{screen}");
    let text = screen["text"].as_str().unwrap();
    assert!(text.contains("ready-for-input") && !text.contains("old-history-marker"), "{screen}");
    let history = call(&mut conn, "run.read", json!({"run_id": run_id, "attempt": 1, "lines": 250}))["result"].clone();
    assert_eq!(history["how"], "history", "{history}");
    assert!(history["text"].as_str().unwrap().contains("old-history-marker"), "{history}");
    let mut peer = s.connect();
    let hello = call(
        &mut peer,
        "hello",
        json!({"framed": true, "core": {"id": "other-core", "name": "other-core"}, "features": herdr_core::api::FEATURES}),
    );
    assert_eq!(hello["result"]["framed"], true, "{hello}");
    for (method, params) in [
        ("run.read", json!({"run_id": run_id})),
        ("run.send", json!({"run_id": run_id, "text": "peer-send", "force": true, "coordinator_token": COORDINATOR})),
    ] {
        let request = json!({"jsonrpc": "2.0", "id": 2, "method": method, "params": params});
        peer.writer.write_all(&wire::encode(0, wire::DATA, request.to_string().as_bytes())).unwrap();
        let mut header = [0; wire::HEADER];
        peer.reader.read_exact(&mut header).unwrap();
        let (channel, kind, len) = wire::decode_header(&header).unwrap();
        assert_eq!((channel, kind), (0, wire::DATA));
        let mut payload = vec![0; len];
        peer.reader.read_exact(&mut payload).unwrap();
        let reply: Value = serde_json::from_slice(&payload).unwrap();
        assert_eq!(reply["error"]["data"]["kind"], "denied", "{reply}");
    }
    let denied =
        call(&mut conn, "run.send", json!({"run_id": run_id, "text": "denied", "force": true, "caller": terminal}));
    assert_eq!(denied["error"]["data"]["kind"], "role_denied", "{denied}");
    let blocked =
        call(&mut conn, "run.send", json!({"run_id": run_id, "text": "refused", "coordinator_token": COORDINATOR}));
    assert_eq!(blocked["error"]["data"]["kind"], "blocked", "{blocked}");

    let mut person = Viewer::attach(&s, terminal, 80, 24, json!({}));
    person.typed(b"draft");
    common::wait_until("draft echoed", || common::text(&s, terminal).contains("draft"));
    person.conn.send(
        0,
        wire::DATA,
        &serde_json::to_vec(&json!({
            "jsonrpc": "2.0", "id": 42, "method": "run.send",
            "params": {"run_id": run_id, "text": "cancelled", "force": true, "coordinator_token": COORDINATOR},
        }))
        .unwrap(),
    );
    person.conn.send(0, wire::DATA, br#"{"jsonrpc":"2.0","method":"$/cancelRequest","params":{"id":42}}"#);
    loop {
        let (channel, kind, payload) = person.conn.read(Duration::from_secs(5)).expect("cancelled send reply");
        if channel == 0 && kind == wire::DATA {
            let reply: Value = serde_json::from_slice(&payload).unwrap();
            if reply["id"] == 42 {
                assert_eq!(reply["error"]["data"]["kind"], "cancelled", "{reply}");
                break;
            }
        }
    }
    person.typed(b"\r");
    common::wait_until("human submits the unmodified draft", || {
        let text = common::text(&s, terminal);
        text.contains("received:draft") && !text.contains("cancelled")
    });
    common::wait_until("worker restores blocked status", || common::get(&s, terminal)["status"]["state"] == "blocked");
    let forced = torcho(&["child", "send", run_id, "answer", "--force"]);
    assert_eq!(forced["status"], "blocked", "{forced}");
    common::wait_until("worker reports idle", || common::get(&s, terminal)["status"]["state"] == "idle");
    let conditional = call(
        &mut conn,
        "run.send",
        json!({"run_id": run_id, "text": "wrong-state", "if": "working", "coordinator_token": COORDINATOR}),
    );
    assert_eq!(conditional["error"]["data"]["kind"], "status_mismatch", "{conditional}");
    let sent = torcho(&["child", "send", run_id, "hello", "--if", "idle", "--wait", "--timeout", "5"]);
    assert_eq!(sent["started"], true, "{sent}");
    assert_eq!(sent["wait"]["ended"], true, "{sent}");
    assert!(common::text(&s, terminal).contains("received:hello"));
    s.json(&["send", terminal, "from-hc"]);
    common::wait_until("ordinary hc terminal send", || common::text(&s, terminal).contains("received:from-hc"));

    let other_attempt = call(&mut conn, "run.read", json!({"run_id": run_id, "attempt": 2}));
    assert_eq!(other_attempt["error"]["data"]["kind"], "not_found", "{other_attempt}");
    person.typed(b"second-draft");
    common::wait_until("second draft echoed", || common::text(&s, terminal).contains("second-draft"));
    let mut queued = s.connect();
    let request = json!({
        "jsonrpc": "2.0", "id": 43, "method": "run.send",
        "params": {"run_id": run_id, "text": "echo queued", "coordinator_token": COORDINATOR},
    });
    writeln!(queued.writer, "{request}").unwrap();
    queued.writer.set_read_timeout(Some(Duration::from_millis(250))).unwrap();
    let mut line = String::new();
    let pending = queued.reader.read_line(&mut line).expect_err("send returned while the draft was pending");
    assert!(matches!(pending.kind(), ErrorKind::WouldBlock | ErrorKind::TimedOut), "{pending}");
    queued.writer.set_read_timeout(Some(Duration::from_secs(10))).unwrap();
    let pid = common::get(&s, terminal)["pid"].as_u64().unwrap() as i32;
    assert_eq!(unsafe { libc::kill(pid, libc::SIGKILL) }, 0);
    let reply = common::next_event(&mut queued, |reply| reply["id"] == 43);
    assert!(matches!(reply["error"]["data"]["kind"].as_str(), Some("run_not_executing" | "binding_lost")), "{reply}");
    common::wait_until("kept terminal starts a replacement", || {
        common::get(&s, terminal)["pid"].as_u64().is_some_and(|replacement| replacement != pid as u64)
    });
    for (method, params) in [
        ("run.read", json!({"run_id": run_id})),
        ("run.send", json!({"run_id": run_id, "text": "echo stale", "force": true, "coordinator_token": COORDINATOR})),
    ] {
        let stale = call(&mut conn, method, params);
        assert!(
            matches!(stale["error"]["data"]["kind"].as_str(), Some("run_not_executing" | "binding_lost")),
            "{stale}"
        );
    }
}
