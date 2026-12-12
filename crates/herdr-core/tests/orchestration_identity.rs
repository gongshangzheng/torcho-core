#![cfg(unix)]

mod common;

use common::Session;
use serde_json::{Value, json};

const COORDINATOR: &str = "112233445566778899aabbccddeeff00112233445566778899aabbccddeeff00";

fn session() -> Session {
    let mut s = Session::new();
    s.env.push(("SSH_CONNECTION".into(), "test-direct".into()));
    s.env.push(("HC_ORCH_COORDINATOR_TOKEN".into(), COORDINATOR.into()));
    common::orchestration::start(&s);
    std::fs::write(s.root.join("state/herdr-core/test/orchestration/.recovery-barrier.json"), "{}").unwrap();
    s
}

#[test]
fn self_reported_identity_cannot_clear_the_barrier() {
    let s = session();
    for credentials in [
        json!({"role": "coordinator"}),
        json!({"caller": "t1", "role": "coordinator"}),
        json!({"coordinator_token": "ff".repeat(32)}),
    ] {
        let mut p = credentials;
        p["reason"] = json!("authorization regression");
        let reply = s.connect().call(1, "lease.clear_barrier", p);
        assert_eq!(reply["error"]["data"]["kind"], "role_denied", "{reply}");
    }
    let reply = s.connect().call(
        2,
        "lease.clear_barrier",
        json!({
            "reason": "authorized regression", "coordinator_token": COORDINATOR,
        }),
    );
    assert!(reply.get("result").is_some(), "{reply}");
}

#[test]
fn terminal_and_exec_filter_inherited_and_explicit_coordinator_credentials() {
    let s = session();
    for extra in [json!({}), json!({"HC_ORCH_COORDINATOR_TOKEN": "explicit-secret"})] {
        let reply = s.connect().call(
            1,
            "machine.exec",
            json!({
                "line": "printf '%s' \"${HC_ORCH_COORDINATOR_TOKEN-unset}\"", "env": extra,
            }),
        );
        assert_eq!(reply["result"]["stdout"], "dW5zZXQ=", "{reply}");
        let file = s.root.join("terminal-environment");
        let reply = s.connect().call(2, "terminal.run", json!({
            "argv": ["sh", "-c", format!("printf '%s' \"${{HC_ORCH_COORDINATOR_TOKEN-unset}}\" > '{}'", file.display())],
            "env": extra, "wait": true,
        }));
        assert!(reply.get("result").is_some(), "{reply}");
        assert_eq!(std::fs::read_to_string(&file).unwrap(), "unset");
    }
    let torcho = std::path::Path::new(common::BIN).with_file_name("torcho");
    let out = s.program(torcho).args(["doctor", "--clear-barrier", "CLI credential regression"]).output().unwrap();
    assert!(out.status.success(), "{}", String::from_utf8_lossy(&out.stderr));
}

#[test]
fn report_capabilities_are_target_bound_and_survive_exit_and_verification() {
    use common::orchestration::{TOKEN, seed, stored};
    for state in ["settled", "verified", "reaped", "terminated"] {
        let s = common::orchestration::session();
        seed(&s, state, &[]);
        let before = stored(&s);
        let foreign = s.connect().call(10, "run.report", json!({"run_id":"other", "status":"preserved", "location":"foreign", "capability_token":TOKEN, "generation":1}));
        assert!(foreign.get("error").is_some(), "{foreign}");
        assert_eq!(stored(&s), before);
        for credentials in [
            json!({"caller":"t1", "role":"coordinator"}),
            json!({"capability_token":"ff".repeat(32), "generation":1, "caller":"t1"}),
            json!({"capability_token":TOKEN, "generation":2}),
        ] {
            let mut p = credentials;
            p["run_id"] = json!("run1");
            p["status"] = json!("preserved");
            p["location"] = json!("unauthorized");
            let reply = s.connect().call(1, "run.report", p);
            assert!(reply.get("error").is_some(), "{reply}");
            assert_eq!(stored(&s), before);
        }
        let report = json!({"run_id":"run1", "status":"preserved", "location":"captured",
            "capability_token":TOKEN, "generation":1});
        let reply = s.connect().call(2, "run.report", report.clone());
        if state == "reaped" || state == "terminated" {
            assert_eq!(reply["error"]["data"]["kind"], "report_not_disposed", "{reply}");
            assert_eq!(stored(&s), before);
            continue;
        }
        assert_eq!(reply["result"]["report_location"], "captured", "{reply}");
        let refused = s.connect().call(
            3,
            "lease.clear_barrier",
            json!({
                "reason":"run token cannot coordinate", "capability_token":TOKEN, "generation":1, "caller":"t1",
            }),
        );
        assert_eq!(refused["error"]["data"]["kind"], "role_denied", "{refused}");
        let released = s.connect().call(
            4,
            "lease.release",
            json!({"lease_id":"lease1", "capability_token":TOKEN, "generation":1}),
        );
        assert!(released.get("result").is_some(), "{released}");
        let before = stored(&s);
        let refused = s.connect().call(5, "run.report", report);
        assert_eq!(refused["error"]["data"]["kind"], "role_denied", "{refused}");
        assert_eq!(stored(&s), before);
        let coordinator = s.connect().call(
            6,
            "run.report",
            json!({"run_id":"run1", "status":"preserved",
            "location":"coordinator capture", "coordinator_token":COORDINATOR}),
        );
        assert_eq!(coordinator["result"]["report_location"], "coordinator capture", "{coordinator}");
    }
}

#[test]
fn old_audit_lines_remain_readable() {
    use herdr_core::orchestration::audit::AuditEvent;
    for line in [
        json!({"event":"attempt", "operation_id":"op", "lease_id":"l", "workspace_id":"w", "action":"release", "ms":1}),
        json!({"event":"result", "operation_id":"op", "lease_id":"l", "ms":2, "ok":true}),
    ] {
        let event: AuditEvent = serde_json::from_value(line).unwrap();
        let value: Value = serde_json::to_value(event).unwrap();
        assert_eq!(value["discretionary"], false);
        assert!(value["reason"].is_null());
    }
}
