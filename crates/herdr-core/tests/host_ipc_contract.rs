#[cfg(unix)]
mod common;

use herdr_core::orchestration::host_ipc::{
    AgentTarget, HostContract, HostEndpoint, RoleSwitchReceipt, RoleSwitchRequest, Target, Transport,
};
use serde_json::json;

#[test]
fn host_request_accepts_one_nonblank_target_and_rejects_untrusted_fields() {
    let request: RoleSwitchRequest = serde_json::from_value(json!({
        "target": {"agent": "agent-handle"}, "role_name": "Verifier"
    }))
    .unwrap();
    assert_eq!(request.target, Target::Agent(AgentTarget { agent: "agent-handle".into() }));
    for request in [
        json!({"target": {"terminal": "t1", "agent": "a"}, "role_name": "Verifier"}),
        json!({"target": {"terminal": "t1"}, "role_name": " "}),
        json!({"target": {"terminal": " "}, "role_name": "Verifier"}),
        json!({"target": {"terminal": "t1"}, "role_name": "Verifier", "scope": "*"}),
    ] {
        assert!(serde_json::from_value::<RoleSwitchRequest>(request).is_err());
    }
}

#[test]
fn host_endpoint_metadata_round_trips_without_credentials() {
    let endpoint = HostEndpoint { version: 1, transport: Transport::UnixSocket, address: "/tmp/host.sock".into() };
    let value = serde_json::to_value(&endpoint).unwrap();
    assert_eq!(value, json!({"version": 1, "transport": "unix_socket", "address": "/tmp/host.sock"}));
    assert_eq!(serde_json::from_value::<HostEndpoint>(value).unwrap(), endpoint);
    let unknown = json!({"version": 2, "transport": "unix_socket", "address": "/tmp/host.sock"});
    assert!(serde_json::from_value::<HostEndpoint>(unknown).is_err());
}

#[test]
fn host_receipt_rejects_blank_identity_fields() {
    let valid = json!({
        "role_name": "Verifier",
        "work_role": "verifier",
        "new_grant_id": "g-1",
        "notification_delivered": true,
        "labels": {"torcho.permission_role": "Verifier"},
    });
    assert!(serde_json::from_value::<RoleSwitchReceipt>(valid).is_ok());
    for invalid in [
        json!({"role_name": " ", "work_role": "verifier", "new_grant_id": "g-1", "notification_delivered": true, "labels": {}}),
        json!({"role_name": "Verifier", "work_role": "", "new_grant_id": "g-1", "notification_delivered": true, "labels": {}}),
        json!({"role_name": "Verifier", "work_role": "verifier", "new_grant_id": "  ", "notification_delivered": true, "labels": {}}),
    ] {
        assert!(serde_json::from_value::<RoleSwitchReceipt>(invalid).is_err());
    }
}

#[test]
fn committed_host_schema_matches_types() {
    let path = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../../schema/host-ipc.schema.json");
    let generated = serde_json::to_value(schemars::schema_for!(HostContract)).unwrap();
    if std::env::var_os("HC_UPDATE_SCHEMA").is_some() {
        std::fs::write(&path, format!("{}\n", serde_json::to_string_pretty(&generated).unwrap())).unwrap();
    }
    let committed: serde_json::Value = serde_json::from_slice(&std::fs::read(path).unwrap()).unwrap();
    assert_eq!(committed, generated);
}

#[cfg(unix)]
mod endpoint {
    use super::*;
    use herdr_core::orchestration::host_ipc::HostError;
    use std::io::{BufRead, BufReader};
    use std::os::unix::fs::PermissionsExt;
    use std::os::unix::net::UnixStream;
    use std::time::Duration;

    #[test]
    fn isolated_cores_publish_distinct_private_host_endpoints_and_fail_closed() {
        let first = common::orchestration::session();
        let second = common::orchestration::session();
        let read = |session: &common::Session| {
            let path = session.socket().with_file_name("test.host_endpoint.json");
            common::wait_until("host endpoint metadata is published", || path.is_file());
            serde_json::from_slice::<HostEndpoint>(&std::fs::read(path).unwrap()).unwrap()
        };
        let endpoint = read(&first);
        assert_ne!(endpoint.address, read(&second).address);
        assert_eq!(endpoint.transport, Transport::UnixSocket);
        assert_ne!(std::path::Path::new(&endpoint.address), first.socket().as_path());
        let mode = std::fs::metadata(&endpoint.address).unwrap().permissions().mode() & 0o777;
        assert_eq!(mode, 0o600, "host socket must be owner-only, got {mode:o}");
        let socket = UnixStream::connect(&endpoint.address).unwrap();
        socket.set_read_timeout(Some(Duration::from_secs(3))).unwrap();
        let mut response = String::new();
        BufReader::new(socket).read_line(&mut response).unwrap();
        let response: HostError = serde_json::from_str(&response).unwrap();
        assert_eq!(response.kind, "host_identity_unconfigured");
        let refused = first.connect().call(1, "authority.role_switch_managed", json!({}));
        assert_eq!(refused["error"]["data"]["kind"], "unknown_method");
        first.json(&["server", "stop"]);
        let metadata = first.socket().with_file_name("test.host_endpoint.json");
        let deadline = std::time::Instant::now() + Duration::from_secs(3);
        while metadata.exists() && std::time::Instant::now() < deadline {
            std::thread::sleep(Duration::from_millis(25));
        }
        assert!(!metadata.exists());
    }
}
