mod common;

use common::Session;
use serde_json::Value;
use std::process::Output;

fn torcho(s: &Session, args: &[&str]) -> Output {
    s.program(common::binary::torcho_test_bin()).args(args).output().expect("torcho runs")
}

fn torcho_json(s: &Session, args: &[&str]) -> Value {
    let out = torcho(s, args);
    assert!(
        out.status.success(),
        "torcho {args:?} failed ({:?}): stdout={} stderr={}",
        out.status.code(),
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );
    serde_json::from_slice(&out.stdout).expect("torcho JSON")
}

#[test]
fn instruction_serves_embedded_guidance_without_a_core() {
    let s = Session::new();
    let listing = torcho_json(&s, &["instruction", "--list", "--json"]);
    let keys: Vec<&str> = listing.as_array().unwrap().iter().map(|row| row["key"].as_str().unwrap()).collect();
    assert_eq!(keys, ["role.report_contract", "skill.torcho_stub"]);

    let summary = torcho_json(&s, &["instruction", "role.report_contract", "--json"]);
    assert_eq!(summary["key"], "role.report_contract");
    assert_eq!(summary["description"], "Final reply sections for supervised run reports.");
    assert!(summary.get("content").is_none());

    let page = torcho_json(&s, &["instruction", "role.report_contract", "--content", "--json"]);
    assert_eq!(page["content"], herdr_core::guidance::REPORT_CONTRACT);
    assert!(!s.root.join("state/herdr-core/test").exists(), "instruction must not connect to or start a core");
}

#[test]
fn instruction_rejects_plural_full_and_unknown_keys() {
    let s = Session::new();
    let plural = torcho(&s, &["instructions", "--list"]);
    assert_eq!(plural.status.code(), Some(2), "plural alias must be absent: {:?}", plural.stderr);

    let full = torcho(&s, &["instruction", "role.report_contract", "--full"]);
    assert_eq!(full.status.code(), Some(2), "instruction must not expose --full: {:?}", full.stderr);

    let missing_content = torcho(&s, &["instruction", "--content", "--json"]);
    assert_eq!(missing_content.status.code(), Some(6), "{:?}", missing_content.stderr);
    let error: Value = serde_json::from_slice(&missing_content.stderr).expect("error JSON");
    assert_eq!(error["error"]["kind"], "invalid_params");

    let unknown = torcho(&s, &["instruction", "missing", "--json"]);
    assert_eq!(unknown.status.code(), Some(1), "{:?}", unknown.stderr);
    let error: Value = serde_json::from_slice(&unknown.stderr).expect("error JSON");
    assert_eq!(error["error"]["kind"], "unknown_instruction_key");
    assert!(error["error"]["hint"].as_str().unwrap().contains("torcho instruction --list"));
}
