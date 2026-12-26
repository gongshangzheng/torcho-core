use serde_json::Value;
use std::path::Path;
use std::process::{Command, Stdio};

#[test]
fn pi_result_extension_delivers_only_a_settled_assistant_once() {
    let path = Path::new(env!("CARGO_MANIFEST_DIR")).join("src/cli/components/pi-result-extension.mjs");
    let syntax = Command::new("node").arg("--check").arg(&path).output().expect("node runs");
    assert!(syntax.status.success(), "extension syntax failed:\n{}", String::from_utf8_lossy(&syntax.stderr));

    let source = format!(
        r#"
import extension from {};
let handlers = {{}};
let deliveries = [];
const pi = {{
  on(name, handler) {{
    handlers[name] = handler;
  }},
  async exec(command, args, options) {{
    deliveries.push({{ command, args, options }});
    return {{ code: 0, stdout: "", stderr: "" }};
  }},
}};
extension(pi);
const successfulTurn = (text) => ({{
  outcome: "completed",
  context: {{contextMessages: [{{role: "assistant", content: [{{type: "text", text}}]}}]}},
}});
await handlers.agent_before_settle(successfulTurn("tool call output"), {{}});
await handlers.agent_before_settle(successfulTurn("FINAL-one"), {{}});
await handlers.agent_settled({{aborted:true}}, {{}});
await handlers.agent_before_settle(successfulTurn("FINAL-one"), {{}});
await handlers.agent_settled({{aborted:false}}, {{}});
process.env.HC_TERMINAL_ID = "t2";
process.env.HC_TERMINAL_SOCKET = "/tmp/torcho-core.sock";
process.env.TORCHO_RUN_ID = "run-194";
await handlers.agent_before_settle(successfulTurn("FINAL-one"), {{}});
await handlers.agent_settled({{aborted:false}}, {{}});
await handlers.agent_settled({{aborted:false}}, {{}});
console.log(JSON.stringify(deliveries));
"#,
        serde_json::json!(path.display().to_string())
    );
    let output = Command::new("node")
        .arg("--input-type=module")
        .arg("-e")
        .arg(source)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .output()
        .expect("node runs the synthetic Pi adapter");
    assert!(
        output.status.success(),
        "extension fixture failed:\nstdout:\n{}\nstderr:\n{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
    let deliveries: Vec<Value> = serde_json::from_slice(&output.stdout).expect("fixture JSON");
    assert_eq!(deliveries.len(), 1, "aborted, unset, replayed, and prior turns do not deliver: {deliveries:?}");
    let delivery = &deliveries[0];
    assert_eq!(delivery["command"], "torcho");
    assert_eq!(delivery["args"], serde_json::json!(["send", "--parent", "FINAL-one"]));
    assert_eq!(delivery["options"]["timeout"], 10000);
}
