//! `torcho config` runs offline: listing observes state without writing,
//! enable/disable backs up and stays idempotent, and `digest`/`sync` compare and
//! align logical policy configs across peers while excluding local paths and
//! `coordinator.token`.

#![cfg(unix)]

#[path = "common/binary.rs"]
mod binary;

use serde_json::{Value, json};
use std::fs;
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::process::{Command, Output, Stdio};
use std::sync::atomic::{AtomicU32, Ordering};

const COMPONENTS: [&str; 4] = ["torcho-skill", "tspec", "agent-hooks", "pi-result"];

static NEXT: AtomicU32 = AtomicU32::new(0);

struct Scratch {
    root: PathBuf,
}

impl Scratch {
    fn new(label: &str) -> Self {
        let base = std::env::var_os("HC_TEST_TMPDIR").map_or_else(|| PathBuf::from("/var/tmp"), PathBuf::from);
        let root = base.join(format!(
            "hc-config-test-{}-{}-{label}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        let _ = fs::remove_dir_all(&root);
        fs::create_dir_all(root.join("project")).unwrap();
        fs::create_dir_all(root.join("bin")).unwrap();
        Scratch { root }
    }

    fn home(&self) -> PathBuf {
        self.root.join("home")
    }

    fn xdg_config(&self) -> PathBuf {
        self.root.join("xdg-config")
    }

    fn project(&self) -> PathBuf {
        self.root.join("project")
    }

    fn program_at(&self, program: impl AsRef<std::ffi::OsStr>, cwd: &Path) -> Command {
        let mut cmd = Command::new(program);
        cmd.current_dir(cwd)
            .env_clear()
            .env("PATH", format!("{}:/usr/bin:/bin:/usr/sbin:/sbin", self.root.join("bin").display()))
            .env("NO_COLOR", "1")
            .env("HOME", self.home())
            .env("HC_SESSION", format!("torcho-config-test-{}", std::process::id()))
            .env("XDG_CONFIG_HOME", self.xdg_config())
            .env("XDG_STATE_HOME", self.root.join("xdg-state"))
            .env("XDG_RUNTIME_DIR", self.root.join("xdg-run"))
            .env("TMPDIR", "/var/tmp")
            .stdin(Stdio::null());
        cmd
    }

    fn command_at(&self, cwd: &Path, args: &[&str]) -> Command {
        let mut cmd = self.program_at(binary::torcho_test_bin(), cwd);
        cmd.args(args);
        cmd
    }

    fn run(&self, args: &[&str]) -> Output {
        self.command_at(&self.project(), args).output().unwrap()
    }

    fn run_with_stdin(&self, args: &[&str], stdin_bytes: &[u8]) -> Output {
        use std::io::Write;
        let mut child = self
            .command_at(&self.project(), args)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap();
        child.stdin.take().unwrap().write_all(stdin_bytes).unwrap();
        child.wait_with_output().unwrap()
    }

    fn backup_dirs(&self) -> Vec<PathBuf> {
        let base = self.home().join(".local/share/torcho-core/backups/config");
        let mut dirs: Vec<PathBuf> = fs::read_dir(base)
            .into_iter()
            .flatten()
            .flatten()
            .map(|entry| entry.path())
            .filter(|path| path.is_dir())
            .collect();
        dirs.sort();
        dirs
    }

    fn skill_target(&self) -> PathBuf {
        self.home().join(".agents/skills/torcho")
    }

    fn write_peer_ssh_wrapper(&self, peer_name: &str, peer_root: &Path) -> PathBuf {
        let bin_dir = peer_root.join("bin");
        fs::create_dir_all(&bin_dir).unwrap();
        let torcho_link = bin_dir.join("torcho");
        let _ = fs::remove_file(&torcho_link);
        std::os::unix::fs::symlink(binary::torcho_test_bin(), &torcho_link).unwrap();

        let wrapper = self.root.join("bin/fake-ssh");
        let script = format!(
            "#!/bin/sh\n\
target=\"$1\"\n\
shift\n\
if [ \"$target\" != \"{peer_name}\" ]; then\n\
  echo \"unexpected peer: $target\" >&2\n\
  exit 127\n\
fi\n\
exec env -i PATH=\"{}:/usr/bin:/bin\" NO_COLOR=1 HOME=\"{}\" XDG_CONFIG_HOME=\"{}\" XDG_STATE_HOME=\"{}\" XDG_RUNTIME_DIR=\"{}\" TMPDIR=/var/tmp sh -c \"$*\"\n",
            bin_dir.display(),
            peer_root.join("home").display(),
            peer_root.join("xdg-config").display(),
            peer_root.join("xdg-state").display(),
            peer_root.join("xdg-run").display(),
        );
        fs::write(&wrapper, script).unwrap();
        let mut perms = fs::metadata(&wrapper).unwrap().permissions();
        perms.set_mode(0o755);
        fs::set_permissions(&wrapper, perms).unwrap();
        wrapper
    }
}

impl Drop for Scratch {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.root);
    }
}

fn stdout_json(out: &Output) -> Value {
    assert!(
        out.status.success(),
        "exit {:?}\nstdout:\n{}\nstderr:\n{}",
        out.status.code(),
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );
    let text = String::from_utf8(out.stdout.clone()).unwrap();
    serde_json::from_str(&text).unwrap_or_else(|error| {
        panic!("stdout is not JSON ({error}):\n{text}\nstderr:\n{}", String::from_utf8_lossy(&out.stderr))
    })
}

fn component<'a>(value: &'a Value, id: &str) -> &'a Value {
    value["components"]
        .as_array()
        .unwrap()
        .iter()
        .find(|component| component["id"] == id)
        .unwrap_or_else(|| panic!("component {id} missing: {value}"))
}

fn result<'a>(value: &'a Value, id: &str) -> &'a Value {
    value["results"]
        .as_array()
        .unwrap()
        .iter()
        .find(|result| result["component"] == id)
        .unwrap_or_else(|| panic!("result {id} missing: {value}"))
}

#[test]
fn config_default_and_list_report_state_without_writing_anywhere() {
    let scratch = Scratch::new("list");
    let out = scratch.run(&["config", "--full", "--json"]);
    let value = stdout_json(&out);
    assert_eq!(value["command"], "torcho config");
    assert_eq!(value["writes"], false);
    assert_eq!(value["peers"], json!([]));
    assert!(value["policy_digest"].as_str().is_some_and(|digest| digest.len() == 64), "{value}");
    let components = value["components"].as_array().unwrap();
    let ids: Vec<&str> = components.iter().map(|row| row["id"].as_str().unwrap()).collect();
    assert_eq!(ids, COMPONENTS);
    assert!(!ids.contains(&"agent-mcp"), "MCP component must be removed: {ids:?}");
    for id in COMPONENTS {
        assert_eq!(component(&value, id)["installed"], false, "{id}");
    }
    let tspec = component(&value, "tspec");
    assert_eq!(tspec["recommended"], true, "{tspec}");
    assert_eq!(tspec["state"], "absent", "{tspec}");
    assert_eq!(component(&value, "agent-hooks")["selectable"], false);
    assert_eq!(component(&value, "agent-hooks")["state"], "absent");
    assert_eq!(component(&value, "torcho-skill")["selectable"], true);
    let list = stdout_json(&scratch.run(&["config", "list", "--json"]));
    assert_eq!(list["writes"], false, "list is read-only too");
    assert!(!scratch.home().exists(), "listing writes nothing under HOME");
    assert!(!scratch.xdg_config().exists());
    assert!(!scratch.root.join("xdg-state").exists());
    assert!(!scratch.root.join("xdg-run").exists());
    assert!(!scratch.project().join(".pi").exists(), "listing writes nothing in the project");
}

#[test]
fn config_detects_tspec_on_path_as_recommended_without_installing() {
    let scratch = Scratch::new("tspec");
    let tspec = scratch.root.join("bin/tspec");
    fs::write(&tspec, "#!/bin/sh\nexit 0\n").unwrap();
    let value = stdout_json(&scratch.run(&["config", "list", "--full", "--json"]));
    let row = component(&value, "tspec");
    assert_eq!(row["state"], "installed");
    assert_eq!(row["recommended"], true);
    assert_eq!(row["target"], tspec.display().to_string());
    assert!(!scratch.home().join(".agents").exists(), "detection writes nothing");
}

#[test]
fn config_enable_disable_skill_backs_up_is_idempotent_and_restores_absence() {
    let scratch = Scratch::new("skill");
    let enabled = stdout_json(&scratch.run(&["config", "enable", "torcho-skill", "--full", "--json"]));
    assert_eq!(enabled["ok"], true);
    let row = result(&enabled, "torcho-skill");
    assert_eq!(row["ok"], true);
    assert_eq!(row["state"], "installed");
    assert!(row["backup"].is_null(), "no backup exists before the first write: {row}");
    let target = scratch.skill_target();
    assert!(target.join("SKILL.md").is_file());
    assert!(target.join(".verbatim-manifest.json").is_file());
    assert!(scratch.backup_dirs().is_empty(), "a first install creates no backup directory");
    assert!(!scratch.project().join(".pi").exists(), "config installs the global target only");

    let again = stdout_json(&scratch.run(&["config", "enable", "torcho-skill", "--full", "--json"]));
    assert_eq!(result(&again, "torcho-skill")["ok"], true);
    assert!(result(&again, "torcho-skill")["detail"].as_str().unwrap().contains("already installed"), "{again}");
    assert!(scratch.backup_dirs().is_empty(), "a repeated enable writes no backup");

    let disabled = stdout_json(&scratch.run(&["config", "disable", "torcho-skill", "--full", "--json"]));
    let row = result(&disabled, "torcho-skill");
    assert_eq!(row["ok"], true, "{row}");
    assert_eq!(row["state"], "absent");
    let backup = PathBuf::from(row["backup"].as_str().unwrap());
    assert!(backup.join("SKILL.md").is_file(), "disable snapshots the managed tree before removal");
    assert!(!target.exists(), "only managed files existed, so the directory is removed");

    let backups = scratch.backup_dirs().len();
    let absent = stdout_json(&scratch.run(&["config", "disable", "torcho-skill", "--full", "--json"]));
    assert_eq!(result(&absent, "torcho-skill")["ok"], true);
    assert!(result(&absent, "torcho-skill")["detail"].as_str().unwrap().contains("already absent"));
    assert_eq!(scratch.backup_dirs().len(), backups, "disabling an absent component writes nothing");
}

#[test]
fn config_enable_default_json_is_one_summary_line_and_full_keeps_results() {
    let scratch = Scratch::new("enable-summary");
    let out = scratch.run(&["config", "enable", "torcho-skill", "--json"]);
    assert!(out.status.success(), "stderr: {}", String::from_utf8_lossy(&out.stderr));
    let text = String::from_utf8(out.stdout).unwrap();
    assert_eq!(text.trim().lines().count(), 1, "default JSON is one line: {text}");
    let value: Value = serde_json::from_str(&text).unwrap();
    assert_eq!(value["action"], "enable");
    assert_eq!(value["ok"], true);
    assert!(value["summary"].as_str().is_some_and(|line| line.contains("enabled torcho-skill")), "{value}");
    assert!(value.get("results").is_none(), "default JSON hides the full result array: {value}");

    let full = stdout_json(&scratch.run(&["config", "enable", "torcho-skill", "--full", "--json"]));
    assert_eq!(full["results"].as_array().map(Vec::len), Some(1), "{full}");
    assert_eq!(full["results"][0]["component"], "torcho-skill", "{full}");
    assert!(full.get("summary").is_none(), "full JSON carries results instead of summary: {full}");

    let disable_out = scratch.run(&["config", "disable", "torcho-skill", "--json"]);
    assert!(disable_out.status.success(), "stderr: {}", String::from_utf8_lossy(&disable_out.stderr));
    let disable_text = String::from_utf8(disable_out.stdout).unwrap();
    assert_eq!(disable_text.trim().lines().count(), 1, "disable default JSON is one line: {disable_text}");
    let disable: Value = serde_json::from_str(&disable_text).unwrap();
    assert_eq!(disable["action"], "disable");
    assert_eq!(disable["ok"], true);
    assert!(disable["summary"].as_str().is_some_and(|line| line.contains("disabled torcho-skill")), "{disable}");
    assert!(disable.get("results").is_none(), "disable default JSON hides results: {disable}");

    let disable_full = stdout_json(&scratch.run(&["config", "disable", "torcho-skill", "--full", "--json"]));
    assert_eq!(disable_full["results"].as_array().map(Vec::len), Some(1), "{disable_full}");
    assert_eq!(disable_full["results"][0]["component"], "torcho-skill", "{disable_full}");
    assert_eq!(disable_full["action"], "disable");
    assert!(disable_full.get("summary").is_none(), "disable --full returns results: {disable_full}");
}

#[test]
fn config_enable_skill_refuses_a_non_torcho_tree_without_overwriting_or_backing_up() {
    let scratch = Scratch::new("foreign-skill");
    let target = scratch.skill_target();
    fs::create_dir_all(&target).unwrap();
    fs::write(target.join("SKILL.md"), b"my own skill\n").unwrap();
    fs::write(target.join("notes.md"), b"keep me\n").unwrap();
    let out = scratch.run(&["config", "enable", "torcho-skill", "--full", "--json"]);
    assert_eq!(out.status.code(), Some(1));
    let value: Value = serde_json::from_slice(&out.stdout).unwrap();
    let row = result(&value, "torcho-skill");
    assert_eq!(row["ok"], false, "{row}");
    assert!(row["detail"].as_str().unwrap().contains("refusing to overwrite"), "{row}");
    assert_eq!(fs::read(target.join("SKILL.md")).unwrap(), b"my own skill\n");
    assert_eq!(fs::read(target.join("notes.md")).unwrap(), b"keep me\n");
    assert!(scratch.backup_dirs().is_empty(), "refusal happens before any backup or write");
}

#[test]
fn config_enable_disable_pi_result_is_idempotent_and_preserves_ownership() {
    let scratch = Scratch::new("pi-result");
    let enabled = stdout_json(&scratch.run(&["config", "enable", "pi-result", "--full", "--json"]));
    assert_eq!(enabled["ok"], true, "{enabled}");
    let row = result(&enabled, "pi-result");
    assert_eq!(row["ok"], true);
    assert_eq!(row["state"], "installed");
    let target = scratch.home().join(".local/share/torcho-core/components/pi-result");
    assert!(target.join("index.mjs").is_file());
    assert!(target.join(".verbatim-manifest.json").is_file());
    let manifest: Value = serde_json::from_slice(&fs::read(target.join(".verbatim-manifest.json")).unwrap()).unwrap();
    assert_eq!(manifest["command"], "torcho config enable pi-result");
    assert!(manifest["version"].as_str().is_some_and(|version| !version.is_empty()), "{manifest}");
    assert!(scratch.backup_dirs().is_empty(), "a first install creates no backup directory");
    assert!(!scratch.project().join(".pi").exists(), "config installs the Torcho component path only");
    let manifest = stdout_json(&scratch.run(&["config", "list", "--full", "--json"]));
    let row = component(&manifest, "pi-result");
    assert_eq!(row["state"], "installed", "{manifest}");
    assert_eq!(row["target"], target.display().to_string());

    let again = stdout_json(&scratch.run(&["config", "enable", "pi-result", "--full", "--json"]));
    assert_eq!(result(&again, "pi-result")["ok"], true);
    assert!(result(&again, "pi-result")["detail"].as_str().unwrap().contains("already installed"), "{again}");
    assert!(scratch.backup_dirs().is_empty(), "a repeated enable writes no backup");

    fs::write(target.join("index.mjs"), "export default () => {};\n").unwrap();
    fs::write(target.join("user-note.txt"), "keep\n").unwrap();
    let disabled = stdout_json(&scratch.run(&["config", "disable", "pi-result", "--full", "--json"]));
    let row = result(&disabled, "pi-result");
    assert_eq!(row["ok"], true, "{disabled}");
    assert!(row["detail"].as_str().unwrap().contains("modified, left in place"), "{disabled}");
    assert!(target.join("index.mjs").is_file(), "a modified managed file stays under its owner");
    assert_eq!(fs::read_to_string(target.join("index.mjs")).unwrap(), "export default () => {};\n");
    assert!(target.join("user-note.txt").is_file(), "disable must not remove unmanaged files");
    assert_eq!(scratch.backup_dirs().len(), 1, "disable backs up the tree before removing managed files");
    assert!(!target.join(".verbatim-manifest.json").exists(), "only the matching manifest is removed");
}

#[test]
fn config_pi_result_refuses_symlinked_component_targets() {
    let scratch = Scratch::new("pi-result-symlink");
    let external = scratch.root.join("external/pi-result");
    fs::create_dir_all(&external).unwrap();
    fs::write(external.join("index.mjs"), "export default () => {};\n").unwrap();
    let target = scratch.home().join(".local/share/torcho-core/components/pi-result");
    fs::create_dir_all(target.parent().unwrap()).unwrap();
    std::os::unix::fs::symlink(&external, &target).unwrap();

    let out = scratch.run(&["config", "enable", "pi-result", "--full", "--json"]);
    assert_eq!(out.status.code(), Some(1));
    let value: Value = serde_json::from_slice(&out.stdout).unwrap();
    let row = result(&value, "pi-result");
    assert_eq!(row["ok"], false, "{row}");
    assert!(row["detail"].as_str().unwrap().contains("not a plain directory"), "{row}");
    assert_eq!(fs::read_to_string(external.join("index.mjs")).unwrap(), "export default () => {};\n");
    assert!(scratch.backup_dirs().is_empty(), "refusal happens before any backup or write");

    let out = scratch.run(&["config", "disable", "pi-result", "--full", "--json"]);
    assert_eq!(out.status.code(), Some(1));
    let value: Value = serde_json::from_slice(&out.stdout).unwrap();
    let row = result(&value, "pi-result");
    assert_eq!(row["ok"], false, "{row}");
    assert!(row["detail"].as_str().unwrap().contains("not a plain directory"), "{row}");
    assert!(std::fs::symlink_metadata(&target).unwrap().file_type().is_symlink());
}

#[test]
fn config_disable_skill_keeps_modified_and_unmanaged_files() {
    let scratch = Scratch::new("skill-modified");
    stdout_json(&scratch.run(&["config", "enable", "torcho-skill", "--full", "--json"]));
    let target = scratch.skill_target();
    fs::write(target.join("notes.md"), b"keep me\n").unwrap();
    let boundary = target.join("references/agent-skill-boundaries.org");
    fs::write(&boundary, b"edited by the user\n").unwrap();
    let value = stdout_json(&scratch.run(&["config", "disable", "torcho-skill", "--full", "--json"]));
    assert_eq!(result(&value, "torcho-skill")["ok"], true);
    assert_eq!(fs::read(target.join("notes.md")).unwrap(), b"keep me\n");
    assert_eq!(fs::read(&boundary).unwrap(), b"edited by the user\n");
    assert!(!target.join("SKILL.md").exists(), "unchanged managed files are removed");
}

#[test]
fn config_agent_hooks_are_reported_external_and_refuse_changes() {
    let scratch = Scratch::new("external");
    let out = scratch.run(&["config", "enable", "agent-hooks", "--full", "--json"]);
    assert_eq!(out.status.code(), Some(1));
    let value: Value = serde_json::from_slice(&out.stdout).unwrap();
    let row = result(&value, "agent-hooks");
    assert_eq!(row["ok"], false);
    assert_eq!(row["state"], "absent");
    assert!(row["detail"].as_str().unwrap().contains("not managed"), "{row}");
    let out = scratch.run(&["config", "disable", "agent-hooks", "--json"]);
    assert_eq!(out.status.code(), Some(1));
    assert!(!scratch.home().exists(), "refusals write nothing");
}

#[test]
fn config_reports_observed_agent_hooks_read_only() {
    let scratch = Scratch::new("agent-observation");
    let home = scratch.home();
    let files = [
        (".pi/agent/settings.json", "{\"packages\":[\"./extensions/torcho-role\"]}\n"),
        (".pi/agent/extensions/role.ts", "export default {};\n"),
        (
            ".codex/hooks.json",
            "{\"hooks\":{\"SessionStart\":[{\"hooks\":[{\"command\":\"bash '~/.codex/herdr-agent-state.sh' session\",\"type\":\"command\"}]}]}}\n",
        ),
        (
            ".gemini/config/hooks.json",
            "{\"herdr\":{\"PreInvocation\":[{\"command\":\"node ~/.agents/scripts/agy-herdr-background.mjs\",\"type\":\"command\"}]}}\n",
        ),
        (
            ".claude/settings.json",
            "{\"hooks\":{\"Stop\":[{\"hooks\":[{\"command\":\"torcho config\",\"type\":\"command\"}]}]}}\n",
        ),
    ];
    for (rel, text) in files {
        let path = home.join(rel);
        fs::create_dir_all(path.parent().unwrap()).unwrap();
        fs::write(path, text).unwrap();
    }
    let value = stdout_json(&scratch.run(&["config", "list", "--full", "--json"]));
    let hooks = component(&value, "agent-hooks");
    assert_eq!(hooks["state"], "present", "{hooks}");
    assert_eq!(hooks["selectable"], false, "{hooks}");
    let hooks_detail = hooks["detail"].as_str().unwrap();
    for needle in [
        "Pi",
        ".pi/agent/settings.json",
        "Codex",
        ".codex/hooks.json",
        "Antigravity CLI",
        ".gemini/config/hooks.json",
        "Claude Code",
        ".claude/settings.json",
        "1 hook entries",
    ] {
        assert!(hooks_detail.contains(needle), "hook detail misses {needle}: {hooks}");
    }
    assert_eq!(hooks["target"], home.join(".pi/agent/settings.json").display().to_string());
    assert!(!home.join(".local/share/torcho-core").exists(), "detection writes no component state");
    for (rel, text) in files {
        assert_eq!(fs::read_to_string(home.join(rel)).unwrap(), text, "detection leaves {rel} byte-identical");
    }
}

#[test]
fn config_reports_invalid_agent_hooks_as_partial() {
    let scratch = Scratch::new("agent-invalid");
    let path = scratch.home().join(".codex/hooks.json");
    fs::create_dir_all(path.parent().unwrap()).unwrap();
    fs::write(&path, "{not json\n").unwrap();
    let value = stdout_json(&scratch.run(&["config", "list", "--full", "--json"]));
    let row = component(&value, "agent-hooks");
    assert_eq!(row["state"], "partial", "{row}");
    assert!(row["detail"].as_str().unwrap().contains("invalid JSON"), "{row}");
    assert_eq!(fs::read_to_string(&path).unwrap(), "{not json\n");
}

#[test]
fn config_rejects_unknown_and_removed_mcp_components_with_usage_error() {
    let scratch = Scratch::new("unknown");
    for id in ["nope", "agent-mcp"] {
        let out = scratch.run(&["config", "enable", id, "--json"]);
        assert_eq!(out.status.code(), Some(2), "{id}");
        let value: Value = serde_json::from_slice(&out.stderr).unwrap();
        assert_eq!(value["error"]["kind"], "usage", "{value}");
        assert!(value["error"]["hint"].as_str().unwrap().contains("torcho-skill"), "{value}");
    }
    assert!(!scratch.home().exists());
}

#[test]
fn config_enable_skill_refuses_symlink_target_and_managed_paths() {
    use std::os::unix::fs::symlink;
    let scratch = Scratch::new("skill-symlink");
    let outside = scratch.root.join("outside-skill");
    fs::create_dir_all(&outside).unwrap();
    fs::write(outside.join("SKILL.md"), b"outside skill\n").unwrap();
    let target = scratch.skill_target();
    fs::create_dir_all(target.parent().unwrap()).unwrap();
    symlink(&outside, &target).unwrap();
    let out = scratch.run(&["config", "enable", "torcho-skill", "--full", "--json"]);
    assert_eq!(out.status.code(), Some(1));
    let value: Value = serde_json::from_slice(&out.stdout).unwrap();
    assert!(result(&value, "torcho-skill")["detail"].as_str().unwrap().contains("not a plain directory"), "{value}");
    assert_eq!(fs::read(outside.join("SKILL.md")).unwrap(), b"outside skill\n");
    assert!(scratch.backup_dirs().is_empty());

    fs::remove_file(&target).unwrap();
    fs::create_dir_all(&target).unwrap();
    fs::write(target.join(".verbatim-manifest.json"), b"{\"command\":\"torcho config skill install\"}\n").unwrap();
    symlink(outside.join("SKILL.md"), target.join("SKILL.md")).unwrap();
    let out = scratch.run(&["config", "enable", "torcho-skill", "--full", "--json"]);
    assert_eq!(out.status.code(), Some(1));
    let value: Value = serde_json::from_slice(&out.stdout).unwrap();
    assert!(result(&value, "torcho-skill")["detail"].as_str().unwrap().contains("symlink"), "{value}");
    assert!(!target.join("references").exists(), "refusal leaves the tree unwritten");
    assert!(scratch.backup_dirs().is_empty());
}

#[test]
fn config_digest_normalizes_policy_and_excludes_paths_and_token() {
    let scratch_a = Scratch::new("digest-a");
    let scratch_b = Scratch::new("digest-b");
    let cfg_a = scratch_a.xdg_config().join("torcho");
    let cfg_b = scratch_b.xdg_config().join("torcho");
    fs::create_dir_all(&cfg_a).unwrap();
    fs::create_dir_all(&cfg_b).unwrap();
    fs::create_dir_all(scratch_a.project().join(".torcho")).unwrap();
    fs::create_dir_all(scratch_b.project().join(".torcho")).unwrap();

    fs::write(cfg_a.join("coordinator.token"), "token-machine-a\n").unwrap();
    fs::write(cfg_b.join("coordinator.token"), "token-machine-b\n").unwrap();
    fs::write(cfg_a.join("config.toml"), "peers = [\"rohan\"]\n").unwrap();
    fs::write(cfg_b.join("config.toml"), "peers = [\"gondor\"]\n").unwrap();
    fs::create_dir_all(scratch_a.xdg_config().join("torcho-core/templates")).unwrap();
    fs::create_dir_all(scratch_b.xdg_config().join("torcho-core/templates")).unwrap();
    fs::write(
        scratch_a.xdg_config().join("torcho-core/templates/roles.json"),
        r#"[{"name":"Zed","permissions":{"rules":{"repo:read":"allow"}}},{"name":"Alpha","permissions":{"extends":["Verifier","Executor"],"rules":{"test:run":"allow"}}}]"#,
    )
    .unwrap();
    fs::write(
        scratch_b.xdg_config().join("torcho-core/templates/roles.json"),
        "[\n  {\"name\":\"Alpha\",\"permissions\":{\"extends\":[\"Executor\",\"Verifier\"],\"rules\":{\"test:run\":\"allow\"}}},\n  {\"name\":\"Zed\",\"permissions\":{\"rules\":{\"repo:read\":\"allow\"}}}\n]\n",
    )
    .unwrap();
    fs::write(scratch_a.project().join(".torcho/provisioning.toml"), "version = 1\n[checkout]\nmode = \"full\"\n")
        .unwrap();
    fs::write(
        scratch_b.project().join(".torcho/provisioning.toml"),
        "# comment on peer\nversion = 1\n\n[checkout]\nmode = \"full\"\n",
    )
    .unwrap();

    let da = stdout_json(&scratch_a.run(&[
        "config",
        "digest",
        "--full",
        "--checkout",
        scratch_a.project().to_str().unwrap(),
        "--json",
    ]));
    let db = stdout_json(&scratch_b.run(&[
        "config",
        "digest",
        "--full",
        "--checkout",
        scratch_b.project().to_str().unwrap(),
        "--json",
    ]));
    assert_eq!(da["digest"], db["digest"], "{da} vs {db}");
    assert_eq!(da["slot_digests"], db["slot_digests"]);
    assert_eq!(da["excludes"], json!(["absolute_paths", "coordinator.token"]));
    let rendered = da.to_string();
    assert!(!rendered.contains("token-machine-a"));
    assert!(!rendered.contains(&scratch_a.root.to_string_lossy().to_string()));
}

#[test]
fn config_sync_check_fails_closed_on_drift_and_sync_converges_without_leaking_token() {
    let local = Scratch::new("sync-local");
    let peer = Scratch::new("sync-peer");
    let local_cfg = local.xdg_config().join("torcho");
    let peer_cfg = peer.xdg_config().join("torcho");
    let local_repo = local.project();
    let peer_repo = peer.project();
    fs::create_dir_all(&local_cfg).unwrap();
    fs::create_dir_all(&peer_cfg).unwrap();
    fs::create_dir_all(local_repo.join(".torcho/config")).unwrap();
    fs::create_dir_all(peer_repo.join(".torcho/config")).unwrap();

    fs::write(local_cfg.join("config.toml"), "peers = [\"rohan\"]\n").unwrap();
    fs::write(peer_cfg.join("config.toml"), "peers = [\"other-host\"]\n").unwrap();
    fs::write(local_cfg.join("coordinator.token"), "local-secret-token\n").unwrap();
    fs::write(peer_cfg.join("coordinator.token"), "peer-secret-token\n").unwrap();

    fs::create_dir_all(local.xdg_config().join("torcho-core/templates")).unwrap();
    fs::create_dir_all(peer.xdg_config().join("torcho-core/templates")).unwrap();
    fs::write(
        local.xdg_config().join("torcho-core/templates/roles.json"),
        r#"[{"name":"DocReviewer","permissions":{"base":"Verifier","rules":{"openspec:edit":"ask"}}}]"#,
    )
    .unwrap();
    fs::write(
        peer.xdg_config().join("torcho-core/templates/roles.json"),
        r#"[{"name":"DocReviewer","permissions":{"base":"Verifier","rules":{"openspec:edit":"deny"}}}]"#,
    )
    .unwrap();
    fs::write(local_repo.join(".torcho/provisioning.toml"), "version = 1\n[checkout]\nmode = \"sparse\"\n").unwrap();
    fs::write(peer_repo.join(".torcho/provisioning.toml"), "version = 1\n[checkout]\nmode = \"full\"\n").unwrap();

    let fake_ssh = local.write_peer_ssh_wrapper("rohan", &peer.root);

    let missing_remote_checkout = local.run(&["config", "sync", "--checkout", local_repo.to_str().unwrap(), "--json"]);
    assert_eq!(missing_remote_checkout.status.code(), Some(2));
    let err: Value = serde_json::from_slice(&missing_remote_checkout.stderr).unwrap();
    assert_eq!(err["error"]["kind"], "usage", "{err}");

    let check_out = local
        .command_at(
            &local.project(),
            &[
                "config",
                "sync",
                "--check",
                "--checkout",
                local_repo.to_str().unwrap(),
                "--remote-checkout",
                peer_repo.to_str().unwrap(),
                "--json",
            ],
        )
        .env("HC_SSH", &fake_ssh)
        .output()
        .unwrap();
    assert_eq!(check_out.status.code(), Some(1), "drift must fail closed");
    let check_err: Value = serde_json::from_slice(&check_out.stderr).unwrap();
    assert_eq!(check_err["error"]["kind"], "config_drift", "{check_err}");
    assert!(check_err["error"]["hint"].as_str().unwrap().contains("torcho config sync"), "{check_err}");
    assert!(check_err["error"]["message"].as_str().unwrap().contains("user_roles_json"), "{check_err}");
    assert!(check_err["error"]["message"].as_str().unwrap().contains("repo_provisioning_toml"), "{check_err}");

    let peer_prov_before = fs::read_to_string(peer_repo.join(".torcho/provisioning.toml")).unwrap();
    let dry_run = stdout_json(
        &local
            .command_at(
                &local.project(),
                &[
                    "config",
                    "sync",
                    "--dry-run",
                    "--checkout",
                    local_repo.to_str().unwrap(),
                    "--remote-checkout",
                    peer_repo.to_str().unwrap(),
                    "--full",
                    "--json",
                ],
            )
            .env("HC_SSH", &fake_ssh)
            .output()
            .unwrap(),
    );
    assert_eq!(dry_run["results"][0]["state"], "dry_run", "{dry_run}");
    assert_eq!(fs::read_to_string(peer_repo.join(".torcho/provisioning.toml")).unwrap(), peer_prov_before);

    let synced = stdout_json(
        &local
            .command_at(
                &local.project(),
                &[
                    "config",
                    "sync",
                    "--checkout",
                    local_repo.to_str().unwrap(),
                    "--remote-checkout",
                    peer_repo.to_str().unwrap(),
                    "--full",
                    "--json",
                ],
            )
            .env("HC_SSH", &fake_ssh)
            .output()
            .unwrap(),
    );
    assert_eq!(synced["ok"], true, "{synced}");
    assert_eq!(synced["results"][0]["state"], "synced", "{synced}");
    assert_eq!(fs::read_to_string(peer_cfg.join("coordinator.token")).unwrap(), "peer-secret-token\n");
    assert_eq!(fs::read_to_string(peer_cfg.join("config.toml")).unwrap(), "peers = [\"other-host\"]\n");
    assert!(!peer.backup_dirs().is_empty(), "sync backs up overwritten peer policy files");

    let check_after = stdout_json(
        &local
            .command_at(
                &local.project(),
                &[
                    "config",
                    "sync",
                    "--check",
                    "--checkout",
                    local_repo.to_str().unwrap(),
                    "--remote-checkout",
                    peer_repo.to_str().unwrap(),
                    "--full",
                    "--json",
                ],
            )
            .env("HC_SSH", &fake_ssh)
            .output()
            .unwrap(),
    );
    assert_eq!(check_after["ok"], true, "{check_after}");
    assert_eq!(check_after["results"][0]["state"], "in_sync", "{check_after}");
}

#[test]
fn config_sync_removes_extra_remote_user_roles_after_backup_and_rejects_bad_bundles() {
    let local = Scratch::new("sync-rm-local");
    let peer = Scratch::new("sync-rm-peer");
    fs::create_dir_all(local.xdg_config().join("torcho")).unwrap();
    fs::create_dir_all(peer.xdg_config().join("torcho")).unwrap();
    fs::write(local.xdg_config().join("torcho/config.toml"), "peers = [\"rohan\"]\n").unwrap();
    fs::create_dir_all(peer.xdg_config().join("torcho-core/templates")).unwrap();
    fs::write(
        peer.xdg_config().join("torcho-core/templates/roles.json"),
        r#"[{"name":"Extra","permissions":{"rules":{"repo:read":"allow"}}}]"#,
    )
    .unwrap();
    let fake_ssh = local.write_peer_ssh_wrapper("rohan", &peer.root);

    let synced = stdout_json(
        &local
            .command_at(&local.project(), &["config", "sync", "--full", "--json"])
            .env("HC_SSH", &fake_ssh)
            .output()
            .unwrap(),
    );
    assert_eq!(synced["results"][0]["state"], "synced", "{synced}");
    assert!(
        !peer.xdg_config().join("torcho-core/templates/roles.json").exists(),
        "extra remote slot removed to match local digest"
    );
    assert!(!peer.backup_dirs().is_empty(), "removed file was backed up first");

    let bad_token_bundle = json!({
        "digest": "00",
        "slot_digests": {"coordinator.token": "00"},
        "slots": {"coordinator.token": "stolen"}
    });
    let out = peer.run_with_stdin(&["config", "apply-bundle", "--json"], bad_token_bundle.to_string().as_bytes());
    assert!(!out.status.success());
    let err: Value = serde_json::from_slice(&out.stderr).unwrap();
    assert_eq!(err["error"]["kind"], "invalid_config", "{err}");
    assert!(err["error"]["message"].as_str().unwrap().contains("disallowed policy bundle slot"), "{err}");

    let bad_config = Scratch::new("bad-config");
    fs::create_dir_all(bad_config.xdg_config().join("torcho")).unwrap();
    fs::write(bad_config.xdg_config().join("torcho/config.toml"), "unknown_key = true\n").unwrap();
    let out = bad_config.run(&["config", "sync", "--json"]);
    assert!(!out.status.success());
    let err: Value = serde_json::from_slice(&out.stderr).unwrap();
    assert_eq!(err["error"]["kind"], "invalid_config", "{err}");
}

#[test]
fn config_sync_no_peers_is_a_clean_noop() {
    let scratch = Scratch::new("no-peers");
    let value = stdout_json(&scratch.run(&["config", "sync", "--json"]));
    assert_eq!(value["ok"], true);
    assert_eq!(value["status"], "no_peers");
}

#[test]
fn config_interactive_tty_requires_explicit_confirmation_and_cancel_writes_nothing() {
    let scratch = Scratch::new("interactive");
    let script = scratch.root.join("pty-config.py");
    fs::write(
        &script,
        r#"import os, pty, select, sys, time
binary, target, mode = sys.argv[1:4]
pid, fd = pty.fork()
if pid == 0:
    os.execv(binary, [binary, "config"])
out = b""
def pump(until=None, timeout=15):
    global out
    end = time.time() + timeout
    while time.time() < end:
        if until is not None and until in out:
            return
        ready, _, _ = select.select([fd], [], [], 0.1)
        if not ready:
            continue
        try:
            chunk = os.read(fd, 4096)
        except OSError:
            return
        if not chunk:
            return
        out += chunk
    if until is not None:
        raise SystemExit("timeout waiting for " + repr(until) + "; output=" + out.decode(errors="replace"))
pump(b"Toggle numbers")
os.write(fd, b"1\n\n")
pump(b"Apply these changes?")
if mode == "cancel":
    os.write(fd, b"n\n")
else:
    if os.path.exists(target):
        raise SystemExit("component was written before confirmation: " + out.decode(errors="replace"))
    os.write(fd, b"y\n")
pump(None)
_, status = os.waitpid(pid, 0)
text = out.decode(errors="replace")
if not os.WIFEXITED(status) or os.WEXITSTATUS(status) != 0:
    raise SystemExit("torcho config failed: " + text)
if mode == "cancel" and os.path.exists(target):
    raise SystemExit("cancel wrote the target: " + text)
if mode == "confirm" and not os.path.exists(os.path.join(target, "SKILL.md")):
    raise SystemExit("confirm did not install the skill: " + text)
"#,
    )
    .unwrap();
    let target = scratch.skill_target();
    let run_pty = |mode: &str| {
        let out = scratch
            .program_at("python3", &scratch.project())
            .env("PYTHONDONTWRITEBYTECODE", "1")
            .arg(&script)
            .arg(binary::torcho_test_bin())
            .arg(&target)
            .arg(mode)
            .output()
            .unwrap();
        assert!(
            out.status.success(),
            "interactive {mode}: {}\n{}",
            String::from_utf8_lossy(&out.stdout),
            String::from_utf8_lossy(&out.stderr)
        );
    };
    run_pty("cancel");
    assert!(!target.exists(), "cancelling the interactive selection writes nothing");
    run_pty("confirm");
    assert!(target.join("SKILL.md").is_file(), "explicit confirmation installs the selected component");
}
