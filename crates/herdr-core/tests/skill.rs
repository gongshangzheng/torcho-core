use serde_json::Value;
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::path::{Path, PathBuf};
use std::process::{Command, Output, Stdio};
use std::sync::atomic::{AtomicU32, Ordering};

const SKILL: &str = include_str!("../src/skill/supervision.md");
const BOUNDARIES: &str = include_str!("../src/skill/boundaries.org");
const WORKED_EXAMPLES: &str = include_str!("../src/skill/worked-examples.md");
const ROLES_AND_PROFILES: &str = include_str!("../src/skill/roles-and-profiles.md");
const CAPABILITIES_AND_TOKENS: &str = include_str!("../src/skill/capabilities-and-tokens.md");
const LIFECYCLE_AND_ROUNDS: &str = include_str!("../src/skill/lifecycle-and-rounds.md");
const ADMISSION_AND_GRAPH: &str = include_str!("../src/skill/admission-and-graph.md");
const SWARM: &str = include_str!("../src/skill/swarm.md");
const WORKTREE_PROVISIONING: &str = include_str!("../src/skill/worktree-provisioning.md");
const REFERENCES: [(&str, &str); 8] = [
    ("references/agent-skill-boundaries.org", BOUNDARIES),
    ("references/worked-examples.md", WORKED_EXAMPLES),
    ("references/roles-and-profiles.md", ROLES_AND_PROFILES),
    ("references/capabilities-and-tokens.md", CAPABILITIES_AND_TOKENS),
    ("references/lifecycle-and-rounds.md", LIFECYCLE_AND_ROUNDS),
    ("references/admission-and-graph.md", ADMISSION_AND_GRAPH),
    ("references/swarm.md", SWARM),
    ("references/worktree-provisioning.md", WORKTREE_PROVISIONING),
];
const TARGET_FILES: [&str; 10] = [
    "SKILL.md",
    "references/agent-skill-boundaries.org",
    "references/worked-examples.md",
    "references/roles-and-profiles.md",
    "references/capabilities-and-tokens.md",
    "references/lifecycle-and-rounds.md",
    "references/admission-and-graph.md",
    "references/swarm.md",
    "references/worktree-provisioning.md",
    ".verbatim-manifest.json",
];

// The installable skill is the repo's stub; it points agents to `hc --skill`.
#[test]
fn the_installable_stub_is_a_valid_skill() {
    let stub = include_str!("../../../skills/herdr-core/SKILL.md");
    let mut lines = stub.lines();
    assert_eq!(lines.next(), Some("---"));
    assert_eq!(lines.next(), Some("name: herdr-core"));
    let description = lines.next().unwrap().strip_prefix("description: ").unwrap();
    let description: String = serde_json::from_str(description).expect("quoted YAML description");
    assert!(!description.is_empty() && description.chars().count() < 1024);
    assert_eq!(lines.next(), Some("---"));
    assert!(stub.contains("hc --skill"), "the stub points to the manual");
}

#[test]
fn the_torcho_stub_is_a_valid_skill_pointing_to_torcho_skill() {
    let stub = include_str!("../../../skills/torcho/SKILL.md");
    let mut lines = stub.lines();
    assert_eq!(lines.next(), Some("---"));
    assert_eq!(lines.next(), Some("name: torcho"));
    let description = lines.next().unwrap().strip_prefix("description: ").unwrap();
    let description: String = serde_json::from_str(description).expect("quoted YAML description");
    assert!(!description.is_empty() && description.chars().count() < 1024);
    assert_eq!(lines.next(), Some("---"));
    assert!(stub.contains("torcho --skill"), "the stub points to its own manual");
    assert!(stub.contains("hc --skill"), "the stub points terminal work to hc");
    for needle in [
        "torcho run list",
        "torcho get",
        "torcho get --batch",
        "torcho get --graph",
        "torcho read",
        "torcho child send",
        "torcho wait",
        "torcho run cancel",
        "graph.list",
        "torcho child list",
        "torcho child show",
        "torcho child interrupt",
        "torcho child kill",
        "torcho dispatch",
        "torcho decision tree-put",
        "torcho group create",
        "torcho group send",
        "torcho group roster",
        "torcho role list",
        "torcho role show",
    ] {
        assert!(stub.contains(needle), "the stub misses {needle:?}");
    }
    for forbidden in [
        "torcho doctor",
        "torcho recover",
        "torcho config",
        "torcho authority",
        "torcho agent list",
        "torcho id",
        "torcho swarm",
        "torcho decide",
        "torcho report",
        "torcho board",
        "torcho skill",
        "herdr-sidebar",
        "cleanup-output",
        "doctor",
        "recover",
        "config",
    ] {
        assert!(!stub.contains(forbidden), "the stub leaks operator text {forbidden:?}");
    }
    assert!(!stub.contains("torcho --help"), "the stub must not duplicate the manual");
}
#[test]
fn the_two_manuals_split_with_one_cross_reference_line_each() {
    let terminal = include_str!("../src/skill/terminal.md");
    let supervision = SKILL;

    let terminal_pointers: Vec<&str> = terminal.lines().filter(|l| l.contains("torcho --skill")).collect();
    assert_eq!(terminal_pointers.len(), 1, "terminal manual has one torcho pointer: {terminal_pointers:?}");
    assert!(!terminal.contains("## Orchestrate supervised runs"), "supervised-run chapter is gone from terminal");
    for supervised in [
        "TORCHO_LEASE_TOKEN",
        "TORCHO_LEASE_GENERATION",
        "torcho delegate",
        "torcho workspace",
        "torcho lease",
        "torcho decide",
        "torcho reap",
    ] {
        assert!(!terminal.contains(supervised), "terminal manual must not carry supervised text: {supervised}");
    }
    assert!(terminal.contains("## Wait well"), "terminal manual keeps its terminal chapters");
    assert!(terminal.contains("--force"), "terminal manual keeps the kill/rm refusal and --force");

    let supervision_pointers: Vec<&str> = supervision.lines().filter(|l| l.contains("hc --skill")).collect();
    assert_eq!(supervision_pointers.len(), 1, "supervision manual has one hc pointer: {supervision_pointers:?}");
    for terminal_chapter in [
        "## Wait well",
        "## Run slow things without blocking yourself",
        "## Steer or unstick an agent",
        "## Work on another machine",
        "## Clean up and stay safe",
        "hc run",
        "hc kill",
        "hc rm",
        "hc attach",
        "hc keys",
        "hc exec",
        "hc file",
        "hc machine",
    ] {
        assert!(
            !supervision.contains(terminal_chapter),
            "supervision manual must not copy terminal text: {terminal_chapter}"
        );
    }
    for command in [
        "torcho read <id...> [--tail <bytes>] [--lines <n|all>] [--max-width <n>]",
        "torcho child send <child-handle> <text>",
    ] {
        assert!(supervision.contains(command), "model-facing manual names {command}");
    }
    assert!(supervision.contains("name: torcho"), "supervision manual opens with torcho frontmatter");
    assert!(supervision.contains("hc --skill"), "supervision points to hc --skill");
}

#[test]
fn supervision_manual_documents_minimal_state_machine_actions() {
    for needle in [
        "# torcho: model-facing state-machine actions",
        "## State machine",
        "## Task actions",
        "## Decision and group actions",
        "pending",
        "ready",
        "active",
        "waiting",
        "verifying",
        "completed",
        "failed",
        "cancelled",
        "torcho run list",
        "torcho run log <run-handle>",
        "torcho get <id...> [--full]",
        "torcho get --batch <batch_id>",
        "torcho get --graph",
        "torcho read <id...> [--tail <bytes>] [--lines <n|all>] [--max-width <n>]",
        "torcho child send <child-handle> <text>",
        "torcho child show <child-handle>",
        "torcho child interrupt <child-handle>",
        "torcho child kill <child-handle...>",
        "torcho worktree",
        "torcho wait <run_id>",
        "torcho run cancel <run_id>",
        "torcho run accept <run_id>",
        "torcho run settle <run_id>",
        "torcho doctor",
        "torcho authority list",
        "torcho config list",
        "torcho dispatch",
        "torcho decision tree-put",
        "torcho decision start",
        "torcho decision answer",
        "torcho decision escalate",
        "torcho decision tick",
        "torcho decision status",
        "torcho group create",
        "torcho group claim",
        "torcho group send",
        "torcho group search",
        "torcho group join",
        "torcho group roster",
        "torcho group state",
        "torcho group wait",
        "torcho group monitor",
        "torcho role list",
        "torcho role show",
        "torcho authority request",
        "torcho authority reject",
        "decision pending:",
        "needs_authority",
        "Conclusion:",
        "Evidence:",
        "Uncovered:",
        "node.graph",
        "format_version = 6",
        "amber-otter",
        "torcho.children",
        "node-1",
        "0123456789abcdef0123456789abcdef",
    ] {
        assert!(SKILL.contains(needle), "model-facing manual misses {needle:?}");
    }
    for forbidden in ["torcho recover", "torcho agent list", "torcho swarm", "torcho report"] {
        assert!(!SKILL.contains(forbidden), "model-facing manual leaks {forbidden:?}");
    }
    for needle in ["--all", "--lines all", "--max-width 0", "--full"] {
        assert!(SKILL.contains(needle), "model-facing manual misses compact contract {needle:?}");
    }
    assert!(!SKILL.contains("torcho graph"), "model-facing manual drops the removed graph verb");
    assert!(SKILL.len() < 12_000, "model-facing manual stays small: {} bytes", SKILL.len());
    assert!(SKILL.lines().count() < 220, "model-facing manual line count: {}", SKILL.lines().count());
}
#[test]
fn worktree_provisioning_reference_documents_provisioning_and_cleanup_contracts() {
    for needle in [
        "## Worktree provisioning and safe cleanup details",
        "TORCHO_WORKTREE_ROOT",
        "TORCHO_SHARED_ROOT",
        "[provisioning.overrides]",
        ".torcho/provisioning.toml",
        "absolute_path_forbidden_in_repo_config",
        "--checkout-mode sparse",
        "shared",
        "per-task",
        "symlink",
        "junction",
        "shared_link_not_os_readonly",
        "lockfile_drift",
        "PNPM_HOME",
        "undeclared_ignored_present",
        "preserved",
        "advisory_diagnostics",
        "git worktree remove",
        "workspace.create",
        "torcho worktree preflight",
        "torcho worktree merge",
        "torcho worktree remove",
        "DiscardAuthorization",
        "needs_authority",
        "provisioning-receipts.json",
    ] {
        assert!(WORKTREE_PROVISIONING.contains(needle), "worktree provisioning reference misses {needle:?}");
    }
    assert!(
        WORKTREE_PROVISIONING.len() <= 32_768,
        "worktree provisioning reference bytes: {}",
        WORKTREE_PROVISIONING.len()
    );
}

#[test]
fn swarm_reference_documents_native_board_semantics() {
    for needle in [
        "## Swarm boards details",
        "<state>/orchestration/swarm.json",
        "no orch compatibility layer",
        "killed",
        "persisted: true",
        "explicit target",
        "needs_authority",
        "@all",
        "ordered writer's commit cursor",
        "waits without polling",
        "After a core restart",
        "A failed storage write sends",
        "monitor",
        "--wake",
        "one reminder",
        "never `@all`",
        "Coordinator credentials",
        "swarm.monitor --wake",
        "role_denied",
    ] {
        assert!(SWARM.contains(needle), "swarm reference misses {needle:?}");
    }
    assert!(SWARM.len() <= 32_768, "swarm reference bytes: {}", SWARM.len());
    for needle in ["torcho group join", "torcho group send", "torcho group wait", "torcho group monitor"] {
        assert!(SWARM.contains(needle), "swarm reference misses group command {needle:?}");
    }
}

#[test]
fn role_reference_skill_search_order_matches_the_code_order() {
    let reference = ROLES_AND_PROFILES;
    for needle in ["torcho role list", "torcho role show"] {
        assert!(reference.contains(needle), "role reference misses self-check text {needle:?}");
    }
    let ordered = [
        "<checkout>/.agents/skills/<name>",
        "<checkout>/.pi/skills/<name>",
        "$HOME/.pi/agent/skills/<name>",
        "$HOME/.agents/skills/<name>",
    ];
    let mut cursor = 0;
    for needle in ordered {
        let found = reference[cursor..]
            .find(needle)
            .unwrap_or_else(|| panic!("role reference misses skill search root {needle:?} after byte {cursor}"));
        cursor += found + needle.len();
    }
    assert!(!reference.contains("default body-free role"), "missing profile still has the built-in contract");
    assert!(reference.contains("always an absolute path for a delegated run"), "role file is always written");
}

#[test]
fn model_facing_manuals_omit_operator_commands() {
    let stub = include_str!("../../../skills/torcho/SKILL.md");
    for doc in [SKILL, stub] {
        for forbidden in [
            "torcho recover",
            "torcho agent list",
            "torcho workspace",
            "torcho swarm",
            "torcho decide",
            "torcho id",
            "torcho board",
            "torcho skill",
            "herdr-sidebar",
            "cleanup-output",
        ] {
            assert!(!doc.contains(forbidden), "model-facing doc leaks {forbidden:?}");
        }
    }
    assert!(SKILL.contains("## State machine"));
    assert!(SKILL.contains("## Task actions"));
    assert!(stub.contains("torcho --skill"));
}
#[test]
fn supervision_manual_keeps_report_contract_short() {
    assert!(SKILL.len() < 12_000);
    for needle in ["decision pending:", "Conclusion:", "Evidence:", "Uncovered:", "needs_authority"] {
        assert!(SKILL.contains(needle), "model-facing manual misses {needle:?}");
    }
}
#[test]
fn supervision_manual_documents_batch_reads_dispatch_and_exit_codes() {
    for needle in [
        "torcho get <id...> [--full]",
        "torcho get --batch <batch_id>",
        "torcho read <id...> [--tail <bytes>] [--lines <n|all>] [--max-width <n>]",
        "torcho dispatch <checkout> <request-id>",
        "pre-commit refusal",
        "post-commit partial or total failure",
        "in-progress duplicate",
        "`0` started",
        "`12` pre-commit refusal",
        "`13` post-commit partial or total failure",
        "`14` in-progress duplicate",
        "SHA-256 `fingerprint`",
        "one-to-one bidirectional worktree-agent exclusivity",
        "tspec task show <id...> [--full]",
        "No bundled MCP server",
    ] {
        assert!(SKILL.contains(needle), "model-facing manual misses batch text {needle:?}");
    }
    let stub = include_str!("../../../skills/torcho/SKILL.md");
    for needle in [
        "torcho get",
        "torcho get --batch",
        "torcho get --graph",
        "node.graph",
        "torcho run list",
        "torcho read",
        "torcho dispatch",
    ] {
        assert!(stub.contains(needle), "torcho stub misses {needle:?}");
    }
    assert!(!SKILL.contains("Retry"), "supervision manual keeps retired Retry semantics out");
    assert!(!SKILL.contains("lease."), "supervision manual keeps retired lease.* methods out");
    assert!(!stub.contains("Retry"), "torcho stub keeps retired Retry semantics out");
    assert!(!stub.contains("lease."), "torcho stub keeps retired lease.* methods out");
}

#[test]
fn agent_ls_manual_and_openrpc_schema_have_child_scope_without_full() {
    let stub = include_str!("../../../skills/torcho/SKILL.md");
    for needle in ["torcho child list", "agent.list"] {
        assert!(SKILL.contains(needle), "supervision manual misses {needle:?}");
    }
    assert!(stub.contains("torcho child list"), "stub misses child listing");
    assert!(SKILL.contains("torcho run list"), "manual keeps Run-level ls documented");
    let schema: Value = serde_json::from_str(include_str!("../../../schema/hc.openrpc.json")).unwrap();
    let method = schema["methods"]
        .as_array()
        .unwrap()
        .iter()
        .find(|m| m["name"] == "agent.list")
        .expect("agent.list is registered in OpenRPC schema");
    let names: BTreeSet<&str> =
        method["params"].as_array().unwrap().iter().filter_map(|p| p["name"].as_str()).collect();
    for required in ["children", "all", "workspace", "parent", "run", "caller", "coordinator_token", "run_capability"] {
        assert!(names.contains(required), "agent.list params miss {required}: {names:?}");
    }
    for forbidden in ["full", "parent_agent_uuid", "run_id"] {
        assert!(!names.contains(forbidden), "agent.list params must not contain {forbidden}");
    }
}

#[test]
fn torcho_manuals_keep_record_reclaim_separate_from_worktree_removal() {
    for needle in ["worktree ownership", "never bypass the state machine with raw worktree changes"] {
        assert!(SKILL.contains(needle), "model-facing manual misses cleanup rule {needle:?}");
    }
    for needle in [
        "Reclaim policy governs only the\nrun record",
        "`torcho worktree preflight <worktree-handle>...`",
        "`torcho worktree remove <worktree-handle> <target>`",
    ] {
        assert!(LIFECYCLE_AND_ROUNDS.contains(needle), "lifecycle reference misses cleanup rule {needle:?}");
    }
    for needle in [
        "torcho worktree preflight <worktree-handle>...",
        "torcho worktree remove <worktree-handle> <target>",
        "never use bare `git worktree remove` or `rm -rf`",
        "The coordinator who dispatched the run owns",
    ] {
        assert!(WORKED_EXAMPLES.contains(needle), "worked examples miss cleanup rule {needle:?}");
    }
    for needle in
        ["物理删除工作区只由", "不删除物理 worktree 或分支", "Orca 清理规则不得触碰 ~torcho~ 注册路径", "全部六项门禁"]
    {
        assert!(BOUNDARIES.contains(needle), "boundaries reference misses cleanup rule {needle:?}");
    }
}

#[test]
fn supervision_manual_limits_description_pointers_and_reference_details() {
    let frontmatter = SKILL.split("---\n").nth(1).expect("frontmatter");
    let line = frontmatter.lines().find_map(|line| line.strip_prefix("description: ")).expect("description");
    let description: String = serde_json::from_str(line).expect("quoted YAML description");
    assert!(description.chars().count() < 1024, "description chars: {}", description.chars().count());
    for needle in [
        "supervised multi-agent actions",
        "dispatch tasks",
        "isolated worktrees",
        "track Runs and Children",
        "list/show/log/send/interrupt/kill",
        "decision trees",
        "manage groups",
    ] {
        assert!(description.contains(needle), "description misses {needle:?}");
    }
    let body = SKILL.split("---\n").nth(2).expect("body after frontmatter");
    assert!(body.lines().count() < 500, "manual body lines: {}", body.lines().count());
    for needle in [
        "# torcho: model-facing state-machine actions",
        "## State machine",
        "## Task actions",
        "## Decision and group actions",
        "torcho group send",
        "decision pending:",
        "references/",
    ] {
        assert!(SKILL.contains(needle), "manual body misses {needle:?}");
    }
    for (path, text) in REFERENCES {
        assert!(text.len() <= 32_768, "{path} bytes: {}", text.len());
    }
    assert!(ADMISSION_AND_GRAPH.contains("memory_pressure") && ADMISSION_AND_GRAPH.contains("hw.memsize"));
    assert!(ADMISSION_AND_GRAPH.contains("cpu_free") && ADMISSION_AND_GRAPH.contains("CPU_SAFETY_FLOOR_PERCENT"));
    assert!(ADMISSION_AND_GRAPH.contains("WORKER_CPU_MILLICORES") && ADMISSION_AND_GRAPH.contains("slots_in_use"));
    assert!(ADMISSION_AND_GRAPH.contains("startup_reconcile_pending"));
    assert!(ADMISSION_AND_GRAPH.contains("Chain delegation"));
    assert!(ADMISSION_AND_GRAPH.contains("incomplete chain cannot be adopted"));
    for needle in ["node.graph", "torcho get --graph", "format_version = 6"] {
        assert!(ADMISSION_AND_GRAPH.contains(needle), "admission reference misses {needle:?}");
    }
    assert!(SWARM.contains("format_version = 6"), "swarm reference misses v6 format version");
    assert!(WORKED_EXAMPLES.contains("## Normal dispatched run"));
    assert!(WORKED_EXAMPLES.contains("## Direct task"));
    assert!(WORKED_EXAMPLES.contains("## Orphan handover"));
    assert!(WORKED_EXAMPLES.contains("### Deterministic command"));
}

#[test]
fn the_migrated_boundaries_reference_names_torcho_and_tspec_as_authority() {
    let boundaries = BOUNDARIES;
    assert!(boundaries.starts_with("#+TITLE:"), "org title keyword stays on the first line");
    assert!(boundaries.contains("torcho --skill"));
    assert!(boundaries.contains("tspec"));
    assert!(boundaries.contains("torcho file read/write --worktree"));
    assert!(!boundaries.contains("hc file --on"), "boundaries reference must not recommend bare hc file for worktrees");
    assert!(!boundaries.contains("hc exec --on"), "boundaries reference must not recommend bare hc exec for managed runs");
    for needle in [
        "* 代码无法替代的判断",
        "本文件不再逐条复述",
        "任务拆解与验收取舍",
        "冲突\n解决方式",
        "人工裁定中的业务理由",
        "跨仓清理的执行顺序",
    ] {
        assert!(boundaries.contains(needle), "boundaries reference misses judgment pointer {needle:?}");
    }
    assert!(
        !boundaries.contains("已由 harness 代码与门禁确定性保证的约束"),
        "boundaries reference stops restating constraints already enforced by code and specs"
    );
    assert!(!boundaries.contains("1. *任务数据源与依赖*"), "implemented-constraint list stays deleted");
    for retired in [
        "orch run",
        "orch workspace",
        "orch init",
        "orch wave",
        "orch integrate",
        "orch handoff",
        "orch doctor",
        "orch lease",
        "orch board",
        "orch steer",
        "orch runs",
        "orch attach",
        "orch resume",
        "orch gc",
        "orch config",
        "orch_dispatch",
        "orch_status",
        "orch.ts",
    ] {
        assert!(!boundaries.contains(retired), "retired command surface must not stay authoritative: {retired}");
    }
}

static NEXT: AtomicU32 = AtomicU32::new(0);

struct Scratch {
    root: PathBuf,
}

impl Scratch {
    fn new(label: &str) -> Self {
        let base = std::env::var_os("HC_TEST_TMPDIR").map_or_else(|| PathBuf::from("/var/tmp"), PathBuf::from);
        let root =
            base.join(format!("hc-skill-test-{}-{}-{label}", std::process::id(), NEXT.fetch_add(1, Ordering::Relaxed)));
        let _ = fs::remove_dir_all(&root);
        fs::create_dir_all(root.join("project")).unwrap();
        Scratch { root }
    }

    fn home(&self) -> PathBuf {
        self.root.join("home")
    }

    fn project(&self) -> PathBuf {
        self.root.join("project")
    }

    fn command(&self, args: &[&str]) -> Command {
        let mut cmd = Command::new(binary::torcho_test_bin());
        cmd.args(args)
            .current_dir(self.project())
            .env_clear()
            .env("PATH", "/usr/bin:/bin:/usr/sbin:/sbin")
            .env("NO_COLOR", "1")
            .env("HOME", self.home())
            .env("HC_SESSION", format!("item57-skill-test-{}", std::process::id()))
            .env("XDG_CONFIG_HOME", self.root.join("xdg-config"))
            .env("XDG_STATE_HOME", self.root.join("xdg-state"))
            .env("XDG_RUNTIME_DIR", self.root.join("xdg-run"))
            .stdin(Stdio::null());
        cmd
    }

    fn run(&self, args: &[&str]) -> Output {
        self.command(args).output().unwrap()
    }

    fn target(&self, global: bool) -> PathBuf {
        if global { self.home().join(".agents/skills/torcho") } else { self.project().join(".pi/skills/torcho") }
    }

    fn assert_offline(&self) {
        for dir in ["xdg-config", "xdg-state", "xdg-run"] {
            assert!(!self.root.join(dir).exists(), "skill command created core state: {dir}");
        }
    }
}

impl Drop for Scratch {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.root);
    }
}

#[path = "common/binary.rs"]
mod binary;

fn stdout_json(out: &Output) -> Value {
    let text = String::from_utf8(out.stdout.clone()).unwrap();
    serde_json::from_str(&text).unwrap_or_else(|e| {
        panic!("stdout is not JSON ({e}):\n{text}\nstderr:\n{}", String::from_utf8_lossy(&out.stderr))
    })
}

fn sha256_hex(bytes: &[u8]) -> String {
    Sha256::digest(bytes).iter().map(|byte| format!("{byte:02x}")).collect()
}

fn snapshot(root: &Path) -> BTreeMap<String, Vec<u8>> {
    fn walk(base: &Path, dir: &Path, out: &mut BTreeMap<String, Vec<u8>>) {
        let mut entries: Vec<_> = fs::read_dir(dir).unwrap().map(|entry| entry.unwrap()).collect();
        entries.sort_by_key(|entry| entry.file_name());
        for entry in entries {
            let path = entry.path();
            let rel = path.strip_prefix(base).unwrap().to_string_lossy().replace('\\', "/");
            let meta = fs::symlink_metadata(&path).unwrap();
            assert!(!meta.file_type().is_symlink(), "unexpected symlink: {}", path.display());
            if meta.is_dir() {
                walk(base, &path, out);
            } else {
                out.insert(rel, fs::read(&path).unwrap());
            }
        }
    }
    let mut out = BTreeMap::new();
    if root.exists() {
        walk(root, root, &mut out);
    }
    out
}

fn tree_paths(root: &Path) -> BTreeSet<String> {
    fn walk(base: &Path, dir: &Path, out: &mut BTreeSet<String>) {
        let mut entries: Vec<_> = fs::read_dir(dir).unwrap().map(|entry| entry.unwrap()).collect();
        entries.sort_by_key(|entry| entry.file_name());
        for entry in entries {
            let path = entry.path();
            let rel = path.strip_prefix(base).unwrap().to_string_lossy().replace('\\', "/");
            let meta = fs::symlink_metadata(&path).unwrap();
            assert!(!meta.file_type().is_symlink(), "unexpected symlink: {}", path.display());
            if meta.is_dir() {
                out.insert(format!("{rel}/"));
                walk(base, &path, out);
            } else {
                out.insert(rel);
            }
        }
    }
    let mut out = BTreeSet::new();
    if root.exists() {
        walk(root, root, &mut out);
    }
    out
}

fn install_and_check_manifests(target: &Path) {
    let manifest_bytes = fs::read(target.join(".verbatim-manifest.json")).unwrap();
    assert!(manifest_bytes.ends_with(b"\n"), "manifest ends with a trailing newline");
    let manifest: Value = serde_json::from_slice(&manifest_bytes).unwrap();
    assert_eq!(manifest["command"], "torcho config skill install");
    assert_eq!(manifest["version"], 1);
    let files = manifest["files"].as_object().unwrap();
    assert_eq!(files.len(), REFERENCES.len() + 1);
    assert!(!files.contains_key(".verbatim-manifest.json"));
    for (rel, digest) in files {
        let bytes = fs::read(target.join(rel)).unwrap();
        assert_eq!(digest.as_str().unwrap(), sha256_hex(&bytes), "manifest digest for {rel}");
    }

    let source = SKILL;
    let installed = fs::read_to_string(target.join("SKILL.md")).unwrap();
    let digest = sha256_hex(source.as_bytes());
    let header = format!("<!-- managed-by: torcho config skill install; sha256:{digest} -->");
    assert_eq!(installed.matches(&header).count(), 1, "one managed header");
    assert_eq!(installed.lines().nth(4), Some(header.as_str()), "header follows the frontmatter");
    assert!(installed.starts_with("---\nname: torcho\n"));
    assert_eq!(
        installed.replacen(&format!("{header}\n"), "", 1),
        source,
        "installed SKILL.md is the source plus header"
    );
    for (rel, text) in REFERENCES {
        assert_eq!(fs::read(target.join(rel)).unwrap(), text.as_bytes(), "installed bytes for {rel}");
    }
}

#[test]
fn torcho_skill_prints_supervision_source_offline() {
    let scratch = Scratch::new("print");
    let out = scratch.run(&["--skill"]);
    assert!(out.status.success(), "stderr: {}", String::from_utf8_lossy(&out.stderr));
    assert_eq!(out.stdout, SKILL.as_bytes());
    let manual = std::str::from_utf8(&out.stdout).unwrap();
    for needle in ["## State machine", "torcho group send", "decision pending:", "Conclusion:"] {
        assert!(manual.contains(needle), "torcho --skill misses {needle:?}");
    }
    assert!(out.stderr.is_empty());
    scratch.assert_offline();
    assert_eq!(tree_paths(&scratch.home()), BTreeSet::new());

    let extra = scratch.run(&["--skill", "--json"]);
    assert!(!extra.status.success(), "--skill with an extra argument is a usage error");
    assert_ne!(extra.stdout, SKILL.as_bytes());
    scratch.assert_offline();
}

#[test]
fn torcho_skill_install_global_writes_managed_tree_without_symlinks() {
    let scratch = Scratch::new("global");
    let out = scratch.run(&["config", "skill", "install", "--global"]);
    assert!(out.status.success(), "stderr: {}", String::from_utf8_lossy(&out.stderr));
    let value = stdout_json(&out);
    let target = scratch.target(true);
    assert_eq!(value["scope"], "global");
    assert_eq!(value["command"], "torcho config skill install");
    assert_eq!(value["target"], target.display().to_string());
    let files: Vec<&str> = value["files"].as_array().unwrap().iter().map(|v| v.as_str().unwrap()).collect();
    assert_eq!(files, TARGET_FILES);

    let expected = BTreeSet::from([
        ".agents/".to_string(),
        ".agents/skills/".to_string(),
        ".agents/skills/torcho/".to_string(),
        ".agents/skills/torcho/.verbatim-manifest.json".to_string(),
        ".agents/skills/torcho/SKILL.md".to_string(),
        ".agents/skills/torcho/references/".to_string(),
        ".agents/skills/torcho/references/agent-skill-boundaries.org".to_string(),
        ".agents/skills/torcho/references/worked-examples.md".to_string(),
        ".agents/skills/torcho/references/roles-and-profiles.md".to_string(),
        ".agents/skills/torcho/references/capabilities-and-tokens.md".to_string(),
        ".agents/skills/torcho/references/lifecycle-and-rounds.md".to_string(),
        ".agents/skills/torcho/references/admission-and-graph.md".to_string(),
        ".agents/skills/torcho/references/swarm.md".to_string(),
        ".agents/skills/torcho/references/worktree-provisioning.md".to_string(),
    ]);
    assert_eq!(tree_paths(&scratch.home()), expected);
    install_and_check_manifests(&target);
    scratch.assert_offline();

    let before = snapshot(&target);
    let again = scratch.run(&["config", "skill", "install", "--global"]);
    assert!(again.status.success(), "stderr: {}", String::from_utf8_lossy(&again.stderr));
    assert_eq!(snapshot(&target), before, "manifest and payload bytes are deterministic");
}

#[test]
fn torcho_skill_install_project_writes_only_the_project_and_keeps_unmanaged_files() {
    let scratch = Scratch::new("project");
    let out = scratch.run(&["config", "skill", "install"]);
    assert!(out.status.success(), "stderr: {}", String::from_utf8_lossy(&out.stderr));
    let value = stdout_json(&out);
    let target = scratch.target(false);
    assert_eq!(value["scope"], "project");
    assert_eq!(Path::new(value["target"].as_str().unwrap()), fs::canonicalize(&target).unwrap());
    assert_eq!(tree_paths(&scratch.home()), BTreeSet::new(), "project install must not create the global tree");
    install_and_check_manifests(&target);

    let unmanaged = target.join("notes.md");
    fs::write(&unmanaged, "keep me\n").unwrap();
    let again = scratch.run(&["config", "skill", "install"]);
    assert!(again.status.success(), "stderr: {}", String::from_utf8_lossy(&again.stderr));
    assert_eq!(fs::read_to_string(&unmanaged).unwrap(), "keep me\n", "install keeps unmanaged files");

    let check = scratch.run(&["config", "skill", "check"]);
    assert_eq!(check.status.code(), Some(1), "stderr: {}", String::from_utf8_lossy(&check.stderr));
    let checked = stdout_json(&check);
    assert_eq!(checked["ok"], false, "check reports unmanaged files");
    assert!(
        checked["differences"]
            .as_array()
            .unwrap()
            .iter()
            .any(|entry| entry["path"] == "notes.md" && entry["state"] == "unexpected"),
        "{checked}"
    );
    assert_eq!(fs::read_to_string(&unmanaged).unwrap(), "keep me\n");
    scratch.assert_offline();
}

#[test]
fn torcho_skill_check_reports_unexpected_old_files_under_references() {
    let scratch = Scratch::new("old-reference");
    assert!(scratch.run(&["config", "skill", "install", "--global"]).status.success());
    let target = scratch.target(true);
    let old = target.join("references/retired-guide.md");
    fs::write(&old, "old guide\n").unwrap();
    let check = scratch.run(&["config", "skill", "check", "--global"]);
    assert_eq!(check.status.code(), Some(1), "stderr: {}", String::from_utf8_lossy(&check.stderr));
    let value = stdout_json(&check);
    assert_eq!(value["ok"], false, "{value}");
    assert!(
        value["differences"]
            .as_array()
            .unwrap()
            .iter()
            .any(|entry| { entry["path"] == "references/retired-guide.md" && entry["state"] == "unexpected" }),
        "{value}"
    );
    assert!(fs::read_to_string(&old).unwrap().contains("old guide"), "check leaves the file in place");
    scratch.assert_offline();
}

#[test]
fn torcho_skill_install_global_without_home_writes_nothing() {
    for empty in [false, true] {
        let scratch = Scratch::new(if empty { "empty-home" } else { "unset-home" });
        let mut cmd = scratch.command(&["config", "skill", "install", "--global"]);
        if empty {
            cmd.env("HOME", "");
        } else {
            cmd.env_remove("HOME");
        }
        let out = cmd.output().unwrap();
        assert!(!out.status.success(), "global install must refuse without HOME");
        let stderr = String::from_utf8_lossy(&out.stderr);
        assert!(stderr.contains("HOME"), "error names HOME: {stderr}");
        assert_eq!(tree_paths(&scratch.root), BTreeSet::from(["project/".to_string()]), "nothing was written");
    }
}

#[cfg(windows)]
#[test]
fn torcho_skill_global_falls_back_to_userprofile_and_refuses_without_both() {
    let scratch = Scratch::new("userprofile");
    let profile = scratch.root.join("profile");
    let mut cmd = scratch.command(&["config", "skill", "install", "--global"]);
    cmd.env_remove("HOME").env("USERPROFILE", &profile);
    let out = cmd.output().unwrap();
    assert!(out.status.success(), "stderr: {}", String::from_utf8_lossy(&out.stderr));
    let target = profile.join(".agents/skills/torcho");
    install_and_check_manifests(&target);
    let mut check = scratch.command(&["config", "skill", "check", "--global"]);
    check.env_remove("HOME").env("USERPROFILE", &profile);
    assert!(check.output().unwrap().status.success());
    let mut neither = scratch.command(&["config", "skill", "install", "--global"]);
    neither.env_remove("HOME").env_remove("USERPROFILE");
    let out = neither.output().unwrap();
    assert!(!out.status.success(), "global install must refuse without HOME and USERPROFILE");
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(stderr.contains("HOME") && stderr.contains("USERPROFILE"), "error names both variables: {stderr}");
}

#[test]
fn torcho_skill_check_passes_after_install_and_writes_nothing() {
    let scratch = Scratch::new("check-ok");
    assert!(scratch.run(&["config", "skill", "install", "--global"]).status.success());
    let target = scratch.target(true);
    let before = snapshot(&target);
    let out = scratch.run(&["config", "skill", "check", "--global", "--full"]);
    assert!(out.status.success(), "stderr: {}", String::from_utf8_lossy(&out.stderr));
    let value = stdout_json(&out);
    assert_eq!(value["ok"], true);
    assert_eq!(value["target"], target.display().to_string());
    let files = value["files"].as_array().unwrap();
    assert_eq!(files.len(), TARGET_FILES.len());
    for entry in files {
        assert_eq!(entry["state"], "matching", "{entry}");
        assert!(TARGET_FILES.contains(&entry["path"].as_str().unwrap()));
    }
    assert!(value["differences"].as_array().unwrap().is_empty());
    assert_eq!(snapshot(&target), before, "check leaves the tree byte-identical");
    scratch.assert_offline();
}

#[test]
fn torcho_skill_check_reports_tampered_file_as_differing() {
    let scratch = Scratch::new("tamper");
    assert!(scratch.run(&["config", "skill", "install", "--global"]).status.success());
    let target = scratch.target(true);
    let boundary = target.join("references/agent-skill-boundaries.org");
    fs::write(&boundary, format!("{BOUNDARIES}tampered\n")).unwrap();
    let before = snapshot(&target);
    let out = scratch.run(&["config", "skill", "check", "--global"]);
    assert!(!out.status.success(), "drift exits non-zero");
    assert_eq!(out.status.code(), Some(1));
    let value = stdout_json(&out);
    assert_eq!(value["ok"], false);
    let differences = value["differences"].as_array().unwrap();
    assert!(
        differences.iter().any(|d| d["path"] == "references/agent-skill-boundaries.org" && d["state"] == "differing"),
        "tampered path named as differing: {differences:?}"
    );
    assert_eq!(snapshot(&target), before, "drifted check leaves the tree byte-identical");
    scratch.assert_offline();
}

#[test]
fn torcho_skill_check_reports_deleted_file_as_missing_and_keeps_it_deleted() {
    let scratch = Scratch::new("missing");
    assert!(scratch.run(&["config", "skill", "install", "--global"]).status.success());
    let target = scratch.target(true);
    let skill = target.join("SKILL.md");
    fs::remove_file(&skill).unwrap();
    let before = snapshot(&target);
    let out = scratch.run(&["config", "skill", "check", "--global"]);
    assert!(!out.status.success(), "missing file exits non-zero");
    assert_eq!(out.status.code(), Some(1));
    let value = stdout_json(&out);
    assert_eq!(value["ok"], false);
    let differences = value["differences"].as_array().unwrap();
    assert!(
        differences.iter().any(|d| d["path"] == "SKILL.md" && d["state"] == "missing"),
        "deleted path named as missing: {differences:?}"
    );
    assert!(!skill.exists(), "check must not recreate the missing file");
    assert_eq!(snapshot(&target), before, "missing check leaves the tree byte-identical");
    scratch.assert_offline();
}

#[test]
fn torcho_skill_check_reports_manifest_digest_drift_even_when_payloads_match() {
    let scratch = Scratch::new("manifest-drift");
    assert!(scratch.run(&["config", "skill", "install"]).status.success());
    let target = scratch.target(false);
    let manifest_path = target.join(".verbatim-manifest.json");
    let text = fs::read_to_string(&manifest_path).unwrap();
    let manifest: Value = serde_json::from_str(&text).unwrap();
    let old_digest = manifest["files"]["SKILL.md"].as_str().unwrap().to_string();
    let new_digest = format!("{}{}", if old_digest.starts_with('0') { '1' } else { '0' }, &old_digest[1..]);
    fs::write(&manifest_path, text.replace(&old_digest, &new_digest)).unwrap();
    let out = scratch.run(&["config", "skill", "check", "--full"]);
    assert!(!out.status.success());
    let value = stdout_json(&out);
    assert_eq!(value["ok"], false);
    let differences = value["differences"].as_array().unwrap();
    assert!(
        differences.iter().any(|d| d["path"] == ".verbatim-manifest.json" && d["state"] == "differing"),
        "manifest drift is named: {differences:?}"
    );
    for entry in value["files"].as_array().unwrap() {
        let path = entry["path"].as_str().unwrap();
        if path == "SKILL.md" || REFERENCES.iter().any(|(rel, _)| *rel == path) {
            assert_eq!(entry["state"], "matching", "payload files still match: {entry}");
        }
    }
    scratch.assert_offline();
}

#[test]
fn torcho_skill_check_reports_unreadable_file() {
    let scratch = Scratch::new("unreadable");
    assert!(scratch.run(&["config", "skill", "install"]).status.success());
    let target = scratch.target(false);
    let boundary = target.join("references/agent-skill-boundaries.org");
    fs::remove_file(&boundary).unwrap();
    fs::create_dir(&boundary).unwrap();
    let out = scratch.run(&["config", "skill", "check"]);
    assert!(!out.status.success());
    let value = stdout_json(&out);
    assert_eq!(value["ok"], false);
    let differences = value["differences"].as_array().unwrap();
    assert!(
        differences.iter().any(|d| {
            d["path"] == "references/agent-skill-boundaries.org"
                && d["state"] == "unreadable"
                && d["detail"].as_str().is_some_and(|detail| !detail.is_empty())
        }),
        "unreadable path names the OS error: {differences:?}"
    );
    assert!(boundary.is_dir(), "check leaves the observed path untouched");
    scratch.assert_offline();
}

#[test]
fn install_local_refreshes_global_skill_through_installed_torcho_before_restart() {
    let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("../..");
    let script = fs::read_to_string(root.join("scripts/install-local.sh")).unwrap();
    let torcho_installed = script.find("mv -f \"$bin/torcho.new\" \"$bin/torcho\"").unwrap();
    let backup = script.find("cp -R \"$skill_dir\" \"$backup/torcho-skill\"").unwrap();
    let absent = script.find(": > \"$backup/torcho-skill.absent\"").unwrap();
    let install = script.find("\"$bin/torcho\" config skill install --global").unwrap();
    let check = script.find("\"$bin/torcho\" config skill check --global").unwrap();
    let restart = script.find("sh scripts/restart-core.sh").unwrap();
    assert!(
        torcho_installed < backup && backup < install && install < check && check < restart,
        "backup, install, and check run after torcho install and before restart"
    );
    assert!(backup < absent && absent < install, "absent marker branch precedes the refresh");
    let token_prep = script.find("\nprepare_coordinator_token\n").expect("token preparation call");
    assert!(token_prep < script.find("cargo build").unwrap(), "token preparation precedes the build");
    assert!(token_prep < restart, "token preparation precedes restart");
    assert!(script.contains("openssl rand -hex 32"), "missing token is generated with openssl");
    assert!(
        script.contains("token_dir=\"${XDG_CONFIG_HOME:-$HOME/.config}/torcho\""),
        "token path resolves under the XDG config home"
    );
    assert!(script.contains("HC_INSTALL_NO_SKILL"), "opt-out flag is honoured");
    assert!(script.contains("skipping torcho skill refresh (HC_INSTALL_NO_SKILL=1)"), "skip line is printed");
    assert!(
        !script.contains("\"$target_dir/release/torcho\" skill"),
        "skill steps never run the external-volume build output"
    );
}
