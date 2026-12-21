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
    for needle in ["planner-1", "node-1", "UUID", "current core", "FORMAT_VERSION 3", "core-state.json"] {
        assert!(stub.contains(needle), "the stub misses {needle:?}");
    }
    assert!(stub.contains("subordinate role"), "the stub names planner delegation");
    assert!(stub.contains("architect may delegate any work role"), "the stub names architect delegation");
    assert!(stub.contains("researcher"), "the stub names the read-only researcher");
    assert!(stub.contains("prefer a planner"), "the stub carries the architect default guidance");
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
    let observe = supervision
        .split_once("## Observe and remind while a run is executing")
        .expect("supervision manual carries the observe-and-remind section")
        .1
        .split_once("## Handover, recovery, and completion")
        .or_else(|| supervision.split_once("## Handover, recovery, and reaping"))
        .expect("observe-and-remind section ends before handover")
        .0;
    let outside_observe = supervision.replace(observe, "");
    for command in ["torcho read <id...>", "torcho send <run_id> <text>"] {
        assert!(observe.contains(command), "observe-and-remind section names {command}");
    }
    assert!(observe.contains("hc wait <terminal>"), "observe-and-remind keeps ordinary hc wait guidance");
    assert!(observe.contains("ordinary terminals use `hc read` and `hc send`"));
    for terminal_command in ["hc read", "hc wait"] {
        assert!(
            !outside_observe.contains(terminal_command),
            "supervision manual keeps {terminal_command} inside the observe-and-remind section"
        );
    }
    assert!(!outside_observe.contains("hc send"), "supervision manual does not route supervised sends through hc");
    for supervised in [
        "TORCHO_COORDINATOR_TOKEN",
        "TORCHO_LEASE_TOKEN",
        "TORCHO_LEASE_GENERATION",
        "TORCHO_WORKTREE_ROOT",
        "${XDG_CONFIG_HOME:-$HOME/.config}/torcho/coordinator.token",
        "0600",
        "install-local",
    ] {
        assert!(supervision.contains(supervised), "supervision manual must state the token rules: {supervised}");
    }
    assert!(supervision.contains("name: torcho"), "supervision manual opens with torcho frontmatter");
    assert!(supervision.contains("For terminal operations,\nrun `hc --skill`."), "supervision points to hc --skill");
}

#[test]
fn supervision_manual_documents_sessions_roles_mounts_and_pi_rules() {
    for needle in [
        "## Session boundary",
        "HC_SESSION",
        "HC_TERMINAL_SOCKET",
        "HC_TERMINAL_ID",
        "TORCHO_LEASE_TOKEN",
        "TORCHO_LEASE_GENERATION",
        "TORCHO_COORDINATOR_TOKEN",
        "TORCHO_WORKTREE_ROOT",
        "--role",
        "## Work roles and profiles",
        "| Work role | Permission ceiling |",
        "torcho authority roles",
        "torcho authority roles planner --json",
        "--checkout <path>",
        "invalid_role_profile",
        "role_skill_not_found",
        "## Swarm boards",
        "torcho swarm",
        "references/swarm.md",
        "built-in role contract",
        "## Profile supplement",
        "unknown frontmatter keys",
        "## Long-lived and one-shot runs",
        "`planner`, `architect`, and",
        "`coordinator` runs are long-lived by default",
        "is one-shot by default",
        "including `reviewer`",
        "rounds[]",
        "## Observe and remind while a run is executing",
        "torcho read <id...>",
        "--tail <bytes>",
        "capped independently",
        "torcho send <run_id> <text>",
        "coordinator token",
        "original live binding",
        "For ordinary terminals use `hc read` and",
        "recorded round-end `final_text`",
        "adds nothing to `rounds[]`",
        "agent treats input during a turn as steering",
        "delivers it after the current assistant turn finishes its tool calls",
        "are not steerable mid-run",
        "waits for a person's unfinished draft before typing",
        "--if idle|working",
        "--wait",
        "--force",
        "`torcho wait <run_id>` waits for run state",
        "`hc wait <terminal>` waits for the terminal to stop working",
        "differs from the round-end back-propagation and next",
        "torcho kill <run_id>",
        "A coordinator may delegate all ten work roles.",
        "An architect may delegate any",
        "direct delegation is permitted",
        "prefer delegating a planner",
        "A planner may delegate only",
        "it cannot delegate `planner`,",
        "`researcher` is a dispatchable read-only subagent",
        "cannot delegate, create or merge or remove a workspace",
        "requires a report through the final trailing output",
        "parent_terminal",
        "precedence over a coordinator token",
        "never reads",
        "--window auto|tab|none",
        "herdr.space",
        "desktop_space_unavailable",
        "- **Chain.**",
        "--chain",
        "torcho decision answer",
        "decision pending:",
    ] {
        assert!(SKILL.contains(needle), "supervision manual misses {needle:?}");
    }
    for needle in [
        "torcho.role",
        "torcho.perm",
        "torcho.title",
        "torcho.run",
        "herdr.space",
        "desktop_space_unavailable",
        "<work-role>-<short>",
        "TORCHO_ROLE",
        "TORCHO_PERM",
        "TORCHO_TITLE",
        "TORCHO_RUN_ID",
        "TORCHO_SKILLS",
        "TORCHO_ROLE_FILE",
        "$XDG_CONFIG_HOME/torcho/roles/<role>.md",
        "<checkout>/.torcho/roles/<role>.md",
        "invalid_role_profile",
        "role_skill_not_found",
        "torcho authority roles <role>",
        "--checkout <path>",
        "<state>/orchestration/roles/<run_id>.md",
        "template body, role body, task text",
        "effective permission recorded at admission",
        "reuse a workspace with `--workspace`",
        "outranks a valid run capability",
        "A coordinator may delegate all ten work roles.",
        "An architect may delegate any",
        "its default guidance prefers delegating a planner",
        "while direct delegation stays permitted",
        "`researcher` is a dispatchable read-only subagent",
        "cannot delegate, create, merge, or remove a workspace, acquire",
        "delegation.may_delegate",
        "delegation.guidance",
        "--append-system-prompt",
        "--no-skills",
        "-ns",
        "built-in role contract",
        "## Profile supplement",
        "unknown frontmatter key",
        "$XDG_CONFIG_HOME/torcho/roles/<role>.md",
        "<checkout>/.agents/skills/<name>",
        "<checkout>/.pi/skills/<name>",
        "$HOME/.pi/agent/skills/<name>",
        "$HOME/.agents/skills/<name>",
        "Conclusion:",
        "Evidence:",
        "Uncovered:",
        "does not parse this contract",
    ] {
        assert!(ROLES_AND_PROFILES.contains(needle), "roles reference misses {needle:?}");
    }
    for needle in [
        "## Long-lived and one-shot runs details",
        "`planner`, `architect`, and",
        "`coordinator` runs are long-lived by default",
        "is one-shot by default",
        "--survival ephemeral_parent --reclaim-policy when_done",
        "rounds[]",
        "`round`, `state`, `ended_ms`, `final_text`, and `delivered_ms`",
        "last 20 non-empty lines, each cut to 300 characters",
        "notes = false",
        "torcho send <run_id> <text>",
        "mid-turn input",
        "--window auto",
        "desktop_space_unavailable",
        "nor adds an entry to `rounds[]`",
        "Read the live screen with `torcho read <run_id>`",
        "Observe and remind while a run is executing",
        "torcho kill <run_id>",
        "A read-only `researcher` child uses the one-shot defaults",
        "record the calling terminal as `parent_terminal`",
        "OSC 7501",
        "ordered chain",
        "torcho decision answer",
        "observed exit plus complete step evidence",
    ] {
        assert!(LIFECYCLE_AND_ROUNDS.contains(needle), "lifecycle reference misses {needle:?}");
    }
    for needle in [
        "## Capabilities and tokens details",
        "TORCHO_COORDINATOR_TOKEN",
        "${XDG_CONFIG_HOME:-$HOME/.config}/torcho/coordinator.token",
        "mode 0600",
        "scripts/install-local.sh",
        "coordinator_token_rejected",
        "torcho doctor --clear-barrier 'checked recovery state'",
        "run_capability",
        "valid run capability takes precedence over any",
        "Lowered profile permissions govern this check",
        "read-only `researcher` run resolves to `reviewer`",
        "not an OS",
        "TORCHO_RUN_ID",
    ] {
        assert!(CAPABILITIES_AND_TOKENS.contains(needle), "capabilities reference misses {needle:?}");
    }
    for text in [
        SKILL,
        BOUNDARIES,
        WORKED_EXAMPLES,
        ROLES_AND_PROFILES,
        CAPABILITIES_AND_TOKENS,
        LIFECYCLE_AND_ROUNDS,
        ADMISSION_AND_GRAPH,
        SWARM,
        WORKTREE_PROVISIONING,
    ] {
        assert!(!text.contains("HC_ORCH_"), "skill sources use torcho variable names");
        assert!(!text.contains("--parent"), "delegate has no --parent flag");
        assert!(!text.contains("there is no torcho send or read command"), "run terminal I/O is part of torcho");
    }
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
        "torcho workspace create",
        "torcho workspace cleanup-output",
        "DiscardAuthorization",
        "needs_authority",
        "provisioning-receipts.json",
    ] {
        assert!(WORKTREE_PROVISIONING.contains(needle), "worktree provisioning reference misses {needle:?}");
    }
    assert!(
        !WORKTREE_PROVISIONING.contains("needs_human"),
        "worktree provisioning reference must use needs_authority instead of needs_human"
    );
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
    let pointer = SKILL
        .split_once("## Swarm boards")
        .expect("supervision manual carries the swarm section")
        .1
        .split_once("## Report deliverables")
        .expect("swarm section ends before report deliverables")
        .0;
    for needle in ["torcho swarm", "references/swarm.md", "single writer", "killed", "without"] {
        assert!(pointer.contains(needle), "swarm pointer misses {needle:?}");
    }
}

#[test]
fn role_reference_skill_search_order_matches_the_code_order() {
    let reference = ROLES_AND_PROFILES;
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
fn supervision_manual_install_section_is_conditional() {
    for needle in [
        "only when this manual came from `torcho --skill`",
        "needs no repeat",
        "`.pi/skills/torcho/`",
        "$HOME/.agents/skills/torcho/",
        "refuses without writing when `HOME` is unset or",
        "managed sha256 header",
        "`references/` files verbatim",
        "`.verbatim-manifest.json` last",
        "no symlink",
        "no deletion of unmanaged files",
        "strictly read-only",
        "missing, differing, or unreadable",
        "neither verb connects to core",
        "every managed path with its state item by item",
    ] {
        assert!(SKILL.contains(needle), "conditional install section misses {needle:?}");
    }
    assert!(
        !SKILL.contains("torcho config skill install --global"),
        "install section is not an unconditional command list"
    );
}

#[test]
fn supervision_manual_documents_report_deliverable_location_convention() {
    assert!(SKILL.len() < 48_000, "supervision manual stays under 48 KB: {} bytes", SKILL.len());
    for needle in [
        "## Report deliverables",
        "<checkout>/.torcho/planning/",
        "`.torcho/planning/` to the checkout `.gitignore`",
        "torcho itself never edits a target repository's `.gitignore`",
        "explicitly designates as a committed deliverable",
        "tspec evidence",
        "Run report disposition",
        "source\nof truth for role configuration",
    ] {
        assert!(SKILL.contains(needle), "supervision manual misses report deliverable text {needle:?}");
    }
}

#[test]
fn supervision_manual_documents_batch_reads_dispatch_and_exit_codes() {
    for needle in [
        "## Batch reads and explicit batch dispatch",
        "Batch reads are zero-side-effect",
        "one CLI command sends one API request",
        "torcho get <id...> [--full]",
        "torcho batch <request-id...>",
        "torcho graph <change...>",
        "torcho read <id...> [--tail <bytes>]",
        "torcho workspace preflight <worktreeUUID...>",
        "torcho dispatch <checkout> <request-id>",
        "--task openspec:<change>:<orgId>",
        "existing registered",
        "creates new Node and Agent entities",
        "no legacy Run record",
        "run.delegate",
        "content_fingerprint",
        "(core_id, store_id, request_id)",
        "idempotency_conflict",
        "in-progress",
        "unknown items keep binding and occupancy",
        "pre-commit refusal",
        "post-commit partial or total failure",
        "in-progress duplicate hit",
        "never credentials or tokens",
    ] {
        assert!(SKILL.contains(needle), "batch supervision manual misses {needle:?}");
    }
    let stub = include_str!("../../../skills/torcho/SKILL.md");
    for needle in [
        "torcho get <id...>",
        "torcho batch <request-id...>",
        "torcho graph <change...>",
        "torcho read <id...>",
        "torcho workspace preflight <worktreeUUID...>",
        "torcho dispatch <checkout> <request-id>",
        "content_fingerprint",
        "pre-commit refusal",
        "post-commit partial or total failure",
        "in-progress duplicate hit",
    ] {
        assert!(stub.contains(needle), "torcho stub misses batch text {needle:?}");
    }
    assert!(!SKILL.contains("Retry"), "supervision manual keeps retired Retry semantics out");
    assert!(!SKILL.contains("lease."), "supervision manual keeps retired lease.* methods out");
    assert!(!stub.contains("Retry"), "torcho stub keeps retired Retry semantics out");
    assert!(!stub.contains("lease."), "torcho stub keeps retired lease.* methods out");
}

#[test]
fn torcho_manuals_keep_record_reclaim_separate_from_worktree_removal() {
    for needle in [
        "reclaims the run record only when every gate fact holds",
        "The coordinator or session owner who dispatched the run owns physical worktree removal, not the worker",
        "`uncommitted` (git status --porcelain, which counts untracked files)",
        "`unmerged`, `git lock`,\nactive occupancy, retained binding intent, and the recovery barrier all clear",
        "Only `torcho workspace remove <workspace_id> <target>` deletes a torcho-managed",
        "never use bare `git worktree remove` or `rm -rf`",
        "Orca cleanup must not touch\ntorcho-registered worktrees, and the two metadata sets are never mixed",
        "Physical worktree removal is always the coordinator's separate",
    ] {
        assert!(SKILL.contains(needle), "supervision manual misses cleanup rule {needle:?}");
    }
    for needle in [
        "Reclaim policy governs only the\nrun record",
        "`torcho workspace preflight <workspace_id> <target>`",
        "`torcho workspace remove <workspace_id> <target>`",
    ] {
        assert!(LIFECYCLE_AND_ROUNDS.contains(needle), "lifecycle reference misses cleanup rule {needle:?}");
    }
    for needle in [
        "torcho workspace preflight <workspace_id> <target>",
        "torcho workspace remove <workspace_id> <target>",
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
        "supervised multi-agent runs",
        "delegate",
        "tspec change, task, or task set",
        "isolated worktrees",
        "single-writer exclusivity",
        "readiness and conflicts",
        "declared acceptance commands",
        "torcho decision",
        "orphans",
        "parent terminal exit",
        "多代理监督派发",
        "写租约",
        "孤儿接手",
        "验收卡住",
        "workspace",
        "lease",
        "verify",
        "decide",
        "ls --handover",
        "delegate --workspace",
        "board",
        "torcho --skill",
        "torcho config skill install/check",
        "--direct",
        "no tspec change",
        "planner",
        "rounds",
        "back-propagation",
        "upstream exit",
        ".torcho/planning",
        "torcho graph",
        "tspec task graph",
        "wave view",
        "skill-creator work and does not trigger it",
        "tspec doc edits without delegate/lease/wait/graph admission do not trigger it",
    ] {
        assert!(description.contains(needle), "description misses {needle:?}");
    }
    let body = SKILL.split("---\n").nth(2).expect("body after frontmatter");
    assert!(body.lines().count() < 500, "manual body lines: {}", body.lines().count());
    for needle in [
        "tspec task graph",
        "leftmost",
        "same column",
        "torcho graph",
        "unique id prefix of at least 4 characters",
        "An ambiguous selector is refused",
        "references/worked-examples.md",
        "references/roles-and-profiles.md",
        "references/capabilities-and-tokens.md",
        "references/admission-and-graph.md",
        "references/lifecycle-and-rounds.md",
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
    assert!(WORKED_EXAMPLES.contains("## Normal delegated run"));
    assert!(WORKED_EXAMPLES.contains("## Direct task"));
    assert!(WORKED_EXAMPLES.contains("## Orphan handover"));
    assert!(WORKED_EXAMPLES.contains("### Ordered chain"));
}

#[test]
fn the_migrated_boundaries_reference_names_torcho_and_tspec_as_authority() {
    let boundaries = BOUNDARIES;
    assert!(boundaries.starts_with("#+TITLE:"), "org title keyword stays on the first line");
    assert!(boundaries.contains("torcho --skill"));
    assert!(boundaries.contains("tspec"));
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
    for needle in [
        "planner-1",
        "node-1",
        "550e8400-e29b-41d4-a716-446655440000",
        "UUID",
        "current core",
        "FORMAT_VERSION 3",
        "core-state.json",
        "automatically migrate",
    ] {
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
    assert!(check.status.success(), "stderr: {}", String::from_utf8_lossy(&check.stderr));
    assert_eq!(stdout_json(&check)["ok"], true, "check ignores unmanaged files");
    assert_eq!(fs::read_to_string(&unmanaged).unwrap(), "keep me\n");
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
    let out = scratch.run(&["config", "skill", "check", "--global"]);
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
    let out = scratch.run(&["config", "skill", "check"]);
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
