//! Brand-surface regression: user-visible copy presents Torcho while the inner
//! herdr-core runtime keeps its package, binaries, bundle, paths, environment,
//! protocol literals and terminal labels unchanged.

use std::fs;
use std::path::{Path, PathBuf};

const RETIRED_BRAND: [&str; 12] = [
    "Herdr Desktop",
    "Herdr Cloud",
    "outside Herdr",
    "Herdr's environment",
    "Herdr/Orca",
    "retry from Herdr",
    "open Herdr",
    "newer Herdr",
    "Herdr requires TLS 1.3",
    "Herdr terminals",
    "Herdr window",
    "Herdr mods",
];

const MANUALS: [&str; 10] = [
    "admission-and-graph.md",
    "boundaries.org",
    "capabilities-and-tokens.md",
    "lifecycle-and-rounds.md",
    "roles-and-profiles.md",
    "supervision.md",
    "swarm.md",
    "terminal.md",
    "worked-examples.md",
    "worktree-provisioning.md",
];

fn repo_root() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("../..")
}

fn read(rel: &str) -> String {
    let path = repo_root().join(rel);
    fs::read_to_string(&path).unwrap_or_else(|error| panic!("cannot read {}: {error}", path.display()))
}

fn assert_contains(label: &str, text: &str, needle: &str) {
    assert!(text.contains(needle), "{label} misses {needle:?}");
}

fn assert_no_retired_brand(label: &str, text: &str) {
    for phrase in RETIRED_BRAND {
        assert!(!text.contains(phrase), "{label} still carries retired brand phrase {phrase:?}");
    }
}

fn assert_brand_only_in_artifact_names(label: &str, text: &str) {
    let mut rest = text;
    while let Some(at) = rest.find("Herdr") {
        let after = &rest[at + "Herdr".len()..];
        assert!(after.starts_with(" Core"), "{label} carries product-brand Herdr outside the Torcho Core artifact name");
        rest = after;
    }
}

#[test]
fn readme_presents_torcho_as_outer_orchestration_and_keeps_fork_acknowledgment() {
    let readme = read("README.md");
    let opening = readme.lines().take_while(|line| !line.starts_with("## ")).collect::<Vec<_>>().join("\n");
    assert_contains(
        "README opening",
        &opening,
        "Torcho is the outer orchestration system wrapping `herdr-core` (`hc`)",
    );
    assert_contains("README opening", &opening, "Torcho Desktop window and layout");
    for needle in [
        "outside Torcho",
        "## Fork acknowledgment",
        "herdrdev/herdr",
        "`herdr-core`",
        "`hc`",
        "`torcho`",
        "`Torcho Core.app`",
        "`dev.herdr.core`",
        "`~/.local/bin`",
        "`~/.config/herdr-core/config.toml`",
        "`%APPDATA%\\herdr-core\\config.toml`",
        "cargo build --locked -p herdr-core",
    ] {
        assert_contains("README.md", &readme, needle);
    }
    assert_no_retired_brand("README.md", &readme);
    assert_brand_only_in_artifact_names("README.md", &readme);
}

#[test]
fn info_plist_keeps_bundle_identity_and_uses_torcho_terminal_purposes() {
    let plist = read("distribution/macos-Info.plist");
    for kept in [
        "<key>CFBundleIdentifier</key><string>dev.herdr.core</string>",
        "<key>CFBundleName</key><string>Torcho Core</string>",
        "<key>CFBundleDisplayName</key><string>Torcho Core</string>",
        "<key>CFBundleExecutable</key><string>herdr-core</string>",
    ] {
        assert_contains("macos-Info.plist", &plist, kept);
    }
    let mut purposes = 0;
    for line in plist.lines().filter(|line| line.contains("UsageDescription")) {
        purposes += 1;
        assert!(
            line.contains("<string>Programs running in Torcho terminals "),
            "macos-Info.plist purpose line does not use Torcho terminals: {line}"
        );
    }
    assert!(purposes >= 15, "expected the privacy purpose strings, found {purposes}");
    assert!(!plist.contains("Herdr terminals"), "macos-Info.plist still carries Herdr terminals");
}

#[test]
fn outer_docs_use_torcho_copy_and_keep_artifact_and_provenance() {
    let agents = read("AGENTS.md");
    for needle in [
        "Never touch the machine's real core, Torcho, or its",
        "herdrdev/herdr",
        "Herdr 1",
        "not Herdr's",
        "`hc`",
        "crates/herdr-core",
    ] {
        assert_contains("AGENTS.md", &agents, needle);
    }
    let changelog = read("CHANGELOG.md");
    for needle in [
        "Torcho's machine list",
        "Torcho sees the program running",
        "outside Torcho",
        "After restarting Torcho",
        "Torcho window showing them",
        "separately from the Torcho app",
        "Torcho's own updates",
        "Herdr Core.",
        "herdr-app#",
        "herdr-core",
    ] {
        assert_contains("CHANGELOG.md", &changelog, needle);
    }
    assert_brand_only_in_artifact_names("CHANGELOG.md", &changelog);
    let machines = read("docs/machines.md");
    assert_contains("docs/machines.md", &machines, "Torcho's add-machine dialog");
    assert_contains("docs/machines.md", &machines, "hc machine add");
    assert_brand_only_in_artifact_names("docs/machines.md", &machines);
    let signing = read("distribution/macos-signing.md");
    for needle in ["Torcho Core.app", "dev.herdr.core", "herdr-core", "Torcho"] {
        assert_contains("macos-signing.md", &signing, needle);
    }
    assert!(!signing.contains("Herdr.app"), "macos-signing.md still names the retired Herdr.app grants");
    assert_brand_only_in_artifact_names("macos-signing.md", &signing);
}

#[test]
fn skill_stubs_and_embedded_manuals_use_torcho_and_keep_technical_names() {
    let herdr_core_skill = read("skills/herdr-core/SKILL.md");
    for needle in
        ["name: herdr-core", "Use herdr-core (its CLI is hc)", "Torcho window", "Torcho mods", "`torcho-app --skill`"]
    {
        assert_contains("skills/herdr-core/SKILL.md", &herdr_core_skill, needle);
    }
    assert!(!herdr_core_skill.contains("Herdr"), "skills/herdr-core/SKILL.md still carries Herdr brand copy");
    let torcho_skill = read("skills/torcho/SKILL.md");
    for needle in [
        "name: torcho",
        "over herdr-core",
        "`torcho --skill`",
        "`hc --skill`",
        "`torcho get --graph [<node>]`",
        "`node.graph`",
    ] {
        assert_contains("skills/torcho/SKILL.md", &torcho_skill, needle);
    }
    let help = read("crates/herdr-core/src/help.txt");
    for needle in [
        "hc - run programs and coding agents in terminals that stay alive",
        "~/.config/herdr-core/config.toml",
        "hc --skill",
    ] {
        assert_contains("help.txt", &help, needle);
    }
    assert!(!help.contains("Herdr"), "help.txt still carries Herdr brand copy");
    let boundaries = read("crates/herdr-core/src/skill/boundaries.org");
    for needle in [
        "Torcho 桌面宿主",
        "Torcho 窗口与布局",
        "~hc~ / ~torcho~",
        "~torcho-app --skill~",
        "~torcho --skill~",
        "crates/herdr-core/src/skill/boundaries.org",
    ] {
        assert_contains("boundaries.org", &boundaries, needle);
    }
    for manual in MANUALS {
        let rel = format!("crates/herdr-core/src/skill/{manual}");
        let text = read(&rel);
        assert!(!text.contains("Herdr"), "{rel} still carries product-brand Herdr copy");
        assert_no_retired_brand(&rel, &text);
    }
    let roles = read("crates/herdr-core/src/skill/roles-and-profiles.md");
    for needle in ["`herdr.space`", "`herdr.tab`"] {
        assert_contains("roles-and-profiles.md", &roles, needle);
    }
    let lifecycle = read("crates/herdr-core/src/skill/lifecycle-and-rounds.md");
    assert_contains("lifecycle-and-rounds.md", &lifecycle, "`herdr.space`");
    let provisioning = read("crates/herdr-core/src/skill/worktree-provisioning.md");
    assert_contains("worktree-provisioning.md", &provisioning, "Torcho never");
    let supervision = read("crates/herdr-core/src/skill/supervision.md");
    for needle in ["torcho get --graph", "node.graph", "format_version = 6"] {
        assert_contains("supervision.md", &supervision, needle);
    }
    let admission = read("crates/herdr-core/src/skill/admission-and-graph.md");
    for needle in ["torcho get --graph", "node.graph", "format_version = 6"] {
        assert_contains("admission-and-graph.md", &admission, needle);
    }
    let swarm = read("crates/herdr-core/src/skill/swarm.md");
    assert_contains("swarm.md", &swarm, "format_version = 6");
}

#[test]
fn user_visible_source_copy_uses_torcho_and_preserves_contracts() {
    let expected: [(&str, &[&str]); 12] = [
        (
            "crates/herdr-core/src/api/orchestration/window.rs",
            &["Torcho Desktop", "SPACE_LABEL", "desktop_space_unavailable"],
        ),
        (
            "crates/herdr-core/src/cli.rs",
            &[
                "Sign in to Torcho Cloud",
                "Torcho Core.app",
                "herdr-core",
                r#"#[command(name = "hc""#,
                r#"picker::pick("herdr-core""#,
            ],
        ),
        (
            "crates/herdr-core/src/cli/network.rs",
            &["Hosted Torcho Cloud URL", "https://cloud.herdr.dev", "herdr-invite/2:", "herdr-relay --self-hosted"],
        ),
        (
            "crates/herdr-core/src/cli/server.rs",
            &["outside Torcho", "Torcho's environment", "HC_TERMINAL_ID", "--fresh"],
        ),
        (
            "crates/herdr-core/src/config.rs",
            &["Hosted Torcho Cloud control plane URL", "https://cloud.herdr.dev", "~/.config/herdr-core/config.toml"],
        ),
        (
            "crates/herdr-core/src/network/chain.rs",
            &["this needs a newer Torcho, run hc update", "herdr-net/1 entry", "herdr-invite/2:", "herdr-invite/"],
        ),
        (
            "crates/herdr-core/src/network/net.rs",
            &["Torcho requires TLS 1.3", "herdr-core/1", "herdr-net/1", ".herdr-net.invalid"],
        ),
        ("crates/herdr-core/src/network/rpc.rs", &["check your Torcho Cloud account", "https://relay-eu1.herdr.dev"]),
        ("crates/herdr-core/src/orchestration/config.rs", &["Torcho/Orca"]),
        ("crates/herdr-core/src/platform/macos_session.rs", &["retry from Torcho"]),
        (
            "crates/herdr-core/src/platform/windows.rs",
            &["open Torcho on that Windows machine", "herdr-core.exe", "herdr-core-"],
        ),
        (
            "crates/herdr-core/src/platform/windows_session.rs",
            &["open Torcho on that Windows machine", "hc server start"],
        ),
    ];
    for (path, needles) in expected {
        let text = read(path);
        for needle in needles {
            assert_contains(path, &text, needle);
        }
        assert_no_retired_brand(path, &text);
        assert_brand_only_in_artifact_names(path, &text);
    }
}

#[test]
fn inner_core_identity_paths_protocols_and_labels_stay_unchanged() {
    let root = repo_root();
    assert!(root.join("crates/herdr-core/Cargo.toml").is_file(), "the inner crate stays in crates/herdr-core");
    assert!(!root.join("crates/torcho-core").exists(), "no renamed crates/torcho-core directory exists");
    let manifest = read("crates/herdr-core/Cargo.toml");
    for needle in [r#"name = "herdr-core""#, r#"name = "torcho""#] {
        assert_contains("crates/herdr-core/Cargo.toml", &manifest, needle);
    }
    assert!(!manifest.contains("torcho-core"), "Cargo.toml keeps package and bin name herdr-core");
    assert_contains("src/main.rs", &read("crates/herdr-core/src/main.rs"), "herdr_core::cli::main()");
    assert_contains("src/bin/torcho.rs", &read("crates/herdr-core/src/bin/torcho.rs"), "herdr_core::cli::orch::main()");

    let bundle = read("crates/herdr-core/src/platform/macos_bundle.rs");
    for needle in [
        "Torcho Core.app",
        "Contents/MacOS/herdr-core",
        "dev.herdr.core",
        "dev.herdr.core.test",
        ".local/share/torcho-core",
    ] {
        assert_contains("platform/macos_bundle.rs", &bundle, needle);
    }
    assert_contains(
        "platform/macos_launchd.rs",
        &read("crates/herdr-core/src/platform/macos_launchd.rs"),
        "dev.herdr.core.",
    );

    let chain = read("crates/herdr-core/src/network/chain.rs");
    for needle in
        ["herdr-net/1 entry", "herdr-net/1 genesis", "herdr-net/1 join-pop", "herdr-net/1 bootstrap", "herdr-invite/2:"]
    {
        assert_contains("network/chain.rs", &chain, needle);
    }
    let net = read("crates/herdr-core/src/network/net.rs");
    for needle in ["herdr-core/1", "herdr-net/1", ".herdr-net.invalid"] {
        assert_contains("network/net.rs", &net, needle);
    }
    let client = read("crates/herdr-core/src/network/client.rs");
    for needle in
        ["herdr-api/1", "herdr-mirror/1 auth", "x-herdr-key", "x-herdr-ts", "herdr-cloud login v2", "herdr-core/"]
    {
        assert_contains("network/client.rs", &client, needle);
    }
    let unix_tcp = read("crates/herdr-core/src/platform/unix_tcp.rs");
    for needle in ["herdr-local-tcp/1 server", "herdr-local-tcp/1 client"] {
        assert_contains("platform/unix_tcp.rs", &unix_tcp, needle);
    }
    assert_contains(
        "api/orchestration/window.rs",
        &read("crates/herdr-core/src/api/orchestration/window.rs"),
        "crate::terminals::SPACE_LABEL",
    );
    assert_contains(
        "terminals.rs",
        &read("crates/herdr-core/src/terminals.rs"),
        r#"pub const SPACE_LABEL: &str = "herdr.space";"#,
    );
    assert_tab_and_space_labels();
    let config = read("crates/herdr-core/src/config.rs");
    for needle in ["~/.config/herdr-core/config.toml", ".config/herdr-core"] {
        assert_contains("config.rs", &config, needle);
    }
    let cli_config = read("crates/herdr-core/src/cli/config.rs");
    assert_contains("cli/config.rs", &cli_config, ".local/share/torcho-core");
    let server = read("crates/herdr-core/src/cli/server.rs");
    assert_contains("cli/server.rs", &server, "HC_TERMINAL_ID");
    let binary = read("crates/herdr-core/tests/common/binary.rs");
    assert_contains("tests/common/binary.rs", &binary, "CARGO_BIN_EXE_herdr-core");
    assert_contains("tests/common/binary.rs", &binary, "HERDR_MAC_SIGN_IDENTITY");
    let distribution = read("crates/herdr-core/tests/distribution.rs");
    assert_contains("tests/distribution.rs", &distribution, "HERDR_RELEASES_URL");
    let windows_pipe = read("crates/herdr-core/src/platform/windows.rs");
    assert_contains("platform/windows.rs", &windows_pipe, "herdr-core-");
    assert_contains("platform/windows.rs", &windows_pipe, "Programs\\herdr-core");
}

fn assert_tab_and_space_labels() {
    let roles = read("crates/herdr-core/src/skill/roles-and-profiles.md");
    assert_contains("roles-and-profiles.md", &roles, "`herdr.space`");
    assert_contains("roles-and-profiles.md", &roles, "`herdr.tab`");
    let lifecycle = read("crates/herdr-core/src/skill/lifecycle-and-rounds.md");
    assert_contains("lifecycle-and-rounds.md", &lifecycle, "`herdr.space`");
}
