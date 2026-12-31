//! Human docs use the shipped help, without starting a core or running examples.
use std::collections::BTreeMap;
use std::path::Path;
use std::process::Command;

#[path = "common/binary.rs"]
mod binary;

type Reference = BTreeMap<String, String>;

fn read_help(words: &[&str]) -> String {
    let mut args = words.to_vec();
    args.push("--help");
    read_output(&args)
        .replace("\r\n", "\n")
        .replace("Usage: herdr-core.exe", "Usage: hc")
        .replace("Usage: herdr-core", "Usage: hc")
}

fn read_output(words: &[&str]) -> String {
    let mut command = Command::new(binary::test_bin());
    if cfg!(target_os = "macos") {
        command.current_dir("/var/tmp");
    }
    let output = command.args(words).env("NO_COLOR", "1").env("COLUMNS", "100").output().unwrap();
    assert!(output.status.success(), "{words:?}: {}", String::from_utf8_lossy(&output.stderr));
    String::from_utf8(output.stdout).unwrap().replace("\r\n", "\n")
}

fn reference() -> Reference {
    let mut reference = Reference::new();
    let mut pending = vec![String::new()];
    while let Some(path) = pending.pop() {
        let mut words: Vec<_> = path.split_whitespace().collect();
        // The single --help form is the short human tour, not clap's tree.
        if path.is_empty() {
            words.push("--json");
        }
        words.push("--help");
        let help = read_help(&words);
        if let Some((_, commands)) = help.split_once("Commands:\n") {
            for line in commands.lines().take_while(|line| line.starts_with("  ")) {
                let child = line.split_whitespace().next().unwrap();
                if child != "help" {
                    pending.push(format!("{path} {child}").trim().to_owned());
                }
            }
        }
        reference.insert(path, help);
    }
    reference
}

fn flag_value(help: &str, name: &str) -> Option<bool> {
    help.lines().filter(|line| line.starts_with("  ") && !line.starts_with("        ")).find_map(|line| {
        let declaration = line.trim().split("  ").next().unwrap();
        let mut words = declaration.split_whitespace();
        let first = words.next()?;
        if !first.starts_with('-') {
            return None;
        }
        let matches = first.trim_end_matches(',') == name
            || (first.ends_with(',') && words.next().is_some_and(|word| word.trim_end_matches(',') == name));
        matches.then(|| declaration.contains(['<', '[']))
    })
}

fn render(reference: &Reference) -> String {
    let mut doc = String::from(
        "# Commands\n\nGenerated from the built binary's help. Do not edit by hand.\n\
         Run `just docs` to refresh it and `just docs-check` to check it.\n\n\
         [Start here](../README.md) for a short tour.\n",
    );
    for (path, help) in reference {
        let title = format!("hc {path}").trim().to_owned();
        let help = if path.is_empty() { read_help(&["--help"]) } else { help.clone() };
        doc.push_str(&format!("\n## {title}\n\n```text\n{help}```\n"));
    }
    doc
}

fn read_torcho_help(words: &[&str]) -> String {
    let mut command = Command::new(binary::torcho_test_bin());
    if cfg!(target_os = "macos") {
        command.current_dir("/var/tmp");
    }
    let output = command.args(words).env("NO_COLOR", "1").env("COLUMNS", "100").output().unwrap();
    assert!(output.status.success(), "torcho help {words:?}: {}", String::from_utf8_lossy(&output.stderr));
    String::from_utf8(output.stdout).unwrap().replace("\r\n", "\n")
}

fn torcho_reference() -> Reference {
    let mut reference = Reference::new();
    let mut pending = vec![String::new()];
    while let Some(path) = pending.pop() {
        let mut words: Vec<_> = path.split_whitespace().collect();
        words.push("--help");
        let help = read_torcho_help(&words);
        if let Some((_, commands)) = help.split_once("Commands:\n") {
            for line in commands.lines().take_while(|line| line.starts_with("  ")) {
                let child = line.split_whitespace().next().unwrap();
                if child != "help" {
                    pending.push(format!("{path} {child}").trim().to_owned());
                }
            }
        }
        reference.insert(path, help);
    }
    reference
}

fn check_torcho_span(span: &str, reference: &Reference) -> Result<(), String> {
    let unquoted =
        span.split(['\'', '"']).enumerate().map(|(i, s)| if i % 2 == 0 { s } else { "_" }).collect::<Vec<_>>().join("");
    let tokens: Vec<_> = unquoted.split_whitespace().collect();
    let start = tokens.iter().enumerate().position(|(i, w)| {
        *w == "torcho" && (tokens[..i].iter().all(|w| w.contains('=')) || i > 0 && tokens[i - 1] == "|")
    });
    let Some(start) = start else {
        return Ok(());
    };
    let mut path = String::new();
    let mut i = start + 1;
    while i < tokens.len() {
        let word = tokens[i];
        if matches!(word, "--" | "#" | "|" | ";" | "&&") {
            break;
        }
        if word.starts_with("--") {
            let flag = word.split('=').next().unwrap();
            let known = flag_value(&reference[&path], flag)
                .or_else(|| flag_value(&reference[""], flag))
                .or_else(|| ["--skill"].contains(&flag).then_some(false));
            let Some(takes_value) = known else {
                return Err(format!("unknown flag {flag} for torcho {path}"));
            };
            if takes_value && !word.contains('=') {
                i += 1;
            }
        } else if !word.starts_with('-')
            && (path.is_empty() || reference.keys().any(|p| p.starts_with(&format!("{path} "))))
        {
            if word.starts_with(['<', '[']) {
                break;
            }
            path = format!("{path} {word}").trim().into();
            if !reference.contains_key(&path) {
                return Err(format!("unknown command torcho {path}"));
            }
        }
        i += 1;
    }
    Ok(())
}

fn check_torcho_markdown(path: &str, text: &str, reference: &Reference) -> Vec<String> {
    let mut errors = Vec::new();
    for (line, source) in text.lines().enumerate() {
        for span in source.split('`') {
            if let Err(error) = check_torcho_span(span, reference) {
                errors.push(format!("{path}:{}: {error}", line + 1));
            }
        }
    }
    errors
}

fn check_span(span: &str, reference: &Reference) -> Result<(), String> {
    // Quoted payloads are opaque; this is a docs check, not a shell parser.
    let unquoted =
        span.split(['\'', '"']).enumerate().map(|(i, s)| if i % 2 == 0 { s } else { "_" }).collect::<Vec<_>>().join("");
    let tokens: Vec<_> = unquoted.split_whitespace().collect();
    let start = tokens.iter().enumerate().position(|(i, w)| {
        *w == "hc" && (tokens[..i].iter().all(|w| w.contains('=')) || i > 0 && tokens[i - 1] == "|")
    });
    if start.is_none() && !tokens.first().is_some_and(|w| w.starts_with("--") && *w != "---") {
        return Ok(());
    }
    let mut path = String::new();
    let mut i = start.map_or(0, |i| i + 1);
    while i < tokens.len() {
        let word = tokens[i];
        if matches!(word, "--" | "#" | "|" | ";" | "&&") {
            break;
        }
        if word.starts_with("--") {
            let flag = word.split('=').next().unwrap();
            let known = if start.is_some() {
                flag_value(&reference[&path], flag).or_else(|| flag_value(&reference[""], flag))
            } else {
                reference.values().find_map(|help| flag_value(help, flag))
            }
            .or_else(|| ["--skill", "--licenses"].contains(&flag).then_some(false));
            let Some(takes_value) = known else {
                return Err(format!("unknown flag {flag} for hc {path}"));
            };
            if takes_value && !word.contains('=') {
                i += 1;
            }
        } else if start.is_some() && !word.starts_with('-') {
            if path.is_empty() || reference.keys().any(|p| p.starts_with(&format!("{path} "))) {
                if word.starts_with(['<', '[']) {
                    break;
                }
                path = format!("{path} {word}").trim().into();
                if !reference.contains_key(&path) {
                    return Err(format!("unknown command hc {path}"));
                }
            } else if matches!(path.as_str(), "run" | "exec") {
                break;
            }
        }
        i += 1;
    }
    Ok(())
}

fn check_markdown(path: &str, text: &str, reference: &Reference) -> Vec<String> {
    let mut errors = Vec::new();
    for (line, source) in text.lines().enumerate() {
        for span in source.split('`') {
            if let Err(error) = check_span(span, reference) {
                errors.push(format!("{path}:{}: {error}", line + 1));
            }
        }
    }
    errors
}

#[test]
fn help_reference_and_examples_are_current() {
    let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("../..");
    let reference = reference();
    let rendered = render(&reference);
    let generated = root.join("docs/commands.md");
    if std::env::var_os("HC_UPDATE_DOCS").is_some() {
        std::fs::create_dir_all(generated.parent().unwrap()).unwrap();
        std::fs::write(&generated, &rendered).unwrap();
    }
    assert_eq!(
        std::fs::read_to_string(generated).unwrap_or_default().replace("\r\n", "\n"),
        rendered,
        "docs/commands.md is stale; run just docs"
    );
    let mut paths = vec![root.join("README.md")];
    paths.extend(
        std::fs::read_dir(root.join("docs"))
            .unwrap()
            .map(|entry| entry.unwrap().path())
            .filter(|p| p.extension().is_some_and(|ext| ext == "md") && p.file_name().unwrap() != "commands.md"),
    );
    paths.sort();
    let errors: Vec<_> = paths
        .into_iter()
        .flat_map(|path| {
            check_markdown(
                path.strip_prefix(&root).unwrap().to_str().unwrap(),
                &std::fs::read_to_string(&path).unwrap(),
                &reference,
            )
        })
        .collect();
    assert!(errors.is_empty(), "{}", errors.join("\n"));
}

#[test]
fn checker_catches_drift_without_treating_program_arguments_as_hc_flags() {
    let reference = reference();
    for good in [
        "hc machine add --via 'ssh -p 2222 host' --name box",
        "hc run --bg pi --provider whatever",
        "hc exec --on box git diff --stat",
        "hc file read --on box /srv/app/a.rs --limit 10",
        "hc send review 'check hc nonsense --not-an-hc-flag'",
        "--via",
        "--old X --new Y",
        "HC_SESSION=scratch hc ls",
        "printf hello | hc exec -i cat",
    ] {
        assert!(check_span(good, &reference).is_ok(), "{good}");
    }
    for bad in [
        "hc made-up",
        "hc machine nope",
        "hc run --bgg pi",
        "hc ls --via box",
        "hc --agent-help",
        "--agent-help",
        "--old X --typo Y",
    ] {
        assert!(check_span(bad, &reference).is_err(), "{bad}");
    }
    let errors = check_markdown("README.md", "prose hc nonsense\n`hc nope`\n```sh\nhc ls --oops\n```", &reference);
    assert_eq!(errors.len(), 2);
    assert!(errors[0].starts_with("README.md:2:"));
    assert!(errors[1].starts_with("README.md:4:"));
}

#[test]
fn torcho_skill_help_and_supervision_examples_are_current() {
    let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("../..");
    let reference = torcho_reference();
    for example in ["torcho decision answer --node node-1 --slug proceed"] {
        if let Err(error) = check_torcho_span(example, &reference) {
            panic!("{example}: {error}");
        }
    }
    for path in [
        "config",
        "config list",
        "config enable",
        "config disable",
        "config digest",
        "config sync",
        "config skill",
        "config skill install",
        "config skill check",
        "authority",
        "authority request",
        "authority reject",
        "role",
        "role list",
        "role show",
        "get",
        "dispatch",
        "read",
        "run",
        "run list",
        "run cancel",
        "run log",
        "run accept",
        "run settle",
        "child",
        "child list",
        "child show",
        "child send",
        "child interrupt",
        "child kill",
        "group",
        "group create",
        "group claim",
        "group send",
        "group search",
        "group join",
        "group roster",
        "group state",
        "group wait",
        "group monitor",
        "worktree",
        "worktree list",
        "worktree show",
        "worktree preflight",
        "worktree merge",
        "worktree remove",
        "recover",
        "recover barrier",
        "recover barrier clear",
    ] {
        assert!(reference.contains_key(path), "torcho {path} help is missing");
    }
    for (path, flag, takes_value) in [
        ("get", "--full", Some(false)),
        ("get", "--batch", Some(true)),
        ("get", "--store-id", Some(true)),
        ("get", "--graph", Some(false)),
        ("run list", "--all", Some(false)),
        ("run log", "--tail", Some(true)),
        ("run log", "--head", Some(true)),
        ("run log", "--lines", Some(true)),
        ("run list", "--checkout", Some(true)),
        ("run list", "--change", Some(true)),
        ("run list", "--leaf-id", Some(true)),
        ("run list", "--independent-acceptance", Some(false)),
        ("read", "--tail", Some(true)),
        ("read", "--lines", Some(true)),
        ("read", "--max-width", Some(true)),
        ("dispatch", "--default-program", Some(true)),
        ("dispatch", "--default-worktree", Some(true)),
        ("dispatch", "--input", Some(true)),
        ("dispatch", "--input-file", Some(true)),
        ("dispatch", "--task", Some(true)),
        ("dispatch", "--to", Some(true)),
        ("dispatch", "--independent-acceptance", Some(false)),
        ("dispatch", "--fork", Some(true)),
        ("dispatch", "--cmd", Some(true)),
        ("dispatch", "--direct", Some(false)),
        ("dispatch", "--task-id", Some(true)),
        ("dispatch", "--title", Some(true)),
        ("dispatch", "--files", Some(true)),
        ("dispatch", "--whole-repo", Some(false)),
        ("dispatch", "--resource", Some(true)),
        ("dispatch", "--role", Some(true)),
        ("dispatch", "--accept", Some(true)),
        ("child send", "--if", Some(true)),
        ("child send", "--wait", Some(false)),
        ("child send", "--force", Some(false)),
        ("child send", "--timeout", Some(true)),
        ("group wait", "--all-messages", Some(false)),
        ("group wait", "--mentions-only", Some(false)),
        ("group wait", "--timeout", Some(true)),
        ("group monitor", "--wake", Some(false)),
        ("group send", "--no-wake", Some(false)),
        ("worktree merge", "--target-branch", Some(true)),
        ("recover", "--full", Some(false)),
        ("doctor", "--full", Some(false)),
        ("authority list", "--full", Some(false)),
        ("authority snapshot", "--full", Some(false)),
        ("authority revoke", "--full", Some(false)),
        ("authority approve", "--full", Some(false)),
        ("authority role-switch", "--full", Some(false)),
        ("config list", "--full", Some(false)),
        ("config digest", "--full", Some(false)),
        ("config sync", "--full", Some(false)),
        ("config enable", "--full", Some(false)),
        ("config disable", "--full", Some(false)),
    ] {
        assert_eq!(flag_value(&reference[path], flag), takes_value, "torcho {path} {flag}");
    }
    assert_eq!(
        flag_value(&reference["role list"], "--checkout"),
        Some(true),
        "torcho role list presents --checkout <path>"
    );
    assert_eq!(
        flag_value(&reference["role show"], "--checkout"),
        Some(true),
        "torcho role show presents --checkout <path>"
    );
    assert_eq!(
        flag_value(&reference["authority request"], "--write"),
        Some(true),
        "torcho authority request presents --write <PATH>"
    );
    assert!(
        flag_value(&reference["run log"], "--full").is_none(),
        "torcho run log has no --full: {}",
        reference["run log"]
    );
    assert!(
        reference["role show"].contains("<ROLE>"),
        "torcho role show requires at least one role: {}",
        reference["role show"]
    );
    assert!(
        !reference.contains_key("authority roles")
            && !reference.contains_key("authority migrate-legacy")
            && !reference.contains_key("role catalog")
            && !reference.contains_key("role self"),
        "retired authority/role verbs are absent from help"
    );
    assert!(
        reference["dispatch"].contains("--input") && reference["dispatch"].contains("--input-file"),
        "torcho dispatch help names both batch input forms: {}",
        reference["dispatch"]
    );
    assert!(
        reference["dispatch"].contains("--to") && reference["dispatch"].contains("--fork")
            && reference["dispatch"].contains("--cmd"),
        "torcho dispatch help names the three execution targets: {}",
        reference["dispatch"]
    );
    for path in ["config skill install", "config skill check"] {
        assert_eq!(flag_value(&reference[path], "--global"), Some(false), "torcho {path} presents --global");
    }
    assert!(
        reference["config skill"].contains("install") && reference["config skill"].contains("check"),
        "torcho config skill help lists install and check: {}",
        reference["config skill"]
    );
    assert!(
        !reference.contains_key("delegate")
            && !reference.contains_key("batch")
            && !reference.contains_key("graph")
            && !reference.contains_key("report")
            && !reference.contains_key("ls")
            && !reference.contains_key("kill")
            && !reference.contains_key("send")
            && !reference.contains_key("accept")
            && !reference.contains_key("settle")
            && !reference.contains_key("barrier")
            && !reference.contains_key("conversation")
            && !reference.contains_key("agent")
            && !reference.contains_key("workspace"),
        "retired top-level verbs are absent from help"
    );
    for (path, help) in &reference {
        for legacy in ["delegate", "OpenSpec", "tspec"] {
            assert!(
                !help.contains(legacy),
                "torcho {path} help drops legacy wording {legacy}: {help}"
            );
        }
    }

    let supervision = include_str!("../src/skill/supervision.md");
    let references = [
        ("crates/herdr-core/src/skill/supervision.md", supervision),
        ("crates/herdr-core/src/skill/worked-examples.md", include_str!("../src/skill/worked-examples.md")),
        ("crates/herdr-core/src/skill/roles-and-profiles.md", include_str!("../src/skill/roles-and-profiles.md")),
        (
            "crates/herdr-core/src/skill/capabilities-and-tokens.md",
            include_str!("../src/skill/capabilities-and-tokens.md"),
        ),
        ("crates/herdr-core/src/skill/lifecycle-and-rounds.md", include_str!("../src/skill/lifecycle-and-rounds.md")),
        ("crates/herdr-core/src/skill/admission-and-graph.md", include_str!("../src/skill/admission-and-graph.md")),
        ("crates/herdr-core/src/skill/swarm.md", include_str!("../src/skill/swarm.md")),
        ("crates/herdr-core/src/skill/worktree-provisioning.md", include_str!("../src/skill/worktree-provisioning.md")),
    ];
    let errors: Vec<_> =
        references.iter().flat_map(|(path, text)| check_torcho_markdown(path, text, &reference)).collect();
    assert!(errors.is_empty(), "{}", errors.join("\n"));
    let stub = include_str!("../../../skills/torcho/SKILL.md");
    for needle in [
        "# torcho: model-facing state-machine actions",
        "torcho run list",
        "torcho get",
        "torcho get --batch",
        "torcho get --graph",
        "torcho read",
        "torcho child list",
        "torcho child send",
        "torcho child show",
        "torcho child interrupt",
        "torcho child kill",
        "torcho wait",
        "torcho run cancel",
        "torcho run accept",
        "torcho run settle",
        "--all",
        "--lines all",
        "--max-width 0",
        "torcho doctor",
        "torcho config",
        "torcho dispatch",
        "torcho decision tree-put",
        "torcho decision answer",
        "torcho group create",
        "torcho group claim",
        "torcho group send",
        "torcho group search",
        "torcho group join",
        "torcho group roster",
        "torcho group state",
        "torcho group wait",
        "torcho group monitor",
        "decision pending:",
        "node.graph",
        "format_version = 6",
    ] {
        assert!(supervision.contains(needle), "model-facing supervision manual misses {needle:?}");
    }
    for forbidden in [
        "torcho delegate",
        "torcho batch",
        "torcho recover",
        "torcho agent list",
        "torcho id",
        "torcho swarm",
        "torcho decide",
        "torcho report",
        "torcho board",
        "torcho skill",
        "herdr-sidebar",
        "cleanup-output",
    ] {
        assert!(!supervision.contains(forbidden), "model-facing supervision manual leaks {forbidden:?}");
        assert!(!stub.contains(forbidden), "torcho stub leaks {forbidden:?}");
    }
    assert!(!supervision.contains("torcho graph"), "model-facing manual drops the removed graph verb");
    assert!(!stub.contains("torcho graph"), "torcho stub drops the removed graph verb");
    for needle in ["torcho --skill", "torcho group send", "torcho decision tree-put"] {
        assert!(stub.contains(needle), "torcho stub misses {needle:?}");
    }
    for needle in ["torcho get --graph", "node.graph"] {
        assert!(stub.contains(needle), "torcho stub misses {needle:?}");
    }
    let roles_reference = include_str!("../src/skill/roles-and-profiles.md");
    for needle in ["torcho role list", "torcho role show <role>...", "--checkout <path>"] {
        assert!(roles_reference.contains(needle), "roles reference misses role command text {needle:?}");
    }
    let examples = references
        .iter()
        .flat_map(|(_, text)| text.lines())
        .filter(|line| line.trim_start().starts_with("torcho "))
        .count();
    assert!(examples >= 20, "skill sources carry command examples: {examples}");
    let worked_examples = include_str!("../src/skill/worked-examples.md");
    let worked = worked_examples.lines().filter(|line| line.trim_start().starts_with("torcho ")).count();
    assert!(worked >= 10, "worked examples reference carries examples: {worked}");

    for good in [
        "torcho --skill",
        "torcho config skill install --global",
        "torcho config skill check --json",
        "torcho config list --json",
        "torcho config digest --checkout /repo",
        "torcho config sync --check",
        "torcho dispatch <checkout> <request_id> --task openspec:<change>:<leaf_id> --accept 'cargo test' --default-worktree <workspace_id> -- sh -c 'agent'",
        "torcho dispatch /repo req-1 --direct --task-id check-readme --title 'Check README' --files README.md --resource worktree/docs --accept 'test -f README.md' --default-worktree ws-1 -- sh -c 'agent'",
        "torcho dispatch /repo req-2 --direct --task-id check-tree --whole-repo --default-worktree ws-1 -- true",
        "torcho dispatch <checkout> <request_id> --task openspec:<change>:<leaf_id> --role architect --default-worktree <workspace_id> -- pi",
        "torcho dispatch /repo req-3 --input '[{\"cmd\":\"true\"}]'",
        "torcho dispatch /repo req-4 --input-file -",
        "torcho get --batch req-3",
        "torcho get --graph",
        "torcho get --graph node-1",
        "torcho role list",
        "torcho role list --checkout /repo",
        "torcho role show Planner Executor --json",
        "torcho role show Planner --checkout /repo",
        "torcho authority request --write src/a.rs --write src/b.rs",
        "torcho authority reject req-1 'out of scope'",
        "torcho group join team --name writer-a --terminal t5 --role executor --worktree /repo",
        "torcho group send team --author writer-a --kind report --body '@verifier review #1'",
        "torcho group wait team --member verifier --since 2 --timeout 30",
        "torcho group monitor team --idle-seconds 120 --probe --wake",
        "torcho group roster team",
        "torcho worktree list",
        "torcho worktree show ws-1",
        "torcho worktree preflight ws-1 ws-2",
        "torcho worktree merge ws-1 --target-branch main",
        "torcho worktree remove ws-1 main",
        "torcho run log run-1",
        "torcho run log run-1 --tail 20",
        "torcho run log run-1 --head 30",
        "torcho run log run-1 --lines 100:150",
        "torcho recover --full",
        "torcho get t1 t2 --full",
        "torcho get --batch req-1 --store-id default",
        "torcho run list --all",
        "torcho read t1 t2 --tail 4096 --lines 40 --max-width 120",
        "torcho read t1 --lines all --max-width 0",
        "torcho doctor --full",
        "torcho authority list --full",
        "torcho config list --full",
        "torcho dispatch /repo req-1 --task openspec:demo:leaf-1 --default-worktree w1",
        "HC_SESSION=scratch torcho run list",
    ] {
        assert!(check_torcho_span(good, &reference).is_ok(), "{good}");
    }
    for bad in [
        "torcho nonsense",
        "torcho skill nope",
        "torcho config nope",
        "torcho config sync --bogus",
        "torcho config skill install --bad",
        "torcho authority roles",
        "torcho authority migrate-legacy",
        "torcho role catalog",
        "torcho role self",
        "torcho role show --bad",
        "torcho role planner --bad",
        "torcho authority request --bad",
        "torcho authority reject req-1 --bad",
        "torcho workspace list",
        "torcho workspace create /repo ws-1 feat/a main",
        "torcho worktree create /repo ws-1 feat/a main",
        "torcho worktree merge ws-1 --remove",
        "torcho run log run-1 --full",
        "torcho swarm join team",
        "torcho id",
        "torcho host",
        "torcho run list --oops",
        "torcho lease acquire",
        "torcho delegate /repo --direct --task-id check-readme --bogus",
        "torcho delegate <checkout> <change> <leaf_id> --parent t1 -- pi",
        "torcho graph demo",
        "torcho dispatch --bogus",
        "torcho report r1 preserved --location reports/r.txt",
        "torcho report r1 absent-confirmed --reason silence",
    ] {
        assert!(check_torcho_span(bad, &reference).is_err(), "{bad}");
    }

    let generated = std::fs::read_to_string(root.join("docs/commands.md")).unwrap();
    assert!(generated.contains("## hc"), "docs/commands.md stays the hc document");
    assert!(!generated.contains("## torcho"), "docs/commands.md carries no torcho section");
}

#[test]
fn runtime_boundary_help_and_design_principles_are_offline() {
    let principles = read_output(&["design-principles"]);
    let hc_root = read_help(&["--help"]);
    assert!(
        hc_root.lines().any(|line| line.trim_start().starts_with("design-principles ")),
        "hc root help does not list design-principles: {hc_root}"
    );
    for class in [
        "FactQuery",
        "ComplexJudgment",
        "ExternalInfoRequired",
        "AuthorizedDefault",
        "AuthorityRequested",
        "GateOrShapeFailed",
    ] {
        assert!(principles.contains(class), "embedded design principles miss {class}");
    }
    assert!(principles.contains("Recovery"), "embedded design principles miss Recovery");

    let root = read_torcho_help(&["--help"]);
    for scope in [
        "dispatch",
        "run",
        "child",
        "wait",
        "recover",
        "worktree",
        "file",
        "doctor",
        "authority",
        "role",
        "decision",
        "node",
        "group",
        "handoff",
        "config",
        "automation",
    ] {
        assert!(
            root.lines().any(|line| line.trim_start().starts_with(&format!("{scope} "))),
            "root help misses scope {scope}: {root}"
        );
    }
    let authority = read_torcho_help(&["authority", "--help"]);
    for command in ["list", "request", "revoke", "approve", "reject", "role-switch", "snapshot"] {
        assert!(authority.contains(&format!("  {command} ")), "authority help misses {command}: {authority}");
    }
    for retired in ["roles", "migrate-legacy"] {
        assert!(!authority.contains(&format!("  {retired} ")), "authority help keeps retired {retired}: {authority}");
    }
    let recover = read_torcho_help(&["recover", "--help"]);
    assert!(
        recover.contains("--apply") && recover.contains("dry-run plan"),
        "recover help misses the explicit plan and apply surfaces: {recover}"
    );
    let role = read_torcho_help(&["role", "show", "--help"]);
    assert!(role.contains("declared permissions"), "role show help misses declared permissions: {role}");
    for help in [&root, &authority, &recover, &role] {
        assert!(!help.contains(" hc "), "torcho help recommends bare hc: {help}");
    }
}
