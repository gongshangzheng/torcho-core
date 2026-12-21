//! Human docs use the shipped help, without starting a core or running examples.
use std::collections::BTreeMap;
use std::path::Path;
use std::process::Command;

#[path = "common/binary.rs"]
mod binary;

type Reference = BTreeMap<String, String>;

fn read_help(words: &[&str]) -> String {
    let mut command = Command::new(binary::test_bin());
    if cfg!(target_os = "macos") {
        command.current_dir("/var/tmp");
    }
    let output = command.args(words).env("NO_COLOR", "1").env("COLUMNS", "100").output().unwrap();
    assert!(output.status.success(), "help {words:?}: {}", String::from_utf8_lossy(&output.stderr));
    String::from_utf8(output.stdout)
        .unwrap()
        .replace("\r\n", "\n")
        .replace("Usage: herdr-core.exe", "Usage: hc")
        .replace("Usage: herdr-core", "Usage: hc")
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
    help.lines().filter(|line| line.starts_with("  ")).find_map(|line| {
        let declaration = line.trim().split("  ").next().unwrap();
        declaration
            .split_whitespace()
            .any(|word| word.trim_end_matches(',') == name)
            .then(|| declaration.contains(['<', '[']))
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
    for example in [
        "torcho agent children planner-1",
        "torcho agent parent worker-1",
        "torcho decision answer --node node-1 --slug proceed",
    ] {
        assert!(check_torcho_span(example, &reference).is_ok(), "{example}");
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
        "authority roles",
        "get",
        "batch",
        "dispatch",
        "graph",
        "read",
        "send",
        "swarm",
        "swarm join",
        "swarm roster",
        "swarm state",
        "swarm post",
        "swarm wake",
        "swarm wait",
        "swarm monitor",
        "workspace",
        "workspace create",
        "workspace ls",
        "workspace preflight",
        "workspace merge",
        "workspace remove",
        "workspace cleanup-output",
    ] {
        assert!(reference.contains_key(path), "torcho {path} help is missing");
    }
    for (path, flag, takes_value) in [
        ("get", "--full", Some(false)),
        ("batch", "--store-id", Some(true)),
        ("graph", "--checkout", Some(true)),
        ("graph", "--full", Some(false)),
        ("read", "--tail", Some(true)),
        ("dispatch", "--store-id", Some(true)),
        ("dispatch", "--batch-id", Some(true)),
        ("dispatch", "--change", Some(true)),
        ("dispatch", "--default-role", Some(true)),
        ("dispatch", "--default-program", Some(true)),
        ("dispatch", "--default-accept", Some(true)),
        ("dispatch", "--default-worktree", Some(true)),
        ("dispatch", "--item", Some(true)),
        ("dispatch", "--items-file", Some(true)),
        ("dispatch", "--task", Some(true)),
        ("dispatch", "--scope", Some(true)),
        ("dispatch", "--scope-file", Some(true)),
        ("dispatch", "--request-file", Some(true)),
        ("send", "--attempt", Some(true)),
        ("send", "--if", Some(true)),
        ("send", "--wait", Some(false)),
        ("send", "--force", Some(false)),
        ("send", "--timeout", Some(true)),
        ("swarm wait", "--all-messages", Some(false)),
        ("swarm wait", "--mentions-only", Some(false)),
        ("swarm wait", "--timeout", Some(true)),
        ("swarm monitor", "--wake", Some(false)),
        ("swarm wake", "--to", Some(true)),
        ("workspace create", "--checkout-mode", Some(true)),
        ("workspace create", "--run-id", Some(true)),
        ("workspace create", "--write-domain", Some(true)),
        ("workspace merge", "--remove", Some(false)),
        ("workspace cleanup-output", "--expected-cas-version", Some(true)),
        ("workspace cleanup-output", "--reference-state", Some(true)),
        ("workspace cleanup-output", "--retention-policy", Some(true)),
        ("workspace cleanup-output", "--authorization", Some(true)),
        ("report", "--full", Some(false)),
        ("recover", "--full", Some(false)),
    ] {
        assert_eq!(flag_value(&reference[path], flag), takes_value, "torcho {path} {flag}");
    }
    assert_eq!(
        flag_value(&reference["authority roles"], "--checkout"),
        Some(true),
        "torcho authority roles presents --checkout <path>"
    );
    assert!(
        reference["authority roles"].contains("[ROLE]"),
        "torcho authority roles takes an optional role: {}",
        reference["authority roles"]
    );
    assert!(
        reference["authority roles"].contains("No ROLE lists all nine"),
        "torcho authority roles help describes the listing: {}",
        reference["authority roles"]
    );
    assert!(
        reference["authority roles"].contains("delegation targets"),
        "torcho authority roles help names delegation targets: {}",
        reference["authority roles"]
    );
    assert!(
        reference["delegate"].contains("architect"),
        "torcho delegate help names architect delegation: {}",
        reference["delegate"]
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
        reference["delegate"].contains("unique id prefix of at least 4 characters"),
        "torcho delegate help names the leaf selector forms: {}",
        reference["delegate"]
    );
    assert!(
        reference["delegate"].contains("planner") && reference["delegate"].contains("coordinator"),
        "torcho delegate help names caller role limits: {}",
        reference["delegate"]
    );
    assert!(
        reference["delegate"].contains("coordinator callers only"),
        "torcho delegate help marks workspace reuse coordinator-only: {}",
        reference["delegate"]
    );
    assert!(
        reference["delegate"].contains("--window") && reference["delegate"].contains("auto"),
        "torcho delegate help names the window option: {}",
        reference["delegate"]
    );
    assert!(
        !reference["delegate"].contains("--panel"),
        "torcho delegate help omits the retired panel option: {}",
        reference["delegate"]
    );
    assert!(
        reference["delegate"].contains("--chain"),
        "torcho delegate help names the ordered chain file input: {}",
        reference["delegate"]
    );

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
    for needle in
        ["unique id prefix of at least 4 characters", "An ambiguous selector is refused", "torcho graph` lists every"]
    {
        assert!(supervision.contains(needle), "supervision manual misses leaf selector wording {needle:?}");
    }
    for needle in [
        "## Batch reads and explicit batch dispatch",
        "torcho get <id...> [--full]",
        "torcho batch <request-id...>",
        "torcho graph <change...>",
        "torcho read <id...> [--tail <bytes>]",
        "torcho workspace preflight <worktreeUUID...>",
        "torcho dispatch <checkout> <request-id>",
        "content_fingerprint",
        "(core_id, store_id, request_id)",
        "idempotency_conflict",
        "pre-commit refusal",
        "post-commit partial or total failure",
        "in-progress duplicate hit",
    ] {
        assert!(supervision.contains(needle), "supervision manual misses batch contract {needle:?}");
    }
    assert!(!supervision.contains("Retry") && !supervision.contains("lease."));
    for needle in [
        "torcho authority roles",
        "torcho authority roles planner --json",
        "--checkout <path>",
        "invalid_role_profile",
        "role_skill_not_found",
        "without connecting to core or reading a token",
    ] {
        assert!(supervision.contains(needle), "supervision manual misses role command text {needle:?}");
    }
    for (reference_path, needles) in [
        ("references/worked-examples.md", &["delegate", "acceptance", "handover", "Ordered chain"][..]),
        ("references/roles-and-profiles.md", &["role profiles", "TORCHO_ROLE", "--append-system-prompt"][..]),
        ("references/capabilities-and-tokens.md", &["coordinator token", "0600", "capability"][..]),
        (
            "references/admission-and-graph.md",
            &["resource window", "free CPU", "delegate", "Chain delegation", "--workspace"][..],
        ),
        ("references/lifecycle-and-rounds.md", &["rounds[]", "final_text", "notes = false", "ordered chain"][..]),
        ("references/swarm.md", &["persisted: true", "needs_authority", "swarm.monitor --wake"][..]),
        (
            "references/worktree-provisioning.md",
            &["TORCHO_SHARED_ROOT", ".torcho/provisioning.toml", "preserved", "cleanup-output", "needs_authority"][..],
        ),
    ] {
        let pointer = supervision
            .split_once(reference_path)
            .unwrap_or_else(|| panic!("supervision manual misses pointer {reference_path}"))
            .1;
        for needle in needles {
            assert!(pointer.contains(needle), "{reference_path} pointer misses {needle:?}");
        }
    }
    let roles_reference = include_str!("../src/skill/roles-and-profiles.md");
    for needle in ["torcho authority roles <role>", "--checkout <path>", "no core connection, no token"] {
        assert!(roles_reference.contains(needle), "roles reference misses role command text {needle:?}");
    }
    let planning = supervision
        .split_once("## Report deliverables")
        .expect("supervision manual carries the report deliverables chapter")
        .1
        .split_once("## Long-lived and one-shot runs")
        .expect("report deliverables chapter ends before long-lived runs")
        .0;
    for needle in [
        "<checkout>/.torcho/planning/",
        "`.torcho/planning/` to the checkout `.gitignore`",
        "committed deliverable",
        "tspec evidence",
        "Run report disposition",
        "source\nof truth for role configuration",
    ] {
        assert!(planning.contains(needle), "report deliverables chapter misses {needle:?}");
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
        "torcho delegate <checkout> <change> <leaf_id> --accept 'cargo test' -- sh -c 'agent'",
        "torcho delegate /repo --direct --task-id check-readme --title 'Check README' --files README.md --resource worktree/docs --accept 'test -f README.md' -- sh -c 'agent'",
        "torcho delegate /repo --direct --task-id check-tree --whole-repo -- true",
        "torcho delegate <checkout> <change> <leaf_id> --role architect -- pi",
        "torcho authority roles",
        "torcho authority roles planner --json",
        "torcho authority roles planner --checkout /repo",
        "torcho swarm join team --name writer-a --terminal t5 --role executor --worktree /repo",
        "torcho swarm post team --author writer-a --kind report --body '@verifier review #1'",
        "torcho swarm wait team --member verifier --since 2 --timeout 30",
        "torcho swarm monitor team --idle-seconds 120 --probe --wake",
        "torcho workspace create /repo ws-1 feat/a main --checkout-mode sparse --run-id run-1 --write-domain src",
        "torcho workspace merge ws-1 /repo --remove",
        "torcho report r1 preserved --location reports/r.txt --full",
        "torcho recover --full",
        "torcho workspace cleanup-output /shared/results/run-1 --retention-policy @policy.json --authorization @auth.json",
        "torcho get t1 t2 --full",
        "torcho batch req-1 req-2 --store-id default",
        "torcho graph demo other --checkout /repo --full",
        "torcho read t1 t2 --tail 4096",
        "torcho workspace preflight w1 w2",
        "torcho dispatch /repo req-1 --task openspec:demo:leaf-1 --default-worktree w1",
        "HC_SESSION=scratch torcho ls",
    ] {
        assert!(check_torcho_span(good, &reference).is_ok(), "{good}");
    }
    for bad in [
        "torcho nonsense",
        "torcho skill nope",
        "torcho config nope",
        "torcho config sync --bogus",
        "torcho config skill install --bad",
        "torcho authority roles planner --bad",
        "torcho role planner --bad",
        "torcho workspace provision-plan /repo ws-1",
        "torcho ls --oops",
        "torcho lease acquire",
        "torcho delegate /repo --direct --task-id check-readme --bogus",
        "torcho delegate <checkout> <change> <leaf_id> --parent t1 -- pi",
        "torcho read t1 --lines 10",
        "torcho dispatch --bogus",
    ] {
        assert!(check_torcho_span(bad, &reference).is_err(), "{bad}");
    }

    let generated = std::fs::read_to_string(root.join("docs/commands.md")).unwrap();
    assert!(generated.contains("## hc"), "docs/commands.md stays the hc document");
    assert!(!generated.contains("## torcho"), "docs/commands.md carries no torcho section");
}
