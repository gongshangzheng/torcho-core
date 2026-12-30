//! Verify every actual top-level subcommand of `hc` and `torcho` is listed in `docs/cli-manifest.org`.
use std::collections::BTreeSet;
use std::path::Path;
use std::process::Command;

#[path = "common/binary.rs"]
mod binary;

const BEGIN_MARKER: &str = "# CLI_MANIFEST_TABLE:BEGIN";
const END_MARKER: &str = "# CLI_MANIFEST_TABLE:END";
const HEADER: [&str; 5] = ["TOOL", "COMMAND", "AUDIENCE", "STATUS", "TARGET / NOTE"];
const VALID_TOOLS: [&str; 3] = ["torcho", "hc", "tspec"];
const VALID_AUDIENCES: [&str; 3] = ["model", "operator", "internal"];
const VALID_STATUSES: [&str; 5] = ["keep", "planned", "rename-or-merge", "remove", "pending-decision"];

struct ManifestRow {
    tool: String,
    command: String,
    status: String,
    note: String,
}

fn load_manifest() -> Vec<ManifestRow> {
    let path = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../docs/cli-manifest.org");
    let text = std::fs::read_to_string(&path).unwrap_or_else(|e| panic!("failed to read {}: {e}", path.display()));
    parse_manifest(&text)
}

fn parse_manifest(text: &str) -> Vec<ManifestRow> {
    let mut in_table = false;
    let mut saw_begin = false;
    let mut saw_end = false;
    let mut saw_header = false;
    let mut seen_keys = BTreeSet::new();
    let mut rows = Vec::new();

    for (index, raw_line) in text.lines().enumerate() {
        let line_no = index + 1;
        let line = raw_line.trim();
        if line == BEGIN_MARKER {
            assert!(!saw_begin, "line {line_no}: duplicate {BEGIN_MARKER}");
            saw_begin = true;
            in_table = true;
            continue;
        }
        if line == END_MARKER {
            assert!(in_table, "line {line_no}: {END_MARKER} without {BEGIN_MARKER}");
            saw_end = true;
            in_table = false;
            continue;
        }
        if !in_table || line.is_empty() {
            continue;
        }

        let inner = line
            .strip_prefix('|')
            .and_then(|rest| rest.strip_suffix('|'))
            .unwrap_or_else(|| panic!("line {line_no}: expected org table row: {line}"));
        let cells: Vec<&str> = inner.split('|').map(str::trim).collect();
        if cells.iter().all(|cell| !cell.is_empty() && cell.chars().all(|ch| ch == '-' || ch == '+')) {
            continue;
        }
        assert_eq!(cells.len(), HEADER.len(), "line {line_no}: expected {} columns, got {}", HEADER.len(), cells.len());
        if !saw_header {
            assert_eq!(cells.as_slice(), HEADER, "line {line_no}: unexpected manifest header");
            saw_header = true;
            continue;
        }

        let [tool, command, audience, status, note] = [cells[0], cells[1], cells[2], cells[3], cells[4]];
        assert!(VALID_TOOLS.contains(&tool), "line {line_no}: invalid TOOL `{tool}` for command `{command}`");
        assert!(!command.is_empty(), "line {line_no}: empty COMMAND for tool `{tool}`");
        assert!(
            VALID_AUDIENCES.contains(&audience),
            "line {line_no}: invalid AUDIENCE `{audience}` for `{tool} {command}`"
        );
        assert!(VALID_STATUSES.contains(&status), "line {line_no}: invalid STATUS `{status}` for `{tool} {command}`");
        assert!(!note.is_empty(), "line {line_no}: empty TARGET / NOTE for `{tool} {command}`");
        assert!(
            seen_keys.insert((tool.to_owned(), command.to_owned())),
            "line {line_no}: duplicate `{tool} {command}`"
        );

        rows.push(ManifestRow {
            tool: tool.to_owned(),
            command: command.to_owned(),
            status: status.to_owned(),
            note: note.to_owned(),
        });
    }

    assert!(saw_begin, "missing {BEGIN_MARKER} in docs/cli-manifest.org");
    assert!(saw_end, "missing {END_MARKER} in docs/cli-manifest.org");
    assert!(saw_header, "missing manifest header row in docs/cli-manifest.org");
    rows
}

fn parse_help_commands(help: &str) -> BTreeSet<String> {
    let (_, commands_section) = help.split_once("Commands:\n").expect("expected `Commands:` section in --help output");
    let commands: BTreeSet<String> = commands_section
        .lines()
        .take_while(|line| line.starts_with("  "))
        .filter_map(|line| line.split_whitespace().next())
        .filter(|name| *name != "help")
        .map(str::to_owned)
        .collect();
    assert!(!commands.is_empty(), "parsed zero top-level commands from --help output");
    commands
}

#[test]
fn manifest_table_is_well_formed() {
    let rows = load_manifest();
    assert!(!rows.is_empty(), "docs/cli-manifest.org must list commands");
}

#[test]
fn hc_commands_match_manifest() {
    let rows = load_manifest();
    let allowed: BTreeSet<String> = rows.iter().filter(|row| row.tool == "hc").map(|row| row.command.clone()).collect();
    let expected_visible: BTreeSet<String> = rows
        .iter()
        .filter(|row| row.tool == "hc" && row.status != "planned" && !row.note.starts_with("[hidden]"))
        .map(|row| row.command.clone())
        .collect();
    let actual: BTreeSet<String> = herdr_core::cli::command_names().into_iter().collect();

    let unlisted: Vec<&String> = actual.difference(&allowed).collect();
    assert!(unlisted.is_empty(), "unlisted hc top-level commands (add to docs/cli-manifest.org): {unlisted:?}");
    let missing: Vec<&String> = expected_visible.difference(&actual).collect();
    assert!(missing.is_empty(), "manifest lists visible hc commands absent from cli.rs: {missing:?}");
}

#[test]
fn torcho_commands_match_manifest() {
    let rows = load_manifest();
    let allowed: BTreeSet<String> =
        rows.iter().filter(|row| row.tool == "torcho").map(|row| row.command.clone()).collect();
    let expected_live: BTreeSet<String> = rows
        .iter()
        .filter(|row| row.tool == "torcho" && row.status != "planned" && row.status != "remove")
        .map(|row| row.command.clone())
        .collect();

    let mut command = Command::new(binary::torcho_test_bin());
    if cfg!(target_os = "macos") {
        command.current_dir("/var/tmp");
    }
    let output = command.arg("--help").env("NO_COLOR", "1").env("COLUMNS", "100").output().unwrap();
    assert!(output.status.success(), "torcho --help failed: {}", String::from_utf8_lossy(&output.stderr));
    let actual = parse_help_commands(&String::from_utf8(output.stdout).unwrap().replace("\r\n", "\n"));

    let unlisted: Vec<&String> = actual.difference(&allowed).collect();
    assert!(unlisted.is_empty(), "unlisted torcho top-level commands (add to docs/cli-manifest.org): {unlisted:?}");
    let missing: Vec<&String> = expected_live.difference(&actual).collect();
    assert!(missing.is_empty(), "manifest lists live torcho commands absent from torcho --help: {missing:?}");
}
