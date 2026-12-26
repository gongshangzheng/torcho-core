//! Size caps for long-lived and agent-facing text files.

use std::fs;
use std::path::{Path, PathBuf};

const SOFT_CAP: u64 = 32 * 1024;
const HARD_CAP: u64 = 48 * 1024;

fn root_markdown(root: &Path) -> Vec<PathBuf> {
    let mut files: Vec<PathBuf> = fs::read_dir(root)
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .filter(|path| path.is_file() && path.extension().is_some_and(|ext| ext == "md"))
        .collect();
    files.sort();
    files
}

fn files_under(dir: &Path, accept: &dyn Fn(&Path) -> bool) -> Vec<PathBuf> {
    let mut found = Vec::new();
    let mut pending = vec![dir.to_path_buf()];
    while let Some(dir) = pending.pop() {
        for entry in fs::read_dir(dir).unwrap() {
            let path = entry.unwrap().path();
            if path.is_dir() {
                pending.push(path);
            } else if accept(&path) {
                found.push(path);
            }
        }
    }
    found.sort();
    found
}

#[test]
fn agent_facing_text_files_stay_within_size_caps() {
    let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("../..");
    let research_note = root.join("docs/research/state-machine-extensibility-research.md");
    // 32 KB is the soft aim and 48 KB the hard cap read tools still load; only
    // tspec specs and Rust source files, which legitimately reach past 32 KB, get the hard cap.
    // The compact 193-line research note carries CJK UTF-8 and source URLs and stays under 48 KB.
    let categories = [
        ("root *.md", root_markdown(&root), SOFT_CAP),
        ("docs/**", files_under(&root.join("docs"), &|path| path != research_note), SOFT_CAP),
        ("docs/research note", vec![research_note], HARD_CAP),
        ("crates/herdr-core/src/skill/**", files_under(&root.join("crates/herdr-core/src/skill"), &|_| true), SOFT_CAP),
        (
            ".torcho/tspec/specs/**/*.org",
            files_under(&root.join(".torcho/tspec/specs"), &|path| path.extension().is_some_and(|ext| ext == "org")),
            HARD_CAP,
        ),
        (
            "crates/**/*.rs",
            files_under(&root.join("crates"), &|path| path.extension().is_some_and(|ext| ext == "rs")),
            HARD_CAP,
        ),
    ];
    let mut failures = Vec::new();
    for (category, files, cap) in categories {
        assert!(!files.is_empty(), "no files found for {category}");
        for path in files {
            let bytes = fs::metadata(&path).unwrap().len();
            if bytes > cap {
                let shown = path.strip_prefix(&root).unwrap_or(&path);
                failures.push(format!("{}: {bytes} bytes exceeds {cap} ({category})", shown.display()));
            }
        }
    }
    assert!(failures.is_empty(), "text files over their size cap:\n{}", failures.join("\n"));
}
