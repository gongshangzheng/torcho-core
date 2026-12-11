//! External process occupancy: who is sitting in a worktree.
//!
//! The scanner inspects process working directories outside any platform
//! change to the upstream tree. It fails closed: a scanner that cannot run,
//! exits non-zero, warns on stderr, or prints rows that cannot be parsed
//! means the tree was not inspected, and not inspected is blocked, never
//! clear. The caller's own daemon pid and its holder children are excluded
//! by naming them, because the daemon legitimately holds its terminals.

use std::path::Path;
use std::process::Command;

/// What a scan of one tree found.
#[derive(Clone, Debug, PartialEq)]
pub enum Scan {
    /// No process outside the exclusions has its working directory in the tree.
    Clear,
    /// These pids have their working directory in the tree.
    Occupied(Vec<u32>),
    /// The tree was not inspected; the message is the scanner's own.
    Blocked(String),
}

/// Whether `cwd` is `tree` itself or inside it. Both sides are canonical
/// where the filesystem allows, because `/tmp` and `/private/tmp` disagree.
fn inside(cwd: &Path, tree: &Path) -> bool {
    let cwd = cwd.canonicalize().unwrap_or_else(|_| cwd.to_path_buf());
    let tree = tree.canonicalize().unwrap_or_else(|_| tree.to_path_buf());
    cwd == tree || cwd.starts_with(&tree)
}

/// Scans process working directories for occupants of `tree`, skipping the
/// pids named in `exclude` (the daemon and its holder children).
pub fn scan(tree: &Path, exclude: &[u32]) -> Scan {
    #[cfg(target_os = "macos")]
    {
        scan_lsof(tree, exclude)
    }
    #[cfg(target_os = "linux")]
    {
        scan_proc(tree, exclude)
    }
    #[cfg(not(any(target_os = "macos", target_os = "linux")))]
    {
        let _ = (tree, exclude);
        Scan::Blocked("no occupancy scanner on this platform".into())
    }
}

/// `lsof -w -F pcn -a -d cwd`, argv only. Every row is parsed; a row that is
/// not a known field makes the whole scan inconclusive.
#[cfg(target_os = "macos")]
fn scan_lsof(tree: &Path, exclude: &[u32]) -> Scan {
    let output = match Command::new("lsof").args(["-w", "-F", "pcn", "-a", "-d", "cwd"]).output() {
        Ok(output) => output,
        Err(e) => return Scan::Blocked(format!("lsof cannot run: {e}")),
    };
    if !output.status.success() {
        return Scan::Blocked(format!(
            "lsof exited {}: {}",
            output.status,
            String::from_utf8_lossy(&output.stderr).trim()
        ));
    }
    let stderr = String::from_utf8_lossy(&output.stderr);
    if !stderr.trim().is_empty() {
        return Scan::Blocked(format!("lsof warned: {}", stderr.trim()));
    }
    let mut pid: Option<u32> = None;
    let mut occupied: Vec<u32> = Vec::new();
    for line in String::from_utf8_lossy(&output.stdout).lines() {
        if line.is_empty() {
            continue;
        }
        let (field, value) = line.split_at(1);
        match field {
            "p" => match value.parse::<u32>() {
                Ok(found) => pid = Some(found),
                Err(_) => return Scan::Blocked(format!("lsof output cannot be parsed: {line:?}")),
            },
            "c" | "f" => {}
            "n" => {
                if let Some(owner) = pid
                    && !exclude.contains(&owner)
                    && inside(Path::new(value), tree)
                    && !occupied.contains(&owner)
                {
                    occupied.push(owner);
                }
            }
            _ => return Scan::Blocked(format!("lsof output cannot be parsed: {line:?}")),
        }
    }
    if occupied.is_empty() { Scan::Clear } else { Scan::Occupied(occupied) }
}

/// `/proc/<pid>/cwd` symlinks on Linux. A pid whose cwd cannot be read for a
/// reason other than it just exited makes the scan inconclusive.
#[cfg(target_os = "linux")]
fn scan_proc(tree: &Path, exclude: &[u32]) -> Scan {
    let proc_dir = match std::fs::read_dir("/proc") {
        Ok(dir) => dir,
        Err(e) => return Scan::Blocked(format!("cannot list /proc: {e}")),
    };
    let mut occupied: Vec<u32> = Vec::new();
    for entry in proc_dir.flatten() {
        let name = entry.file_name();
        let Ok(pid) = name.to_string_lossy().parse::<u32>() else { continue };
        if exclude.contains(&pid) {
            continue;
        }
        match std::fs::read_link(entry.path().join("cwd")) {
            Ok(cwd) => {
                if inside(&cwd, tree) {
                    occupied.push(pid);
                }
            }
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => continue,
            Err(e) => return Scan::Blocked(format!("cannot read /proc/{pid}/cwd: {e}")),
        }
    }
    if occupied.is_empty() { Scan::Clear } else { Scan::Occupied(occupied) }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::process::Child;

    fn spawn_sleep_in(dir: &Path) -> Child {
        Command::new("sleep").arg("60").current_dir(dir).spawn().expect("spawn sleep in tree")
    }

    #[test]
    fn a_process_in_the_tree_is_seen_and_named_exclusions_are_skipped() {
        let dir = std::env::temp_dir().join(format!("hc-occ-test-{}", crate::platform::random_hex()));
        std::fs::create_dir_all(dir.join("sub")).expect("tree");
        let mut sleeper = spawn_sleep_in(&dir.join("sub"));
        let pid = sleeper.id();
        let found = scan(&dir, &[std::process::id()]);
        let cleared = scan(&dir, &[std::process::id(), pid]);
        sleeper.kill().expect("kill sleeper by its pid");
        let _ = sleeper.wait();
        assert_eq!(found, Scan::Occupied(vec![pid]), "the occupant is reported by pid");
        assert_eq!(cleared, Scan::Clear, "a named exclusion is not occupancy");
        std::fs::remove_dir_all(dir).expect("clean up");
    }
}
