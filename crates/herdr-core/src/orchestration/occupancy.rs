//! External process occupancy: who is sitting in a worktree.
//!
//! The scanner inspects process working directories outside any platform
//! change to the upstream tree. It fails closed: a scanner that cannot run,
//! times out, exits non-zero, warns on stderr, or prints rows that cannot be
//! parsed means the tree was not inspected, and not inspected is blocked, never
//! clear. The caller's own daemon pid and its holder children are excluded
//! by naming them, because the daemon legitimately holds its terminals.

use std::path::Path;
use std::time::Duration;

pub const OCCUPANCY_TIMEOUT: Duration = Duration::from_secs(10);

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

/// Parse `lsof -w -F pcn -a -d cwd` stdout into a [`Scan`]. Any unknown field
/// or unparseable pid fails closed to [`Scan::Blocked`].
pub fn parse_lsof_output(stdout: &str, tree: &Path, exclude: &[u32]) -> Scan {
    let mut pid: Option<u32> = None;
    let mut occupied: Vec<u32> = Vec::new();
    for line in stdout.lines() {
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

/// Scans process working directories for occupants of `tree` without blocking
/// the single-threaded runtime, skipping the pids named in `exclude`.
pub async fn scan_async(tree: &Path, exclude: &[u32]) -> Scan {
    scan_async_with_timeout(tree, exclude, OCCUPANCY_TIMEOUT).await
}

async fn scan_async_with_timeout(tree: &Path, exclude: &[u32], timeout: Duration) -> Scan {
    #[cfg(target_os = "macos")]
    {
        scan_lsof_async(tree, exclude, timeout).await
    }
    #[cfg(target_os = "linux")]
    {
        let tree = tree.to_path_buf();
        let exclude = exclude.to_vec();
        match tokio::time::timeout(timeout, tokio::task::spawn_blocking(move || scan_proc(&tree, &exclude))).await {
            Ok(Ok(scan)) => scan,
            Ok(Err(e)) => Scan::Blocked(format!("occupancy scan task failed: {e}")),
            Err(_) => Scan::Blocked(format!("occupancy scan timed out after {}s", timeout.as_secs())),
        }
    }
    #[cfg(not(any(target_os = "macos", target_os = "linux")))]
    {
        let _ = (tree, exclude, timeout);
        Scan::Blocked("no occupancy scanner on this platform".into())
    }
}

/// `lsof -w -F pcn -a -d cwd`, argv only. Every row is parsed; a row that is
/// not a known field makes the whole scan inconclusive.
#[cfg(target_os = "macos")]
async fn scan_lsof_async(tree: &Path, exclude: &[u32], timeout: Duration) -> Scan {
    let _permit = crate::orchestration::subprocess_permit().await;
    let mut cmd = tokio::process::Command::new("lsof");
    cmd.args(["-w", "-F", "pcn", "-a", "-d", "cwd"]).kill_on_drop(true);
    let output = match tokio::time::timeout(timeout, cmd.output()).await {
        Ok(Ok(output)) => output,
        Ok(Err(e)) => return Scan::Blocked(format!("lsof cannot run: {e}")),
        Err(_) => return Scan::Blocked(format!("lsof timed out after {}s", timeout.as_secs())),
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
    parse_lsof_output(&String::from_utf8_lossy(&output.stdout), tree, exclude)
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
    use std::process::{Child, Command};

    fn spawn_sleep_in(dir: &Path) -> Child {
        Command::new("sleep").arg("60").current_dir(dir).spawn().expect("spawn sleep in tree")
    }

    #[tokio::test]
    async fn a_process_in_the_tree_is_seen_and_named_exclusions_are_skipped() {
        let dir = std::env::temp_dir().join(format!("hc-occ-test-{}", crate::platform::random_hex()));
        std::fs::create_dir_all(dir.join("sub")).expect("tree");
        let mut sleeper = spawn_sleep_in(&dir.join("sub"));
        let pid = sleeper.id();
        let found = scan_async(&dir, &[std::process::id()]).await;
        let cleared = scan_async(&dir, &[std::process::id(), pid]).await;
        sleeper.kill().expect("kill sleeper by its pid");
        let _ = sleeper.wait();
        assert_eq!(found, Scan::Occupied(vec![pid]), "the occupant is reported by pid");
        assert_eq!(cleared, Scan::Clear, "a named exclusion is not occupancy");
        std::fs::remove_dir_all(dir).expect("clean up");
    }

    #[tokio::test]
    async fn zero_timeout_blocks_fail_closed() {
        let dir = std::env::temp_dir();
        let scan = scan_async_with_timeout(&dir, &[std::process::id()], Duration::ZERO).await;
        assert!(matches!(scan, Scan::Blocked(ref msg) if msg.contains("timed out")), "{scan:?}");
    }
}
