use super::*;

/// One preflight item: its name, whether it blocks, and the fact it read.
#[derive(Clone, Debug, PartialEq)]
pub struct PreflightItem {
    pub name: &'static str,
    pub kind: &'static str,
    pub hint: String,
    pub blocked: bool,
    pub fact: String,
}

/// The outcome of one [`preflight`] pass: every item, in contract order.
#[derive(Clone, Debug, PartialEq)]
pub struct PreflightReport {
    pub workspace_id: String,
    pub items: Vec<PreflightItem>,
}

impl PreflightReport {
    pub fn passed(&self) -> bool {
        self.items.iter().all(|item| !item.blocked)
    }

    pub fn first_blocked(&self) -> Option<&PreflightItem> {
        self.items.iter().find(|item| item.blocked)
    }

    /// The typed refusal for the first blocked item, when there is one.
    pub fn refusal(&self) -> Option<RpcError> {
        self.first_blocked().map(|item| {
            err(
                item.kind,
                format!("preflight item {} blocked for workspace {}: {}", item.name, self.workspace_id, item.fact),
                item.hint.clone(),
            )
        })
    }
}

fn item(name: &'static str, kind: &'static str, hint: String, fact: Result<String, RpcError>) -> PreflightItem {
    match fact {
        Ok(text) => PreflightItem { name, kind, hint, blocked: false, fact: text },
        Err(e) => PreflightItem { name, kind, hint, blocked: true, fact: e.message },
    }
}

/// Runs the six-item preflight over one workspace and reports each item's
/// fact. Safe to call after snapshotting `record` and `leases` out of `Core.state`.
pub async fn preflight_facts(
    record: &WorkspaceRecord,
    leases: &crate::orchestration::leases::Table,
    barrier_path: &Path,
    target: &str,
    exclude_pids: &[u32],
) -> Result<PreflightReport, RpcError> {
    if barrier_path.exists() {
        return Err(crate::orchestration::barrier::barrier_error(barrier_path, "workspace preflight"));
    }
    let path = Path::new(&record.path);

    let dirty_hint = "commit or stash the changes, then run `torcho workspace preflight` again".to_string();
    let uncommitted = item(
        "uncommitted",
        "workspace_dirty",
        dirty_hint.clone(),
        git::status_porcelain(path).await.and_then(|text| {
            if text.trim().is_empty() {
                Ok(format!("git status --porcelain is empty in {}", path.display()))
            } else {
                let paths: Vec<&str> = text.lines().map(|line| line.trim()).filter(|line| !line.is_empty()).collect();
                Err(err(
                    "workspace_dirty",
                    format!("uncommitted changes in {}: {}", path.display(), paths.join(", ")),
                    dirty_hint.clone(),
                ))
            }
        }),
    );

    let range = format!("{target}..{}", record.branch);
    let unmerged_hint = format!("merge the branch first: `torcho workspace merge {} --into {target}`", record.name);
    let unmerged = item(
        "unmerged",
        "workspace_unmerged",
        unmerged_hint.clone(),
        git::rev_list_count(path, &range).await.and_then(|count| {
            if count == 0 {
                Ok(format!("0 commits in {} are not in {target}", record.branch))
            } else {
                Err(err(
                    "workspace_unmerged",
                    format!("{count} commit(s) in {} are not in {target}", record.branch),
                    unmerged_hint.clone(),
                ))
            }
        }),
    );

    let lock_hint = "remove the stale lock file, then run `torcho workspace preflight` again".to_string();
    let locks = item(
        "git lock",
        "workspace_locked",
        lock_hint.clone(),
        git_lock_fact_async(path).await.and_then(|locks| {
            if locks.is_empty() {
                Ok("no .lock entries in the shared git directory".into())
            } else {
                Err(err(
                    "workspace_locked",
                    format!("git lock file(s) present: {}", locks.join(", ")),
                    lock_hint.clone(),
                ))
            }
        }),
    );

    let occupancy_hint = "stop the named process, then run `torcho workspace preflight` again".to_string();
    let occ_fact = match crate::orchestration::occupancy::scan_async(path, exclude_pids).await {
        crate::orchestration::occupancy::Scan::Clear => {
            Ok(format!("no process working directory inside {}", path.display()))
        }
        crate::orchestration::occupancy::Scan::Occupied(pids) => Err(err(
            "workspace_occupied",
            format!(
                "process(es) {} work inside {}",
                pids.iter().map(u32::to_string).collect::<Vec<_>>().join(", "),
                path.display()
            ),
            occupancy_hint.clone(),
        )),
        crate::orchestration::occupancy::Scan::Blocked(message) => {
            Err(err("workspace_occupied", message, occupancy_hint.clone()))
        }
    };
    let occupancy = item("occupancy", "workspace_occupied", occupancy_hint, occ_fact);

    let lease_hint =
        "release it first: `torcho lease release` with the owner's capability or a discretionary reason".to_string();
    let lease_fact = if let Some(unreadable) = &leases.unreadable {
        Err(err("lease_held", format!("the lease table cannot be read: {unreadable}"), lease_hint.clone()))
    } else {
        match leases.leases.values().find(|lease| {
            lease.workspace_id == record.workspace_id
                && lease.mode == crate::orchestration::types::LeaseMode::Write
                && lease.verification != crate::orchestration::types::Verification::Stale
        }) {
            Some(held) => Err(err(
                "lease_held",
                format!("write lease {} held by terminal {} ({:?})", held.lease_id, held.terminal, held.verification),
                lease_hint.clone(),
            )),
            None => Ok(format!("no active write lease for workspace {}", record.workspace_id)),
        }
    };
    let lease = item("lease", "lease_held", lease_hint, lease_fact);

    let barrier = PreflightItem {
        name: "barrier",
        kind: "recovery_required",
        hint: "a person must inspect the audit log beside it, then run `torcho lease clear-barrier --reason ...`"
            .into(),
        blocked: false,
        fact: format!("no recovery barrier at {}", barrier_path.display()),
    };

    Ok(PreflightReport {
        workspace_id: record.workspace_id.clone(),
        items: vec![uncommitted, unmerged, locks, occupancy, lease, barrier],
    })
}

/// Runs the six-item preflight over one workspace and reports each item's
/// fact.
pub async fn preflight(
    table: &Table,
    leases: &crate::orchestration::leases::Table,
    barrier_path: &Path,
    workspace_id: &str,
    target: &str,
    exclude_pids: &[u32],
) -> Result<PreflightReport, RpcError> {
    let record = table.workspaces.get(workspace_id).ok_or_else(|| {
        err(
            KIND_NOT_FOUND,
            format!("no workspace {workspace_id}"),
            "run `torcho workspace ls` to see registered workspaces".into(),
        )
    })?;
    preflight_facts(record, leases, barrier_path, target, exclude_pids).await
}

/// The `.git/*.lock` entry names in the checkout's shared git directory.
async fn git_lock_fact_async(path: &Path) -> Result<Vec<String>, RpcError> {
    let common = git::common_dir(path).await?;
    tokio::task::spawn_blocking(move || {
        let mut locks = Vec::new();
        let entries = std::fs::read_dir(&common).map_err(|e| {
            err(
                "workspace_locked",
                format!("cannot list {}: {e}", common.display()),
                "inspect the directory, then run `torcho workspace preflight` again".into(),
            )
        })?;
        for entry in entries.flatten() {
            let name = entry.file_name().to_string_lossy().into_owned();
            if name.ends_with(".lock") {
                locks.push(format!("{}/{}", common.display(), name));
            }
        }
        locks.sort();
        Ok(locks)
    })
    .await
    .map_err(|e| err("workspace_locked", format!("lock scan task failed: {e}"), "retry preflight".into()))?
}
