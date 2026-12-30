use super::*;
use serde::Serialize;
use std::path::Path;

#[derive(Serialize, Clone, Copy, Debug, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub(super) enum CheckStatus {
    Pass,
    Fail,
    Unknown,
}

#[derive(Serialize, Clone, Copy, Debug, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub(super) enum DoctorHealth {
    Healthy,
    Degraded,
    Unknown,
}

#[derive(Serialize, Clone, Debug, PartialEq, Eq)]
pub(super) struct CheckFact {
    pub name: String,
    pub status: CheckStatus,
    pub evidence: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub recommendation: Option<String>,
}

/// Summarizes closed-set check facts: any failure is `degraded`, any remaining
/// `unknown` keeps overall health `unknown` (never `healthy`).
pub(super) fn summarize_doctor(checks: &[CheckFact]) -> DoctorHealth {
    if checks.iter().any(|c| c.status == CheckStatus::Fail) {
        DoctorHealth::Degraded
    } else if checks.iter().any(|c| c.status == CheckStatus::Unknown) {
        DoctorHealth::Unknown
    } else {
        DoctorHealth::Healthy
    }
}

pub(super) fn lock_files(workspace: &Path, common_dir: Option<&str>) -> Vec<String> {
    let mut found = Vec::new();
    let mut dirs: Vec<std::path::PathBuf> = Vec::new();
    let git = workspace.join(".git");
    if let Ok(text) = std::fs::read_to_string(&git) {
        if let Some(dir) = text.strip_prefix("gitdir:") {
            dirs.push(PathBuf::from(dir.trim()));
        }
    } else {
        dirs.push(git);
    }
    if let Some(common) = common_dir {
        dirs.push(PathBuf::from(common));
    }
    for dir in dirs {
        if let Ok(entries) = std::fs::read_dir(&dir) {
            for entry in entries.flatten() {
                let path = entry.path();
                if path.extension().is_some_and(|e| e == "lock") {
                    found.push(path.display().to_string());
                }
            }
        }
    }
    found.sort();
    found.dedup();
    found
}

pub(super) fn doctor(paths: &Paths, args: DoctorArgs) -> Result<Out, RpcError> {
    let status = call(paths, "server.status", json!({}))?;
    let holder = status["holder"].clone();
    let orch_dir = paths.state.join(crate::orchestration::DIR);
    let barrier_path = orch_dir.join(crate::orchestration::barrier::FILE);
    let barrier_present = barrier_path.exists();
    let (workspace_result, workspaces_error) = match call(paths, "workspace.list", json!({})) {
        Ok(value) => (Some(value), None),
        Err(err) => (None, Some(format!("{}: {}", err.kind, err.message))),
    };
    // workspace.list exposes paths and common_dir, but no git_locks paths or git_lock_holders facts.
    let mut git_locks = Vec::new();
    if let Some(workspaces) = &workspace_result {
        for workspace in workspaces["workspaces"].as_array().cloned().unwrap_or_default() {
            if let Some(path) = workspace["path"].as_str() {
                git_locks.extend(lock_files(Path::new(path), workspace["common_dir"].as_str()));
            }
        }
    }
    let core_id = status["core"]["id"].as_str();
    let startup_reconciled_opt = status["torcho_startup_reconciled"].as_bool();
    let startup_reconciled = startup_reconciled_opt.unwrap_or(false);
    let startup_error = status["torcho_startup_error"].clone();
    let unreadable_tables = status["torcho_unreadable_tables"].as_array().cloned().unwrap_or_default();
    let workspaces_unreadable =
        unreadable_tables.iter().any(|t| t.as_str().is_some_and(|s| s.contains("workspaces.json")));
    let workspaces_unobserved = workspaces_error.is_some() || workspaces_unreadable;
    let host = std::env::var("HOSTNAME")
        .ok()
        .filter(|host| !host.is_empty())
        .or_else(|| status["core"]["name"].as_str().map(str::to_string))
        .unwrap_or_else(|| "localhost".to_string());

    let checks = vec![
        CheckFact {
            name: "core".into(),
            status: if core_id.is_some() { CheckStatus::Pass } else { CheckStatus::Unknown },
            evidence: core_id.map(|id| format!("core_id={id}")).unwrap_or_else(|| "core_id missing".into()),
            recommendation: core_id.is_none().then(|| "retry `torcho doctor` after checking `hc server status`".into()),
        },
        match startup_reconciled_opt {
            Some(true) => CheckFact {
                name: "startup_reconciled".into(),
                status: CheckStatus::Pass,
                evidence: "torcho_startup_reconciled=true".into(),
                recommendation: None,
            },
            Some(false) => CheckFact {
                name: "startup_reconciled".into(),
                status: CheckStatus::Fail,
                evidence: startup_error
                    .as_str()
                    .map(|e| format!("torcho_startup_reconciled=false: {e}"))
                    .unwrap_or_else(|| "torcho_startup_reconciled=false".into()),
                recommendation: Some(
                    "inspect unreadable tables and restart core after resolving startup errors".into(),
                ),
            },
            None => CheckFact {
                name: "startup_reconciled".into(),
                status: CheckStatus::Unknown,
                evidence: "torcho_startup_reconciled absent from server.status".into(),
                recommendation: Some("retry `torcho doctor` against a current core binary".into()),
            },
        },
        if unreadable_tables.is_empty() {
            CheckFact {
                name: "unreadable_tables".into(),
                status: CheckStatus::Pass,
                evidence: "none".into(),
                recommendation: None,
            }
        } else {
            let names: Vec<String> = unreadable_tables
                .iter()
                .map(|t| t.as_str().map(str::to_string).unwrap_or_else(|| t.to_string()))
                .collect();
            CheckFact {
                name: "unreadable_tables".into(),
                status: CheckStatus::Fail,
                evidence: names.join(", "),
                recommendation: Some("inspect or restore the named orchestration tables before dispatching".into()),
            }
        },
        if barrier_present {
            CheckFact {
                name: "barrier".into(),
                status: CheckStatus::Fail,
                evidence: format!("present at {}", barrier_path.display()),
                recommendation: Some(
                    "inspect the recovery audit log, then run `torcho recover barrier clear --reason <reason>`".into(),
                ),
            }
        } else {
            CheckFact {
                name: "barrier".into(),
                status: CheckStatus::Pass,
                evidence: "absent".into(),
                recommendation: None,
            }
        },
        if let Some(err) = &workspaces_error {
            CheckFact {
                name: "workspaces".into(),
                status: CheckStatus::Unknown,
                evidence: format!("workspace.list failed: {err}"),
                recommendation: Some("retry `torcho doctor` after verifying workspace state access".into()),
            }
        } else if workspaces_unreadable {
            CheckFact {
                name: "workspaces".into(),
                status: CheckStatus::Unknown,
                evidence: "workspaces.json is unreadable".into(),
                recommendation: Some("inspect or restore workspaces.json before trusting workspace state".into()),
            }
        } else {
            CheckFact {
                name: "workspaces".into(),
                status: CheckStatus::Pass,
                evidence: format!(
                    "{} workspace(s)",
                    workspace_result.as_ref().and_then(|v| v["workspaces"].as_array()).map_or(0, Vec::len)
                ),
                recommendation: None,
            }
        },
        if git_locks.is_empty() {
            CheckFact {
                name: "git_locks".into(),
                status: if workspaces_unobserved { CheckStatus::Unknown } else { CheckStatus::Pass },
                evidence: if workspaces_error.is_some() {
                    "workspace.list unavailable".into()
                } else if workspaces_unreadable {
                    "workspaces.json is unreadable".into()
                } else {
                    "none".into()
                },
                recommendation: workspaces_unobserved
                    .then(|| "retry `torcho doctor` once workspace state is readable".into()),
            }
        } else {
            CheckFact {
                name: "git_locks".into(),
                status: CheckStatus::Fail,
                evidence: git_locks.join(", "),
                recommendation: Some("verify no git process holds the lock before removing it manually".into()),
            }
        },
    ];
    let health = summarize_doctor(&checks);
    let healthy = health == DoctorHealth::Healthy;
    let health_str = match health {
        DoctorHealth::Healthy => "healthy",
        DoctorHealth::Degraded => "degraded",
        DoctorHealth::Unknown => "unknown",
    };

    let value = json!({
        "host": host,
        "session": std::env::var("HC_SESSION").unwrap_or_else(|_| "default".into()),
        "socket": paths.socket.display().to_string(),
        "core_id": core_id,
        "version": env!("CARGO_PKG_VERSION"),
        "holder": holder,
        "barrier": {"present": barrier_present},
        "startup_reconciled": startup_reconciled,
        "startup_error": startup_error,
        "unreadable_tables": unreadable_tables,
        "git_locks": git_locks,
        "health": health_str,
        "checks": checks,
    });
    let full_human = format!(
        "health {health_str} host {} session {} core {}\nholder {} barrier {} startup_reconciled {} unreadable_tables {} git_locks {}{}",
        value["host"].as_str().unwrap_or("?"),
        value["session"].as_str().unwrap_or("?"),
        value["core_id"].as_str().unwrap_or("unreachable"),
        if value["holder"].is_null() { "none".to_string() } else { value["holder"]["pid"].to_string() },
        if barrier_present { "present" } else { "absent" },
        startup_reconciled,
        unreadable_tables.len(),
        git_locks.len(),
        startup_error.as_str().map(|e| format!(" startup_error=\"{e}\"")).unwrap_or_default()
    );
    if args.full {
        return Ok(Out { human: full_human, json: value });
    }
    let mut anomaly_lines = Vec::new();
    for check in &checks {
        if check.status != CheckStatus::Pass {
            let status_label = match check.status {
                CheckStatus::Pass => "pass",
                CheckStatus::Fail => "fail",
                CheckStatus::Unknown => "unknown",
            };
            anomaly_lines.push(format!("{}: {status_label} ({})", check.name, check.evidence));
        }
    }
    let summary = if healthy {
        format!(
            "ok: host {} session {} core {} version {}",
            value["host"].as_str().unwrap_or("?"),
            value["session"].as_str().unwrap_or("?"),
            value["core_id"].as_str().unwrap_or("unreachable"),
            value["version"].as_str().unwrap_or("?")
        )
    } else {
        format!(
            "doctor: {health_str} ({} issue(s)) on host {} session {} core {}",
            anomaly_lines.len(),
            value["host"].as_str().unwrap_or("?"),
            value["session"].as_str().unwrap_or("?"),
            value["core_id"].as_str().unwrap_or("unreachable")
        )
    };
    let human =
        if anomaly_lines.is_empty() { summary.clone() } else { format!("{summary}\n{}", anomaly_lines.join("\n")) };
    let mut compact = json!({"ok": healthy, "health": health_str, "summary": summary, "checks": checks});
    if barrier_present {
        compact["barrier"] = json!({"present": true});
    }
    if !startup_reconciled {
        compact["startup_reconciled"] = json!(false);
    }
    if !startup_error.is_null() {
        compact["startup_error"] = startup_error.clone();
    }
    if !unreadable_tables.is_empty() {
        compact["unreadable_tables"] = json!(unreadable_tables);
    }
    if !git_locks.is_empty() {
        compact["git_locks"] = json!(git_locks);
    }
    Ok(Out { human, json: compact })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn summarize_doctor_never_marks_unknown_or_fail_as_healthy() {
        let pass = |name: &str| CheckFact {
            name: name.into(),
            status: CheckStatus::Pass,
            evidence: "ok".into(),
            recommendation: None,
        };
        let unknown = |name: &str| CheckFact {
            name: name.into(),
            status: CheckStatus::Unknown,
            evidence: "timeout".into(),
            recommendation: Some("retry".into()),
        };
        let fail = |name: &str| CheckFact {
            name: name.into(),
            status: CheckStatus::Fail,
            evidence: "broken ref".into(),
            recommendation: Some("inspect".into()),
        };
        assert_eq!(summarize_doctor(&[pass("a"), pass("b")]), DoctorHealth::Healthy);
        assert_eq!(summarize_doctor(&[pass("a"), unknown("b")]), DoctorHealth::Unknown);
        assert_eq!(summarize_doctor(&[pass("a"), unknown("b"), fail("c")]), DoctorHealth::Degraded);
    }

    #[test]
    fn doctor_cli_rejects_removed_clear_barrier_flag() {
        let parsed = Cli::try_parse_from(["torcho", "doctor", "--clear-barrier", "legacy"]);
        assert!(parsed.is_err(), "doctor --clear-barrier must be rejected with no legacy alias");
        let clear = Cli::try_parse_from(["torcho", "recover", "barrier", "clear", "--reason", "checked audit"]);
        assert!(clear.is_ok(), "torcho recover barrier clear --reason is the single write entry");
    }
}
