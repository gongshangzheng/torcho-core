use super::*;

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
    if let Some(reason) = &args.clear_barrier {
        if in_run_context() {
            return Err(RpcError::new(
                "role_denied",
                "clearing the recovery barrier requires coordinator credentials outside a run terminal",
                "run `torcho doctor --clear-barrier <reason>` from the operator shell",
            ));
        }
        let presented = coordinator_token(paths);
        let expected =
            match crate::orchestration::identity::coordinator_digest_from_env_and_file(&paths.coordinator_token_path) {
                Ok(Some(exp)) => exp,
                Ok(None) | Err(_) => {
                    return Err(RpcError::new(
                        "role_denied",
                        "clearing the recovery barrier requires valid coordinator.token credentials",
                        "configure TORCHO_COORDINATOR_TOKEN or coordinator.token before retrying",
                    ));
                }
            };
        let authorized = presented
            .as_deref()
            .and_then(|tok| crate::orchestration::identity::digest(tok).ok())
            .is_some_and(|got| crate::orchestration::identity::digest_eq(&got, &expected));
        if !authorized {
            return Err(RpcError::new(
                "role_denied",
                "clearing the recovery barrier requires valid coordinator.token credentials",
                "configure TORCHO_COORDINATOR_TOKEN or coordinator.token before retrying",
            ));
        }
        let barrier = crate::orchestration::barrier::Barrier::new(&orch_dir);
        let audit = crate::orchestration::audit::Audit::new(&orch_dir);
        barrier.clear(&audit, reason)?;
    }
    let barrier_present = orch_dir.join(crate::orchestration::barrier::FILE).exists();
    let workspaces = call(paths, "workspace.list", json!({}))?;
    let mut git_locks = Vec::new();
    for workspace in workspaces["workspaces"].as_array().cloned().unwrap_or_default() {
        if let Some(path) = workspace["path"].as_str() {
            git_locks.extend(lock_files(Path::new(path), workspace["common_dir"].as_str()));
        }
    }
    let startup_reconciled = status["torcho_startup_reconciled"].as_bool().unwrap_or(true);
    let startup_error = status["torcho_startup_error"].clone();
    let unreadable_tables = status["torcho_unreadable_tables"].as_array().cloned().unwrap_or_default();
    let host = std::env::var("HOSTNAME")
        .ok()
        .filter(|host| !host.is_empty())
        .or_else(|| status["core"]["name"].as_str().map(str::to_string))
        .unwrap_or_else(|| "localhost".to_string());
    let value = json!({
        "host": host,
        "session": std::env::var("HC_SESSION").unwrap_or_else(|_| "default".into()),
        "socket": paths.socket.display().to_string(),
        "core_id": status["core"]["id"].as_str(),
        "version": env!("CARGO_PKG_VERSION"),
        "holder": holder,
        "barrier": {"present": barrier_present},
        "startup_reconciled": startup_reconciled,
        "startup_error": startup_error,
        "unreadable_tables": unreadable_tables,
        "git_locks": git_locks,
    });
    let full_human = format!(
        "host {} session {} core {}\nholder {} barrier {} startup_reconciled {} unreadable_tables {} git_locks {}{}",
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
    if barrier_present {
        anomaly_lines.push("barrier: present".to_string());
    }
    if !startup_reconciled {
        anomaly_lines.push("startup_reconciled: false".to_string());
    }
    if !startup_error.is_null() {
        anomaly_lines.push(format!(
            "startup_error: {}",
            startup_error.as_str().map(str::to_string).unwrap_or_else(|| startup_error.to_string())
        ));
    }
    for table in &unreadable_tables {
        anomaly_lines.push(format!(
            "unreadable_table: {}",
            table.as_str().map(str::to_string).unwrap_or_else(|| table.to_string())
        ));
    }
    for lock in &git_locks {
        anomaly_lines.push(format!("git_lock: {lock}"));
    }
    let summary = if anomaly_lines.is_empty() {
        format!(
            "ok: host {} session {} core {} version {}",
            value["host"].as_str().unwrap_or("?"),
            value["session"].as_str().unwrap_or("?"),
            value["core_id"].as_str().unwrap_or("unreachable"),
            value["version"].as_str().unwrap_or("?")
        )
    } else {
        format!(
            "doctor: {} anomaly(ies) on host {} session {} core {}",
            anomaly_lines.len(),
            value["host"].as_str().unwrap_or("?"),
            value["session"].as_str().unwrap_or("?"),
            value["core_id"].as_str().unwrap_or("unreachable")
        )
    };
    let human =
        if anomaly_lines.is_empty() { summary.clone() } else { format!("{summary}\n{}", anomaly_lines.join("\n")) };
    let mut compact = json!({"ok": anomaly_lines.is_empty(), "summary": summary});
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
