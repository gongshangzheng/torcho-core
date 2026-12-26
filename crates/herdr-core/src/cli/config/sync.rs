use super::{Out, PolicyScopeArgs, SyncArgs, fresh_backup_dir, resolved_config_dir, resolved_config_path};
use crate::machines::Machine;
use crate::orchestration::config::{
    PolicyBundle, PolicyDigestSummary, SLOT_REPO_PROVISIONING_TOML, SLOT_REPO_ROLES_JSON, SLOT_USER_ROLES_JSON,
    SYNC_HINT, check_peer_digest_match, collect_policy_bundle, diff_digests, load_torcho_config,
    repo_provisioning_path, repo_roles_path, user_roles_path, validate_peer_name,
};
use crate::rpc::RpcError;
use serde_json::{Value, json};
use std::collections::BTreeMap;
use std::fs;
use std::io::{self, Read, Write};
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};

pub(super) fn run_digest(args: PolicyScopeArgs, full: bool) -> Result<(Option<Out>, i32), RpcError> {
    let config_dir = resolved_config_dir();
    let bundle = collect_policy_bundle(config_dir.as_deref(), args.checkout.as_deref())?;
    let summary = bundle.summary();
    let mut human = format!("policy_digest: {}\n", summary.digest);
    if summary.slot_digests.is_empty() {
        human.push_str("slots: none\n");
    } else {
        for (slot, digest) in &summary.slot_digests {
            human.push_str(&format!("  {slot}: {digest}\n"));
        }
    }
    if full {
        let value = json!({
            "command": "torcho config digest",
            "digest": summary.digest,
            "slot_digests": summary.slot_digests,
            "excludes": ["absolute_paths", "coordinator.token"],
        });
        return Ok((Some(Out { human, json: value }), 0));
    }
    let line = format!(
        "policy_digest: {} ({} slot(s))",
        summary.digest,
        summary.slot_digests.len()
    );
    let value = json!({
        "command": "torcho config digest",
        "ok": true,
        "summary": line,
        "digest": summary.digest,
    });
    Ok((Some(Out { human: line, json: value }), 0))
}

fn sh_quote(arg: &str) -> String {
    format!("'{}'", arg.replace('\'', "'\\''"))
}

fn load_machine_entry(peer: &str) -> Option<Machine> {
    let (state_home, _) = crate::platform::data_dirs();
    let session = std::env::var("HC_SESSION").ok().filter(|v| !v.is_empty()).unwrap_or_else(|| "default".into());
    let state_root = std::env::var_os("XDG_STATE_HOME").filter(|v| !v.is_empty()).map_or(state_home, PathBuf::from);
    let path = state_root.join("herdr-core").join(session).join("machines.json");
    let bytes = fs::read(path).ok()?;
    let machines: Vec<Machine> = serde_json::from_slice(&bytes).ok()?;
    machines.into_iter().find(|machine| machine.name == peer)
}

fn peer_command(peer: &str, remote_cmd: &str) -> Result<Command, RpcError> {
    validate_peer_name(peer)?;
    let (target, via) = match load_machine_entry(peer) {
        Some(machine) => (machine.target, machine.via),
        None => (peer.to_string(), false),
    };
    if let Some(hc_ssh) = std::env::var_os("HC_SSH").filter(|value| !value.is_empty()) {
        let mut cmd = Command::new(hc_ssh);
        cmd.arg(&target).arg(remote_cmd);
        return Ok(cmd);
    }
    if via {
        return crate::platform::via_command(&target, remote_cmd)
            .map_err(|error| RpcError::new("unavailable", format!("peer {peer:?}: {error}"), SYNC_HINT));
    }
    let mut cmd = Command::new("ssh");
    cmd.arg("-T").arg(&target).arg(remote_cmd);
    Ok(cmd)
}

fn remote_policy_cmd(sub: &str, remote_checkout: Option<&Path>) -> String {
    let mut cmd = format!("torcho config {sub} --full --json");
    if let Some(path) = remote_checkout {
        cmd.push_str(" --checkout ");
        cmd.push_str(&sh_quote(&path.to_string_lossy()));
    }
    cmd
}

fn fetch_remote_digest(peer: &str, remote_checkout: Option<&Path>) -> Result<PolicyDigestSummary, RpcError> {
    let remote_cmd = remote_policy_cmd("digest", remote_checkout);
    let output = peer_command(peer, &remote_cmd)?
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .output()
        .map_err(|error| RpcError::new("unavailable", format!("peer {peer:?} unreachable: {error}"), SYNC_HINT))?;
    if !output.status.success() {
        let stderr = String::from_utf8_lossy(&output.stderr);
        let detail = stderr.trim();
        return Err(RpcError::new(
            "unavailable",
            format!(
                "peer {peer:?} digest failed ({}){}",
                output.status,
                if detail.is_empty() { String::new() } else { format!(": {detail}") }
            ),
            SYNC_HINT,
        ));
    }
    let parsed: Value = serde_json::from_slice(&output.stdout).map_err(|error| {
        RpcError::new("invalid_config", format!("peer {peer:?} returned invalid digest JSON: {error}"), SYNC_HINT)
    })?;
    let digest = parsed
        .get("digest")
        .and_then(Value::as_str)
        .ok_or_else(|| {
            RpcError::new("invalid_config", format!("peer {peer:?} digest JSON missing `digest`"), SYNC_HINT)
        })?
        .to_string();
    let slot_digests: BTreeMap<String, String> =
        serde_json::from_value(parsed.get("slot_digests").cloned().unwrap_or_else(|| json!({}))).map_err(|error| {
            RpcError::new(
                "invalid_config",
                format!("peer {peer:?} returned invalid `slot_digests`: {error}"),
                SYNC_HINT,
            )
        })?;
    Ok(PolicyDigestSummary { digest, slot_digests })
}

fn push_bundle_to_peer(peer: &str, bundle: &PolicyBundle, remote_checkout: Option<&Path>) -> Result<Value, RpcError> {
    let remote_cmd = remote_policy_cmd("apply-bundle", remote_checkout);
    let payload = serde_json::to_vec(bundle)
        .map_err(|error| RpcError::internal(format!("cannot serialize policy bundle: {error}")))?;
    let mut child = peer_command(peer, &remote_cmd)?
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .map_err(|error| RpcError::new("unavailable", format!("peer {peer:?} unreachable: {error}"), SYNC_HINT))?;
    if let Some(mut stdin) = child.stdin.take() {
        stdin.write_all(&payload).map_err(|error| {
            RpcError::new("unavailable", format!("cannot send policy bundle to peer {peer:?}: {error}"), SYNC_HINT)
        })?;
    }
    let output = child
        .wait_with_output()
        .map_err(|error| RpcError::new("unavailable", format!("peer {peer:?} sync failed: {error}"), SYNC_HINT))?;
    if !output.status.success() {
        let stderr = String::from_utf8_lossy(&output.stderr);
        let detail = stderr.trim();
        return Err(RpcError::new(
            "unavailable",
            format!(
                "peer {peer:?} apply-bundle failed ({}){}",
                output.status,
                if detail.is_empty() { String::new() } else { format!(": {detail}") }
            ),
            SYNC_HINT,
        ));
    }
    let parsed: Value = serde_json::from_slice(&output.stdout).map_err(|error| {
        RpcError::new("invalid_config", format!("peer {peer:?} returned invalid apply-bundle JSON: {error}"), SYNC_HINT)
    })?;
    let remote_digest = parsed.get("digest").and_then(Value::as_str).unwrap_or_default();
    if parsed.get("ok").and_then(Value::as_bool) != Some(true) || remote_digest != bundle.digest {
        return Err(RpcError::new(
            "config_drift",
            format!("peer {peer:?} post-sync digest mismatch (expected {}, observed {remote_digest})", bundle.digest),
            SYNC_HINT,
        ));
    }
    Ok(parsed)
}

pub(super) fn run_sync(args: SyncArgs, full: bool) -> Result<(Option<Out>, i32), RpcError> {
    let config_path = resolved_config_path().ok_or_else(|| {
        RpcError::new(
            "usage",
            "HOME and XDG_CONFIG_HOME are unset; cannot resolve ~/.config/torcho/config.toml",
            "set HOME or XDG_CONFIG_HOME",
        )
    })?;
    let config = load_torcho_config(&config_path)?;
    let peers: Vec<String> = if args.peers.is_empty() {
        config.peers
    } else {
        for peer in &args.peers {
            validate_peer_name(peer)?;
        }
        args.peers
    };
    if args.checkout.is_some() && args.remote_checkout.is_none() && !peers.is_empty() {
        return Err(RpcError::new(
            "usage",
            "--checkout requires --remote-checkout so host-local paths are never assumed on a peer",
            "pass --remote-checkout <peer-repo-path>, or omit --checkout to sync user-level roles.json only",
        ));
    }
    if peers.is_empty() {
        let value = json!({
            "command": "torcho config sync",
            "ok": true,
            "status": "no_peers",
            "peers": [],
        });
        let human = format!("no peers declared in {} (nothing to sync)", config_path.display());
        return Ok((Some(Out { human, json: value }), 0));
    }

    let config_dir = resolved_config_dir();
    let local_bundle = collect_policy_bundle(config_dir.as_deref(), args.checkout.as_deref())?;
    let local_summary = local_bundle.summary();

    let mut results = Vec::new();
    let mut lines = Vec::new();
    let mut all_ok = true;
    let mut first_drift: Option<RpcError> = None;

    for peer in &peers {
        let remote = match fetch_remote_digest(peer, args.remote_checkout.as_deref()) {
            Ok(summary) => summary,
            Err(error) => {
                all_ok = false;
                lines.push(format!("{peer}: error ({})", error.message));
                results.push(json!({
                    "peer": peer,
                    "ok": false,
                    "state": "error",
                    "error": error.message,
                }));
                continue;
            }
        };
        let Some(drift) = diff_digests(&local_summary, &remote, peer) else {
            lines.push(format!("{peer}: in_sync ({})", &local_summary.digest[..local_summary.digest.len().min(12)]));
            results.push(json!({
                "peer": peer,
                "ok": true,
                "state": "in_sync",
                "local_digest": local_summary.digest,
                "remote_digest": remote.digest,
                "differing_slots": [],
            }));
            continue;
        };
        if args.check {
            all_ok = false;
            let err = check_peer_digest_match(&local_summary, &remote, peer).expect_err("diff_digests was Some");
            lines.push(format!("{peer}: drift [{}] (hint: {SYNC_HINT})", drift.differing_slots.join(", ")));
            results.push(json!({
                "peer": peer,
                "ok": false,
                "state": "drift",
                "local_digest": drift.local_digest,
                "remote_digest": drift.remote_digest,
                "differing_slots": drift.differing_slots,
                "hint": SYNC_HINT,
            }));
            if first_drift.is_none() {
                first_drift = Some(err);
            }
            continue;
        }
        if args.dry_run {
            lines.push(format!("{peer}: would_sync [{}]", drift.differing_slots.join(", ")));
            results.push(json!({
                "peer": peer,
                "ok": true,
                "state": "dry_run",
                "local_digest": drift.local_digest,
                "remote_digest": drift.remote_digest,
                "would_sync": drift.differing_slots,
            }));
            continue;
        }
        match push_bundle_to_peer(peer, &local_bundle, args.remote_checkout.as_deref()) {
            Ok(applied) => {
                lines.push(format!("{peer}: synced [{}]", drift.differing_slots.join(", ")));
                results.push(json!({
                    "peer": peer,
                    "ok": true,
                    "state": "synced",
                    "local_digest": local_bundle.digest,
                    "remote_digest": applied["digest"],
                    "synced_slots": drift.differing_slots,
                }));
            }
            Err(error) => {
                all_ok = false;
                lines.push(format!("{peer}: error ({})", error.message));
                results.push(json!({
                    "peer": peer,
                    "ok": false,
                    "state": "error",
                    "error": error.message,
                }));
            }
        }
    }

    if args.check
        && let Some(err) = first_drift
    {
        return Err(err);
    }

    let code = if all_ok { 0 } else { 1 };
    let full_value = json!({
        "command": "torcho config sync",
        "ok": all_ok,
        "check": args.check,
        "dry_run": args.dry_run,
        "local_digest": local_bundle.digest,
        "excludes": ["absolute_paths", "coordinator.token"],
        "results": results,
    });
    if full {
        return Ok((Some(Out { human: lines.join("\n"), json: full_value }), code));
    }
    let anomaly_results: Vec<Value> =
        full_value["results"].as_array().into_iter().flatten().filter(|row| row["state"] != "in_sync").cloned().collect();
    let anomaly_lines: Vec<String> =
        lines.iter().zip(full_value["results"].as_array().into_iter().flatten()).filter(|(_, row)| row["state"] != "in_sync").map(|(line, _)| line.clone()).collect();
    let summary = format!(
        "sync: {} peer(s), {} anomaly(ies)",
        full_value["results"].as_array().map(Vec::len).unwrap_or(0),
        anomaly_results.len()
    );
    let human = if anomaly_lines.is_empty() {
        summary.clone()
    } else {
        format!("{summary}\n{}", anomaly_lines.join("\n"))
    };
    let value = json!({
        "command": "torcho config sync",
        "ok": all_ok,
        "check": args.check,
        "dry_run": args.dry_run,
        "summary": summary,
        "results": anomaly_results,
    });
    Ok((Some(Out { human, json: value }), code))
}

fn slot_target_path(slot: &str, config_dir: &Path, checkout: Option<&Path>) -> Option<PathBuf> {
    match slot {
        SLOT_USER_ROLES_JSON => Some(user_roles_path(config_dir)),
        SLOT_REPO_ROLES_JSON => checkout.map(repo_roles_path),
        SLOT_REPO_PROVISIONING_TOML => checkout.map(repo_provisioning_path),
        _ => None,
    }
}

fn backup_file_if_present(path: &Path, backup_root: &mut Option<PathBuf>, slot: &str) -> Result<(), RpcError> {
    match fs::symlink_metadata(path) {
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(()),
        Err(error) => {
            return Err(RpcError::new(
                "unavailable",
                format!("cannot inspect {}: {error}", path.display()),
                "check path permissions and retry",
            ));
        }
        Ok(meta) if meta.file_type().is_symlink() => {
            return Err(RpcError::new(
                "invalid_config",
                format!("{} is a symlink; refusing to overwrite through a symlink", path.display()),
                "replace it with a regular file before syncing",
            ));
        }
        Ok(_) => {}
    }
    let dir = match backup_root {
        Some(existing) => existing.clone(),
        None => {
            let created = fresh_backup_dir().map_err(|msg| RpcError::new("unavailable", msg, "check permissions"))?;
            let policy = created.join("policy");
            fs::create_dir_all(&policy).map_err(|error| {
                RpcError::new(
                    "unavailable",
                    format!("cannot create {}: {error}", policy.display()),
                    "check permissions",
                )
            })?;
            *backup_root = Some(policy.clone());
            policy
        }
    };
    fs::copy(path, dir.join(slot)).map_err(|error| {
        RpcError::new("unavailable", format!("cannot back up {}: {error}", path.display()), "check permissions")
    })?;
    Ok(())
}

fn write_atomic_text(path: &Path, text: &str) -> Result<(), RpcError> {
    let parent = path.parent().ok_or_else(|| RpcError::internal(format!("invalid path: {}", path.display())))?;
    fs::create_dir_all(parent).map_err(|error| {
        RpcError::new("unavailable", format!("cannot create {}: {error}", parent.display()), "check permissions")
    })?;
    let staging = parent.join(format!(
        ".{}.tmp.{}",
        path.file_name().and_then(|n| n.to_str()).unwrap_or("policy"),
        std::process::id()
    ));
    fs::write(&staging, text.as_bytes()).map_err(|error| {
        RpcError::new("unavailable", format!("cannot write {}: {error}", staging.display()), "check permissions")
    })?;
    fs::rename(&staging, path).map_err(|error| {
        let _ = fs::remove_file(&staging);
        RpcError::new("unavailable", format!("cannot replace {}: {error}", path.display()), "check permissions")
    })
}

pub(super) fn run_apply_bundle(args: PolicyScopeArgs) -> Result<(Option<Out>, i32), RpcError> {
    let mut input = String::new();
    io::stdin()
        .read_to_string(&mut input)
        .map_err(|error| RpcError::new("usage", format!("cannot read policy bundle from stdin: {error}"), SYNC_HINT))?;
    let raw: PolicyBundle = serde_json::from_str(&input)
        .map_err(|error| RpcError::new("invalid_config", format!("invalid policy bundle JSON: {error}"), SYNC_HINT))?;
    let bundle = raw.validate(args.checkout.is_some())?;
    let config_dir = resolved_config_dir().ok_or_else(|| {
        RpcError::new(
            "usage",
            "HOME and XDG_CONFIG_HOME are unset; cannot resolve target policy directory",
            "set HOME or XDG_CONFIG_HOME",
        )
    })?;

    let scope_slots: &[&str] = if args.checkout.is_some() {
        &[SLOT_USER_ROLES_JSON, SLOT_REPO_ROLES_JSON, SLOT_REPO_PROVISIONING_TOML]
    } else {
        &[SLOT_USER_ROLES_JSON]
    };

    let mut backup_root: Option<PathBuf> = None;
    let mut changed = Vec::new();

    for slot in scope_slots {
        let Some(target) = slot_target_path(slot, &config_dir, args.checkout.as_deref()) else { continue };
        match bundle.slots.get(*slot) {
            Some(content) => {
                let existing = match fs::symlink_metadata(&target) {
                    Ok(meta) if meta.file_type().is_symlink() => {
                        return Err(RpcError::new(
                            "invalid_config",
                            format!("{} is a symlink; refusing to overwrite through a symlink", target.display()),
                            "replace it with a regular file before syncing",
                        ));
                    }
                    Ok(_) => fs::read_to_string(&target).ok(),
                    Err(error) if error.kind() == io::ErrorKind::NotFound => None,
                    Err(error) => {
                        return Err(RpcError::new(
                            "unavailable",
                            format!("cannot inspect {}: {error}", target.display()),
                            "check path permissions",
                        ));
                    }
                };
                if existing.as_deref() == Some(content.as_str()) {
                    continue;
                }
                backup_file_if_present(&target, &mut backup_root, slot)?;
                write_atomic_text(&target, content)?;
                changed.push((*slot).to_string());
            }
            None => {
                if fs::symlink_metadata(&target).is_ok() {
                    backup_file_if_present(&target, &mut backup_root, slot)?;
                    fs::remove_file(&target).map_err(|error| {
                        RpcError::new(
                            "unavailable",
                            format!("cannot remove {}: {error}", target.display()),
                            "check path permissions",
                        )
                    })?;
                    changed.push((*slot).to_string());
                }
            }
        }
    }

    let after = collect_policy_bundle(Some(&config_dir), args.checkout.as_deref())?;
    check_peer_digest_match(&bundle.summary(), &after.summary(), "local")?;
    let backup = backup_root.map(|path| path.display().to_string());
    let value = json!({
        "command": "torcho config apply-bundle",
        "ok": true,
        "digest": after.digest,
        "slot_digests": after.slot_digests,
        "changed": changed,
        "backup": backup,
    });
    let human = format!("applied policy bundle (digest={})", after.digest);
    Ok((Some(Out { human, json: value }), 0))
}
