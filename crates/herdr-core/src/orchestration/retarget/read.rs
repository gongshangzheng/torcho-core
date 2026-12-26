use super::ReadEvidence;
use crate::orchestration::role_adapters::SessionRef;
use crate::rpc::RpcError;
use std::collections::{BTreeMap, BTreeSet};
use std::io::{BufRead, BufReader};
use std::path::{Component, Path, PathBuf};

pub const MAX_READ_SESSION_BYTES: u64 = 16 * 1024 * 1024;
pub const MAX_READ_SESSION_LINES: usize = 200_000;

fn pi_session_path(state: &Path, agent_uuid: &str) -> Option<PathBuf> {
    super::valid_agent_segment(agent_uuid).then(|| state.join("read-sessions").join(format!("{agent_uuid}.jsonl")))
}

pub fn prepare_pi_session(
    state: &Path,
    agent_uuid: &str,
    cwd: &Path,
    argv: &mut Vec<String>,
) -> Result<Option<SessionRef>, RpcError> {
    if argv.first().and_then(|program| Path::new(program).file_name()).is_none_or(|name| name != "pi")
        || argv.iter().skip(1).take_while(|arg| *arg != "--").any(|arg| {
            matches!(
                arg.split('=').next().unwrap_or(arg),
                "--session"
                    | "--session-id"
                    | "--session-dir"
                    | "--no-session"
                    | "--continue"
                    | "-c"
                    | "--resume"
                    | "-r"
                    | "--fork"
            )
        })
    {
        return Ok(None);
    }
    let path = pi_session_path(state, agent_uuid).ok_or_else(|| RpcError::internal("invalid Pi session owner"))?;
    crate::platform::private_dir(path.parent().expect("session directory"))
        .map_err(|_| RpcError::internal("cannot prepare Pi session directory"))?;
    if path.symlink_metadata().is_ok() {
        return Err(RpcError::internal("Pi session path already exists"));
    }
    let native_session_id = path.to_str().ok_or_else(|| RpcError::internal("Pi session path is not UTF-8"))?.to_owned();
    let root = cwd.canonicalize().map_err(|_| RpcError::internal("candidate cwd is unavailable"))?;
    let timestamp = time::OffsetDateTime::now_utc()
        .format(&time::format_description::well_known::Rfc3339)
        .map_err(|_| RpcError::internal("cannot format Pi session timestamp"))?;
    let header = serde_json::json!({"type":"session","version":3,"id":agent_uuid,"timestamp":timestamp,"cwd":root});
    crate::platform::private_file(&path)
        .and_then(|mut file| {
            use std::io::Write;
            writeln!(file, "{}", serde_json::to_string(&header).expect("session header"))?;
            file.sync_all()
        })
        .map_err(|_| RpcError::internal("cannot create owned Pi session"))?;
    argv.splice(1..1, ["--session".to_owned(), native_session_id.clone()]);
    Ok(Some(SessionRef {
        agent: "pi".into(),
        native_session_id,
        provider: String::new(),
        model: String::new(),
        account_home: String::new(),
    }))
}

fn normalize_relative(raw: &str, worktree: &Path) -> Option<String> {
    if raw.is_empty() || raw.starts_with(['~', '@']) || raw.contains('\0') || raw.contains("://") {
        return None;
    }
    let input = Path::new(raw);
    if input.components().any(|component| component == Component::ParentDir) {
        return None;
    }
    let candidate = if input.is_absolute() { input.to_path_buf() } else { worktree.join(input) };
    let canonical = candidate.canonicalize().ok()?;
    let path = canonical.strip_prefix(worktree).ok()?.to_str()?.replace(std::path::MAIN_SEPARATOR, "/");
    super::valid_git_relative(&path).then_some(path)
}

/// Reads only attributable, successful Pi `read` tool calls. Message bodies are
/// never retained; the session file is bounded and must be a regular file.
pub fn observe_pi_session(
    session: Option<&SessionRef>,
    state: &Path,
    agent_uuid: &str,
    worktree: &Path,
    target_paths: &[String],
) -> ReadEvidence {
    let Some(session) = session else {
        return ReadEvidence {
            status: "missing".into(),
            error: Some("agent has no recorded session".into()),
            ..Default::default()
        };
    };
    if session.agent != "pi" {
        return ReadEvidence {
            status: "unsupported".into(),
            error: Some("harness does not support read evidence".into()),
            ..Default::default()
        };
    }
    let path = Path::new(&session.native_session_id);
    if pi_session_path(state, agent_uuid).as_deref() != Some(path) {
        return ReadEvidence {
            status: "missing".into(),
            error: Some("no Pi session bound to this agent by core".into()),
            ..Default::default()
        };
    }
    let bytes = match crate::platform::read_private_file(path, MAX_READ_SESSION_BYTES as usize) {
        Ok(bytes) => bytes,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
            return ReadEvidence {
                status: "missing".into(),
                error: Some("recorded Pi session file is absent".into()),
                ..Default::default()
            };
        }
        Err(_) => return invalid_session(),
    };
    let Ok(worktree) = worktree.canonicalize() else { return invalid_session() };
    let mut calls: BTreeMap<String, String> = BTreeMap::new();
    let mut paths: BTreeSet<String> = BTreeSet::new();
    let mut observed_reads = 0usize;
    let mut bytes_seen: usize = 0;
    let mut successful = 0;
    let mut rejected_outside = 0;
    let mut rejected_failed = 0;
    let mut header_seen = false;
    for (index, line) in BufReader::new(bytes.as_slice()).split(b'\n').enumerate() {
        let Ok(line) = line else { return invalid_session() };
        bytes_seen += line.len() + 1;
        if index >= MAX_READ_SESSION_LINES || bytes_seen > MAX_READ_SESSION_BYTES as usize {
            return ReadEvidence {
                status: "error".into(),
                error: Some("recorded Pi session exceeds the line bound".into()),
                ..Default::default()
            };
        }
        if line.iter().all(u8::is_ascii_whitespace) {
            continue;
        }
        let Ok(value) = serde_json::from_slice::<serde_json::Value>(&line) else {
            return invalid_session();
        };
        if !header_seen {
            if value["type"] != "session"
                || value["version"] != 3
                || value["id"].as_str() != Some(agent_uuid)
                || value["cwd"].as_str().and_then(|cwd| Path::new(cwd).canonicalize().ok()).as_ref() != Some(&worktree)
            {
                return invalid_session();
            }
            header_seen = true;
            continue;
        }
        if value.get("type").and_then(serde_json::Value::as_str) != Some("message") {
            continue;
        }
        let Some(message) = value.get("message") else { continue };
        match message.get("role").and_then(serde_json::Value::as_str) {
            Some("assistant") => {
                if let Some(content) = message.get("content").and_then(serde_json::Value::as_array) {
                    for item in content {
                        if item.get("type").and_then(serde_json::Value::as_str) != Some("toolCall")
                            || item.get("name").and_then(serde_json::Value::as_str) != Some("read")
                        {
                            continue;
                        }
                        let (Some(id), Some(path)) = (
                            item.get("id").and_then(serde_json::Value::as_str),
                            item.get("arguments")
                                .and_then(|arguments| arguments.get("path"))
                                .and_then(serde_json::Value::as_str),
                        ) else {
                            continue;
                        };
                        observed_reads += 1;
                        calls.insert(id.to_string(), path.to_string());
                    }
                }
            }
            Some("toolResult") => {
                let (Some(id), Some(tool), Some(is_error)) = (
                    message.get("toolCallId").and_then(serde_json::Value::as_str),
                    message.get("toolName").and_then(serde_json::Value::as_str),
                    message.get("isError").and_then(serde_json::Value::as_bool),
                ) else {
                    continue;
                };
                if tool == "read"
                    && let Some(raw) = calls.remove(id)
                {
                    if is_error {
                        rejected_failed += 1;
                    } else {
                        successful += 1;
                        if let Some(path) = normalize_relative(&raw, &worktree) {
                            paths.insert(path);
                        } else {
                            rejected_outside += 1;
                        }
                    }
                }
            }
            _ => {}
        }
    }
    let paths: Vec<String> = paths.into_iter().collect();
    let (_, matched_targets, matched_paths) = super::match_patterns(target_paths, &paths);
    ReadEvidence {
        status: if paths.is_empty() { "missing".into() } else { "observed".into() },
        matched_targets,
        matched_paths,
        observed_reads,
        valid_reads: paths.len(),
        rejected_outside,
        rejected_unpaired: observed_reads - successful - rejected_failed,
        rejected_failed,
        error: paths.is_empty().then(|| "no successful in-worktree read record".into()),
    }
}

fn invalid_session() -> ReadEvidence {
    ReadEvidence {
        status: "error".into(),
        error: Some("cannot validate the recorded Pi session".into()),
        ..Default::default()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Write;

    fn session(agent: &str, path: &Path) -> SessionRef {
        SessionRef {
            agent: agent.into(),
            native_session_id: path.to_string_lossy().into_owned(),
            provider: "test".into(),
            model: "test".into(),
            account_home: "/tmp".into(),
        }
    }

    fn write_session(path: &Path, lines: &[serde_json::Value]) {
        let mut file = crate::platform::private_file(path).expect("create session");
        for line in lines {
            writeln!(file, "{}", serde_json::to_string(line).expect("encode")).expect("write");
        }
    }

    #[test]
    fn successful_paired_pi_reads_are_normalized_and_failed_or_shell_records_are_excluded() {
        let root = crate::test_tmp().join(format!("hc-read-{}", crate::platform::random_hex()));
        std::fs::create_dir_all(root.join("src")).expect("repo");
        std::fs::write(root.join("src/lib.rs"), "x").expect("file");
        std::fs::write(root.join("other.rs"), "y").expect("file");
        let outside = root.with_extension("outside.txt");
        std::fs::write(&outside, "z").expect("outside");
        let log = pi_session_path(&root, "agent-test").expect("path");
        std::fs::create_dir_all(log.parent().expect("parent")).expect("log dir");
        write_session(
            &log,
            &[
                serde_json::json!({"type":"session","version":3,"id":"agent-test","cwd":root}),
                serde_json::json!({"type":"message","message":{"role":"assistant","content":[
                    {"type":"toolCall","name":"read","id":"ok","arguments":{"path":root.join("src/lib.rs").to_string_lossy()}},
                    {"type":"toolCall","name":"read","id":"bad","arguments":{"path":root.join("other.rs").to_string_lossy()}},
                    {"type":"toolCall","name":"read","id":"outside","arguments":{"path":outside.to_string_lossy()}},
                    {"type":"toolCall","name":"read","id":"unpaired","arguments":{"path":root.join("other.rs").to_string_lossy()}},
                    {"type":"toolCall","name":"bash","id":"shell","arguments":{"command":"read x"}}
                ]}}),
                serde_json::json!({"type":"message","message":{"role":"toolResult","toolCallId":"ok","toolName":"read","isError":false,"content":[{"type":"text","text":"secret"}]}}),
                serde_json::json!({"type":"message","message":{"role":"toolResult","toolCallId":"bad","toolName":"read","isError":true,"content":[]}}),
                serde_json::json!({"type":"message","message":{"role":"toolResult","toolCallId":"outside","toolName":"read","isError":false,"content":[]}}),
                serde_json::json!({"type":"message","message":{"role":"toolResult","toolCallId":"shell","toolName":"bash","isError":false,"content":[]}}),
            ],
        );
        let evidence = observe_pi_session(Some(&session("pi", &log)), &root, "agent-test", &root, &["src/**".into()]);
        assert_eq!(evidence.status, "observed");
        assert_eq!(evidence.matched_paths, vec!["src/lib.rs"]);
        assert_eq!(evidence.valid_reads, 1);
        assert_eq!(evidence.rejected_outside, 1);
        assert_eq!(evidence.rejected_failed, 1);
        assert_eq!(evidence.rejected_unpaired, 1);
        assert!(!format!("{evidence:?}").contains("secret"));
        let _ = std::fs::remove_dir_all(root);
        let _ = std::fs::remove_file(outside);
    }

    #[test]
    fn missing_and_unsupported_read_sources_are_explicit() {
        let root = crate::test_tmp().join(format!("hc-read-missing-{}", crate::platform::random_hex()));
        std::fs::create_dir_all(&root).expect("dir");
        let missing = observe_pi_session(None, &root, "agent-test", &root, &["src/**".into()]);
        assert_eq!(missing.status, "missing");
        let unsupported = observe_pi_session(Some(&session("agy", &root.join("x"))), &root, "agent-test", &root, &[]);
        assert_eq!(unsupported.status, "unsupported");
        let log = pi_session_path(&root, "agent-test").expect("path");
        let absent = observe_pi_session(Some(&session("pi", &log)), &root, "agent-test", &root, &[]);
        assert_eq!(absent.status, "missing");
        let _ = std::fs::remove_dir_all(root);
    }

    #[test]
    fn session_header_must_belong_to_the_requested_agent() {
        let root = crate::test_tmp().join(format!("hc-read-owner-{}", crate::platform::random_hex()));
        std::fs::create_dir_all(&root).expect("dir");
        let log = pi_session_path(&root, "agent-test").expect("path");
        std::fs::create_dir_all(log.parent().expect("parent")).expect("log dir");
        write_session(&log, &[serde_json::json!({"type":"session","version":3,"id":"another-agent","cwd":root})]);
        let evidence = observe_pi_session(Some(&session("pi", &log)), &root, "agent-test", &root, &[]);
        assert_eq!(evidence.status, "error");
        let _ = std::fs::remove_dir_all(root);
    }

    #[test]
    #[cfg(unix)]
    fn session_must_remain_private() {
        let root = crate::test_tmp().join(format!("hc-read-mode-{}", crate::platform::random_hex()));
        std::fs::create_dir_all(&root).expect("dir");
        let log = pi_session_path(&root, "agent-test").expect("path");
        std::fs::create_dir_all(log.parent().expect("parent")).expect("log dir");
        write_session(&log, &[serde_json::json!({"type":"session","version":3,"id":"agent-test","cwd":root})]);
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            std::fs::set_permissions(&log, std::fs::Permissions::from_mode(0o644)).expect("native umask mode");
        }
        let refused = observe_pi_session(Some(&session("pi", &log)), &root, "agent-test", &root, &[]);
        assert_eq!(refused.status, "error", "readable-by-others session is refused: {refused:?}");
        let _ = std::fs::remove_dir_all(root);
    }
}
