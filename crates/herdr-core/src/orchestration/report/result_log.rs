use super::{
    RESULT_RETENTION_MS, ResultFileEvent, ResultFileRecord, ResultFileState, bodies_dir, expire_result_file,
    transition_result_file, withdraw_parent_link,
};
use crate::orchestration::batch_finish::bounded_redacted_cmd_tail;
use crate::rpc::RpcError;
use std::path::{Component, Path, PathBuf};

const META_SUFFIX: &str = ".meta.json";
pub const REMOTE_RESULT_INLINE_MAX_BYTES: usize = crate::remote::MAX_AFAR_NOTE_BYTES;

#[derive(serde::Serialize, serde::Deserialize, schemars::JsonSchema, Clone, Copy, Debug, PartialEq, Eq)]
#[serde(tag = "mode", rename_all = "snake_case")]
pub enum RunLogQuery {
    Tail { lines: usize },
    Head { lines: usize },
    Range { offset: usize, limit: usize },
}

#[derive(serde::Serialize, serde::Deserialize, schemars::JsonSchema, Clone, Copy, Debug, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum RunLogTruncation {
    None,
    Head,
    Tail,
    Both,
}

#[derive(serde::Serialize, serde::Deserialize, schemars::JsonSchema, Clone, Copy, Debug, PartialEq, Eq)]
pub struct RunLogSegmentRef {
    pub offset: usize,
    pub limit: usize,
}

#[derive(serde::Serialize, serde::Deserialize, schemars::JsonSchema, Clone, Debug, PartialEq, Eq)]
pub struct RunLogSegment {
    pub run_id: String,
    pub attempt: u32,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub machine: Option<String>,
    pub text: String,
    pub first: usize,
    pub last: usize,
    pub total_lines: usize,
    pub incomplete: bool,
    pub truncated: RunLogTruncation,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub next_range: Option<RunLogSegmentRef>,
}

#[derive(serde::Serialize, serde::Deserialize, schemars::JsonSchema, Clone, Debug, PartialEq, Eq)]
#[serde(tag = "delivery", rename_all = "snake_case")]
pub enum RemoteResultDelivery {
    InlinePublish {
        run_id: String,
        attempt: u32,
        machine: String,
        bytes: usize,
        total_lines: usize,
        incomplete: bool,
        body: String,
    },
    ReferenceOnly {
        run_id: String,
        attempt: u32,
        machine: String,
        bytes: usize,
        total_lines: usize,
        incomplete: bool,
        summary: String,
    },
}

fn validate_run_id(run_id: &str) -> Result<(), RpcError> {
    let mut components = Path::new(run_id).components();
    if run_id.is_empty()
        || !matches!(components.next(), Some(Component::Normal(_)))
        || components.next().is_some()
        || run_id.contains('\\')
    {
        return Err(RpcError::invalid_params("run_id must be a single path-safe identifier"));
    }
    Ok(())
}

fn validate_private_result_path(state_dir: &Path, rel: &str) -> Result<PathBuf, RpcError> {
    let path = Path::new(rel);
    let mut components = path.components();
    let first_ok = matches!(components.next(), Some(Component::Normal(name)) if name == "reports");
    let second_ok = matches!(components.next(), Some(Component::Normal(_)));
    if !first_ok || !second_ok || components.next().is_some() || rel.contains('\\') {
        return Err(RpcError::new(
            "invalid_params",
            "result path must reference a private run report file",
            "pass a run-scoped result record",
        ));
    }
    Ok(state_dir.join(crate::orchestration::DIR).join(path))
}

fn read_regular_file_bytes(path: &Path) -> Result<Vec<u8>, RpcError> {
    let meta = std::fs::symlink_metadata(path).map_err(|error| match error.kind() {
        std::io::ErrorKind::NotFound => RpcError::new(
            "not_found",
            "result file is not present",
            "inspect run status before requesting the result file",
        ),
        _ => RpcError::internal(format!("cannot inspect result file: {error}")),
    })?;
    if meta.file_type().is_symlink() || !meta.is_file() {
        return Err(RpcError::invalid_params("result file must be a regular non-symlink file"));
    }
    std::fs::read(path).map_err(|error| RpcError::internal(format!("cannot read result file: {error}")))
}

fn dir_file_bytes(dir: &Path, exclude_name: &str) -> Result<u64, RpcError> {
    let mut used = 0u64;
    for entry in std::fs::read_dir(dir)
        .map_err(|error| RpcError::internal(format!("cannot inspect parent result directory: {error}")))?
    {
        let entry = entry.map_err(|error| RpcError::internal(format!("cannot read parent result entry: {error}")))?;
        if entry.file_name() == std::ffi::OsStr::new(exclude_name) {
            continue;
        }
        let meta = entry
            .metadata()
            .map_err(|error| RpcError::internal(format!("cannot stat parent result entry: {error}")))?;
        if meta.is_file() {
            used = used.saturating_add(meta.len());
        }
    }
    Ok(used)
}

fn json_len(line: &str) -> usize {
    line.len() + 5 * line.bytes().filter(|b| *b < 0x20 || *b == b'"' || *b == b'\\').count()
}

fn out_of_range(message: String, hint: String) -> RpcError {
    RpcError::new("out_of_range", message, hint)
}

pub fn result_meta_path(state_dir: &Path, run_id: &str, attempt: u32) -> PathBuf {
    bodies_dir(state_dir).join(format!("{run_id}-{attempt}{META_SUFFIX}"))
}

pub(super) fn result_record_for(
    run_id: &str,
    attempt: u32,
    path: String,
    incomplete: bool,
    now_ms: u64,
) -> ResultFileRecord {
    ResultFileRecord {
        run_id: run_id.to_string(),
        attempt,
        state: if incomplete { ResultFileState::Incomplete } else { ResultFileState::Complete },
        path,
        incomplete,
        parent_link: None,
        delivered_before_withdraw: false,
        created_ms: now_ms,
        updated_ms: now_ms,
        expires_ms: now_ms.saturating_add(RESULT_RETENTION_MS),
    }
}

pub fn save_result_file_record(state_dir: &Path, record: &ResultFileRecord) -> Result<(), RpcError> {
    validate_run_id(&record.run_id)?;
    let dir = bodies_dir(state_dir);
    std::fs::create_dir_all(&dir)
        .map_err(|error| RpcError::internal(format!("cannot create result directory: {error}")))?;
    let bytes = serde_json::to_vec_pretty(record)
        .map_err(|error| RpcError::internal(format!("cannot serialize result metadata: {error}")))?;
    let path = result_meta_path(state_dir, &record.run_id, record.attempt);
    crate::paths::write_atomic(&path, &bytes)
        .map_err(|error| RpcError::internal(format!("cannot persist result metadata: {error}")))
}

pub fn load_result_file_record(
    state_dir: &Path,
    run_id: &str,
    attempt: u32,
) -> Result<Option<ResultFileRecord>, RpcError> {
    validate_run_id(run_id)?;
    let path = result_meta_path(state_dir, run_id, attempt);
    let bytes = match std::fs::read(&path) {
        Ok(bytes) => bytes,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(error) => return Err(RpcError::internal(format!("cannot read result metadata: {error}"))),
    };
    let record = serde_json::from_slice(&bytes)
        .map_err(|error| RpcError::internal(format!("invalid result metadata: {error}")))?;
    Ok(Some(record))
}

pub fn list_result_file_records(state_dir: &Path) -> Result<Vec<ResultFileRecord>, RpcError> {
    let dir = bodies_dir(state_dir);
    let entries = match std::fs::read_dir(&dir) {
        Ok(entries) => entries,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(Vec::new()),
        Err(error) => return Err(RpcError::internal(format!("cannot read result directory: {error}"))),
    };
    let mut records = Vec::new();
    for entry in entries {
        let entry = entry.map_err(|error| RpcError::internal(format!("cannot read result entry: {error}")))?;
        let path = entry.path();
        if !path.file_name().and_then(|name| name.to_str()).is_some_and(|name| name.ends_with(META_SUFFIX)) {
            continue;
        }
        let bytes = std::fs::read(&path)
            .map_err(|error| RpcError::internal(format!("cannot read result metadata: {error}")))?;
        let record: ResultFileRecord = serde_json::from_slice(&bytes)
            .map_err(|error| RpcError::internal(format!("invalid result metadata: {error}")))?;
        records.push(record);
    }
    records.sort_by(|a, b| (a.run_id.as_str(), a.attempt).cmp(&(b.run_id.as_str(), b.attempt)));
    Ok(records)
}

pub fn publish_result_file(
    state_dir: &Path,
    parent_dir: &Path,
    record: &mut ResultFileRecord,
    parent_authorized: bool,
    dir_quota_bytes: Option<u64>,
    now_ms: u64,
) -> Result<PathBuf, RpcError> {
    let mut next = transition_result_file(record, ResultFileEvent::LongResultPublished, parent_authorized, now_ms)?;
    validate_run_id(&record.run_id)?;
    let source = validate_private_result_path(state_dir, &record.path)?;
    let bytes = read_regular_file_bytes(&source)?;
    crate::platform::tighten_private_dir(parent_dir)
        .map_err(|error| RpcError::internal(format!("cannot prepare parent result directory: {error}")))?;
    let dest_name = format!("{}-{}.txt", record.run_id, record.attempt);
    if let Some(quota) = dir_quota_bytes {
        let used = dir_file_bytes(parent_dir, &dest_name)?;
        if used.saturating_add(bytes.len() as u64) > quota {
            return Err(RpcError::new(
                "quota_exceeded",
                format!("publishing {} bytes would exceed the {quota}-byte parent result quota", bytes.len()),
                "withdraw or expire older published results before retrying",
            ));
        }
    }
    let dest = parent_dir.join(&dest_name);
    crate::paths::write_atomic(&dest, &bytes)
        .map_err(|error| RpcError::internal(format!("cannot publish result file: {error}")))?;
    let mut perms = std::fs::metadata(&dest)
        .map_err(|error| {
            let _ = std::fs::remove_file(&dest);
            RpcError::internal(format!("cannot stat published result file: {error}"))
        })?
        .permissions();
    perms.set_readonly(true);
    if let Err(error) = std::fs::set_permissions(&dest, perms) {
        let _ = std::fs::remove_file(&dest);
        return Err(RpcError::internal(format!("cannot mark published result read-only: {error}")));
    }
    next.parent_link = Some(dest.display().to_string());
    if let Err(error) = save_result_file_record(state_dir, &next) {
        let _ = std::fs::remove_file(&dest);
        return Err(error);
    }
    *record = next;
    Ok(dest)
}

pub fn mark_result_delivered(
    state_dir: &Path,
    record: &mut ResultFileRecord,
    now_ms: u64,
) -> Result<(), RpcError> {
    if matches!(record.state, ResultFileState::Withdrawn | ResultFileState::Expired) {
        return Err(RpcError::new(
            "invalid_transition",
            format!("cannot mark {:?} result as delivered", record.state),
            "record delivery before withdrawal or expiry",
        ));
    }
    record.delivered_before_withdraw = true;
    record.updated_ms = now_ms;
    save_result_file_record(state_dir, record)
}

pub fn revoke_result_file_access(
    state_dir: &Path,
    record: &mut ResultFileRecord,
    now_ms: u64,
) -> Result<(), RpcError> {
    withdraw_parent_link(record, now_ms)?;
    save_result_file_record(state_dir, record)
}

pub fn sweep_expired_result_files(state_dir: &Path, now_ms: u64) -> Result<Vec<ResultFileRecord>, RpcError> {
    let mut expired = Vec::new();
    for mut record in list_result_file_records(state_dir)? {
        if matches!(record.state, ResultFileState::Expired | ResultFileState::Collecting)
            || now_ms < record.expires_ms
        {
            continue;
        }
        expire_result_file(state_dir, &mut record, now_ms)?;
        save_result_file_record(state_dir, &record)?;
        expired.push(record);
    }
    Ok(expired)
}

fn scope_selects_run(scope: &str, run_id: &str) -> bool {
    if crate::orchestration::authority::scope_covers(scope, &format!("run/{run_id}")) {
        return true;
    }
    scope.split_once("/run/").and_then(|(_, tail)| tail.split('/').next()).is_some_and(|selected| selected == run_id)
}

pub fn revoke_result_files_for_scopes(
    state_dir: &Path,
    scopes: &[String],
    now_ms: u64,
) -> Result<Vec<ResultFileRecord>, RpcError> {
    let mut revoked = Vec::new();
    for mut record in list_result_file_records(state_dir)? {
        if !matches!(record.state, ResultFileState::Complete | ResultFileState::Published)
            || !scopes.iter().any(|scope| scope_selects_run(scope, &record.run_id))
        {
            continue;
        }
        revoke_result_file_access(state_dir, &mut record, now_ms)?;
        revoked.push(record);
    }
    Ok(revoked)
}

pub fn read_run_log_segment(
    text: &str,
    run_id: &str,
    attempt: u32,
    machine: Option<String>,
    incomplete: bool,
    query: RunLogQuery,
    max_bytes: usize,
) -> Result<RunLogSegment, RpcError> {
    if max_bytes == 0 {
        return Err(RpcError::invalid_params("max_bytes must be greater than zero"));
    }
    let all_lines: Vec<&str> = text.split_inclusive('\n').collect();
    let total_lines = all_lines.len();
    if total_lines == 0 {
        match query {
            RunLogQuery::Tail { lines } | RunLogQuery::Head { lines } if lines == 0 => {
                return Err(RpcError::invalid_params("line count must be greater than zero"));
            }
            RunLogQuery::Range { offset, limit } if offset != 1 || limit == 0 => {
                return Err(out_of_range(
                    format!("requested range offset {offset} limit {limit} is outside empty run log (0 lines)"),
                    "use tail or head to inspect an empty run log".into(),
                ));
            }
            _ => {
                return Ok(RunLogSegment {
                    run_id: run_id.to_string(),
                    attempt,
                    machine,
                    text: String::new(),
                    first: 0,
                    last: 0,
                    total_lines: 0,
                    incomplete,
                    truncated: RunLogTruncation::None,
                    next_range: None,
                });
            }
        }
    }

    let (first, last, next_range) = match query {
        RunLogQuery::Tail { lines } => {
            if lines == 0 {
                return Err(RpcError::invalid_params("line count must be greater than zero"));
            }
            let mut size = 0usize;
            let mut count = 0usize;
            let mut start_idx = total_lines;
            for idx in (total_lines.saturating_sub(lines)..total_lines).rev() {
                let next_size = size.saturating_add(json_len(all_lines[idx]));
                if next_size > max_bytes {
                    break;
                }
                size = next_size;
                start_idx = idx;
                count += 1;
            }
            if count == 0 {
                return Err(RpcError::invalid_params(format!(
                    "line {total_lines} exceeds the {max_bytes}-byte segment budget"
                )));
            }
            let first = start_idx + 1;
            let next_range = (first > 1).then(|| RunLogSegmentRef {
                offset: first.saturating_sub(lines).max(1),
                limit: lines.min(first - 1),
            });
            (first, total_lines, next_range)
        }
        RunLogQuery::Head { lines } => {
            if lines == 0 {
                return Err(RpcError::invalid_params("line count must be greater than zero"));
            }
            let mut size = 0usize;
            let mut count = 0usize;
            for line in all_lines.iter().take(lines) {
                let next_size = size.saturating_add(json_len(line));
                if next_size > max_bytes {
                    break;
                }
                size = next_size;
                count += 1;
            }
            if count == 0 {
                return Err(RpcError::invalid_params(format!("line 1 exceeds the {max_bytes}-byte segment budget")));
            }
            let next_range = (count < total_lines).then(|| RunLogSegmentRef {
                offset: count + 1,
                limit: lines.min(total_lines - count),
            });
            (1, count, next_range)
        }
        RunLogQuery::Range { offset, limit } => {
            if offset == 0 {
                return Err(out_of_range(
                    format!("requested range starts at 0; readable range is 1..={total_lines}"),
                    format!("request a line range within 1..={total_lines}"),
                ));
            }
            if limit == 0 {
                return Err(out_of_range(
                    format!("requested range limit must be at least 1; readable range is 1..={total_lines}"),
                    format!("request a line range within 1..={total_lines}"),
                ));
            }
            let Some(end) = offset.checked_add(limit - 1) else {
                return Err(out_of_range(
                    format!("requested range overflows readable range 1..={total_lines}"),
                    format!("request a line range within 1..={total_lines}"),
                ));
            };
            if offset > total_lines || end > total_lines {
                return Err(out_of_range(
                    format!("requested range {offset}..={end} exceeds readable range 1..={total_lines}"),
                    format!("request a line range within 1..={total_lines}"),
                ));
            }
            let mut size = 0usize;
            let mut count = 0usize;
            for line in &all_lines[(offset - 1)..end] {
                let next_size = size.saturating_add(json_len(line));
                if next_size > max_bytes {
                    break;
                }
                size = next_size;
                count += 1;
            }
            if count == 0 {
                return Err(RpcError::invalid_params(format!(
                    "line {offset} exceeds the {max_bytes}-byte segment budget"
                )));
            }
            let last = offset + count - 1;
            let next_range = (last < total_lines).then(|| RunLogSegmentRef {
                offset: last + 1,
                limit: limit.min(total_lines - last),
            });
            (offset, last, next_range)
        }
    };

    let truncated = match (first > 1, last < total_lines) {
        (false, false) => RunLogTruncation::None,
        (true, false) => RunLogTruncation::Head,
        (false, true) => RunLogTruncation::Tail,
        (true, true) => RunLogTruncation::Both,
    };
    Ok(RunLogSegment {
        run_id: run_id.to_string(),
        attempt,
        machine,
        text: all_lines[(first - 1)..last].concat(),
        first,
        last,
        total_lines,
        incomplete,
        truncated,
        next_range,
    })
}

pub fn read_authorized_run_log(
    state_dir: &Path,
    record: &ResultFileRecord,
    machine: Option<String>,
    authorized: bool,
    query: RunLogQuery,
    max_bytes: usize,
) -> Result<RunLogSegment, RpcError> {
    if !authorized {
        return Err(RpcError::new(
            "role_denied",
            format!("caller is not authorized to read run {} attempt {}", record.run_id, record.attempt),
            "verify parent authorization for this run",
        ));
    }
    match record.state {
        ResultFileState::Withdrawn => {
            return Err(RpcError::new(
                "role_denied",
                format!("access to run {} attempt {} result has been withdrawn", record.run_id, record.attempt),
                "rely on facts delivered before withdrawal",
            ));
        }
        ResultFileState::Expired => {
            return Err(RpcError::new(
                "not_found",
                format!("run {} attempt {} result has expired", record.run_id, record.attempt),
                "the 24-hour result retention window has elapsed",
            ));
        }
        _ => {}
    }
    let path = validate_private_result_path(state_dir, &record.path)?;
    let bytes = read_regular_file_bytes(&path)?;
    let text = String::from_utf8(bytes).map_err(|_| {
        RpcError::new(
            "not_text",
            format!("run {} attempt {} result is not UTF-8 text", record.run_id, record.attempt),
            "inspect the recorded result disposition",
        )
    })?;
    read_run_log_segment(&text, &record.run_id, record.attempt, machine, record.incomplete, query, max_bytes)
}

pub fn route_remote_result(
    run_id: &str,
    attempt: u32,
    machine: &str,
    body: &str,
    incomplete: bool,
    large_threshold_bytes: usize,
) -> Result<RemoteResultDelivery, RpcError> {
    validate_run_id(run_id)?;
    if machine.trim().is_empty() {
        return Err(RpcError::invalid_params("remote result requires a non-empty machine identifier"));
    }
    if large_threshold_bytes == 0 {
        return Err(RpcError::invalid_params("large_threshold_bytes must be greater than zero"));
    }
    let bytes = body.len();
    let total_lines = body.split_inclusive('\n').count();
    if bytes <= large_threshold_bytes {
        return Ok(RemoteResultDelivery::InlinePublish {
            run_id: run_id.to_string(),
            attempt,
            machine: machine.to_string(),
            bytes,
            total_lines,
            incomplete,
            body: body.to_string(),
        });
    }
    Ok(RemoteResultDelivery::ReferenceOnly {
        run_id: run_id.to_string(),
        attempt,
        machine: machine.to_string(),
        bytes,
        total_lines,
        incomplete,
        summary: bounded_redacted_cmd_tail(body),
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::orchestration::report::body_file_name;

    fn scratch_dir(tag: &str) -> PathBuf {
        let root = crate::test_tmp().join(format!("hc-result-log-{tag}-{}", crate::platform::random_hex()));
        std::fs::create_dir_all(&root).unwrap();
        root
    }

    fn write_private(state_dir: &Path, run_id: &str, attempt: u32, content: &str) -> String {
        let rel = body_file_name(run_id, attempt);
        let path = state_dir.join(crate::orchestration::DIR).join(&rel);
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(&path, content.as_bytes()).unwrap();
        rel
    }

    #[test]
    fn publish_quota_delivery_revoke_and_expiry_sweep_persist_outside_core_state() {
        let root = scratch_dir("lifecycle");
        let parent_dir = root.join("parent-ro");
        let rel = write_private(&root, "run-1", 1, "alpha\nbeta\ngamma\n");
        let mut record = result_record_for("run-1", 1, rel, false, 1000);
        save_result_file_record(&root, &record).unwrap();

        let denied = publish_result_file(&root, &parent_dir, &mut record, false, None, 1001).unwrap_err();
        assert_eq!(denied.kind, "role_denied");
        assert!(!parent_dir.exists());

        let quota = publish_result_file(&root, &parent_dir, &mut record, true, Some(4), 1002).unwrap_err();
        assert_eq!(quota.kind, "quota_exceeded");
        assert_eq!(record.state, ResultFileState::Complete);

        let dest = publish_result_file(&root, &parent_dir, &mut record, true, Some(1024), 1003).unwrap();
        assert!(dest.exists());
        assert!(std::fs::metadata(&dest).unwrap().permissions().readonly());
        assert_eq!(record.state, ResultFileState::Published);
        assert_eq!(load_result_file_record(&root, "run-1", 1).unwrap(), Some(record.clone()));

        mark_result_delivered(&root, &mut record, 1004).unwrap();
        assert!(record.delivered_before_withdraw);

        revoke_result_file_access(&root, &mut record, 1005).unwrap();
        assert_eq!(record.state, ResultFileState::Withdrawn);
        assert!(record.parent_link.is_none());
        assert!(record.delivered_before_withdraw);
        assert!(!dest.exists());
        let after_revoke = read_authorized_run_log(
            &root,
            &record,
            None,
            true,
            RunLogQuery::Tail { lines: 2 },
            1024,
        )
        .unwrap_err();
        assert_eq!(after_revoke.kind, "role_denied");

        assert!(sweep_expired_result_files(&root, 1000 + RESULT_RETENTION_MS - 1).unwrap().is_empty());
        let expired = sweep_expired_result_files(&root, 1000 + RESULT_RETENTION_MS).unwrap();
        assert_eq!(expired.len(), 1);
        assert_eq!(expired[0].state, ResultFileState::Expired);
        assert!(!root.join(crate::orchestration::DIR).join(&expired[0].path).exists());
        let after_expiry = read_authorized_run_log(
            &root,
            &expired[0],
            None,
            true,
            RunLogQuery::Tail { lines: 2 },
            1024,
        )
        .unwrap_err();
        assert_eq!(after_expiry.kind, "not_found");
        assert!(list_result_file_records(&root).unwrap()[0].state == ResultFileState::Expired);

        std::fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn incomplete_result_preserves_marker_through_publish_and_run_log() {
        let root = scratch_dir("incomplete");
        let parent_dir = root.join("parent-ro");
        let rel = write_private(&root, "run-inc", 2, "one\ntwo\nthree\n");
        let mut record = result_record_for("run-inc", 2, rel, true, 2000);
        save_result_file_record(&root, &record).unwrap();

        publish_result_file(&root, &parent_dir, &mut record, true, None, 2001).unwrap();
        assert_eq!(record.state, ResultFileState::Published);
        assert!(record.incomplete);

        let seg = read_authorized_run_log(
            &root,
            &record,
            Some("node-a".into()),
            true,
            RunLogQuery::Tail { lines: 2 },
            1024,
        )
        .unwrap();
        assert!(seg.incomplete);
        assert_eq!(seg.machine.as_deref(), Some("node-a"));
        assert_eq!(seg.text, "two\nthree\n");
        assert_eq!(seg.first, 2);
        assert_eq!(seg.last, 3);
        assert_eq!(seg.total_lines, 3);
        assert_eq!(seg.truncated, RunLogTruncation::Head);
        assert_eq!(seg.next_range, Some(RunLogSegmentRef { offset: 1, limit: 1 }));

        std::fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn revoked_scopes_withdraw_only_matching_complete_or_published_results() {
        let root = scratch_dir("revoke-scopes");
        let parent_dir = root.join("parent-ro");
        for (run_id, publish) in [("run-one", true), ("run-two", false), ("run-three", false)] {
            let rel = write_private(&root, run_id, 1, "result body\n");
            let mut record = result_record_for(run_id, 1, rel, false, 4000);
            save_result_file_record(&root, &record).unwrap();
            if publish {
                publish_result_file(&root, &parent_dir, &mut record, true, None, 4001).unwrap();
            }
        }

        let revoked =
            revoke_result_files_for_scopes(&root, &["run/run-one".into(), "machine/mac/run/run-two".into()], 4002)
                .unwrap();
        assert_eq!(revoked.len(), 2);
        assert!(revoked.iter().all(|record| record.state == ResultFileState::Withdrawn));
        assert!(revoked.iter().all(|record| record.parent_link.is_none()));
        let untouched = load_result_file_record(&root, "run-three", 1).unwrap().expect("unrelated record");
        assert_eq!(untouched.state, ResultFileState::Complete);
        assert!(!root.join("parent-ro").join("run-one-1.txt").exists(), "the revoked parent-visible link is removed");

        std::fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn run_log_supports_head_tail_range_byte_cap_and_rejects_unauthorized_or_traversal() {
        let root = scratch_dir("log-bounds");
        let rel = write_private(&root, "run-log", 1, "1\n2\n3\n4\n");
        let record = result_record_for("run-log", 1, rel, false, 3000);

        let head = read_authorized_run_log(&root, &record, None, true, RunLogQuery::Head { lines: 2 }, 1024).unwrap();
        assert_eq!(head.text, "1\n2\n");
        assert_eq!(head.truncated, RunLogTruncation::Tail);
        assert_eq!(head.next_range, Some(RunLogSegmentRef { offset: 3, limit: 2 }));

        let mid = read_authorized_run_log(
            &root,
            &record,
            None,
            true,
            RunLogQuery::Range { offset: 2, limit: 2 },
            1024,
        )
        .unwrap();
        assert_eq!(mid.text, "2\n3\n");
        assert_eq!(mid.truncated, RunLogTruncation::Both);
        assert_eq!(mid.next_range, Some(RunLogSegmentRef { offset: 4, limit: 1 }));

        // json_len counts '\n' as 6 bytes (1 + 5): "3\n" and "4\n" are 7 bytes each (14 total).
        let capped =
            read_run_log_segment("1\n2\n3\n4\n", "run-log", 1, None, false, RunLogQuery::Tail { lines: 10 }, 14).unwrap();
        assert_eq!(capped.text, "3\n4\n");
        assert_eq!(capped.first, 3);
        assert_eq!(capped.truncated, RunLogTruncation::Head);
        assert_eq!(capped.next_range, Some(RunLogSegmentRef { offset: 1, limit: 2 }));

        let oversized =
            read_run_log_segment("1\n2\n3\n4\n", "run-log", 1, None, false, RunLogQuery::Tail { lines: 1 }, 4)
                .unwrap_err();
        assert_eq!(oversized.kind, "invalid_params");

        let zero_offset =
            read_run_log_segment("1\n2\n", "run-log", 1, None, false, RunLogQuery::Range { offset: 0, limit: 1 }, 64)
                .unwrap_err();
        assert_eq!(zero_offset.kind, "out_of_range");
        assert!(zero_offset.message.contains("1..=2"), "{}", zero_offset.message);

        let empty = read_run_log_segment("", "run-log", 1, None, false, RunLogQuery::Tail { lines: 5 }, 64).unwrap();
        assert_eq!((empty.text.as_str(), empty.first, empty.last, empty.total_lines), ("", 0, 0, 0));
        assert_eq!(empty.truncated, RunLogTruncation::None);
        assert_eq!(empty.next_range, None);

        let oob = read_authorized_run_log(
            &root,
            &record,
            None,
            true,
            RunLogQuery::Range { offset: 3, limit: 5 },
            1024,
        )
        .unwrap_err();
        assert_eq!(oob.kind, "out_of_range");
        assert!(oob.message.contains("1..=4"), "{}", oob.message);
        assert!(!oob.message.contains("reports/") && !oob.hint.contains("hc "), "{oob:?}");

        let denied =
            read_authorized_run_log(&root, &record, None, false, RunLogQuery::Head { lines: 1 }, 1024).unwrap_err();
        assert_eq!(denied.kind, "role_denied");

        let mut traversal = record.clone();
        traversal.path = "reports/../core-state.json".into();
        let err =
            read_authorized_run_log(&root, &traversal, None, true, RunLogQuery::Head { lines: 1 }, 1024).unwrap_err();
        assert_eq!(err.kind, "invalid_params");

        let mut secret_json = record;
        secret_json.path = "core-state.json".into();
        let err = read_authorized_run_log(&root, &secret_json, None, true, RunLogQuery::Head { lines: 1 }, 1024)
            .unwrap_err();
        assert_eq!(err.kind, "invalid_params");

        std::fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn route_remote_result_inlines_small_and_returns_redacted_reference_for_large() {
        let small = route_remote_result("run-r", 1, "mac-b", "ok\n", false, 16).unwrap();
        assert_eq!(
            small,
            RemoteResultDelivery::InlinePublish {
                run_id: "run-r".into(),
                attempt: 1,
                machine: "mac-b".into(),
                bytes: 3,
                total_lines: 1,
                incomplete: false,
                body: "ok\n".into(),
            }
        );

        let large_body = "line1\napi_key=sk-1234567890abcdefghijkl\n".repeat(4);
        let large = route_remote_result("run-r", 2, "mac-b", &large_body, true, 16).unwrap();
        match large {
            RemoteResultDelivery::ReferenceOnly {
                run_id,
                attempt,
                machine,
                bytes,
                total_lines,
                incomplete,
                summary,
            } => {
                assert_eq!(run_id, "run-r");
                assert_eq!(attempt, 2);
                assert_eq!(machine, "mac-b");
                assert_eq!(bytes, large_body.len());
                assert_eq!(total_lines, 8);
                assert!(incomplete);
                assert!(!summary.contains("sk-1234567890abcdefghijkl"), "secret leaked: {summary}");
                assert!(!summary.contains("hc "), "raw hc command leaked: {summary}");
                assert!(summary.lines().count() <= 2, "{summary}");
            }
            other => panic!("expected reference-only delivery, got {other:?}"),
        }

        assert_eq!(route_remote_result("run-r", 1, "", "ok", false, 16).unwrap_err().kind, "invalid_params");
        assert_eq!(route_remote_result("run-r", 1, "mac-b", "ok", false, 0).unwrap_err().kind, "invalid_params");
    }
}
