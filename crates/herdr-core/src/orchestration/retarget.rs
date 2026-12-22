//! Pure decisions for retargeting an idle subagent, git-observed hot info,
//! and deterministic path-overlap similarity for reuse recommendations.

use crate::orchestration::core_sm::AgentState;
use crate::orchestration::graph::KIND_WRITE_DOMAIN;
use crate::orchestration::workspace::KIND_MISMATCH;
use crate::rpc::RpcError;
use std::collections::BTreeMap;

pub const KIND_PRECONDITION: &str = "precondition_unmet";
pub const HOT_COMMIT_WINDOW: usize = 10;
pub const HOT_DIR_DEPTH: usize = 2;
pub const HOT_DIR_LIMIT: usize = 6;
pub const SIMILARITY_CANDIDATE_LIMIT: usize = 5;
pub const CONTEXT_ROUND_LIMIT: usize = 8;

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct LatestCommit {
    pub short: String,
    pub subject: String,
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ObservedWorktree {
    pub latest_commit: Option<LatestCommit>,
    pub hot_dirs: Vec<String>,
    pub changed_paths: Vec<String>,
    pub error: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RetargetFacts<'a> {
    pub agent_uuid: &'a str,
    pub agent_state: AgentState,
    pub worktree_uuid: Option<&'a str>,
    pub lease_holder: Option<&'a str>,
    pub other_holders: &'a [String],
    pub repo_matches: bool,
    pub conflicting_agents: &'a [String],
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RetargetTarget {
    pub agent_uuid: String,
    pub worktree_uuid: String,
}

/// Decide whether an existing subagent can take a retargeted task. Every
/// refusal names the observed blocker and never falls back to a new agent.
pub fn decide_retarget(facts: &RetargetFacts<'_>) -> Result<RetargetTarget, RpcError> {
    if facts.agent_state != AgentState::Idle {
        return Err(RpcError::new(
            KIND_PRECONDITION,
            format!(
                "agent {} is {} and cannot accept a retarget; only an idle subagent is reusable",
                facts.agent_uuid,
                facts.agent_state.name()
            ),
            "wait for the subagent to settle to idle, or delegate a new run without --to",
        ));
    }
    let Some(worktree_uuid) = facts.worktree_uuid else {
        return Err(RpcError::new(
            KIND_PRECONDITION,
            format!("agent {} has no bound worktree to reuse", facts.agent_uuid),
            "delegate a new run for this agent instead of retargeting it",
        ));
    };
    if facts.lease_holder != Some(facts.agent_uuid) {
        return Err(RpcError::new(
            KIND_PRECONDITION,
            format!(
                "write lease of worktree {worktree_uuid} is held by {:?}, not agent {}",
                facts.lease_holder, facts.agent_uuid
            ),
            "retarget needs the agent itself as the sole write lease holder",
        ));
    }
    if !facts.other_holders.is_empty() {
        return Err(RpcError::new(
            KIND_PRECONDITION,
            format!(
                "write lease of worktree {worktree_uuid} has other active holders: {}",
                facts.other_holders.join(", ")
            ),
            "wait until the worktree lease is held only by the retargeted agent",
        ));
    }
    if !facts.repo_matches {
        return Err(RpcError::new(
            KIND_MISMATCH,
            format!(
                "agent {} worktree {worktree_uuid} belongs to another repository than the requested checkout",
                facts.agent_uuid
            ),
            "retarget an idle subagent of the same repository, or delegate a new run for this checkout",
        ));
    }
    if !facts.conflicting_agents.is_empty() {
        return Err(RpcError::new(
            KIND_WRITE_DOMAIN,
            format!(
                "retargeted task write domain conflicts with active holders: {}",
                facts.conflicting_agents.join(", ")
            ),
            "narrow the task write scope or wait until the conflicting runs settle",
        ));
    }
    Ok(RetargetTarget { agent_uuid: facts.agent_uuid.to_string(), worktree_uuid: worktree_uuid.to_string() })
}

/// Parse `git log -1 --format=%h%x00%s`: the short hash and the subject.
pub fn parse_latest_commit(stdout: &str) -> Option<LatestCommit> {
    let line = stdout.lines().next()?;
    let (short, subject) = line.split_once('\u{0}').or_else(|| line.split_once(' '))?;
    let short = short.trim();
    if short.is_empty() {
        return None;
    }
    Some(LatestCommit { short: short.to_string(), subject: subject.trim().to_string() })
}

/// Aggregate changed file paths from `git log --name-only` into hot directories:
/// each path contributes its leading directory up to `depth` segments, counted
/// and ordered by hits then name.
pub fn hot_dirs_from_log(log: &str, depth: usize, limit: usize) -> Vec<String> {
    let mut counts: BTreeMap<String, usize> = BTreeMap::new();
    for line in log.lines().map(str::trim).filter(|line| !line.is_empty()) {
        let segments: Vec<&str> = line.split('/').filter(|segment| !segment.is_empty()).collect();
        if segments.is_empty() {
            continue;
        }
        let directory = if segments.len() <= 1 {
            ".".to_string()
        } else {
            segments[..(segments.len() - 1).min(depth.max(1))].join("/")
        };
        *counts.entry(directory).or_default() += 1;
    }
    let mut rows: Vec<(String, usize)> = counts.into_iter().collect();
    rows.sort_by(|a, b| b.1.cmp(&a.1).then_with(|| a.0.cmp(&b.0)));
    rows.into_iter().take(limit).map(|(dir, _)| dir).collect()
}

pub fn changed_paths_from_log(log: &str) -> Vec<String> {
    let mut paths: Vec<String> = log
        .lines()
        .map(str::trim)
        .filter(|line| !line.is_empty() && !line.starts_with("commit "))
        .map(str::to_string)
        .collect();
    paths.sort();
    paths.dedup();
    paths
}

/// Path-like tokens in a task prompt: anything carrying a separator or a short
/// file extension, with surrounding punctuation stripped.
pub fn extract_prompt_paths(prompt: &str) -> Vec<String> {
    let mut paths: Vec<String> = prompt
        .split_whitespace()
        .map(|token| {
            let token = token.trim_matches(|c: char| !(c.is_ascii_alphanumeric() || "/._-*".contains(c)));
            token.trim_end_matches('.')
        })
        .filter(|token| !token.is_empty() && looks_like_path(token))
        .map(str::to_string)
        .collect();
    paths.sort();
    paths.dedup();
    paths
}

fn looks_like_path(token: &str) -> bool {
    if token.contains('/') {
        return true;
    }
    match token.rsplit_once('.') {
        Some((stem, ext)) => !stem.is_empty() && (1..=8).contains(&ext.len()) && ext.chars().all(|c| c.is_ascii_alphanumeric()),
        None => false,
    }
}

fn normalize_pattern(pattern: &str) -> String {
    let trimmed = pattern.trim().trim_start_matches("./").trim_end_matches('/');
    let trimmed = trimmed.strip_suffix("/**").or_else(|| trimmed.strip_suffix("/*")).unwrap_or(trimmed);
    trimmed.to_string()
}

fn overlaps(pattern: &str, changed: &str) -> bool {
    if pattern.is_empty() || changed.is_empty() {
        return false;
    }
    let changed = changed.trim_start_matches("./");
    changed == pattern
        || changed.starts_with(&format!("{pattern}/"))
        || pattern.starts_with(&format!("{changed}/"))
}

/// Deterministic overlap score between target paths/patterns and the changed
/// paths of one candidate worktree, with the target paths that contributed.
pub fn path_overlap(target_paths: &[String], changed_paths: &[String]) -> (u32, Vec<String>) {
    let mut score = 0u32;
    let mut matched = Vec::new();
    for target in target_paths {
        let pattern = normalize_pattern(target);
        if pattern.is_empty() {
            continue;
        }
        let hits = changed_paths.iter().filter(|changed| overlaps(&pattern, changed)).count() as u32;
        if hits > 0 {
            let depth = pattern.split('/').count() as u32;
            score += hits * (1 + depth);
            matched.push(target.clone());
        }
    }
    (score, matched)
}

/// Whether two task path sets collide by exact path or directory overlap.
pub fn claims_overlap(left: &[String], right: &[String]) -> bool {
    left.iter().any(|a| {
        let a = normalize_pattern(a);
        right.iter().any(|b| {
            let b = normalize_pattern(b);
            overlaps(&a, &b) || overlaps(&b, &a)
        })
    })
}

/// One eligible idle candidate with its git-observed changed paths.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CandidateFacts {
    pub run_id: String,
    pub agent_uuid: String,
    pub attempt: u32,
    pub changed_paths: Vec<String>,
    pub hot_dirs: Vec<String>,
    pub rounds: usize,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ReuseCandidate {
    pub run_id: String,
    pub agent_uuid: String,
    pub attempt: u32,
    pub score: u32,
    pub matched_paths: Vec<String>,
    pub hot_dirs: Vec<String>,
    pub must_new: Option<&'static str>,
}

/// Rank reusable idle subagents by git-change overlap. Higher scores first,
/// stable by run id and attempt; candidates are never auto-selected.
pub fn rank_reuse_candidates(
    target_paths: &[String],
    candidates: &[CandidateFacts],
    task_must_new: Option<&'static str>,
) -> Vec<ReuseCandidate> {
    let mut ranked: Vec<ReuseCandidate> = candidates
        .iter()
        .map(|candidate| {
            let (score, matched_paths) = path_overlap(target_paths, &candidate.changed_paths);
            let must_new = task_must_new.or((candidate.rounds >= CONTEXT_ROUND_LIMIT).then_some("context_full"));
            ReuseCandidate {
                run_id: candidate.run_id.clone(),
                agent_uuid: candidate.agent_uuid.clone(),
                attempt: candidate.attempt,
                score,
                matched_paths,
                hot_dirs: candidate.hot_dirs.clone(),
                must_new,
            }
        })
        .collect();
    ranked.sort_by(|a, b| {
        b.score
            .cmp(&a.score)
            .then_with(|| a.run_id.cmp(&b.run_id))
            .then_with(|| a.attempt.cmp(&b.attempt))
    });
    ranked.truncate(SIMILARITY_CANDIDATE_LIMIT);
    ranked
}

/// Per-agent lease credential delivered to a reused session through a private
/// file under the core state directory (0600, same trust boundary as the
/// coordinator token file). A new process started from that session reads the
/// newer generation and presents it as its run capability.
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct LeaseCredential {
    pub agent_uuid: String,
    pub attempt: u32,
    pub generation: u64,
    pub token: String,
    pub capability_digest: String,
}

pub const LEASE_CREDENTIAL_MAX_BYTES: usize = 4096;

/// A lease file name must be one safe path segment: no separators, no dots, no
/// empty or oversized ids, so a session-supplied agent id cannot traverse.
pub fn valid_agent_segment(agent_uuid: &str) -> bool {
    !agent_uuid.is_empty()
        && agent_uuid.len() <= 128
        && agent_uuid.bytes().all(|byte| byte.is_ascii_alphanumeric() || byte == b'-' || byte == b'_')
}

fn lease_path(state: &std::path::Path, agent_uuid: &str) -> Option<std::path::PathBuf> {
    valid_agent_segment(agent_uuid)
        .then(|| state.join(crate::orchestration::DIR).join("leases").join(format!("{agent_uuid}.json")))
}

fn lease_error(agent_uuid: &str, error: impl std::fmt::Display) -> RpcError {
    RpcError::new(
        KIND_PRECONDITION,
        format!("cannot deliver the lease generation to {agent_uuid}: {error}"),
        "retarget fails closed unless the lease credential can be stored atomically and privately",
    )
}

/// Writes a private file atomically: same-directory 0600 temp file, fsync, rename
/// over the target, then directory fsync. Never truncates the target in place.
fn atomic_write_private(path: &std::path::Path, bytes: &[u8]) -> std::io::Result<()> {
    if let Ok(meta) = std::fs::symlink_metadata(path)
        && meta.file_type().is_symlink()
    {
        return Err(std::io::Error::new(std::io::ErrorKind::PermissionDenied, "lease path is a symlink"));
    }
    let dir = path.parent().expect("lease path has a parent");
    let tmp = dir.join(format!(
        ".{}.tmp-{}",
        path.file_name().expect("lease path has a name").to_string_lossy(),
        crate::platform::random_hex()
    ));
    let result = (|| -> std::io::Result<()> {
        let mut file = crate::platform::private_file(&tmp)?;
        std::io::Write::write_all(&mut file, bytes)?;
        file.sync_all()?;
        drop(file);
        std::fs::rename(&tmp, path)?;
        crate::platform::sync_dir(dir)
    })();
    if result.is_err() {
        let _ = std::fs::remove_file(&tmp);
    }
    result
}

pub fn write_lease_credential(
    state: &std::path::Path,
    credential: &LeaseCredential,
) -> Result<std::path::PathBuf, RpcError> {
    let path = lease_path(state, &credential.agent_uuid)
        .ok_or_else(|| lease_error(&credential.agent_uuid, "agent id is not a single safe path segment"))?;
    let dir = path.parent().expect("lease path has a parent");
    crate::platform::private_dir(dir).map_err(|error| lease_error(&credential.agent_uuid, error))?;
    let bytes = serde_json::to_vec_pretty(credential)
        .map_err(|error| lease_error(&credential.agent_uuid, format!("encode failed: {error}")))?;
    atomic_write_private(&path, &bytes).map_err(|error| lease_error(&credential.agent_uuid, error))?;
    Ok(path)
}

/// Restores the pre-retarget lease state atomically: previous bytes rewritten
/// with 0600 + fsync + rename, or the delivered file removed when there was none.
pub fn restore_lease_credential(
    state: &std::path::Path,
    agent_uuid: &str,
    previous: Option<&[u8]>,
) -> Result<(), RpcError> {
    let path = lease_path(state, agent_uuid)
        .ok_or_else(|| lease_error(agent_uuid, "agent id is not a single safe path segment"))?;
    let dir = path.parent().expect("lease path has a parent");
    match previous {
        Some(bytes) => {
            crate::platform::private_dir(dir).map_err(|error| lease_error(agent_uuid, error))?;
            atomic_write_private(&path, bytes).map_err(|error| lease_error(agent_uuid, error))
        }
        None => {
            match std::fs::remove_file(&path) {
                Ok(()) => {}
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
                Err(error) => return Err(lease_error(agent_uuid, error)),
            }
            crate::platform::sync_dir(dir).map_err(|error| lease_error(agent_uuid, error))
        }
    }
}

/// Reads the delivered credential only through a bounded, non-symlink, 0600 file
/// owned by this user; any other shape yields no credential.
pub fn read_lease_credential_for(
    state: &std::path::Path,
    agent_uuid: &str,
) -> Option<LeaseCredential> {
    let path = lease_path(state, agent_uuid)?;
    let bytes = crate::platform::read_private_file(&path, LEASE_CREDENTIAL_MAX_BYTES).ok()?;
    let credential: LeaseCredential = serde_json::from_slice(&bytes).ok()?;
    (credential.agent_uuid == agent_uuid).then_some(credential)
}

pub fn lease_path_for(state: &std::path::Path, agent_uuid: &str) -> Option<std::path::PathBuf> {
    lease_path(state, agent_uuid)
}

/// Observe a worktree's latest commit and recent changed paths through git.
/// Failures degrade to an explicit reason instead of guessing values.
pub async fn observe_worktree(path: &str) -> ObservedWorktree {
    let cwd = std::path::Path::new(path);
    if !cwd.is_dir() {
        return ObservedWorktree { error: Some(format!("worktree path {path} does not exist")), ..Default::default() };
    }
    let latest_commit = match crate::orchestration::git::run_git(cwd, &["log", "-1", "--format=%h%x00%s"]).await {
        Ok(stdout) => parse_latest_commit(&stdout),
        Err(error) => return ObservedWorktree { error: Some(error.message), ..Default::default() },
    };
    let window = HOT_COMMIT_WINDOW.to_string();
    let log = match crate::orchestration::git::run_git(cwd, &["log", "-n", &window, "--name-only", "--format="]).await {
        Ok(stdout) => stdout,
        Err(error) => {
            return ObservedWorktree { latest_commit, error: Some(error.message), ..Default::default() };
        }
    };
    ObservedWorktree {
        latest_commit,
        hot_dirs: hot_dirs_from_log(&log, HOT_DIR_DEPTH, HOT_DIR_LIMIT),
        changed_paths: changed_paths_from_log(&log),
        error: None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn facts<'a>() -> RetargetFacts<'a> {
        RetargetFacts {
            agent_uuid: "agent-idle",
            agent_state: AgentState::Idle,
            worktree_uuid: Some("wt-1"),
            lease_holder: Some("agent-idle"),
            other_holders: &[],
            repo_matches: true,
            conflicting_agents: &[],
        }
    }

    #[test]
    fn retarget_accepts_only_an_idle_sole_holder_of_a_matching_repository() {
        let target = decide_retarget(&facts()).expect("idle sole holder is reusable");
        assert_eq!(target.agent_uuid, "agent-idle");
        assert_eq!(target.worktree_uuid, "wt-1");

        let busy = RetargetFacts { agent_state: AgentState::Active, ..facts() };
        let err = decide_retarget(&busy).expect_err("non-idle refused");
        assert_eq!(err.kind, KIND_PRECONDITION);
        assert!(err.message.contains("active"), "{}", err.message);

        let detached = RetargetFacts { worktree_uuid: None, ..facts() };
        assert!(decide_retarget(&detached).expect_err("no worktree").message.contains("worktree"));

        let other = RetargetFacts { lease_holder: Some("agent-other"), ..facts() };
        let err = decide_retarget(&other).expect_err("foreign holder refused");
        assert_eq!(err.kind, KIND_PRECONDITION);
        assert!(err.message.contains("agent-other"), "{}", err.message);

        let shared = ["agent-two".to_string()];
        let err = decide_retarget(&RetargetFacts { other_holders: &shared, ..facts() }).expect_err("shared lease");
        assert!(err.message.contains("agent-two"), "{}", err.message);

        let cross = RetargetFacts { repo_matches: false, ..facts() };
        let err = decide_retarget(&cross).expect_err("cross repository refused");
        assert_eq!(err.kind, KIND_MISMATCH);
        assert!(err.message.contains("repository"), "{}", err.message);

        let conflict = ["agent-other".to_string()];
        let err = decide_retarget(&RetargetFacts { conflicting_agents: &conflict, ..facts() })
            .expect_err("any other active conflict is refused");
        assert_eq!(err.kind, KIND_WRITE_DOMAIN);
        assert!(err.message.contains("agent-other"), "{}", err.message);
    }

    #[test]
    fn any_other_active_conflict_refuses_retarget_even_without_the_target_in_the_list() {
        let conflicts = ["agent-a".to_string(), "agent-b".to_string()];
        let err = decide_retarget(&RetargetFacts { conflicting_agents: &conflicts, ..facts() })
            .expect_err("other active agents conflicting with the task must refuse");
        assert_eq!(err.kind, KIND_WRITE_DOMAIN);
        assert!(err.message.contains("agent-a") && err.message.contains("agent-b"), "{}", err.message);
    }

    #[test]
    fn latest_commit_and_hot_dirs_come_from_git_output() {
        let commit = parse_latest_commit("abc1234\0seed commit\n").expect("parsed");
        assert_eq!((commit.short.as_str(), commit.subject.as_str()), ("abc1234", "seed commit"));
        assert!(parse_latest_commit("").is_none());

        let log = "crates/a/src/lib.rs\ncrates/a/src/other.rs\ndocs/readme.md\nREADME.md\n";
        assert_eq!(hot_dirs_from_log(log, HOT_DIR_DEPTH, HOT_DIR_LIMIT), vec!["crates/a", ".", "docs"]);
        assert_eq!(hot_dirs_from_log(log, HOT_DIR_DEPTH, 1), vec!["crates/a"]);
        assert_eq!(
            changed_paths_from_log(log),
            vec!["README.md", "crates/a/src/lib.rs", "crates/a/src/other.rs", "docs/readme.md"]
        );
    }

    #[test]
    fn similarity_ranks_overlapping_paths_and_marks_must_new() {
        let target = vec!["crates/herdr-core/src/**".to_string(), "README.md".to_string()];
        let candidates = vec![
            CandidateFacts {
                run_id: "far".into(),
                agent_uuid: "agent-far".into(),
                attempt: 1,
                changed_paths: vec!["docs/guide.md".into()],
                hot_dirs: vec!["docs".into()],
                rounds: 0,
            },
            CandidateFacts {
                run_id: "near".into(),
                agent_uuid: "agent-near".into(),
                attempt: 1,
                changed_paths: vec!["crates/herdr-core/src/lib.rs".into(), "README.md".into()],
                hot_dirs: vec!["crates/herdr-core".into(), ".".into()],
                rounds: 0,
            },
        ];
        let ranked = rank_reuse_candidates(&target, &candidates, None);
        assert_eq!(ranked[0].run_id, "near", "{ranked:?}");
        assert!(ranked[0].score > ranked[1].score);
        assert_eq!(ranked[0].matched_paths, target);
        assert!(ranked[1].matched_paths.is_empty());

        let marked = rank_reuse_candidates(&target, &candidates, Some("independent_acceptance"));
        assert!(marked.iter().all(|candidate| candidate.must_new == Some("independent_acceptance")));

        let mut heavy = candidates.clone();
        heavy[0].rounds = CONTEXT_ROUND_LIMIT;
        let ranked = rank_reuse_candidates(&target, &heavy, None);
        assert_eq!(ranked.iter().find(|c| c.run_id == "far").expect("far").must_new, Some("context_full"));
        assert_eq!(ranked.iter().find(|c| c.run_id == "near").expect("near").must_new, None);
    }

    #[test]
    fn prompt_paths_are_extracted_deterministically() {
        let paths = extract_prompt_paths("fix src/lib.rs and ./docs/guide.md, see tests/a.rs. watch crates/b/** ok");
        assert_eq!(paths, vec!["./docs/guide.md", "crates/b/**", "src/lib.rs", "tests/a.rs"]);
        assert!(extract_prompt_paths("plain words only").is_empty());
        assert!(claims_overlap(&["crates/a/**".into()], &["crates/a/src/lib.rs".into()]));
        assert!(!claims_overlap(&["crates/a/**".into()], &["crates/b/src/lib.rs".into()]));
    }

    #[test]
    fn lease_credentials_are_written_privately_and_read_back() {
        let dir = crate::test_tmp().join(format!("hc-lease-{}", crate::platform::random_hex()));
        let credential = LeaseCredential {
            agent_uuid: "agent-1".into(),
            attempt: 2,
            generation: 3,
            token: "ab".repeat(32),
            capability_digest: "cd".repeat(32),
        };
        let path = write_lease_credential(&dir, &credential).expect("lease credential written");
        assert_eq!(read_lease_credential_for(&dir, "agent-1"), Some(credential.clone()));
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let meta = std::fs::metadata(&path).expect("metadata");
            assert_eq!(meta.permissions().mode() & 0o777, 0o600, "lease credential is private");
        }
        let leftovers: Vec<_> = std::fs::read_dir(path.parent().expect("lease dir"))
            .expect("read lease dir")
            .filter_map(Result::ok)
            .filter(|entry| entry.file_name() != "agent-1.json")
            .collect();
        assert!(leftovers.is_empty(), "atomic write leaves no temp files: {leftovers:?}");

        // A later write replaces the credential atomically and keeps 0600.
        let mut next = credential.clone();
        next.generation = 4;
        next.attempt = 3;
        next.token = "ef".repeat(32);
        write_lease_credential(&dir, &next).expect("replacement written");
        assert_eq!(read_lease_credential_for(&dir, "agent-1"), Some(next.clone()));

        // Restore puts back the previous bytes atomically, and removes when there was none.
        let previous = std::fs::read(&path).ok();
        write_lease_credential(&dir, &credential).expect("second write");
        restore_lease_credential(&dir, "agent-1", previous.as_deref()).expect("restored");
        assert_eq!(read_lease_credential_for(&dir, "agent-1"), Some(next));
        restore_lease_credential(&dir, "agent-1", None).expect("removed");
        assert_eq!(read_lease_credential_for(&dir, "agent-1"), None);
        assert!(!path.exists(), "no credentials were dropped silently");

        // A credential copied under a different agent name is refused.
        let mismatched = lease_path_for(&dir, "agent-2").expect("path");
        std::fs::create_dir_all(mismatched.parent().expect("lease dir")).expect("lease dir");
        let mut other = crate::platform::private_file(&mismatched).expect("private file");
        std::io::Write::write_all(&mut other, &serde_json::to_vec_pretty(&credential).expect("encode"))
            .expect("copy");
        drop(other);
        assert_eq!(
            read_lease_credential_for(&dir, "agent-2"),
            None,
            "a credential bound to another agent id is refused"
        );

        // Path traversal and unsafe ids are refused before touching the filesystem.
        for bad in ["../escape", "a/b", "..", "", "agent x", "a.b"] {
            assert!(!valid_agent_segment(bad), "{bad:?} must be refused");
            assert!(lease_path_for(&dir, bad).is_none(), "{bad:?} must not build a path");
            assert!(read_lease_credential_for(&dir, bad).is_none());
        }
        assert!(write_lease_credential(
            &dir,
            &LeaseCredential { agent_uuid: "../escape".into(), ..credential.clone() }
        )
        .is_err());

        // A symlink or a world-readable file is never accepted as a credential.
        write_lease_credential(&dir, &credential).expect("valid credential");
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let link = path.parent().expect("dir").join("linked.json");
            std::os::unix::fs::symlink(&path, &link).expect("symlink");
            assert!(
                crate::platform::read_private_file(&link, LEASE_CREDENTIAL_MAX_BYTES).is_err(),
                "symlink lease files are refused"
            );
            std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o644)).expect("loosen mode");
            assert_eq!(
                read_lease_credential_for(&dir, "agent-1"),
                None,
                "non-0600 lease files are refused"
            );
            std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o600)).expect("restore mode");
            let hard = path.parent().expect("lease dir").join("hard.json");
            std::fs::hard_link(&path, &hard).expect("hard link");
            assert!(
                crate::platform::read_private_file(&path, LEASE_CREDENTIAL_MAX_BYTES).is_err(),
                "hard-linked lease files are refused"
            );
            assert_eq!(read_lease_credential_for(&dir, "agent-1"), None, "nlink != 1 is refused");
            std::fs::remove_file(&hard).expect("remove hard link");

            // A symlinked leases directory is refused before writing anything.
            let root = crate::test_tmp().join(format!("hc-lease-link-{}", crate::platform::random_hex()));
            let real = root.join("real");
            std::fs::create_dir_all(&real).expect("real dir");
            std::fs::create_dir_all(root.join(crate::orchestration::DIR)).expect("orchestration dir");
            std::os::unix::fs::symlink(&real, root.join(crate::orchestration::DIR).join("leases"))
                .expect("leases symlink");
            let err = write_lease_credential(&root, &credential).expect_err("symlinked leases dir refused");
            assert_eq!(err.kind, KIND_PRECONDITION);
            assert!(err.message.contains("symlink"), "{}", err.message);
            let _ = std::fs::remove_dir_all(root);
        }
        let _ = std::fs::remove_dir_all(dir);
    }
}
