use super::*;
use crate::orchestration::git::{HiddenIndexEntry, HiddenIndexFlag};
use crate::orchestration::occupancy::{AdvisoryDiagnostic, AdvisoryProbe, AuthoritativeFacts, AuthoritativeVerdict};
use crate::orchestration::types::{ManagedLinkKind, ManagedLinkRecord, PreservedLink, ProvisioningReceipt};
use crate::platform::fs_link::{self, EntryKind, FsLinkError, LinkKind};

/// Every mandatory preflight item, in contract order. A report holding no
/// observation for one of them read nothing about that item.
pub const MANDATORY_ITEMS: [&str; 6] = ["uncommitted", "ignored", "unmerged", "git lock", "occupancy", "barrier"];

/// The refusal when the mandatory result set is empty or incomplete.
pub const KIND_MISSING_CHECKS: &str = "missing_preflight_checks";

/// The refusal when the machine binding does not match the requested space.
pub const KIND_SPACE_MISMATCH: &str = "space_mismatch";

/// One preflight item: its name, whether it blocks, and the fact it read.
#[derive(Clone, Debug, PartialEq)]
pub struct PreflightItem {
    pub name: &'static str,
    pub kind: &'static str,
    pub hint: String,
    pub blocked: bool,
    pub fact: String,
}

impl PreflightItem {
    pub const KIND_WORKSPACE_DIRTY: &'static str = "workspace_dirty";
    pub const KIND_UNDECLARED_IGNORED: &'static str = "undeclared_ignored_present";
    pub const KIND_MANAGED_LINK_INVALID: &'static str = "managed_link_target_invalid";
    pub const KIND_IGNORED_INSPECTION_FAILED: &'static str = "ignored_inspection_failed";
    pub const KIND_WORKSPACE_UNMERGED: &'static str = "workspace_unmerged";
    pub const KIND_WORKSPACE_LOCKED: &'static str = "workspace_locked";
    pub const KIND_WORKSPACE_OCCUPIED: &'static str = "workspace_occupied";
    pub const KIND_RECOVERY_REQUIRED: &'static str = "recovery_required";
}

/// The outcome of one [`preflight`] pass: every item, in contract order,
/// together with verified external links preserved on removal and optional
/// advisory diagnostics.
#[derive(Clone, Debug, PartialEq)]
pub struct PreflightReport {
    pub workspace_id: String,
    pub items: Vec<PreflightItem>,
    pub preserved: Vec<PreservedLink>,
    pub advisory_diagnostics: Vec<AdvisoryDiagnostic>,
}

pub fn ensure_no_barrier(barrier_path: &Path) -> Result<(), RpcError> {
    match std::fs::symlink_metadata(barrier_path) {
        Ok(_) => Err(crate::orchestration::barrier::barrier_error(barrier_path, "workspace preflight")),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(()),
        Err(e) => Err(err(
            PreflightItem::KIND_RECOVERY_REQUIRED,
            format!("cannot establish the recovery barrier state at {}: {e}", barrier_path.display()),
            "inspect the directory that holds the barrier, then run `torcho workspace preflight` again".into(),
        )),
    }
}

impl PreflightReport {
    /// The mandatory items this report holds no observation for.
    pub fn missing(&self) -> Vec<&'static str> {
        MANDATORY_ITEMS.iter().copied().filter(|name| self.item(name).is_none()).collect()
    }

    /// Whether every mandatory item was read and every one of them passed.
    pub fn passed(&self) -> bool {
        self.missing().is_empty() && self.items.iter().all(|item| !item.blocked)
    }

    pub fn first_blocked(&self) -> Option<&PreflightItem> {
        self.items.iter().find(|item| item.blocked)
    }

    pub fn item(&self, name: &str) -> Option<&PreflightItem> {
        self.items.iter().find(|item| item.name == name)
    }

    /// The typed refusal that stops a gated action: a mandatory item that
    /// read nothing refuses first, then the first blocked item.
    pub fn refusal(&self) -> Option<RpcError> {
        let missing = self.missing();
        if !missing.is_empty() {
            return Some(err(
                KIND_MISSING_CHECKS,
                format!(
                    "workspace {} preflight read no result for {}; an empty or partial set never passes",
                    self.workspace_id,
                    missing.join(", ")
                ),
                "run `torcho workspace preflight` again and inspect each of the six items".into(),
            ));
        }
        self.first_blocked().map(|item| {
            err(
                item.kind,
                format!("preflight item {} blocked for workspace {}: {}", item.name, self.workspace_id, item.fact),
                item.hint.clone(),
            )
        })
    }

    /// Evaluates the six preflight items using backend-authoritative holdings
    /// and the optional `ProvisioningReceipt` for ignored-entry whitelisting,
    /// attaching optional live external process diagnostics.
    pub async fn evaluate(
        record: &WorkspaceRecord,
        receipt: Option<&ProvisioningReceipt>,
        authoritative: &AuthoritativeFacts,
        barrier_path: &Path,
        target: &str,
        exclude_pids: &[u32],
    ) -> Result<PreflightReport, RpcError> {
        Self::evaluate_target(
            record,
            receipt,
            authoritative,
            barrier_path,
            Ok(target),
            AdvisoryProbe::Live { exclude_pids },
        )
        .await
    }

    /// Evaluates the six preflight items with explicit control over the
    /// optional external process advisory probe.
    pub async fn evaluate_with_advisory(
        record: &WorkspaceRecord,
        receipt: Option<&ProvisioningReceipt>,
        authoritative: &AuthoritativeFacts,
        barrier_path: &Path,
        target: &str,
        advisory: AdvisoryProbe<'_>,
    ) -> Result<PreflightReport, RpcError> {
        Self::evaluate_target(record, receipt, authoritative, barrier_path, Ok(target), advisory).await
    }

    pub async fn evaluate_with_unresolved_target(
        record: &WorkspaceRecord,
        receipt: Option<&ProvisioningReceipt>,
        authoritative: &AuthoritativeFacts,
        barrier_path: &Path,
        target_error: String,
        exclude_pids: &[u32],
    ) -> Result<PreflightReport, RpcError> {
        Self::evaluate_target(
            record,
            receipt,
            authoritative,
            barrier_path,
            Err(target_error),
            AdvisoryProbe::Live { exclude_pids },
        )
        .await
    }

    async fn evaluate_target(
        record: &WorkspaceRecord,
        receipt: Option<&ProvisioningReceipt>,
        authoritative: &AuthoritativeFacts,
        barrier_path: &Path,
        target: Result<&str, String>,
        advisory: AdvisoryProbe<'_>,
    ) -> Result<PreflightReport, RpcError> {
        ensure_no_barrier(barrier_path)?;
        let path = Path::new(&record.path);

        let uncommitted = check_uncommitted(record, path, receipt).await;
        let (ignored, preserved) = check_ignored_whitelist(record, path, receipt).await;
        let unmerged = match target {
            Ok(target) => check_unmerged(record, path, target).await,
            Err(fact) => PreflightItem {
                name: "unmerged",
                kind: git::KIND_GIT,
                hint: "switch the main checkout to the target branch, then run `torcho workspace preflight` again"
                    .into(),
                blocked: true,
                fact,
            },
        };
        let locks = check_git_locks(record, path, authoritative).await;
        let (occupancy, advisory_diagnostics) =
            check_occupancy_and_advisory(record, path, receipt, authoritative, advisory).await;

        let barrier = PreflightItem {
            name: "barrier",
            kind: PreflightItem::KIND_RECOVERY_REQUIRED,
            hint: "a person must inspect the audit log beside it, then run `torcho barrier clear --reason <reason>`"
                .into(),
            blocked: false,
            fact: format!("no recovery barrier at {}", barrier_path.display()),
        };

        Ok(PreflightReport {
            workspace_id: record.workspace_id.clone(),
            items: vec![uncommitted, ignored, unmerged, locks, occupancy, barrier],
            preserved,
            advisory_diagnostics,
        })
    }
}

/// Runs the six-item preflight over one workspace and reports each item's fact.
pub async fn preflight_facts(
    record: &WorkspaceRecord,
    barrier_path: &Path,
    target: &str,
    exclude_pids: &[u32],
) -> Result<PreflightReport, RpcError> {
    PreflightReport::evaluate(record, None, &AuthoritativeFacts::default(), barrier_path, target, exclude_pids).await
}

/// Runs the six-item preflight over one workspace and reports each item's
/// fact.
pub async fn preflight(
    table: &Table,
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
    preflight_facts(record, barrier_path, target, exclude_pids).await
}

/// Refuses a request whose authenticated machine cannot be matched to this
/// core's workspace space. `caller_machine` is the foreign machine the call
/// arrived from, `credential_machine` the machine recorded for the run that
/// presented the capability. Workspace records carry no machine binding, so a
/// foreign machine is never inferred to match.
pub fn check_space(caller_machine: Option<&str>, credential_machine: Option<&str>) -> Result<(), RpcError> {
    let hint = "run the operation on the machine that owns the workspace";
    if let Some(machine) = credential_machine {
        return Err(err(
            KIND_SPACE_MISMATCH,
            format!(
                "the presented credential belongs to a run bound to machine {machine}, whose space this core does not hold"
            ),
            hint.into(),
        ));
    }
    if let Some(machine) = caller_machine {
        return Err(err(
            KIND_SPACE_MISMATCH,
            format!(
                "the request arrived from machine {machine}, and no workspace record here is bound to that machine"
            ),
            hint.into(),
        ));
    }
    Ok(())
}

fn receipt_matches_record(receipt: &ProvisioningReceipt, record: &WorkspaceRecord) -> bool {
    receipt.worktree_uuid == record.workspace_id && receipt.generation == record.generation
}

async fn check_uncommitted(
    record: &WorkspaceRecord,
    path: &Path,
    receipt: Option<&ProvisioningReceipt>,
) -> PreflightItem {
    let dirty_hint = "commit or stash the changes, then run `torcho workspace preflight` again".to_string();
    let status_text = match git::status_porcelain(path).await {
        Ok(text) => text,
        Err(e) => {
            return PreflightItem {
                name: "uncommitted",
                kind: git::KIND_GIT,
                hint: dirty_hint,
                blocked: true,
                fact: e.message,
            };
        }
    };
    let hidden_entries = match git::ls_hidden_index_flags(path).await {
        Ok(entries) => entries,
        Err(e) => {
            return PreflightItem {
                name: "uncommitted",
                kind: git::KIND_GIT,
                hint: dirty_hint,
                blocked: true,
                fact: e.message,
            };
        }
    };

    let sparse_rules: Vec<String> =
        receipt.filter(|r| receipt_matches_record(r, record)).map(|r| r.sparse_rules.clone()).unwrap_or_default();
    let active_hidden = match filter_blocking_hidden_flags(path, hidden_entries, &sparse_rules).await {
        Ok(entries) => entries,
        Err(fact) => {
            return PreflightItem {
                name: "uncommitted",
                kind: PreflightItem::KIND_WORKSPACE_DIRTY,
                hint: dirty_hint,
                blocked: true,
                fact,
            };
        }
    };

    let dirty_paths: Vec<&str> = status_text.lines().map(str::trim).filter(|line| !line.is_empty()).collect();
    if dirty_paths.is_empty() && active_hidden.is_empty() {
        return PreflightItem {
            name: "uncommitted",
            kind: PreflightItem::KIND_WORKSPACE_DIRTY,
            hint: dirty_hint,
            blocked: false,
            fact: format!("git status --porcelain and hidden index flags are clean in {}", path.display()),
        };
    }

    let mut parts = Vec::new();
    if !dirty_paths.is_empty() {
        parts.push(format!("uncommitted changes in {}: {}", path.display(), dirty_paths.join(", ")));
    }
    if !active_hidden.is_empty() {
        let formatted: Vec<String> =
            active_hidden.iter().map(|entry| format!("{} ({})", entry.path, entry.flag.as_str())).collect();
        parts.push(format!("hidden index flags in {}: {}", path.display(), formatted.join(", ")));
    }

    let hint = if active_hidden.is_empty() {
        dirty_hint
    } else {
        "commit or stash changes and clear skip-worktree/assume-unchanged index flags, then run `torcho workspace preflight` again"
            .to_string()
    };

    PreflightItem {
        name: "uncommitted",
        kind: PreflightItem::KIND_WORKSPACE_DIRTY,
        hint,
        blocked: true,
        fact: parts.join("; "),
    }
}

async fn filter_blocking_hidden_flags(
    worktree_path: &Path,
    entries: Vec<HiddenIndexEntry>,
    sparse_rules: &[String],
) -> Result<Vec<HiddenIndexEntry>, String> {
    if entries.is_empty() || sparse_rules.is_empty() {
        return Ok(entries);
    }
    let worktree = worktree_path.to_path_buf();
    let rules = sparse_rules.to_vec();
    tokio::task::spawn_blocking(move || {
        entries
            .into_iter()
            .filter(|entry| {
                if entry.flag != HiddenIndexFlag::SkipWorktree {
                    return true;
                }
                let normalized = normalize_rel_path(&entry.path);
                if sparse_rule_includes(&rules, &normalized) {
                    return true;
                }
                // Sparse-excluded entries are legitimately absent on disk; if a
                // file exists on disk at that path, fail closed and block.
                !matches!(fs_link::inspect_link(&worktree.join(&normalized)), Ok(info) if !info.exists())
            })
            .collect()
    })
    .await
    .map_err(|e| format!("hidden index flag inspection task failed: {e}"))
}

/// Evaluates non-cone sparse-checkout rules in order (last match wins). Any
/// unsupported wildcard pattern fails closed by returning `true` (included).
fn sparse_rule_includes(rules: &[String], path: &str) -> bool {
    let mut included = false;
    for raw in rules {
        let rule = raw.trim();
        if rule.is_empty() {
            continue;
        }
        let (negated, pattern) = match rule.strip_prefix('!') {
            Some(rest) => (true, rest),
            None => (false, rule),
        };
        let pattern = pattern.strip_prefix('/').unwrap_or(pattern);
        if pattern == "*" || pattern == "**" {
            included = !negated;
            continue;
        }
        if pattern.contains('*') || pattern.contains('?') || pattern.contains('[') {
            return true;
        }
        let matched = if pattern.ends_with('/') {
            path.starts_with(pattern)
        } else {
            path == pattern || path.starts_with(&format!("{pattern}/"))
        };
        if matched {
            included = !negated;
        }
    }
    included
}

fn normalize_rel_path(raw: &str) -> String {
    let mut normalized = raw.replace('\\', "/");
    while let Some(stripped) = normalized.strip_prefix("./") {
        normalized = stripped.to_string();
    }
    while normalized.ends_with('/') {
        normalized.pop();
    }
    normalized
}

fn is_safe_worktree_rel_path(rel: &str) -> bool {
    if rel.is_empty() || rel.starts_with('/') || Path::new(rel).is_absolute() {
        return false;
    }
    let bytes = rel.as_bytes();
    if bytes.len() >= 2 && bytes[0].is_ascii_alphabetic() && bytes[1] == b':' {
        return false;
    }
    for segment in rel.split('/') {
        if segment.is_empty() || segment == "." || segment == ".." || segment == ".git" {
            return false;
        }
    }
    true
}

fn link_kind_matches(actual: LinkKind, declared: ManagedLinkKind) -> bool {
    matches!(
        (actual, declared),
        (LinkKind::Symlink, ManagedLinkKind::Symlink) | (LinkKind::Junction, ManagedLinkKind::Junction)
    )
}

enum ManagedLinkCheck {
    Missing,
    Preserved(PreservedLink),
    Invalid(String),
    IoError(String),
}

fn verify_managed_link(worktree: &Path, rel: &str, declared: &ManagedLinkRecord) -> ManagedLinkCheck {
    if !is_safe_worktree_rel_path(rel) {
        return ManagedLinkCheck::Invalid(format!("{rel:?} is not a valid worktree-relative link path"));
    }
    let slot_path = match fs_link::ensure_parent_within(worktree, Path::new(rel)) {
        Ok(slot) => slot,
        Err(FsLinkError::PathEscape { reason, .. }) => {
            return ManagedLinkCheck::Invalid(format!("{rel} escapes worktree boundary: {reason}"));
        }
        Err(e) => return ManagedLinkCheck::IoError(format!("{rel}: {e}")),
    };
    let inspection = match fs_link::inspect_link(&slot_path) {
        Ok(info) => info,
        Err(e) => return ManagedLinkCheck::IoError(format!("{rel}: {e}")),
    };
    let actual_kind = match inspection.kind {
        EntryKind::Missing => return ManagedLinkCheck::Missing,
        EntryKind::Link(kind) => kind,
        other => {
            return ManagedLinkCheck::Invalid(format!(
                "{rel} is {other}, expected declared managed {} link",
                declared.link_kind_str()
            ));
        }
    };
    if !link_kind_matches(actual_kind, declared.link_kind) {
        return ManagedLinkCheck::Invalid(format!(
            "{rel} is a {actual_kind} link, expected declared {}",
            declared.link_kind_str()
        ));
    }
    let Some(resolved_target) = inspection.resolved_target else {
        return ManagedLinkCheck::Invalid(format!("{rel} is a dangling managed link"));
    };
    match fs_link::is_outside_boundary(worktree, &resolved_target) {
        Ok(true) => {}
        Ok(false) => {
            return ManagedLinkCheck::Invalid(format!(
                "{rel} -> {} resolves inside or encloses worktree {}",
                resolved_target.display(),
                worktree.display()
            ));
        }
        Err(FsLinkError::PathEscape { reason, .. }) => {
            return ManagedLinkCheck::Invalid(format!("{rel}: {reason}"));
        }
        Err(e) => return ManagedLinkCheck::IoError(format!("{rel}: {e}")),
    }
    let expected_target = match fs_link::resolve_physical_ancestor(Path::new(&declared.target_path)) {
        Ok(expected) => expected,
        Err(FsLinkError::PathEscape { reason, .. }) => {
            return ManagedLinkCheck::Invalid(format!(
                "{rel} declared target {} is invalid: {reason}",
                declared.target_path
            ));
        }
        Err(e) => return ManagedLinkCheck::IoError(format!("{rel} declared target {}: {e}", declared.target_path)),
    };
    if resolved_target != expected_target {
        return ManagedLinkCheck::Invalid(format!(
            "{rel} -> {} does not match declared external target {}",
            resolved_target.display(),
            expected_target.display()
        ));
    }
    ManagedLinkCheck::Preserved(PreservedLink {
        worktree_rel_path: rel.to_string(),
        target_path: resolved_target.to_string_lossy().into_owned(),
        link_kind: declared.link_kind,
        mode: declared.mode,
    })
}

trait ManagedLinkKindStr {
    fn link_kind_str(&self) -> &'static str;
}

impl ManagedLinkKindStr for ManagedLinkRecord {
    fn link_kind_str(&self) -> &'static str {
        match self.link_kind {
            ManagedLinkKind::Symlink => "symlink",
            ManagedLinkKind::Junction => "junction",
        }
    }
}

async fn check_ignored_whitelist(
    record: &WorkspaceRecord,
    path: &Path,
    receipt: Option<&ProvisioningReceipt>,
) -> (PreflightItem, Vec<PreservedLink>) {
    let default_hint =
        "remove undeclared ignored files or repair invalid managed links, then run `torcho workspace preflight` again"
            .to_string();

    if let Some(r) = receipt
        && !receipt_matches_record(r, record)
    {
        return (
            PreflightItem {
                name: "ignored",
                kind: KIND_MISMATCH,
                hint: "refresh the workspace provisioning receipt so its worktree_uuid and generation match".into(),
                blocked: true,
                fact: format!(
                    "provisioning receipt ({}, generation {}) does not match workspace ({}, generation {})",
                    r.worktree_uuid, r.generation, record.workspace_id, record.generation
                ),
            },
            Vec::new(),
        );
    }

    let ignored_entries = match git::ls_ignored_untracked(path).await {
        Ok(entries) => entries,
        Err(e) => {
            return (
                PreflightItem {
                    name: "ignored",
                    kind: git::KIND_GIT,
                    hint: "inspect git status and repository health, then run `torcho workspace preflight` again"
                        .into(),
                    blocked: true,
                    fact: e.message,
                },
                Vec::new(),
            );
        }
    };

    let worktree = path.to_path_buf();
    let managed_records: Vec<ManagedLinkRecord> = receipt.map(|r| r.managed_links.clone()).unwrap_or_default();
    let copied_files: BTreeSet<String> =
        receipt.map(|r| r.copied_files.iter().map(|p| normalize_rel_path(p)).collect()).unwrap_or_default();

    let outcome = tokio::task::spawn_blocking(move || {
        inspect_ignored_entries(&worktree, ignored_entries, &managed_records, &copied_files)
    })
    .await;

    let (preserved, invalid_links, undeclared, io_errors) = match outcome {
        Ok(result) => result,
        Err(e) => {
            return (
                PreflightItem {
                    name: "ignored",
                    kind: PreflightItem::KIND_IGNORED_INSPECTION_FAILED,
                    hint: default_hint,
                    blocked: true,
                    fact: format!("ignored-entry inspection task failed: {e}"),
                },
                Vec::new(),
            );
        }
    };

    if !invalid_links.is_empty() || !undeclared.is_empty() || !io_errors.is_empty() {
        let kind = if !invalid_links.is_empty() {
            PreflightItem::KIND_MANAGED_LINK_INVALID
        } else if !undeclared.is_empty() {
            PreflightItem::KIND_UNDECLARED_IGNORED
        } else {
            PreflightItem::KIND_IGNORED_INSPECTION_FAILED
        };
        let mut parts = Vec::new();
        if !invalid_links.is_empty() {
            parts.push(format!("invalid managed link(s): {}", invalid_links.join("; ")));
        }
        if !undeclared.is_empty() {
            parts.push(format!("undeclared ignored entry(s): {}", undeclared.join(", ")));
        }
        if !io_errors.is_empty() {
            parts.push(format!("ignored inspection error(s): {}", io_errors.join("; ")));
        }
        return (
            PreflightItem { name: "ignored", kind, hint: default_hint, blocked: true, fact: parts.join("; ") },
            preserved,
        );
    }

    let fact = if preserved.is_empty() {
        format!("no ignored entries present in {}", path.display())
    } else {
        let targets: Vec<String> =
            preserved.iter().map(|link| format!("{} -> {}", link.worktree_rel_path, link.target_path)).collect();
        format!("{} declared managed external link(s) verified: {}", preserved.len(), targets.join(", "))
    };
    (
        PreflightItem {
            name: "ignored",
            kind: PreflightItem::KIND_UNDECLARED_IGNORED,
            hint: default_hint,
            blocked: false,
            fact,
        },
        preserved,
    )
}

fn inspect_ignored_entries(
    worktree: &Path,
    ignored_entries: Vec<String>,
    managed_records: &[ManagedLinkRecord],
    copied_files: &BTreeSet<String>,
) -> (Vec<PreservedLink>, Vec<String>, Vec<String>, Vec<String>) {
    let mut managed_by_rel: BTreeMap<String, &ManagedLinkRecord> = BTreeMap::new();
    let mut invalid_links = Vec::new();
    for record in managed_records {
        let rel = normalize_rel_path(&record.worktree_rel_path);
        if !is_safe_worktree_rel_path(&rel) {
            invalid_links.push(format!("{:?} is not a valid worktree-relative link path", record.worktree_rel_path));
            continue;
        }
        managed_by_rel.insert(rel, record);
    }

    let mut preserved_map: BTreeMap<String, PreservedLink> = BTreeMap::new();
    let mut undeclared = Vec::new();
    let mut io_errors = Vec::new();
    let mut seen_managed = BTreeSet::new();

    for raw_entry in ignored_entries {
        let rel = normalize_rel_path(&raw_entry);
        if let Some(declared) = managed_by_rel.get(&rel) {
            seen_managed.insert(rel.clone());
            match verify_managed_link(worktree, &rel, declared) {
                ManagedLinkCheck::Preserved(link) => {
                    preserved_map.insert(rel, link);
                }
                ManagedLinkCheck::Invalid(reason) => invalid_links.push(reason),
                ManagedLinkCheck::IoError(reason) => io_errors.push(reason),
                ManagedLinkCheck::Missing => io_errors.push(format!("{rel} disappeared during inspection")),
            }
            continue;
        }

        if copied_files.contains(&rel) && is_safe_worktree_rel_path(&rel) {
            match fs_link::ensure_parent_within(worktree, Path::new(&rel)) {
                Ok(slot_path) => match fs_link::inspect_link(&slot_path) {
                    Ok(info) if info.is_regular_file() => continue,
                    Ok(info) => {
                        undeclared.push(format!("{rel} (declared copy is {}, expected regular file)", info.kind));
                    }
                    Err(e) => io_errors.push(format!("{rel}: {e}")),
                },
                Err(FsLinkError::PathEscape { reason, .. }) => {
                    invalid_links.push(format!("{rel} escapes worktree boundary: {reason}"));
                }
                Err(e) => io_errors.push(format!("{rel}: {e}")),
            }
            continue;
        }

        match fs_link::inspect_link(&worktree.join(&rel)) {
            Ok(info) => undeclared.push(format!("{rel} ({})", info.kind)),
            Err(e) => io_errors.push(format!("{rel}: {e}")),
        }
    }

    // Also inspect declared managed links absent from `ls-files --ignored` (for
    // example a link replaced by an empty directory or not listed in .gitignore).
    for (rel, declared) in &managed_by_rel {
        if seen_managed.contains(rel) {
            continue;
        }
        match verify_managed_link(worktree, rel, declared) {
            ManagedLinkCheck::Missing => {}
            ManagedLinkCheck::Preserved(link) => {
                preserved_map.insert(rel.clone(), link);
            }
            ManagedLinkCheck::Invalid(reason) => invalid_links.push(reason),
            ManagedLinkCheck::IoError(reason) => io_errors.push(reason),
        }
    }

    undeclared.sort();
    invalid_links.sort();
    io_errors.sort();
    (preserved_map.into_values().collect(), invalid_links, undeclared, io_errors)
}

async fn check_unmerged(record: &WorkspaceRecord, path: &Path, target: &str) -> PreflightItem {
    let range = format!("{target}..{}", record.branch);
    let hint = format!("merge the branch first: `torcho workspace merge {} --into {target}`", record.name);
    match git::rev_list_count(path, &range).await {
        Ok(0) => PreflightItem {
            name: "unmerged",
            kind: PreflightItem::KIND_WORKSPACE_UNMERGED,
            hint,
            blocked: false,
            fact: format!("0 commits in {} are not in {target}", record.branch),
        },
        Ok(count) => PreflightItem {
            name: "unmerged",
            kind: PreflightItem::KIND_WORKSPACE_UNMERGED,
            hint,
            blocked: true,
            fact: format!("{count} commit(s) in {} are not in {target}", record.branch),
        },
        Err(e) => PreflightItem { name: "unmerged", kind: git::KIND_GIT, hint, blocked: true, fact: e.message },
    }
}

async fn check_git_locks(record: &WorkspaceRecord, path: &Path, authoritative: &AuthoritativeFacts) -> PreflightItem {
    let hint =
        "remove the stale lock file or wait for the named git lock holder to finish, then run `torcho workspace preflight` again"
            .to_string();
    let holder_blockers = crate::orchestration::occupancy::git_lock_holder_blockers(record, authoritative);
    match git_lock_fact_async(path).await {
        Ok(locks) if locks.is_empty() && holder_blockers.is_empty() => PreflightItem {
            name: "git lock",
            kind: PreflightItem::KIND_WORKSPACE_LOCKED,
            hint,
            blocked: false,
            fact: "no .lock entries in the shared git directory and no authoritative git lock holders".into(),
        },
        Ok(locks) => {
            let mut parts = Vec::new();
            if !locks.is_empty() {
                parts.push(format!("git lock file(s) present: {}", locks.join(", ")));
            }
            if !holder_blockers.is_empty() {
                parts.push(format!("authoritative {}", holder_blockers.join("; ")));
            }
            PreflightItem {
                name: "git lock",
                kind: PreflightItem::KIND_WORKSPACE_LOCKED,
                hint,
                blocked: true,
                fact: parts.join("; "),
            }
        }
        Err(e) => {
            let fact = if holder_blockers.is_empty() {
                e.message
            } else {
                format!("{}; authoritative {}", e.message, holder_blockers.join("; "))
            };
            PreflightItem { name: "git lock", kind: PreflightItem::KIND_WORKSPACE_LOCKED, hint, blocked: true, fact }
        }
    }
}

async fn check_occupancy_and_advisory(
    record: &WorkspaceRecord,
    path: &Path,
    receipt: Option<&ProvisioningReceipt>,
    authoritative: &AuthoritativeFacts,
    advisory: AdvisoryProbe<'_>,
) -> (PreflightItem, Vec<AdvisoryDiagnostic>) {
    let verdict = crate::orchestration::occupancy::evaluate_authoritative_occupancy(record, receipt, authoritative);

    let scan = match advisory {
        AdvisoryProbe::Live { exclude_pids } => {
            crate::orchestration::occupancy::scan_advisory_async(path, exclude_pids).await
        }
        AdvisoryProbe::LiveWithTimeout { exclude_pids, timeout } => {
            crate::orchestration::occupancy::scan_advisory_with_timeout(path, exclude_pids, timeout).await
        }
        AdvisoryProbe::Provided(scan) => scan,
    };
    let mut diagnostics = Vec::new();
    if let Some(diag) = scan.into_diagnostic(path) {
        diagnostics.push(diag);
    }

    let item = match verdict {
        AuthoritativeVerdict::Clear => PreflightItem {
            name: "occupancy",
            kind: PreflightItem::KIND_WORKSPACE_OCCUPIED,
            hint: "release active agent bindings or retention intents, then run `torcho workspace preflight` again"
                .into(),
            blocked: false,
            fact: format!("no active agent binding or pending retention intent for workspace {}", record.workspace_id),
        },
        AuthoritativeVerdict::Blocked { kind, reasons } => PreflightItem {
            name: "occupancy",
            kind,
            hint: "wait for the bound agent to exit and release its binding or retention intent, then run `torcho workspace preflight` again"
                .to_string(),
            blocked: true,
            fact: reasons.join("; "),
        },
    };

    (item, diagnostics)
}

/// The `.git/*.lock` entry names in the checkout's shared git directory.
async fn git_lock_fact_async(path: &Path) -> Result<Vec<String>, RpcError> {
    let common = git::common_dir(path).await?;
    tokio::task::spawn_blocking(move || {
        let mut locks = Vec::new();
        let entries = std::fs::read_dir(&common).map_err(|e| {
            err(
                PreflightItem::KIND_WORKSPACE_LOCKED,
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
    .map_err(|e| {
        err(PreflightItem::KIND_WORKSPACE_LOCKED, format!("lock scan task failed: {e}"), "retry preflight".into())
    })?
}
