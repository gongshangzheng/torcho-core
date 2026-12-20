//! Path normalization, overlap detection, partition-key validation, and
//! logical root resolution for worktree provisioning.

use crate::config::HostProvisioningRoots;
use crate::orchestration::provisioning::{KIND_ABSOLUTE_PATH_FORBIDDEN, KIND_INVALID_PATH, KIND_OVERLAPPING_PATHS};
use crate::orchestration::types::ManagedLinkKind;
use crate::platform::fs_link::{FsLinkError, LinkKind};
use crate::rpc::RpcError;
use std::fmt;
use std::path::{Path, PathBuf};

const MAX_PARTITION_KEY_LEN: usize = 128;

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct NormalizedRelPath(String);

impl NormalizedRelPath {
    pub fn as_str(&self) -> &str {
        &self.0
    }

    pub fn as_path(&self) -> &Path {
        Path::new(&self.0)
    }

    pub fn overlaps(&self, other: &Self) -> bool {
        if self.0 == other.0 {
            return true;
        }
        is_rel_ancestor(&self.0, &other.0) || is_rel_ancestor(&other.0, &self.0)
    }
}

impl fmt::Display for NormalizedRelPath {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

fn is_rel_ancestor(ancestor: &str, candidate: &str) -> bool {
    candidate.strip_prefix(ancestor).is_some_and(|rest| rest.starts_with('/'))
}

pub fn is_absolute_or_unc_or_drive(raw: &str) -> bool {
    let bytes = raw.as_bytes();
    if raw.starts_with('/') || raw.starts_with('\\') {
        return true;
    }
    if bytes.len() >= 2 && bytes[0].is_ascii_alphabetic() && bytes[1] == b':' {
        return true;
    }
    Path::new(raw).is_absolute()
}

pub fn normalize_repo_rel_path(label: &str, raw: &str) -> Result<NormalizedRelPath, RpcError> {
    normalize_rel_path_with_abs_kind(label, raw, KIND_ABSOLUTE_PATH_FORBIDDEN)
}

pub(crate) fn normalize_rel_path_with_abs_kind(
    label: &str,
    raw: &str,
    absolute_kind: &'static str,
) -> Result<NormalizedRelPath, RpcError> {
    if raw.is_empty() || raw.trim().is_empty() {
        return Err(RpcError::new(
            KIND_INVALID_PATH,
            format!("{label} must be a non-empty relative path"),
            "provide a repository-relative path without leading slashes or wildcards",
        ));
    }
    if raw != raw.trim() || raw.chars().any(|c| c.is_control() || c == '\0') {
        return Err(RpcError::new(
            KIND_INVALID_PATH,
            format!("{label} {raw:?} contains leading/trailing whitespace or control characters"),
            "remove surrounding whitespace and control characters from the path",
        ));
    }
    if is_absolute_or_unc_or_drive(raw) {
        return Err(RpcError::new(
            absolute_kind,
            format!("{label} {raw:?} must be relative; absolute, drive, and UNC paths are forbidden"),
            "use a relative path paired with a logical root (shared, main_checkout, or a host override)",
        ));
    }
    if raw.contains('\\') {
        return Err(RpcError::new(
            KIND_INVALID_PATH,
            format!("{label} {raw:?} must use forward slashes '/'"),
            "replace backslashes with '/' in repository provisioning rules",
        ));
    }
    if raw.chars().any(|c| matches!(c, '*' | '?' | '[' | ']')) {
        return Err(RpcError::new(
            KIND_INVALID_PATH,
            format!("{label} {raw:?} must not contain wildcard characters (* ? [ ])"),
            "declare explicit concrete paths instead of globs",
        ));
    }

    let trimmed = raw.strip_suffix('/').unwrap_or(raw);
    if trimmed.is_empty() {
        return Err(RpcError::new(
            KIND_INVALID_PATH,
            format!("{label} {raw:?} must not be empty"),
            "provide a repository-relative path",
        ));
    }

    for segment in trimmed.split('/') {
        if segment.is_empty() || segment == "." || segment == ".." {
            return Err(RpcError::new(
                KIND_INVALID_PATH,
                format!("{label} {raw:?} contains invalid path segment {segment:?}"),
                "use normalized relative segments without '.', '..', or empty segments",
            ));
        }
        if segment.eq_ignore_ascii_case(".git") {
            return Err(RpcError::new(
                KIND_INVALID_PATH,
                format!("{label} {raw:?} must not target or traverse .git"),
                "remove .git segments from provisioning rules",
            ));
        }
    }

    Ok(NormalizedRelPath(trimmed.to_string()))
}

pub fn check_no_overlaps(entries: &[(String, NormalizedRelPath)]) -> Result<(), RpcError> {
    for (i, (label_a, path_a)) in entries.iter().enumerate() {
        for (label_b, path_b) in &entries[i + 1..] {
            if path_a.overlaps(path_b) {
                return Err(RpcError::new(
                    KIND_OVERLAPPING_PATHS,
                    format!("provisioning paths overlap: {label_a} ({path_a}) and {label_b} ({path_b})"),
                    "split mixed parent directories into disjoint child path rules",
                ));
            }
        }
    }
    Ok(())
}

pub fn validate_partition_key(raw: &str) -> Result<&str, RpcError> {
    let bytes = raw.as_bytes();
    let valid = !bytes.is_empty()
        && bytes.len() <= MAX_PARTITION_KEY_LEN
        && bytes[0].is_ascii_alphanumeric()
        && bytes[1..].iter().all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b'-'));
    if !valid {
        return Err(RpcError::new(
            KIND_INVALID_PATH,
            format!(
                "partition key {raw:?} must match ^[A-Za-z0-9][A-Za-z0-9._-]*$ (1..={MAX_PARTITION_KEY_LEN} chars)"
            ),
            "use a run-id or task identifier starting with an ASCII letter or digit",
        ));
    }
    Ok(raw)
}

pub fn validate_logical_root_name<'a>(label: &str, raw: &'a str) -> Result<&'a str, RpcError> {
    if raw.is_empty() || raw != raw.trim() {
        return Err(RpcError::new(
            KIND_INVALID_PATH,
            format!("{label} {raw:?} must be a non-empty logical root name without surrounding whitespace"),
            "use \"shared\", \"main_checkout\", or a configured [provisioning.overrides] key",
        ));
    }
    if matches!(raw, "." | "..") || raw.chars().any(|c| c.is_control() || c.is_whitespace() || matches!(c, '/' | '\\'))
    {
        return Err(RpcError::new(
            KIND_INVALID_PATH,
            format!("{label} {raw:?} is not a valid logical root name"),
            "use \"shared\", \"main_checkout\", or a configured [provisioning.overrides] key",
        ));
    }
    Ok(raw)
}

pub fn validate_env_name(raw: &str) -> Result<&str, RpcError> {
    let mut chars = raw.chars();
    let valid = chars.next().is_some_and(|first| first.is_ascii_alphabetic() || first == '_')
        && chars.all(|c| c.is_ascii_alphanumeric() || c == '_');
    if !valid {
        return Err(RpcError::new(
            KIND_INVALID_PATH,
            format!("environment variable name {raw:?} must match ^[A-Za-z_][A-Za-z0-9_]*$"),
            "choose a standard POSIX environment variable name",
        ));
    }
    Ok(raw)
}

pub fn resolve_logical_root(
    logical_root: &str,
    main_checkout: &Path,
    host_roots: &HostProvisioningRoots,
) -> Result<PathBuf, RpcError> {
    let key = validate_logical_root_name("root", logical_root)?;
    if key == "main_checkout" {
        return Ok(main_checkout.to_path_buf());
    }
    host_roots.resolve_logical_root(key).map(Path::to_path_buf)
}

pub fn physical_paths_overlap(a: &Path, b: &Path) -> bool {
    a == b || a.starts_with(b) || b.starts_with(a)
}

pub fn to_managed_link_kind(kind: LinkKind) -> ManagedLinkKind {
    match kind {
        LinkKind::Symlink => ManagedLinkKind::Symlink,
        LinkKind::Junction => ManagedLinkKind::Junction,
    }
}

pub fn map_fs_link_error(err: FsLinkError) -> RpcError {
    let hint = match &err {
        FsLinkError::CapabilityUnsupported { .. } => {
            "use env bindings, directory links, or mode = \"copy\" for files on hosts without file symlink privilege"
        }
        FsLinkError::PathEscape { .. } => {
            "remove symlink ancestors inside the worktree that point outside the worktree boundary"
        }
        FsLinkError::InvalidTarget { .. } => "verify the target asset exists with the expected file or directory type",
        FsLinkError::NotALink { .. } => "inspect the existing path in the worktree before retrying",
        FsLinkError::Io { .. } => "check filesystem permissions and target availability",
    };
    RpcError::new(err.code(), err.to_string(), hint)
}
