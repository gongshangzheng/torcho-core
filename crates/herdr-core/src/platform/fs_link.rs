//! Cross-platform filesystem link creation, non-following link inspection,
//! link-only removal, and physical ancestor containment checks.

use std::fmt;
use std::io;
use std::path::{Component, Path, PathBuf};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum LinkKind {
    Symlink,
    Junction,
}

impl LinkKind {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Symlink => "symlink",
            Self::Junction => "junction",
        }
    }
}

impl fmt::Display for LinkKind {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum EntryKind {
    Missing,
    File,
    Directory,
    Link(LinkKind),
    Other,
}

impl fmt::Display for EntryKind {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Missing => f.write_str("missing"),
            Self::File => f.write_str("file"),
            Self::Directory => f.write_str("directory"),
            Self::Link(kind) => write!(f, "link({kind})"),
            Self::Other => f.write_str("other"),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LinkInspection {
    pub kind: EntryKind,
    pub target: Option<PathBuf>,
    pub resolved_target: Option<PathBuf>,
}

impl LinkInspection {
    pub fn exists(&self) -> bool {
        !matches!(self.kind, EntryKind::Missing)
    }

    pub fn is_link(&self) -> bool {
        matches!(self.kind, EntryKind::Link(_))
    }

    pub fn link_kind(&self) -> Option<LinkKind> {
        match self.kind {
            EntryKind::Link(kind) => Some(kind),
            _ => None,
        }
    }

    pub fn is_dangling_link(&self) -> bool {
        self.is_link() && self.resolved_target.is_none()
    }

    pub fn is_regular_file(&self) -> bool {
        matches!(self.kind, EntryKind::File)
    }

    pub fn is_real_dir(&self) -> bool {
        matches!(self.kind, EntryKind::Directory)
    }
}

#[derive(Debug)]
pub enum FsLinkError {
    CapabilityUnsupported { operation: &'static str, path: PathBuf, reason: String },
    InvalidTarget { path: PathBuf, reason: String },
    NotALink { path: PathBuf, found: EntryKind },
    PathEscape { path: PathBuf, boundary: Option<PathBuf>, reason: String },
    Io { operation: &'static str, path: PathBuf, source: io::Error },
}

impl FsLinkError {
    pub const fn code(&self) -> &'static str {
        match self {
            Self::CapabilityUnsupported { .. } => "link_capability_unsupported",
            Self::InvalidTarget { .. } => "invalid_link_target",
            Self::NotALink { .. } => "not_a_link",
            Self::PathEscape { .. } => "path_escape_refused",
            Self::Io { .. } => "fs_link_io_error",
        }
    }
}

impl fmt::Display for FsLinkError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::CapabilityUnsupported { operation, path, reason } => {
                write!(f, "{operation} unsupported at {}: {reason}", path.display())
            }
            Self::InvalidTarget { path, reason } => {
                write!(f, "invalid link target {}: {reason}", path.display())
            }
            Self::NotALink { path, found } => {
                write!(f, "refusing to remove non-link {} (found {found})", path.display())
            }
            Self::PathEscape { path, boundary: Some(boundary), reason } => {
                write!(f, "path {} escapes boundary {}: {reason}", path.display(), boundary.display())
            }
            Self::PathEscape { path, boundary: None, reason } => {
                write!(f, "path {} failed physical ancestor resolution: {reason}", path.display())
            }
            Self::Io { operation, path, source } => {
                write!(f, "{operation} failed at {}: {source}", path.display())
            }
        }
    }
}

impl std::error::Error for FsLinkError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Io { source, .. } => Some(source),
            _ => None,
        }
    }
}

pub fn default_dir_link_kind() -> LinkKind {
    super::os::default_dir_link_kind()
}

pub fn create_dir_link(target: &Path, link: &Path) -> Result<LinkKind, FsLinkError> {
    let meta = std::fs::metadata(target).map_err(|e| FsLinkError::InvalidTarget {
        path: target.to_path_buf(),
        reason: format!("directory link target is unavailable: {e}"),
    })?;
    if !meta.is_dir() {
        return Err(FsLinkError::InvalidTarget {
            path: target.to_path_buf(),
            reason: "directory link target is not a directory".into(),
        });
    }
    let canonical_target = std::fs::canonicalize(target).map_err(|source| FsLinkError::Io {
        operation: "create_dir_link",
        path: target.to_path_buf(),
        source,
    })?;
    let normalized_link = strip_trailing_separators(link);
    super::os::create_dir_link(&canonical_target, &normalized_link)
}

pub fn create_file_link(target: &Path, link: &Path) -> Result<LinkKind, FsLinkError> {
    let meta = std::fs::metadata(target).map_err(|e| FsLinkError::InvalidTarget {
        path: target.to_path_buf(),
        reason: format!("file link target is unavailable: {e}"),
    })?;
    if !meta.is_file() {
        return Err(FsLinkError::InvalidTarget {
            path: target.to_path_buf(),
            reason: "file link target is not a regular file".into(),
        });
    }
    let canonical_target = std::fs::canonicalize(target).map_err(|source| FsLinkError::Io {
        operation: "create_file_link",
        path: target.to_path_buf(),
        source,
    })?;
    let normalized_link = strip_trailing_separators(link);
    super::os::create_file_link(&canonical_target, &normalized_link)
}

pub fn inspect_link(path: &Path) -> Result<LinkInspection, FsLinkError> {
    let normalized = strip_trailing_separators(path);
    let kind = super::os::inspect_entry(&normalized)?;
    if matches!(kind, EntryKind::Link(_)) {
        let target = std::fs::read_link(&normalized).map_err(|source| FsLinkError::Io {
            operation: "inspect_link",
            path: normalized.clone(),
            source,
        })?;
        let resolved_target = std::fs::canonicalize(&normalized).ok();
        Ok(LinkInspection { kind, target: Some(target), resolved_target })
    } else {
        Ok(LinkInspection { kind, target: None, resolved_target: None })
    }
}

pub fn is_link_no_follow(path: &Path) -> Result<bool, FsLinkError> {
    Ok(inspect_link(path)?.is_link())
}

pub fn remove_link_only(path: &Path) -> Result<LinkKind, FsLinkError> {
    let normalized = strip_trailing_separators(path);
    let inspection = inspect_link(&normalized)?;
    match inspection.kind {
        EntryKind::Link(link_kind) => {
            super::os::remove_link_only(&normalized, link_kind)?;
            Ok(link_kind)
        }
        found => Err(FsLinkError::NotALink { path: normalized, found }),
    }
}

/// Resolves `path` to its physical path by walking its components without
/// skipping dangling link ancestors, canonicalizing the deepest existing
/// ancestor, and re-attaching non-existent trailing segments.
pub fn resolve_physical_ancestor(path: &Path) -> Result<PathBuf, FsLinkError> {
    reject_parent_dir(path, None)?;
    if path.as_os_str().is_empty() {
        return Err(FsLinkError::PathEscape {
            path: path.to_path_buf(),
            boundary: None,
            reason: "path is empty".into(),
        });
    }
    let anchored = if path.is_absolute() {
        strip_trailing_separators(path)
    } else {
        let cwd = std::env::current_dir().map_err(|source| FsLinkError::Io {
            operation: "resolve_physical_ancestor",
            path: path.to_path_buf(),
            source,
        })?;
        strip_trailing_separators(&cwd.join(path))
    };
    walk_physical(&anchored, None, path)
}

/// Verifies that `candidate` names a strict child slot inside `boundary_root`
/// and that no existing ancestor in its parent chain escapes `boundary_root`
/// or is a dangling link or non-directory. The leaf itself may be missing or
/// may be a link targeting an external directory.
pub fn ensure_parent_within(boundary_root: &Path, candidate: &Path) -> Result<PathBuf, FsLinkError> {
    let canonical_boundary = resolve_boundary_dir(boundary_root)?;
    reject_parent_dir(candidate, Some(&canonical_boundary))?;
    if candidate.as_os_str().is_empty() {
        return Err(FsLinkError::PathEscape {
            path: candidate.to_path_buf(),
            boundary: Some(canonical_boundary),
            reason: "candidate path is empty".into(),
        });
    }
    let full = if candidate.is_relative() {
        strip_trailing_separators(&canonical_boundary.join(candidate))
    } else {
        strip_trailing_separators(candidate)
    };
    let Some(leaf) = full.file_name() else {
        return Err(FsLinkError::PathEscape {
            path: candidate.to_path_buf(),
            boundary: Some(canonical_boundary),
            reason: "candidate path has no leaf segment".into(),
        });
    };
    let Some(parent) = full.parent() else {
        return Err(FsLinkError::PathEscape {
            path: candidate.to_path_buf(),
            boundary: Some(canonical_boundary),
            reason: "candidate path has no parent directory".into(),
        });
    };
    if parent.as_os_str().is_empty() {
        return Err(FsLinkError::PathEscape {
            path: candidate.to_path_buf(),
            boundary: Some(canonical_boundary),
            reason: "candidate path has no parent directory".into(),
        });
    }
    let resolved_parent = walk_within_boundary(&canonical_boundary, boundary_root, parent, candidate)?;
    if !resolved_parent.starts_with(&canonical_boundary) {
        return Err(FsLinkError::PathEscape {
            path: candidate.to_path_buf(),
            boundary: Some(canonical_boundary),
            reason: format!("parent {} resolves outside boundary", resolved_parent.display()),
        });
    }
    if let EntryKind::File | EntryKind::Other = super::os::inspect_entry(&resolved_parent)? {
        return Err(FsLinkError::PathEscape {
            path: candidate.to_path_buf(),
            boundary: Some(canonical_boundary),
            reason: format!("parent {} is not a directory", resolved_parent.display()),
        });
    }
    Ok(resolved_parent.join(leaf))
}

/// Verifies that `candidate` itself (including its leaf when present) resolves
/// physically within `boundary_root` without escaping through any link.
pub fn ensure_contained_within(boundary_root: &Path, candidate: &Path) -> Result<PathBuf, FsLinkError> {
    let canonical_boundary = resolve_boundary_dir(boundary_root)?;
    reject_parent_dir(candidate, Some(&canonical_boundary))?;
    if candidate.as_os_str().is_empty() {
        return Err(FsLinkError::PathEscape {
            path: candidate.to_path_buf(),
            boundary: Some(canonical_boundary),
            reason: "candidate path is empty".into(),
        });
    }
    let full = if candidate.is_relative() {
        strip_trailing_separators(&canonical_boundary.join(candidate))
    } else {
        strip_trailing_separators(candidate)
    };
    let resolved = walk_within_boundary(&canonical_boundary, boundary_root, &full, candidate)?;
    if !resolved.starts_with(&canonical_boundary) {
        return Err(FsLinkError::PathEscape {
            path: candidate.to_path_buf(),
            boundary: Some(canonical_boundary),
            reason: format!("resolved path {} is outside boundary", resolved.display()),
        });
    }
    Ok(resolved)
}

/// Returns true only when `target` is physically disjoint from `boundary_root`
/// (neither inside `boundary_root` nor an ancestor containing `boundary_root`).
pub fn is_outside_boundary(boundary_root: &Path, target: &Path) -> Result<bool, FsLinkError> {
    let canonical_boundary = resolve_boundary_dir(boundary_root)?;
    let canonical_target = resolve_physical_ancestor(target)?;
    Ok(!canonical_target.starts_with(&canonical_boundary) && !canonical_boundary.starts_with(&canonical_target))
}

fn resolve_boundary_dir(boundary_root: &Path) -> Result<PathBuf, FsLinkError> {
    let resolved = resolve_physical_ancestor(boundary_root)?;
    match super::os::inspect_entry(&resolved)? {
        EntryKind::Directory | EntryKind::Missing => Ok(resolved),
        other => Err(FsLinkError::PathEscape {
            path: boundary_root.to_path_buf(),
            boundary: Some(resolved),
            reason: format!("boundary root is not a directory (found {other})"),
        }),
    }
}

fn reject_parent_dir(path: &Path, boundary: Option<&Path>) -> Result<(), FsLinkError> {
    if path.components().any(|component| matches!(component, Component::ParentDir)) {
        return Err(FsLinkError::PathEscape {
            path: path.to_path_buf(),
            boundary: boundary.map(Path::to_path_buf),
            reason: "path must not contain '..'".into(),
        });
    }
    Ok(())
}

/// Strips redundant trailing separators so non-following OS probes (notably
/// POSIX `lstat`) inspect the link itself rather than traversing into it.
fn strip_trailing_separators(path: &Path) -> PathBuf {
    path.components().collect()
}

fn walk_within_boundary(
    canonical_boundary: &Path,
    raw_boundary: &Path,
    target: &Path,
    original_path: &Path,
) -> Result<PathBuf, FsLinkError> {
    let normalized_raw = strip_trailing_separators(raw_boundary);
    if let Ok(rel) = target.strip_prefix(canonical_boundary).or_else(|_| target.strip_prefix(&normalized_raw)) {
        return walk_from_base(canonical_boundary.to_path_buf(), rel, Some(canonical_boundary), original_path);
    }
    walk_physical(target, Some(canonical_boundary), original_path)
}

fn walk_physical(absolute: &Path, boundary: Option<&Path>, original_path: &Path) -> Result<PathBuf, FsLinkError> {
    let mut base = PathBuf::new();
    let mut segments = Vec::new();
    for component in absolute.components() {
        match component {
            Component::Prefix(prefix) => base.push(prefix.as_os_str()),
            Component::RootDir => base.push(component.as_os_str()),
            Component::CurDir => {}
            Component::ParentDir => {
                return Err(FsLinkError::PathEscape {
                    path: original_path.to_path_buf(),
                    boundary: boundary.map(Path::to_path_buf),
                    reason: "path must not contain '..'".into(),
                });
            }
            Component::Normal(seg) => segments.push(seg),
        }
    }
    if base.as_os_str().is_empty() {
        return Err(FsLinkError::PathEscape {
            path: original_path.to_path_buf(),
            boundary: boundary.map(Path::to_path_buf),
            reason: "path has no existing root ancestor".into(),
        });
    }
    let rel: PathBuf = segments.into_iter().collect();
    walk_from_base(base, &rel, boundary, original_path)
}

fn walk_from_base(
    mut current: PathBuf,
    relative: &Path,
    boundary: Option<&Path>,
    original_path: &Path,
) -> Result<PathBuf, FsLinkError> {
    let segments: Vec<_> = relative
        .components()
        .filter_map(|c| match c {
            Component::Normal(seg) => Some(seg),
            _ => None,
        })
        .collect();
    let mut entered_boundary = boundary.is_some_and(|b| current.starts_with(b));
    let mut diverged_to_missing = false;

    for (index, seg) in segments.iter().enumerate() {
        let is_last = index + 1 == segments.len();
        if diverged_to_missing {
            current.push(seg);
            continue;
        }
        let next = current.join(seg);
        match super::os::inspect_entry(&next)? {
            EntryKind::Missing => {
                if current.exists() {
                    current = std::fs::canonicalize(&current).map_err(|source| FsLinkError::Io {
                        operation: "resolve_physical_ancestor",
                        path: current.clone(),
                        source,
                    })?;
                    if entered_boundary && boundary.is_some_and(|b| !current.starts_with(b)) {
                        return Err(FsLinkError::PathEscape {
                            path: original_path.to_path_buf(),
                            boundary: boundary.map(Path::to_path_buf),
                            reason: format!("ancestor {} escapes boundary", current.display()),
                        });
                    }
                }
                current.push(seg);
                diverged_to_missing = true;
            }
            EntryKind::Directory => {
                current = if entered_boundary {
                    next
                } else {
                    std::fs::canonicalize(&next).map_err(|source| FsLinkError::Io {
                        operation: "resolve_physical_ancestor",
                        path: next.clone(),
                        source,
                    })?
                };
                if boundary.is_some_and(|b| current.starts_with(b)) {
                    entered_boundary = true;
                }
            }
            EntryKind::Link(_) => {
                let resolved = std::fs::canonicalize(&next).map_err(|_| FsLinkError::PathEscape {
                    path: original_path.to_path_buf(),
                    boundary: boundary.map(Path::to_path_buf),
                    reason: format!("link ancestor {} cannot be resolved", next.display()),
                })?;
                if entered_boundary && boundary.is_some_and(|b| !resolved.starts_with(b)) {
                    return Err(FsLinkError::PathEscape {
                        path: original_path.to_path_buf(),
                        boundary: boundary.map(Path::to_path_buf),
                        reason: format!("link {} resolves to {} outside boundary", next.display(), resolved.display()),
                    });
                }
                if !is_last && !resolved.is_dir() {
                    return Err(FsLinkError::PathEscape {
                        path: original_path.to_path_buf(),
                        boundary: boundary.map(Path::to_path_buf),
                        reason: format!("link ancestor {} does not resolve to a directory", next.display()),
                    });
                }
                current = resolved;
                if boundary.is_some_and(|b| current.starts_with(b)) {
                    entered_boundary = true;
                }
            }
            EntryKind::File | EntryKind::Other => {
                if !is_last {
                    return Err(FsLinkError::PathEscape {
                        path: original_path.to_path_buf(),
                        boundary: boundary.map(Path::to_path_buf),
                        reason: format!("ancestor {} is not a directory", next.display()),
                    });
                }
                current = next;
            }
        }
    }

    if !diverged_to_missing && current.exists() {
        current = std::fs::canonicalize(&current).map_err(|source| FsLinkError::Io {
            operation: "resolve_physical_ancestor",
            path: current.clone(),
            source,
        })?;
    }
    Ok(current)
}
