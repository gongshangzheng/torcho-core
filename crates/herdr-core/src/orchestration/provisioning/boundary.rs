//! Physical boundary validation for per-task output roots and shared sources:
//! prevents parent-child overlaps with main checkout root, `.git`, sibling
//! worktrees, shared sources, or other per-task roots, and verifies main
//! checkout per-task bases are untracked and git-ignored.

use crate::orchestration::git;
use crate::orchestration::provisioning::config::{DepsStrategy, PathMode};
use crate::orchestration::provisioning::planner::ProvisionPlanRequest;
use crate::orchestration::provisioning::rules::{
    map_fs_link_error, normalize_repo_rel_path, physical_paths_overlap, resolve_logical_root,
};
use crate::orchestration::provisioning::{KIND_OVERLAPPING_PATHS, KIND_PER_TASK_CONFLICT, KIND_PER_TASK_UNPROTECTED};
use crate::orchestration::types::PerTaskOutputRecord;
use crate::platform::fs_link::{self, EntryKind};
use crate::rpc::RpcError;
use std::path::{Path, PathBuf};

pub(crate) struct PerTaskEntry {
    pub label: String,
    pub worktree_rel_path: String,
    pub logical_root: String,
    pub canonical_base: PathBuf,
}

pub(crate) struct SharedSourceEntry {
    pub label: String,
    pub canonical_source: PathBuf,
}

pub(crate) async fn collect_sibling_worktrees(
    req: &ProvisionPlanRequest,
    canonical_main: &Path,
) -> Result<Vec<PathBuf>, RpcError> {
    let mut siblings = Vec::new();
    for info in git::worktree_list(&req.main_checkout).await? {
        let resolved = fs_link::resolve_physical_ancestor(&info.path).unwrap_or(info.path);
        if resolved != canonical_main && !siblings.contains(&resolved) {
            siblings.push(resolved);
        }
    }
    for extra in &req.sibling_worktrees {
        let resolved = fs_link::resolve_physical_ancestor(extra).unwrap_or_else(|_| extra.clone());
        if resolved != canonical_main && !siblings.contains(&resolved) {
            siblings.push(resolved);
        }
    }
    Ok(siblings)
}

pub(crate) fn collect_physical_boundaries(
    req: &ProvisionPlanRequest,
    canonical_main: &Path,
) -> Result<(Vec<SharedSourceEntry>, Vec<PerTaskEntry>), RpcError> {
    let mut shared_sources = Vec::new();
    let mut per_task_entries = Vec::new();

    for binding in &req.config.env {
        if let Some(base_raw) = &binding.base {
            let root_path = resolve_logical_root(&binding.root, canonical_main, &req.host_roots)?;
            let base_norm = normalize_repo_rel_path(&format!("env[{}].base", binding.name), base_raw)?;
            let canonical_base =
                fs_link::resolve_physical_ancestor(&root_path.join(base_norm.as_path())).map_err(map_fs_link_error)?;
            per_task_entries.push(PerTaskEntry {
                label: format!("env[{}]", binding.name),
                worktree_rel_path: String::new(),
                logical_root: binding.root.clone(),
                canonical_base,
            });
        } else if let Some(src_raw) = &binding.source {
            let root_path = resolve_logical_root(&binding.root, canonical_main, &req.host_roots)?;
            let src_norm = normalize_repo_rel_path(&format!("env[{}].source", binding.name), src_raw)?;
            let canonical_source =
                fs_link::resolve_physical_ancestor(&root_path.join(src_norm.as_path())).map_err(map_fs_link_error)?;
            shared_sources.push(SharedSourceEntry { label: format!("env[{}]", binding.name), canonical_source });
        }
    }

    for (idx, rule) in req.config.paths.iter().enumerate() {
        match rule.mode {
            PathMode::Shared => {
                let root_name = rule.root.as_deref().expect("validated");
                let src_raw = rule.source.as_deref().expect("validated");
                let root_path = resolve_logical_root(root_name, canonical_main, &req.host_roots)?;
                let src_norm = normalize_repo_rel_path(&format!("paths[{idx}].source"), src_raw)?;
                let canonical_source = fs_link::resolve_physical_ancestor(&root_path.join(src_norm.as_path()))
                    .map_err(map_fs_link_error)?;
                shared_sources.push(SharedSourceEntry { label: format!("paths[{idx}]"), canonical_source });
            }
            PathMode::PerTask => {
                let root_name = rule.root.as_deref().expect("validated");
                let base_raw = rule.base.as_deref().expect("validated");
                let root_path = resolve_logical_root(root_name, canonical_main, &req.host_roots)?;
                let base_norm = normalize_repo_rel_path(&format!("paths[{idx}].base"), base_raw)?;
                let canonical_base = fs_link::resolve_physical_ancestor(&root_path.join(base_norm.as_path()))
                    .map_err(map_fs_link_error)?;
                per_task_entries.push(PerTaskEntry {
                    label: format!("paths[{idx}]"),
                    worktree_rel_path: rule.path.clone(),
                    logical_root: root_name.to_string(),
                    canonical_base,
                });
            }
            PathMode::Copy | PathMode::Forbidden => {}
        }
    }

    if let Some(node) = &req.config.deps.node
        && node.strategy == DepsStrategy::Shared
    {
        let dep_rel = normalize_repo_rel_path("deps.node.path", &node.path)?;
        let canonical_source =
            fs_link::resolve_physical_ancestor(&canonical_main.join(dep_rel.as_path())).map_err(map_fs_link_error)?;
        shared_sources.push(SharedSourceEntry { label: "deps.node".to_string(), canonical_source });
    }
    if let Some(python) = &req.config.deps.python
        && python.strategy == DepsStrategy::Shared
    {
        let dep_rel = normalize_repo_rel_path("deps.python.path", &python.path)?;
        let canonical_source =
            fs_link::resolve_physical_ancestor(&canonical_main.join(dep_rel.as_path())).map_err(map_fs_link_error)?;
        shared_sources.push(SharedSourceEntry { label: "deps.python".to_string(), canonical_source });
    }

    Ok((shared_sources, per_task_entries))
}

pub(crate) async fn validate_per_task_boundaries(
    req: &ProvisionPlanRequest,
    canonical_main: &Path,
    git_common: &Path,
    siblings: &[PathBuf],
    shared_sources: &[SharedSourceEntry],
    per_task_entries: &[PerTaskEntry],
) -> Result<(), RpcError> {
    let main_dot_git = canonical_main.join(".git");

    for (i, entry) in per_task_entries.iter().enumerate() {
        let base = &entry.canonical_base;

        if base == canonical_main || canonical_main.starts_with(base) {
            return Err(RpcError::new(
                KIND_PER_TASK_UNPROTECTED,
                format!("per-task base {} ({}) overlaps main checkout root", entry.label, base.display()),
                "place per-task bases under a dedicated ignored subdirectory or shared root",
            ));
        }
        if physical_paths_overlap(base, git_common) || physical_paths_overlap(base, &main_dot_git) {
            return Err(RpcError::new(
                KIND_PER_TASK_UNPROTECTED,
                format!("per-task base {} ({}) overlaps git metadata directory", entry.label, base.display()),
                "move per-task base outside .git and the git common directory",
            ));
        }
        for sibling in siblings {
            if physical_paths_overlap(base, sibling) {
                return Err(RpcError::new(
                    KIND_OVERLAPPING_PATHS,
                    format!(
                        "per-task base {} ({}) overlaps worktree {}",
                        entry.label,
                        base.display(),
                        sibling.display()
                    ),
                    "keep per-task bases disjoint from all worktree directories",
                ));
            }
        }
        for shared in shared_sources {
            if physical_paths_overlap(base, &shared.canonical_source) {
                return Err(RpcError::new(
                    KIND_OVERLAPPING_PATHS,
                    format!(
                        "per-task base {} ({}) overlaps shared source {} ({})",
                        entry.label,
                        base.display(),
                        shared.label,
                        shared.canonical_source.display()
                    ),
                    "separate writable per-task bases from read-only shared sources",
                ));
            }
        }
        for other in &per_task_entries[i + 1..] {
            if physical_paths_overlap(base, &other.canonical_base) {
                return Err(RpcError::new(
                    KIND_OVERLAPPING_PATHS,
                    format!(
                        "per-task base {} ({}) overlaps per-task base {} ({})",
                        entry.label,
                        base.display(),
                        other.label,
                        other.canonical_base.display()
                    ),
                    "assign disjoint base directories to each per-task rule",
                ));
            }
        }

        if let Ok(rel_in_main) = base.strip_prefix(canonical_main) {
            let rel_slash = path_to_forward_slashes(rel_in_main);
            let tracked = git::ls_tracked_under(&req.main_checkout, &rel_slash).await?;
            if !tracked.is_empty() {
                return Err(RpcError::new(
                    KIND_PER_TASK_UNPROTECTED,
                    format!(
                        "main-checkout per-task base {rel_slash:?} (rule {}, root {}) contains tracked files",
                        entry.label, entry.logical_root
                    ),
                    "remove tracked files under the per-task base or move base to the host shared root",
                ));
            }
            let ignored = git::check_ignore(&req.main_checkout, format!("{rel_slash}/")).await?;
            if !ignored {
                return Err(RpcError::new(
                    KIND_PER_TASK_UNPROTECTED,
                    format!(
                        "main-checkout per-task base {rel_slash:?} (rule {}, path {:?}) is not ignored by .gitignore",
                        entry.label, entry.worktree_rel_path
                    ),
                    "add the per-task base to .gitignore or move it under TORCHO_SHARED_ROOT",
                ));
            }
        }
    }
    Ok(())
}

fn path_to_forward_slashes(path: &Path) -> String {
    path.components()
        .filter_map(|c| match c {
            std::path::Component::Normal(s) => Some(s.to_string_lossy().into_owned()),
            _ => None,
        })
        .collect::<Vec<_>>()
        .join("/")
}

pub(crate) fn check_per_task_output_dir(
    output_dir: &Path,
    claims: &[PerTaskOutputRecord],
    worktree_uuid: &str,
    generation: u64,
) -> Result<bool, RpcError> {
    let inspection = fs_link::inspect_link(output_dir).map_err(map_fs_link_error)?;
    match inspection.kind {
        EntryKind::Missing => Ok(true),
        EntryKind::Directory => {
            let canonical_out = fs_link::resolve_physical_ancestor(output_dir).map_err(map_fs_link_error)?;
            let owned = claims.iter().any(|claim| {
                let claim_path = fs_link::resolve_physical_ancestor(Path::new(&claim.output_path))
                    .unwrap_or_else(|_| PathBuf::from(&claim.output_path));
                claim_path == canonical_out && claim.worktree_uuid == worktree_uuid && claim.generation == generation
            });
            if owned {
                Ok(false)
            } else {
                Err(RpcError::new(
                    KIND_PER_TASK_CONFLICT,
                    format!(
                        "per-task output directory {} already exists and is not owned by ({worktree_uuid}, gen {generation})",
                        output_dir.display()
                    ),
                    "use a unique run-id / partition_key so parallel runs do not collide",
                ))
            }
        }
        other => Err(RpcError::new(
            KIND_PER_TASK_CONFLICT,
            format!("per-task output path {} already exists as {other}", output_dir.display()),
            "choose a unique run-id / partition_key",
        )),
    }
}
