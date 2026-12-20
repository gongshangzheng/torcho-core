//! Pure read-only provisioning planner: validates rules, checks physical
//! ancestor containment, enforces per-task isolation and main-checkout ignore
//! guards, verifies copy byte equality and shared dependency lockfiles, and
//! emits a deterministic `ProvisionPlan` with zero filesystem writes.

use crate::config::HostProvisioningRoots;
use crate::orchestration::git;
use crate::orchestration::provisioning::boundary::{
    check_per_task_output_dir, collect_physical_boundaries, collect_sibling_worktrees, validate_per_task_boundaries,
};
use crate::orchestration::provisioning::checkout::{CheckoutPlan, plan_checkout};
use crate::orchestration::provisioning::config::{DepsStrategy, PathMode, RepoProvisioningConfig};
use crate::orchestration::provisioning::deps_guard::{
    check_isolated_no_main_link_writeback, guard_env_for_worktree, verify_lockfiles_byte_for_byte,
    verify_python_shared_env,
};
use crate::orchestration::provisioning::rules::{
    NormalizedRelPath, map_fs_link_error, normalize_repo_rel_path, resolve_logical_root, to_managed_link_kind,
    validate_partition_key,
};
use crate::orchestration::provisioning::{
    KIND_COPY_CONFLICT, KIND_FORBIDDEN_PRESENT, KIND_INVALID_PATH, KIND_INVALID_SOURCE, KIND_PATH_ESCAPE,
    KIND_PER_TASK_CONFLICT, KIND_SHARED_LINK_CONFLICT, WARNING_SHARED_LINK_NOT_OS_READONLY,
};
use crate::orchestration::types::{
    CheckoutMode, ManagedLinkKind, ManagedLinkMode, ManagedLinkRecord, PerTaskOutputRecord, WorktreeHolderKey,
};
use crate::platform::fs_link::{self, EntryKind};
use crate::rpc::RpcError;
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

#[derive(Clone, Debug)]
pub struct ProvisionPlanRequest {
    pub main_checkout: PathBuf,
    pub worktree_path: PathBuf,
    pub worktree_uuid: String,
    pub generation: u64,
    pub partition_key: Option<String>,
    pub host_roots: HostProvisioningRoots,
    pub config: RepoProvisioningConfig,
    pub checkout_mode_override: Option<CheckoutMode>,
    pub write_domains: Vec<String>,
    pub sibling_worktrees: Vec<PathBuf>,
    pub existing_per_task_claims: Vec<PerTaskOutputRecord>,
    pub exclusive_holder: Option<WorktreeHolderKey>,
}

#[derive(Serialize, Deserialize, JsonSchema, Clone, Debug, PartialEq, Eq)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum ProvisionAction {
    CreatePerTaskDir {
        worktree_rel_path: String,
        logical_root: String,
        base_path: PathBuf,
        partition_key: String,
        output_path: PathBuf,
    },
    CreateLink {
        worktree_rel_path: String,
        dest: PathBuf,
        target: PathBuf,
        is_dir: bool,
        mode: ManagedLinkMode,
    },
    CopyFile {
        worktree_rel_path: String,
        source: PathBuf,
        dest: PathBuf,
    },
}

#[derive(Serialize, Deserialize, JsonSchema, Clone, Debug, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct ProvisionPlan {
    pub worktree_uuid: String,
    pub generation: u64,
    pub worktree_path: PathBuf,
    pub checkout: CheckoutPlan,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub actions: Vec<ProvisionAction>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub env: BTreeMap<String, String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub managed_links: Vec<ManagedLinkRecord>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub per_task_outputs: Vec<PerTaskOutputRecord>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub copied_files: Vec<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub warnings: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub exclusive_holder: Option<WorktreeHolderKey>,
}

pub async fn plan_provision(req: &ProvisionPlanRequest) -> Result<ProvisionPlan, RpcError> {
    req.config.validate()?;
    let checkout = plan_checkout(&req.config.checkout, req.checkout_mode_override, &req.write_domains)?;

    let canonical_main = fs_link::resolve_physical_ancestor(&req.main_checkout).map_err(map_fs_link_error)?;
    let canonical_worktree = fs_link::resolve_physical_ancestor(&req.worktree_path).map_err(map_fs_link_error)?;
    let git_common = git::common_dir(&req.main_checkout).await?;
    let mut siblings = collect_sibling_worktrees(req, &canonical_main).await?;
    if canonical_worktree != canonical_main && !siblings.contains(&canonical_worktree) {
        siblings.push(canonical_worktree.clone());
    }

    let validated_partition_key = match req.partition_key.as_deref() {
        Some(key) => Some(validate_partition_key(key)?.to_string()),
        None => None,
    };

    let (shared_sources, per_task_entries) = collect_physical_boundaries(req, &canonical_main)?;
    validate_per_task_boundaries(req, &canonical_main, &git_common, &siblings, &shared_sources, &per_task_entries)
        .await?;

    let mut actions = Vec::new();
    let mut env = guard_env_for_worktree(&canonical_worktree);
    let mut managed_links = Vec::new();
    let mut per_task_outputs = Vec::new();
    let mut copied_files = Vec::new();
    let mut warnings = Vec::new();

    for binding in &req.config.env {
        let root_path = resolve_logical_root(&binding.root, &canonical_main, &req.host_roots)?;
        if let Some(base_raw) = &binding.base {
            let partition_key = require_partition_key(validated_partition_key.as_deref(), &binding.name)?;
            let base_norm = normalize_repo_rel_path(&format!("env[{}].base", binding.name), base_raw)?;
            let canonical_base =
                fs_link::resolve_physical_ancestor(&root_path.join(base_norm.as_path())).map_err(map_fs_link_error)?;
            let output_dir = canonical_base.join(partition_key);
            let needs_create = check_per_task_output_dir(
                &output_dir,
                &req.existing_per_task_claims,
                &req.worktree_uuid,
                req.generation,
            )?;
            if needs_create {
                actions.push(ProvisionAction::CreatePerTaskDir {
                    worktree_rel_path: String::new(),
                    logical_root: binding.root.clone(),
                    base_path: canonical_base.clone(),
                    partition_key: partition_key.to_string(),
                    output_path: output_dir.clone(),
                });
            }
            per_task_outputs.push(PerTaskOutputRecord {
                worktree_rel_path: String::new(),
                logical_root: binding.root.clone(),
                base_path: canonical_base.to_string_lossy().into_owned(),
                partition_key: partition_key.to_string(),
                output_path: output_dir.to_string_lossy().into_owned(),
                worktree_uuid: req.worktree_uuid.clone(),
                generation: req.generation,
            });
            env.insert(binding.name.clone(), output_dir.to_string_lossy().into_owned());
        } else {
            let target = match &binding.source {
                Some(src_raw) => {
                    let src_norm = normalize_repo_rel_path(&format!("env[{}].source", binding.name), src_raw)?;
                    root_path.join(src_norm.as_path())
                }
                None => root_path,
            };
            let resolved = fs_link::resolve_physical_ancestor(&target).map_err(map_fs_link_error)?;
            env.insert(binding.name.clone(), resolved.to_string_lossy().into_owned());
        }
    }

    for (idx, rule) in req.config.paths.iter().enumerate() {
        let rel = normalize_repo_rel_path(&format!("paths[{idx}].path"), &rule.path)?;
        let dest = fs_link::ensure_parent_within(&req.worktree_path, rel.as_path()).map_err(map_fs_link_error)?;

        match rule.mode {
            PathMode::Forbidden => {
                let inspection = fs_link::inspect_link(&dest).map_err(map_fs_link_error)?;
                if inspection.exists() {
                    return Err(RpcError::new(
                        KIND_FORBIDDEN_PRESENT,
                        format!("forbidden path {rel} already exists in worktree ({})", inspection.kind),
                        "remove the forbidden path before provisioning this worktree",
                    ));
                }
            }
            PathMode::Shared => {
                let root_name = rule.root.as_deref().expect("validated");
                let src_raw = rule.source.as_deref().expect("validated");
                let root_path = resolve_logical_root(root_name, &canonical_main, &req.host_roots)?;
                let src_norm = normalize_repo_rel_path(&format!("paths[{idx}].source"), src_raw)?;
                let source_path = root_path.join(src_norm.as_path());
                plan_shared_link(
                    &req.worktree_path,
                    &rel,
                    &dest,
                    &source_path,
                    &mut actions,
                    &mut managed_links,
                    &mut warnings,
                )?;
            }
            PathMode::PerTask => {
                let partition_key = require_partition_key(validated_partition_key.as_deref(), rel.as_str())?;
                let root_name = rule.root.as_deref().expect("validated");
                let base_raw = rule.base.as_deref().expect("validated");
                let root_path = resolve_logical_root(root_name, &canonical_main, &req.host_roots)?;
                let base_norm = normalize_repo_rel_path(&format!("paths[{idx}].base"), base_raw)?;
                let canonical_base = fs_link::resolve_physical_ancestor(&root_path.join(base_norm.as_path()))
                    .map_err(map_fs_link_error)?;
                let output_dir = canonical_base.join(partition_key);

                let needs_dir = check_per_task_output_dir(
                    &output_dir,
                    &req.existing_per_task_claims,
                    &req.worktree_uuid,
                    req.generation,
                )?;
                if needs_dir {
                    actions.push(ProvisionAction::CreatePerTaskDir {
                        worktree_rel_path: rel.as_str().to_string(),
                        logical_root: root_name.to_string(),
                        base_path: canonical_base.clone(),
                        partition_key: partition_key.to_string(),
                        output_path: output_dir.clone(),
                    });
                }

                let inspection = fs_link::inspect_link(&dest).map_err(map_fs_link_error)?;
                let link_kind = match inspection.kind {
                    EntryKind::Missing => {
                        actions.push(ProvisionAction::CreateLink {
                            worktree_rel_path: rel.as_str().to_string(),
                            dest: dest.clone(),
                            target: output_dir.clone(),
                            is_dir: true,
                            mode: ManagedLinkMode::PerTask,
                        });
                        to_managed_link_kind(fs_link::default_dir_link_kind())
                    }
                    EntryKind::Link(kind) => {
                        if inspection.resolved_target.as_deref() == Some(output_dir.as_path()) && !needs_dir {
                            to_managed_link_kind(kind)
                        } else {
                            return Err(RpcError::new(
                                KIND_PER_TASK_CONFLICT,
                                format!("per-task path {rel} links to a different target in worktree"),
                                "remove the conflicting link or choose a fresh worktree",
                            ));
                        }
                    }
                    other => {
                        return Err(RpcError::new(
                            KIND_PER_TASK_CONFLICT,
                            format!("per-task path {rel} already exists in worktree as {other}"),
                            "remove the conflicting entry before provisioning",
                        ));
                    }
                };

                per_task_outputs.push(PerTaskOutputRecord {
                    worktree_rel_path: rel.as_str().to_string(),
                    logical_root: root_name.to_string(),
                    base_path: canonical_base.to_string_lossy().into_owned(),
                    partition_key: partition_key.to_string(),
                    output_path: output_dir.to_string_lossy().into_owned(),
                    worktree_uuid: req.worktree_uuid.clone(),
                    generation: req.generation,
                });
                managed_links.push(ManagedLinkRecord {
                    worktree_rel_path: rel.as_str().to_string(),
                    target_path: output_dir.to_string_lossy().into_owned(),
                    link_kind,
                    mode: ManagedLinkMode::PerTask,
                });
            }
            PathMode::Copy => {
                let root_name = rule.root.as_deref().expect("validated");
                let src_raw = rule.source.as_deref().expect("validated");
                let root_path = resolve_logical_root(root_name, &canonical_main, &req.host_roots)?;
                let src_norm = normalize_repo_rel_path(&format!("paths[{idx}].source"), src_raw)?;
                let source_path = root_path.join(src_norm.as_path());

                let src_inspect = fs_link::inspect_link(&source_path).map_err(map_fs_link_error)?;
                if !src_inspect.is_regular_file() {
                    return Err(RpcError::new(
                        KIND_INVALID_SOURCE,
                        format!(
                            "copy source {} for {rel} must be a regular file (found {})",
                            source_path.display(),
                            src_inspect.kind
                        ),
                        "mode = \"copy\" rejects symlinks, directories, and missing sources",
                    ));
                }

                let dest_inspect = fs_link::inspect_link(&dest).map_err(map_fs_link_error)?;
                match dest_inspect.kind {
                    EntryKind::Missing => {
                        actions.push(ProvisionAction::CopyFile {
                            worktree_rel_path: rel.as_str().to_string(),
                            source: source_path,
                            dest,
                        });
                        copied_files.push(rel.as_str().to_string());
                    }
                    EntryKind::File => {
                        let src_bytes = std::fs::read(&source_path).map_err(|e| {
                            RpcError::new(
                                KIND_INVALID_SOURCE,
                                format!("cannot read copy source {}: {e}", source_path.display()),
                                "check permissions on the copy source file",
                            )
                        })?;
                        let dst_bytes = std::fs::read(&dest).map_err(|e| {
                            RpcError::new(
                                KIND_COPY_CONFLICT,
                                format!("cannot read existing destination {}: {e}", dest.display()),
                                "inspect the existing file in the worktree",
                            )
                        })?;
                        if src_bytes != dst_bytes {
                            return Err(RpcError::new(
                                KIND_COPY_CONFLICT,
                                format!("copy target {rel} already exists with different bytes"),
                                "reconcile or remove the conflicting file before provisioning",
                            ));
                        }
                        copied_files.push(rel.as_str().to_string());
                    }
                    other => {
                        return Err(RpcError::new(
                            KIND_COPY_CONFLICT,
                            format!("copy target {rel} already exists as non-file ({other})"),
                            "remove the conflicting entry before provisioning",
                        ));
                    }
                }
            }
        }
    }

    if let Some(node) = &req.config.deps.node {
        let dep_rel = normalize_repo_rel_path("deps.node.path", &node.path)?;
        let dest = fs_link::ensure_parent_within(&req.worktree_path, dep_rel.as_path()).map_err(map_fs_link_error)?;
        match node.strategy {
            DepsStrategy::Isolated => {
                if node.forbid_main_store_link_writeback {
                    check_isolated_no_main_link_writeback(&canonical_main, &req.worktree_path, &dep_rel)?;
                }
            }
            DepsStrategy::Shared => {
                let lockfiles: Vec<NormalizedRelPath> = node
                    .lockfiles
                    .iter()
                    .map(|lf| normalize_repo_rel_path("deps.node.lockfiles", lf))
                    .collect::<Result<_, _>>()?;
                verify_lockfiles_byte_for_byte(&canonical_main, &req.worktree_path, &lockfiles)?;
                let source_dir = canonical_main.join(dep_rel.as_path());
                plan_shared_dir_only(
                    &req.worktree_path,
                    &dep_rel,
                    &dest,
                    &source_dir,
                    &mut actions,
                    &mut managed_links,
                    &mut warnings,
                )?;
            }
        }
    }

    if let Some(python) = &req.config.deps.python {
        let dep_rel = normalize_repo_rel_path("deps.python.path", &python.path)?;
        let dest = fs_link::ensure_parent_within(&req.worktree_path, dep_rel.as_path()).map_err(map_fs_link_error)?;
        match python.strategy {
            DepsStrategy::Isolated => {
                check_isolated_no_main_link_writeback(&canonical_main, &req.worktree_path, &dep_rel)?;
            }
            DepsStrategy::Shared => {
                let lockfiles: Vec<NormalizedRelPath> = python
                    .lockfiles
                    .iter()
                    .map(|lf| normalize_repo_rel_path("deps.python.lockfiles", lf))
                    .collect::<Result<_, _>>()?;
                verify_lockfiles_byte_for_byte(&canonical_main, &req.worktree_path, &lockfiles)?;
                let source_dir = canonical_main.join(dep_rel.as_path());
                verify_python_shared_env(
                    &canonical_main,
                    &req.worktree_path,
                    &source_dir,
                    python.check_editable_boundary,
                )?;
                plan_shared_dir_only(
                    &req.worktree_path,
                    &dep_rel,
                    &dest,
                    &source_dir,
                    &mut actions,
                    &mut managed_links,
                    &mut warnings,
                )?;
            }
        }
    }

    Ok(ProvisionPlan {
        worktree_uuid: req.worktree_uuid.clone(),
        generation: req.generation,
        worktree_path: canonical_worktree,
        checkout,
        actions,
        env,
        managed_links,
        per_task_outputs,
        copied_files,
        warnings,
        exclusive_holder: req.exclusive_holder.clone(),
    })
}

fn require_partition_key<'a>(key: Option<&'a str>, rule_name: &str) -> Result<&'a str, RpcError> {
    key.ok_or_else(|| {
        RpcError::new(
            KIND_INVALID_PATH,
            format!("per-task rule {rule_name:?} requires a run-id / partition_key"),
            "pass a valid partition_key matching ^[A-Za-z0-9][A-Za-z0-9._-]*$",
        )
    })
}

fn plan_shared_link(
    worktree_path: &Path,
    rel: &NormalizedRelPath,
    dest: &Path,
    source_path: &Path,
    actions: &mut Vec<ProvisionAction>,
    managed_links: &mut Vec<ManagedLinkRecord>,
    warnings: &mut Vec<String>,
) -> Result<(), RpcError> {
    let meta = std::fs::metadata(source_path).map_err(|e| {
        RpcError::new(
            KIND_INVALID_SOURCE,
            format!("shared source {} for {rel} is unavailable: {e}", source_path.display()),
            "ensure the shared source exists under the configured root before provisioning",
        )
    })?;
    let is_dir = meta.is_dir();
    if !is_dir && !meta.is_file() {
        return Err(RpcError::new(
            KIND_INVALID_SOURCE,
            format!("shared source {} for {rel} must be a directory or regular file", source_path.display()),
            "point shared rules at an existing directory or file",
        ));
    }
    let canonical_source = std::fs::canonicalize(source_path).map_err(|e| {
        RpcError::new(
            KIND_INVALID_SOURCE,
            format!("cannot canonicalize shared source {}: {e}", source_path.display()),
            "check permissions on the shared source path",
        )
    })?;
    if !fs_link::is_outside_boundary(worktree_path, &canonical_source).map_err(map_fs_link_error)? {
        return Err(RpcError::new(
            KIND_PATH_ESCAPE,
            format!(
                "shared source {} for {rel} overlaps target worktree {}",
                canonical_source.display(),
                worktree_path.display()
            ),
            "shared sources must live strictly outside the target worktree",
        ));
    }

    if !meta.permissions().readonly() {
        warnings.push(format!("{WARNING_SHARED_LINK_NOT_OS_READONLY}: {rel}"));
    }

    let inspection = fs_link::inspect_link(dest).map_err(map_fs_link_error)?;
    let link_kind = match inspection.kind {
        EntryKind::Missing => {
            actions.push(ProvisionAction::CreateLink {
                worktree_rel_path: rel.as_str().to_string(),
                dest: dest.to_path_buf(),
                target: canonical_source.clone(),
                is_dir,
                mode: ManagedLinkMode::Shared,
            });
            if is_dir { to_managed_link_kind(fs_link::default_dir_link_kind()) } else { ManagedLinkKind::Symlink }
        }
        EntryKind::Link(kind) => {
            if inspection.resolved_target.as_deref() == Some(canonical_source.as_path()) {
                to_managed_link_kind(kind)
            } else {
                return Err(RpcError::new(
                    KIND_SHARED_LINK_CONFLICT,
                    format!("shared path {rel} already links to a different target"),
                    "remove the conflicting link before provisioning",
                ));
            }
        }
        other => {
            return Err(RpcError::new(
                KIND_SHARED_LINK_CONFLICT,
                format!("shared path {rel} already exists in worktree as {other}"),
                "remove the conflicting file or directory before provisioning",
            ));
        }
    };

    managed_links.push(ManagedLinkRecord {
        worktree_rel_path: rel.as_str().to_string(),
        target_path: canonical_source.to_string_lossy().into_owned(),
        link_kind,
        mode: ManagedLinkMode::Shared,
    });
    Ok(())
}

fn plan_shared_dir_only(
    worktree_path: &Path,
    rel: &NormalizedRelPath,
    dest: &Path,
    source_dir: &Path,
    actions: &mut Vec<ProvisionAction>,
    managed_links: &mut Vec<ManagedLinkRecord>,
    warnings: &mut Vec<String>,
) -> Result<(), RpcError> {
    let meta = std::fs::metadata(source_dir).map_err(|e| {
        RpcError::new(
            KIND_INVALID_SOURCE,
            format!("shared dependency directory {} for {rel} is unavailable: {e}", source_dir.display()),
            "install dependencies in the main checkout or switch strategy to \"isolated\"",
        )
    })?;
    if !meta.is_dir() {
        return Err(RpcError::new(
            KIND_INVALID_SOURCE,
            format!("shared dependency source {} for {rel} is not a directory", source_dir.display()),
            "ensure the shared dependency path in main checkout is a directory",
        ));
    }
    plan_shared_link(worktree_path, rel, dest, source_dir, actions, managed_links, warnings)
}
