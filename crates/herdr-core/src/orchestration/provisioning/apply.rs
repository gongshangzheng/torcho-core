//! Transactional provisioning applicator with a LIFO `ProvisionUndoStack`.
//! Rolls back only resources newly created by this apply call on any failure,
//! leaving pre-existing satisfied entries intact and never writing metadata
//! files into the worktree root.

use crate::orchestration::provisioning::planner::{ProvisionAction, ProvisionPlan};
use crate::orchestration::provisioning::rules::{map_fs_link_error, to_managed_link_kind};
use crate::orchestration::provisioning::{KIND_COPY_CONFLICT, KIND_INVALID_SOURCE, KIND_PER_TASK_CONFLICT};
use crate::orchestration::types::{ManagedLinkKind, ProvisioningReceipt};
use crate::platform::fs_link;
use crate::rpc::RpcError;
use std::collections::BTreeMap;
use std::io::{self, Write};
use std::path::{Path, PathBuf};

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum UndoEntry {
    CreatedLink(PathBuf),
    CopiedFile(PathBuf),
    CreatedPerTaskDir(PathBuf),
    CreatedEmptyDir(PathBuf),
}

#[derive(Default, Clone, Debug)]
pub struct ProvisionUndoStack {
    entries: Vec<UndoEntry>,
}

impl ProvisionUndoStack {
    pub fn new() -> Self {
        Self { entries: Vec::new() }
    }

    pub fn push(&mut self, entry: UndoEntry) {
        self.entries.push(entry);
    }

    pub fn entries(&self) -> &[UndoEntry] {
        &self.entries
    }

    pub fn len(&self) -> usize {
        self.entries.len()
    }

    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    /// Reverses all recorded newly-created resources in LIFO order.
    /// Never uses recursive deletion; links use `remove_link_only` and
    /// directories use empty-only `remove_dir`.
    pub fn rollback(&mut self) -> Vec<String> {
        let mut errors = Vec::new();
        while let Some(entry) = self.entries.pop() {
            match entry {
                UndoEntry::CreatedLink(path) => {
                    if let Err(err) = fs_link::remove_link_only(&path) {
                        errors.push(format!("rollback link {}: {err}", path.display()));
                    }
                }
                UndoEntry::CopiedFile(path) => {
                    if let Err(err) = std::fs::remove_file(&path)
                        && err.kind() != io::ErrorKind::NotFound
                    {
                        errors.push(format!("rollback copied file {}: {err}", path.display()));
                    }
                }
                UndoEntry::CreatedPerTaskDir(path) => {
                    if let Err(err) = std::fs::remove_dir(&path)
                        && err.kind() != io::ErrorKind::NotFound
                    {
                        errors.push(format!("rollback per-task dir {}: {err}", path.display()));
                    }
                }
                UndoEntry::CreatedEmptyDir(path) => {
                    if let Err(err) = std::fs::remove_dir(&path)
                        && !matches!(err.kind(), io::ErrorKind::NotFound | io::ErrorKind::DirectoryNotEmpty)
                    {
                        errors.push(format!("rollback empty dir {}: {err}", path.display()));
                    }
                }
            }
        }
        errors
    }
}

pub fn apply_provision(plan: &ProvisionPlan, provisioned_ms: u64) -> Result<ProvisioningReceipt, RpcError> {
    let mut undo = ProvisionUndoStack::new();
    let mut actual_link_kinds: BTreeMap<String, ManagedLinkKind> = BTreeMap::new();

    for action in &plan.actions {
        if let Err(mut err) = execute_action(&plan.worktree_path, action, &mut undo, &mut actual_link_kinds) {
            let rollback_errors = undo.rollback();
            if !rollback_errors.is_empty() {
                err.message = format!("{}; rollback errors: {}", err.message, rollback_errors.join("; "));
            }
            return Err(err);
        }
    }

    let mut managed_links = plan.managed_links.clone();
    for link in &mut managed_links {
        if let Some(actual) = actual_link_kinds.get(&link.worktree_rel_path) {
            link.link_kind = *actual;
        }
    }

    Ok(ProvisioningReceipt {
        worktree_uuid: plan.worktree_uuid.clone(),
        generation: plan.generation,
        provisioned_ms,
        checkout_mode: plan.checkout.mode,
        sparse_rules: plan.checkout.sparse_rules.clone(),
        env: plan.env.clone(),
        managed_links,
        per_task_outputs: plan.per_task_outputs.clone(),
        copied_files: plan.copied_files.clone(),
        warnings: plan.warnings.clone(),
        exclusive_holder: plan.exclusive_holder.clone(),
    })
}

fn execute_action(
    worktree_path: &Path,
    action: &ProvisionAction,
    undo: &mut ProvisionUndoStack,
    actual_link_kinds: &mut BTreeMap<String, ManagedLinkKind>,
) -> Result<(), RpcError> {
    match action {
        ProvisionAction::CreatePerTaskDir { output_path, .. } => {
            if let Some(base_dir) = output_path.parent() {
                create_dirs_tracked(base_dir, undo).map_err(|e| {
                    RpcError::new(
                        KIND_PER_TASK_CONFLICT,
                        format!("cannot create per-task base directory {}: {e}", base_dir.display()),
                        "verify permissions on the per-task base directory",
                    )
                })?;
            }
            match std::fs::create_dir(output_path) {
                Ok(()) => {
                    undo.push(UndoEntry::CreatedPerTaskDir(output_path.clone()));
                    Ok(())
                }
                Err(e) if e.kind() == io::ErrorKind::AlreadyExists => Err(RpcError::new(
                    KIND_PER_TASK_CONFLICT,
                    format!("per-task output directory {} already exists", output_path.display()),
                    "use a unique run-id / partition_key",
                )),
                Err(e) => Err(RpcError::new(
                    KIND_PER_TASK_CONFLICT,
                    format!("failed to create per-task output directory {}: {e}", output_path.display()),
                    "check filesystem permissions for the per-task output root",
                )),
            }
        }
        ProvisionAction::CreateLink { worktree_rel_path, dest: _, target, is_dir, .. } => {
            let safe_dest = fs_link::ensure_parent_within(worktree_path, Path::new(worktree_rel_path))
                .map_err(map_fs_link_error)?;
            if let Some(parent) = safe_dest.parent() {
                create_dirs_tracked(parent, undo).map_err(|e| {
                    RpcError::new(
                        "fs_link_io_error",
                        format!("cannot create parent directory {} for {worktree_rel_path}: {e}", parent.display()),
                        "check worktree directory permissions",
                    )
                })?;
            }
            let link_kind = if *is_dir {
                fs_link::create_dir_link(target, &safe_dest).map_err(map_fs_link_error)?
            } else {
                fs_link::create_file_link(target, &safe_dest).map_err(map_fs_link_error)?
            };
            undo.push(UndoEntry::CreatedLink(safe_dest));
            actual_link_kinds.insert(worktree_rel_path.clone(), to_managed_link_kind(link_kind));
            Ok(())
        }
        ProvisionAction::CopyFile { worktree_rel_path, source, dest: _ } => {
            let safe_dest = fs_link::ensure_parent_within(worktree_path, Path::new(worktree_rel_path))
                .map_err(map_fs_link_error)?;
            let src_inspect = fs_link::inspect_link(source).map_err(map_fs_link_error)?;
            if !src_inspect.is_regular_file() {
                return Err(RpcError::new(
                    KIND_INVALID_SOURCE,
                    format!(
                        "copy source {} for {worktree_rel_path} must be a regular file (found {})",
                        source.display(),
                        src_inspect.kind
                    ),
                    "mode = \"copy\" only copies regular files",
                ));
            }
            let bytes = std::fs::read(source).map_err(|e| {
                RpcError::new(
                    KIND_INVALID_SOURCE,
                    format!("cannot read copy source {}: {e}", source.display()),
                    "check permissions on the copy source file",
                )
            })?;
            if let Some(parent) = safe_dest.parent() {
                create_dirs_tracked(parent, undo).map_err(|e| {
                    RpcError::new(
                        KIND_COPY_CONFLICT,
                        format!("cannot create parent directory {} for {worktree_rel_path}: {e}", parent.display()),
                        "check worktree directory permissions",
                    )
                })?;
            }
            let mut file = match std::fs::OpenOptions::new().write(true).create_new(true).open(&safe_dest) {
                Ok(file) => {
                    undo.push(UndoEntry::CopiedFile(safe_dest.clone()));
                    file
                }
                Err(e) if e.kind() == io::ErrorKind::AlreadyExists => {
                    return Err(RpcError::new(
                        KIND_COPY_CONFLICT,
                        format!("exclusive copy destination {} already exists", safe_dest.display()),
                        "remove or reconcile the existing file before retrying",
                    ));
                }
                Err(e) => {
                    return Err(RpcError::new(
                        KIND_COPY_CONFLICT,
                        format!("exclusive copy failed at {}: {e}", safe_dest.display()),
                        "check permissions on the target worktree",
                    ));
                }
            };
            file.write_all(&bytes).and_then(|()| file.flush()).map_err(|e| {
                RpcError::new(
                    KIND_COPY_CONFLICT,
                    format!("failed writing copied file {}: {e}", safe_dest.display()),
                    "check available disk space and worktree permissions",
                )
            })?;
            Ok(())
        }
    }
}

fn create_dirs_tracked(dir: &Path, undo: &mut ProvisionUndoStack) -> io::Result<()> {
    let mut missing = Vec::new();
    let mut cursor = dir;
    while !cursor.exists() {
        missing.push(cursor.to_path_buf());
        let Some(parent) = cursor.parent() else { break };
        if parent.as_os_str().is_empty() {
            break;
        }
        cursor = parent;
    }
    for segment_path in missing.into_iter().rev() {
        match std::fs::create_dir(&segment_path) {
            Ok(()) => undo.push(UndoEntry::CreatedEmptyDir(segment_path)),
            Err(e) if e.kind() == io::ErrorKind::AlreadyExists => {}
            Err(e) => return Err(e),
        }
    }
    Ok(())
}
