//! Workspace records: registered repositories and the managed worktrees under
//! the single root. Identity is `workspace_id` and `generation`, never a path.

use crate::orchestration::types::{RepoRecord, WorkspaceFile, WorkspaceRecord};
use crate::paths::read_state;
use std::collections::BTreeMap;
use std::io;
use std::path::Path;
use std::sync::atomic::{AtomicBool, Ordering};

pub const FILE: &str = "workspaces.json";

#[derive(Default)]
pub struct Table {
    pub repos: BTreeMap<String, RepoRecord>,
    pub workspaces: BTreeMap<String, WorkspaceRecord>,
    dirty: AtomicBool,
}

impl Table {
    /// A missing file is an empty table; an unreadable one is quarantined and
    /// the table starts empty, as the daemon already does for documents.
    pub fn load(path: &Path) -> io::Result<Table> {
        match read_state::<WorkspaceFile>(path) {
            Ok(file) => Ok(Table { repos: file.repos, workspaces: file.workspaces, ..Default::default() }),
            Err(e) => {
                let _ = std::fs::rename(path, path.with_extension("bad"));
                eprintln!("core: cannot load workspaces, starting empty: {e}");
                Ok(Table::default())
            }
        }
    }

    pub fn snapshot(&self) -> WorkspaceFile {
        WorkspaceFile { repos: self.repos.clone(), workspaces: self.workspaces.clone() }
    }

    /// Whether a save is due: clears the flag, so a burst writes once.
    pub fn take_dirty(&self) -> bool {
        self.dirty.swap(false, Ordering::SeqCst)
    }

    pub fn mark_dirty(&self) {
        self.dirty.store(true, Ordering::SeqCst);
    }
}
