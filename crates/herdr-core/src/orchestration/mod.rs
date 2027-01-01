//! The orchestration layer's state: repository, workspace, run, and swarm
//! records in their own files beside the terminal registry, written through
//! the same ordered writer so no disk IO is held against the state lock.

pub mod admission;
pub mod audit;
pub mod auto_return;
pub mod automation;
pub mod authority;
pub mod barrier;
pub mod batch;
pub mod batch_finish;
pub mod chain;
pub mod collab;
pub mod config;
pub mod conversation;
pub mod core_sm;
pub mod core_store;
pub mod decision_tree;
pub mod dispatch_scope;
pub mod docs;
pub mod git;
pub mod graph;
pub mod handles;
pub mod handoff;
pub mod handoff_portable;
pub mod host_ipc;
pub mod identity;
pub mod occupancy;
pub mod persistence;
pub mod provisioning;
pub mod report;
pub mod retarget;
pub mod role_adapters;
pub mod role_config;
pub mod role_defaults;
pub mod roles;
pub mod run;
pub mod sandbox;
pub(crate) mod session_ops;
pub mod session_root;
pub mod swarm;
pub mod tspec_decision;
pub mod types;
pub mod verify_state;
pub mod verify_workitem;
pub mod verifier_assignment;
pub mod workspace;
pub mod write_scope;

use std::io;
use std::path::Path;

/// The directory every orchestration file lives in, under the session state dir.
pub const DIR: &str = "orchestration";

/// Maximum concurrent orchestration subprocesses (`git`, `lsof`, `tspec`, probes).
pub const ORCH_SUBPROCESS_LIMIT: usize = 8;

static SUBPROCESS_SEM: tokio::sync::Semaphore = tokio::sync::Semaphore::const_new(ORCH_SUBPROCESS_LIMIT);

pub(crate) async fn subprocess_permit() -> tokio::sync::SemaphorePermit<'static> {
    SUBPROCESS_SEM.acquire().await.expect("orchestration subprocess semaphore is never closed")
}

pub struct Tables {
    pub workspaces: workspace::Table,
    pub core: core_store::CoreStore,
    pub swarm: swarm::Table,
    /// Per-repository merge serialization, shared by every merge call.
    pub merge_locks: std::sync::Arc<workspace::MergeLocks>,
    /// The last value published per document name: a settled document is not
    /// rewritten, so terminal output never bumps a version.
    pub docs_published: std::collections::BTreeMap<String, serde_json::Value>,
    /// The startup reconcile runs once per boot. The guard lives here, beside the
    /// records it covers and under the state lock, so no second mutex exists next
    /// to `Core::state`.
    reconciled: bool,
    startup_error: Option<String>,
    core_error: Option<crate::rpc::RpcError>,
    files: Option<Files>,
    dir: Option<std::path::PathBuf>,
}

struct Files {
    swarm: persistence::Writer,
}

impl Default for Tables {
    /// Empty tables with no writers: only a `State` built outside `Core::start`
    /// gets this, and such a table can never persist.
    fn default() -> Tables {
        Tables {
            workspaces: Default::default(),
            core: core_store::CoreStore::empty(),
            swarm: Default::default(),
            merge_locks: std::sync::Arc::new(workspace::MergeLocks::new()),
            docs_published: Default::default(),
            reconciled: false,
            startup_error: None,
            core_error: None,
            files: None,
            dir: None,
        }
    }
}

impl Tables {
    pub fn load(state: &Path) -> io::Result<Tables> {
        let dir = state.join(DIR);
        std::fs::create_dir_all(&dir)?;
        let files = Files {
            swarm: persistence::Writer::new(dir.join(swarm::FILE))?,
        };
        let (core, core_error) = match core_store::CoreStore::load(&dir) {
            Ok(store) => match store.check_worktree_references() {
                Ok(()) => (store, None),
                Err(err) => (core_store::CoreStore::empty(), Some(err)),
            },
            Err(err) => (core_store::CoreStore::empty(), Some(err)),
        };
        let receipts_path = dir.join(workspace::RECEIPTS_FILE);
        let workspaces = match &core_error {
            None => workspace::Table::from_core_store(&core, receipts_path),
            Some(err) => workspace::Table::unreadable_with(err.message.clone(), receipts_path),
        };
        let startup_error = core_error.as_ref().map(|e| e.message.clone());
        let mut swarm = swarm::Table::load(&dir.join(swarm::FILE));
        swarm.attach_groups(&core.state().groups);
        Ok(Tables {
            workspaces,
            core,
            swarm,
            merge_locks: std::sync::Arc::new(workspace::MergeLocks::new()),
            docs_published: Default::default(),
            reconciled: false,
            startup_error,
            core_error,
            files: Some(files),
            dir: Some(dir),
        })
    }

    pub fn set_machine_id(&mut self, machine_id: &str) {
        self.workspaces.set_machine_id(machine_id);
    }

    pub fn register_repository_with_common_dir(
        &mut self,
        common: &Path,
        now_ms: u64,
    ) -> Result<crate::orchestration::types::RepoRecord, crate::rpc::RpcError> {
        self.workspaces.register_repository_with_common_dir(&mut self.core, common, now_ms)
    }

    pub fn bump_workspace_generation(&mut self, workspace_id: &str) -> Result<u64, crate::rpc::RpcError> {
        self.workspaces.bump_generation(&mut self.core, workspace_id)
    }

    pub fn commit_workspace_create(
        &mut self,
        repo: &crate::orchestration::types::RepoRecord,
        target_text: String,
        name: &str,
        branch: &str,
        common: &Path,
        now_ms: u64,
    ) -> Result<workspace::CreateOutcome, crate::rpc::RpcError> {
        workspace::commit_create(&mut self.workspaces, &mut self.core, repo, target_text, name, branch, common, now_ms)
    }

    pub fn insert_workspace(
        &mut self,
        record: crate::orchestration::types::WorkspaceRecord,
    ) -> Result<(), crate::rpc::RpcError> {
        self.workspaces.insert_workspace(&mut self.core, record)
    }

    pub fn remove_workspace(&mut self, workspace_id: &str) -> Option<crate::orchestration::types::WorkspaceRecord> {
        self.workspaces.remove_workspace(&mut self.core, workspace_id)
    }

    pub fn core_error(&self) -> Option<&crate::rpc::RpcError> {
        self.core_error.as_ref()
    }

    pub fn sync_group_boards(&mut self) {
        self.swarm.attach_groups(&self.core.state().groups);
    }

    pub fn dir(&self) -> Option<&Path> {
        self.dir.as_deref()
    }

    pub fn save_core_state(&mut self) -> Result<(), crate::rpc::RpcError> {
        if let Some(err) = &self.core_error {
            return Err(err.clone());
        }
        self.sync_group_boards();
        let Some(dir) = self.dir.clone() else {
            return Ok(());
        };
        self.core.save(&dir)
    }

    pub fn startup_error(&self) -> Option<&str> {
        self.startup_error.as_deref()
    }

    pub fn set_startup_error(&mut self, error: Option<String>) {
        self.startup_error = error;
    }

    pub fn is_reconciled(&self) -> bool {
        self.reconciled
    }

    pub fn set_reconciled(&mut self, reconciled: bool) {
        self.reconciled = reconciled;
    }

    pub fn unreadable_tables(&self) -> Vec<String> {
        let mut unreadable: Vec<String> = Vec::new();
        if self.core_error.is_none()
            && let Some(err) = &self.workspaces.unreadable
        {
            unreadable.push(err.clone());
        }
        if let Some(err) = &self.swarm.unreadable {
            unreadable.push(err.clone());
        }
        if let Some(error) = &self.core_error {
            unreadable.push(format!("core-state.json: {}", error.message));
        }
        unreadable
    }

    pub(crate) fn hydrate_runs(&mut self) -> Result<(), crate::rpc::RpcError> {
        if let Some(err) = &self.core_error {
            return Err(err.clone());
        }
        Ok(())
    }

    pub(crate) fn hydrate_run(&mut self, _run_id: &str, _attempt: u32) -> Result<(), crate::rpc::RpcError> {
        if let Some(err) = &self.core_error {
            return Err(err.clone());
        }
        Ok(())
    }

    pub fn swarm_writer(&self) -> Option<persistence::Writer> {
        self.files.as_ref().map(|files| files.swarm.clone())
    }

    /// Called with the state lock held: clones changed swarm snapshots into the
    /// ordered writer queue and persists `core-state.json` atomically.
    pub fn save_dirty(&self) {
        if self.files.is_none() {
            return;
        }
        if self.core_error.is_none()
            && let Some(dir) = &self.dir
            && let Err(e) = self.core.save(dir)
        {
            eprintln!("core: cannot persist core-state.json: {}", e.message);
        }
        self.save_swarm();
    }

    pub fn save_swarm(&self) {
        if let Some(files) = &self.files
            && self.swarm.unreadable.is_none()
            && self.swarm.take_dirty()
        {
            let snapshot = self.swarm.snapshot();
            files.swarm.save_deferred(move || serde_json::to_vec(&snapshot).map_err(io::Error::other));
        }
    }

    /// Classify every loaded run once per boot, before admission resumes. A
    /// second call in the same boot reports nothing and changes nothing.
    pub fn reconcile_runs_once(
        &mut self,
        terminals: &std::collections::BTreeMap<u32, crate::terminals::Terminal>,
        lines: &std::collections::BTreeMap<String, run::recover::Line>,
        barrier: &barrier::Barrier,
        now_ms: u64,
    ) -> Result<Option<run::recover::Report>, crate::rpc::RpcError> {
        if self.reconciled {
            return Ok(None);
        }
        if let Some(err) = &self.core_error {
            return Err(err.clone());
        }
        let facts = run::recover::Facts { terminals, workspaces: &self.workspaces, lines, now_ms };
        let report = run::recover::reconcile(&mut self.core, &facts, barrier)?;
        self.reconciled = true;
        Ok(Some(report))
    }

    pub fn reconcile_runs_on(
        &mut self,
        machine: &str,
        terminals: &std::collections::BTreeMap<u32, crate::terminals::Terminal>,
        lines: &std::collections::BTreeMap<String, run::recover::Line>,
        barrier: &barrier::Barrier,
        now_ms: u64,
    ) -> Result<run::recover::Report, crate::rpc::RpcError> {
        if let Some(err) = &self.core_error {
            return Err(err.clone());
        }
        let facts = run::recover::Facts { terminals, workspaces: &self.workspaces, lines, now_ms };
        run::recover::reconcile_machine(&mut self.core, &facts, barrier, machine)
    }

    /// The writers, cloned so their flush can be awaited without the state lock.
    pub fn writers(&self) -> Vec<persistence::Writer> {
        match &self.files {
            Some(files) => vec![files.swarm.clone()],
            None => Vec::new(),
        }
    }
}
