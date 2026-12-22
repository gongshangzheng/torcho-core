//! The orchestration layer's state: repository, workspace, run, and swarm
//! records in their own files beside the terminal registry, written through
//! the same ordered writer so no disk IO is held against the state lock.

pub mod admission;
pub mod audit;
pub mod authority;
pub mod barrier;
pub mod batch;
pub mod batch_finish;
pub mod chain;
pub mod collab;
pub mod config;
pub mod core_sm;
pub mod core_store;
pub mod decision_tree;
pub mod dispatch_scope;
pub mod docs;
pub mod git;
pub mod graph;
pub mod handles;
pub mod handoff;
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
pub mod session_ops;
pub mod swarm;
pub mod tspec_decision;
pub mod types;
pub mod verify_state;
pub mod workspace;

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
    pub runs: run::Table,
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
    workspaces: persistence::Writer,
    swarm: persistence::Writer,
}

impl Default for Tables {
    /// Empty tables with no writers: only a `State` built outside `Core::start`
    /// gets this, and such a table can never persist.
    fn default() -> Tables {
        Tables {
            workspaces: Default::default(),
            runs: Default::default(),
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
            workspaces: persistence::Writer::new(dir.join(workspace::FILE))?,
            swarm: persistence::Writer::new(dir.join(swarm::FILE))?,
        };
        let (core, runs, core_error) = match core_store::CoreStore::load(&dir) {
            Ok(store) => match run::Table::from_executions(store.runs_by_key()) {
                Ok(table) => (store, table, None),
                Err(why) => {
                    let err = crate::rpc::RpcError::new(
                        core_store::KIND_RECOVERY_REQUIRED,
                        format!("core-state.json runs invalid: {why}"),
                        "stop startup in recovery barrier and inspect core-state.json",
                    );
                    (store, run::Table::unreadable_with(format!("core-state.json: {why}")), Some(err))
                }
            },
            Err(err) => {
                let table = run::Table::unreadable_with(err.message.clone());
                (core_store::CoreStore::empty(), table, Some(err))
            }
        };
        let startup_error = core_error.as_ref().map(|e| e.message.clone());
        Ok(Tables {
            workspaces: workspace::Table::load(&dir.join(workspace::FILE)),
            runs,
            core,
            swarm: swarm::Table::load(&dir.join(swarm::FILE)),
            merge_locks: std::sync::Arc::new(workspace::MergeLocks::new()),
            docs_published: Default::default(),
            reconciled: false,
            startup_error,
            core_error,
            files: Some(files),
            dir: Some(dir),
        })
    }

    pub fn core_error(&self) -> Option<&crate::rpc::RpcError> {
        self.core_error.as_ref()
    }

    pub fn dir(&self) -> Option<&Path> {
        self.dir.as_deref()
    }

    pub fn save_core_state(&mut self) -> Result<(), crate::rpc::RpcError> {
        if let Some(err) = &self.core_error {
            return Err(err.clone());
        }
        let Some(dir) = self.dir.clone() else {
            return Ok(());
        };
        if self.runs.unreadable.is_none() {
            if self.runs.is_dirty() {
                self.core.replace_runs(&self.runs.runs);
            } else {
                self.runs.runs = self.core.runs_by_key();
            }
        }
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
        [&self.workspaces.unreadable, &self.runs.unreadable, &self.swarm.unreadable]
            .into_iter()
            .flatten()
            .cloned()
            .collect()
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

    /// Called with the state lock held: clones changed workspace/swarm snapshots
    /// into the ordered writer queue and persists `core-state.json` atomically.
    pub fn save_dirty(&self) {
        let Some(files) = &self.files else { return };
        let serialize =
            |snapshot: serde_json::Result<Vec<u8>>| -> io::Result<Vec<u8>> { snapshot.map_err(io::Error::other) };
        if self.workspaces.unreadable.is_none() && self.workspaces.take_dirty() {
            let snapshot = self.workspaces.snapshot();
            files.workspaces.save_deferred(move || serialize(serde_json::to_vec(&snapshot)));
        }
        if self.core_error.is_none()
            && self.runs.unreadable.is_none()
            && self.runs.take_dirty()
            && let Some(dir) = &self.dir
        {
            let mut store = self.core.clone();
            store.replace_runs(&self.runs.runs);
            if let Err(e) = store.save(dir) {
                eprintln!("core: cannot persist core-state.json: {}", e.message);
            }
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
        let report = run::recover::reconcile(&mut self.runs, &facts, barrier)?;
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
        run::recover::reconcile_machine(&mut self.runs, &facts, barrier, machine)
    }

    /// The writers, cloned so their flush can be awaited without the state lock.
    pub fn writers(&self) -> Vec<persistence::Writer> {
        match &self.files {
            Some(files) => vec![files.workspaces.clone(), files.swarm.clone()],
            None => Vec::new(),
        }
    }
}
