//! The orchestration layer's state: repository, workspace, and lease records in
//! their own files beside the terminal registry, written through the same
//! ordered writer so no disk IO is held against the state lock.
//!
//! Nothing here references a run. The run side holds the reference, so a run
//! record lost with a crashed client cannot lock a workspace or hide a lease.

pub mod admission;
pub mod audit;
pub mod authority;
pub mod barrier;
pub mod chain;
pub mod collab;
pub mod core_sm;
pub mod core_store;
pub mod dispatch_scope;
pub mod docs;
pub mod git;
pub mod graph;
pub mod identity;
pub mod leases;
pub mod occupancy;
pub mod persistence;
pub mod provisioning;
pub mod report;
pub mod role_adapters;
pub mod role_config;
pub mod role_defaults;
pub mod roles;
pub mod run;
pub mod sandbox;
pub mod swarm;
pub mod types;
pub mod workspace;

#[cfg(test)]
mod tests;

use std::io;
use std::path::Path;

/// The directory every orchestration file lives in, under the session state dir.
pub const DIR: &str = "orchestration";

/// Maximum concurrent orchestration subprocesses (`git`, `lsof`, `openspec`, probes).
pub const ORCH_SUBPROCESS_LIMIT: usize = 8;

static SUBPROCESS_SEM: tokio::sync::Semaphore = tokio::sync::Semaphore::const_new(ORCH_SUBPROCESS_LIMIT);

pub(crate) async fn subprocess_permit() -> tokio::sync::SemaphorePermit<'static> {
    SUBPROCESS_SEM.acquire().await.expect("orchestration subprocess semaphore is never closed")
}

pub struct Tables {
    pub workspaces: workspace::Table,
    pub leases: leases::Table,
    pub runs: run::Table,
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
    files: Option<Files>,
}

struct Files {
    workspaces: persistence::Writer,
    leases: persistence::Writer,
    runs: persistence::Writer,
    swarm: persistence::Writer,
}

impl Default for Tables {
    /// Empty tables with no writers: only a `State` built outside `Core::start`
    /// gets this, and such a table can never persist.
    fn default() -> Tables {
        Tables {
            workspaces: Default::default(),
            leases: Default::default(),
            runs: Default::default(),
            swarm: Default::default(),
            merge_locks: std::sync::Arc::new(workspace::MergeLocks::new()),
            docs_published: Default::default(),
            reconciled: false,
            startup_error: None,
            files: None,
        }
    }
}

impl Tables {
    pub fn load(state: &Path) -> io::Result<Tables> {
        let dir = state.join(DIR);
        std::fs::create_dir_all(&dir)?;
        let files = Files {
            workspaces: persistence::Writer::new(dir.join(workspace::FILE))?,
            leases: persistence::Writer::new(dir.join(leases::FILE))?,
            runs: persistence::Writer::new_skipping_unchanged(dir.join(run::FILE))?,
            swarm: persistence::Writer::new(dir.join(swarm::FILE))?,
        };
        Ok(Tables {
            workspaces: workspace::Table::load(&dir.join(workspace::FILE)),
            leases: leases::Table::load(&dir.join(leases::FILE)),
            runs: run::Table::load_lazy(&dir.join(run::FILE)),
            swarm: swarm::Table::load(&dir.join(swarm::FILE)),
            merge_locks: std::sync::Arc::new(workspace::MergeLocks::new()),
            docs_published: Default::default(),
            reconciled: false,
            startup_error: None,
            files: Some(files),
        })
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
        [&self.workspaces.unreadable, &self.leases.unreadable, &self.runs.unreadable, &self.swarm.unreadable]
            .into_iter()
            .flatten()
            .cloned()
            .collect()
    }

    pub fn leases_writer(&self) -> Option<persistence::Writer> {
        self.files.as_ref().map(|f| f.leases.clone())
    }

    /// Parse the terminal history that startup deferred. Listing and recovery
    /// read every record, so they hydrate the whole table first.
    pub(crate) fn hydrate_runs(&mut self) -> Result<(), crate::rpc::RpcError> {
        self.runs.hydrate_all()
    }

    /// Parse one deferred record before a single-run API reads it.
    pub(crate) fn hydrate_run(&mut self, run_id: &str, attempt: u32) -> Result<(), crate::rpc::RpcError> {
        self.runs.hydrate_one(run_id, attempt)
    }

    pub fn swarm_writer(&self) -> Option<persistence::Writer> {
        self.files.as_ref().map(|files| files.swarm.clone())
    }

    /// Called with the state lock held: clones the changed snapshots into the
    /// ordered writer queue, which serializes and writes them off the lock.
    pub fn save_dirty(&self) {
        let Some(files) = &self.files else { return };
        let serialize =
            |snapshot: serde_json::Result<Vec<u8>>| -> io::Result<Vec<u8>> { snapshot.map_err(io::Error::other) };
        if self.workspaces.unreadable.is_none() && self.workspaces.take_dirty() {
            let snapshot = self.workspaces.snapshot();
            files.workspaces.save_deferred(move || serialize(serde_json::to_vec(&snapshot)));
        }
        if self.leases.unreadable.is_none() && self.leases.take_dirty() {
            let snapshot = self.leases.snapshot();
            files.leases.save_deferred(move || serialize(serde_json::to_vec(&snapshot)));
        }
        if self.runs.unreadable.is_none() && self.runs.take_dirty() {
            let snapshot = self.runs.file_snapshot();
            files.runs.save_deferred(move || snapshot.to_bytes());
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
        store: &leases::Store,
        now_ms: u64,
    ) -> Result<Option<run::recover::Report>, crate::rpc::RpcError> {
        if self.reconciled {
            return Ok(None);
        }
        let facts = run::recover::Facts { terminals, workspaces: &self.workspaces, lines, now_ms };
        let report = run::recover::reconcile(&mut self.runs, &mut self.leases, &facts, store)?;
        self.reconciled = true;
        Ok(Some(report))
    }

    /// Re-classify one machine's runs when its line settles. No guard: a line
    /// settles rarely, and the pass is idempotent.
    pub fn reconcile_runs_on(
        &mut self,
        machine: &str,
        terminals: &std::collections::BTreeMap<u32, crate::terminals::Terminal>,
        lines: &std::collections::BTreeMap<String, run::recover::Line>,
        store: &leases::Store,
        now_ms: u64,
    ) -> Result<run::recover::Report, crate::rpc::RpcError> {
        let facts = run::recover::Facts { terminals, workspaces: &self.workspaces, lines, now_ms };
        run::recover::reconcile_machine(&mut self.runs, &mut self.leases, &facts, store, machine)
    }

    /// The writers, cloned so their flush can be awaited without the state lock.
    pub fn writers(&self) -> Vec<persistence::Writer> {
        match &self.files {
            Some(files) => {
                vec![files.workspaces.clone(), files.leases.clone(), files.runs.clone(), files.swarm.clone()]
            }
            None => Vec::new(),
        }
    }
}
