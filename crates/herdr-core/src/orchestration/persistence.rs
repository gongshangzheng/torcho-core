//! Ordered writes for the orchestration files: a snapshot is queued under the
//! state lock and written by the registry writer's worker, so no disk IO is
//! held against the lock that terminals need.

use crate::runtime::persistence::RegistryWriter;
use std::io;
use std::path::PathBuf;
use std::sync::Arc;

/// One orchestration file. Cloneable so a flush can be awaited after the state
/// lock is released.
#[derive(Clone)]
pub struct Writer {
    inner: Arc<RegistryWriter>,
}

impl Writer {
    pub fn new(path: PathBuf) -> io::Result<Writer> {
        Ok(Writer { inner: Arc::new(RegistryWriter::new(path)?) })
    }

    /// A writer that leaves the file in place when the produced bytes equal the
    /// bytes already on disk: an unchanged run store is not rewritten.
    pub fn new_skipping_unchanged(path: PathBuf) -> io::Result<Writer> {
        let target = path.clone();
        let inner = RegistryWriter::start_with_sync(move |bytes, sync| {
            if std::fs::read(&target).is_ok_and(|current| current == bytes) {
                return Ok(());
            }
            crate::paths::write_atomic(&target, bytes)?;
            if sync {
                crate::paths::sync_dir(target.parent())?;
            }
            Ok(())
        })?;
        Ok(Writer { inner: Arc::new(inner) })
    }

    /// Called with the state lock held: only queues.
    pub fn save(&self, bytes: Vec<u8>) -> u64 {
        self.inner.save(bytes)
    }

    /// Called with the state lock held: queues a snapshot whose serialization
    /// runs on the writer thread, keeping JSON building off the state lock.
    pub fn save_deferred(&self, produce: impl FnOnce() -> io::Result<Vec<u8>> + Send + 'static) -> u64 {
        self.inner.save_deferred(produce)
    }

    /// Called with the state lock held: queues a write that also fsyncs the parent directory.
    pub fn save_sync_dir(&self, bytes: Vec<u8>) -> u64 {
        self.inner.save_sync_dir(bytes)
    }

    pub fn submitted_version(&self) -> u64 {
        self.inner.submitted_version()
    }

    pub fn committed_version(&self) -> u64 {
        self.inner.committed_version()
    }

    pub async fn next_commit(&self, version: u64) -> io::Result<()> {
        self.inner.next_commit(version).await
    }

    pub async fn flush(&self) -> io::Result<()> {
        self.inner.flush().await
    }

    pub async fn flush_version(&self, version: u64) -> io::Result<()> {
        self.inner.flush_version(version).await
    }

    pub fn flush_blocking(&self) -> io::Result<()> {
        self.inner.flush_blocking()
    }

    pub fn flush_version_blocking(&self, version: u64) -> io::Result<()> {
        self.inner.flush_version_blocking(version)
    }
}
