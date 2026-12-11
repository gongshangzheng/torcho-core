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

    /// Called with the state lock held: only queues.
    pub fn save(&self, bytes: Vec<u8>) {
        self.inner.save(bytes);
    }

    pub async fn flush(&self) -> io::Result<()> {
        self.inner.flush().await
    }
}
