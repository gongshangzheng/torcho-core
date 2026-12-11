//! Lease records: single-writer leases bound to a live terminal. A record
//! carries only the token digest, and no run reference.

use crate::orchestration::types::{LeaseFile, LeaseRecord};
use std::collections::BTreeMap;
use std::path::Path;
use std::sync::atomic::{AtomicBool, Ordering};

pub const FILE: &str = "leases.json";

#[derive(Default)]
pub struct Table {
    pub leases: BTreeMap<String, LeaseRecord>,
    /// Why the file could not be read. Unreadable records must never be read as
    /// released, so every decision reports blocked while this is set.
    pub unreadable: Option<String>,
    dirty: AtomicBool,
}

impl Table {
    /// Never fails: an unreadable file is remembered instead, and every lease
    /// decision built on it blocks.
    pub fn load(path: &Path) -> Table {
        match std::fs::read(path) {
            Ok(bytes) => match serde_json::from_slice::<LeaseFile>(&bytes) {
                Ok(file) => Table { leases: file.leases, ..Default::default() },
                Err(e) => Table { unreadable: Some(format!("{}: {e}", path.display())), ..Default::default() },
            },
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Table::default(),
            Err(e) => Table { unreadable: Some(format!("{}: {e}", path.display())), ..Default::default() },
        }
    }

    pub fn snapshot(&self) -> LeaseFile {
        LeaseFile { leases: self.leases.clone() }
    }

    pub fn take_dirty(&self) -> bool {
        self.dirty.swap(false, Ordering::SeqCst)
    }

    pub fn mark_dirty(&self) {
        self.dirty.store(true, Ordering::SeqCst);
    }
}
