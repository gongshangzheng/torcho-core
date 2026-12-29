//! Rebuildable derived index over conversation sources.
//!
//! The index never holds authoritative bodies. Every query re-reads the
//! authoritative source (a Group's `swarm.json` Board or a Codex thread),
//! compares its snapshot version against the indexed version, and rebuilds
//! from the source when the index is missing, corrupt, stale, or from an
//! older schema. `show` always reads the source, never an index entry.

use super::{GroupMessageView, MAX_SUMMARY_CHARS, summarize};
use crate::rpc::RpcError;
use serde::{Deserialize, Serialize};
use std::path::Path;

pub const SCHEMA_VERSION: u32 = 1;
pub const KIND_INDEX_UNAVAILABLE: &str = "unavailable";

const INDEX_DIR: &str = "conversation-index";

/// One indexed message. `summary` is a bounded derivation of the source body
/// and is never returned as original text.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct IndexEntry {
    pub locator: String,
    pub ts_ms: u64,
    pub author: String,
    pub kind: String,
    pub summary: String,
    pub truncated: bool,
}

impl IndexEntry {
    pub fn from_view(message: &GroupMessageView) -> IndexEntry {
        let (summary, truncated) = summarize(&message.body);
        IndexEntry {
            locator: message.locator(),
            ts_ms: message.ts_ms,
            author: message.author.clone(),
            kind: message.kind.clone(),
            summary,
            truncated,
        }
    }
}

/// A whole derived index for one scope target at one source version.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DerivedIndex {
    pub schema: u32,
    pub scope: String,
    pub target: String,
    pub source_version: String,
    pub entries: Vec<IndexEntry>,
}

impl DerivedIndex {
    pub fn build(scope: &str, target: &str, source_version: &str, messages: &[GroupMessageView]) -> DerivedIndex {
        DerivedIndex {
            schema: SCHEMA_VERSION,
            scope: scope.to_string(),
            target: target.to_string(),
            source_version: source_version.to_string(),
            entries: messages.iter().map(IndexEntry::from_view).collect(),
        }
    }

    /// An index is usable only for the exact same scope, target, and source
    /// version at the current schema. Any mismatch means rebuild.
    pub fn matches(&self, scope: &str, target: &str, source_version: &str) -> bool {
        self.schema == SCHEMA_VERSION
            && self.scope == scope
            && self.target == target
            && self.source_version == source_version
    }

    pub fn summary_len(&self, locator: &str) -> Option<usize> {
        self.entries
            .iter()
            .find(|entry| entry.locator == locator)
            .map(|entry| entry.summary.chars().count().min(MAX_SUMMARY_CHARS))
    }
}

fn index_dir(state: &Path) -> std::path::PathBuf {
    state.join(crate::orchestration::DIR).join(INDEX_DIR)
}

fn index_path(state: &Path, scope: &str, target: &str) -> std::path::PathBuf {
    let key = crate::orchestration::identity::hex_digest(format!("{scope}:{target}").as_bytes());
    index_dir(state).join(format!("{key}.json"))
}

/// Read an index if it is present, well-formed, and matches the current
/// scope/target/source version. Missing, corrupt, older-schema, or stale
/// indexes return `None` so the caller rebuilds from the authoritative source.
pub fn load_matching(
    state: &Path,
    scope: &str,
    target: &str,
    source_version: &str,
) -> Option<DerivedIndex> {
    let bytes = std::fs::read(index_path(state, scope, target)).ok()?;
    let index: DerivedIndex = serde_json::from_slice(&bytes).ok()?;
    index.matches(scope, target, source_version).then_some(index)
}

/// Rebuild and atomically replace the derived index from authoritative
/// messages. Only the derived file is written; the caller's source is never
/// modified.
pub fn rebuild(
    state: &Path,
    scope: &str,
    target: &str,
    source_version: &str,
    messages: &[GroupMessageView],
) -> Result<DerivedIndex, RpcError> {
    let index = DerivedIndex::build(scope, target, source_version, messages);
    let dir = index_dir(state);
    crate::platform::private_dir(&dir)
        .map_err(|error| RpcError::new(KIND_INDEX_UNAVAILABLE, format!("cannot create the conversation index directory: {error}"), "check state directory permissions"))?;
    let bytes = serde_json::to_vec(&index)
        .map_err(|error| RpcError::new(KIND_INDEX_UNAVAILABLE, format!("cannot encode the conversation index: {error}"), "retry the query"))?;
    crate::paths::write_atomic(&index_path(state, scope, target), &bytes)
        .map_err(|error| RpcError::new(KIND_INDEX_UNAVAILABLE, format!("cannot write the conversation index: {error}"), "retry the query"))?;
    Ok(index)
}

/// Ensure a current index exists for the source version, rebuilding when the
/// on-disk index is missing, corrupt, older-schema, or stale. Returns the
/// derived index; failure to write the index never hides the source read
/// because the caller already holds the authoritative messages.
pub fn ensure(
    state: &Path,
    scope: &str,
    target: &str,
    source_version: &str,
    messages: &[GroupMessageView],
) -> Option<DerivedIndex> {
    if let Some(index) = load_matching(state, scope, target, source_version) {
        return Some(index);
    }
    rebuild(state, scope, target, source_version, messages).ok()
}

/// Remove a derived index file. Authoritative sources are untouched.
pub fn remove(state: &Path, scope: &str, target: &str) -> std::io::Result<()> {
    match std::fs::remove_file(index_path(state, scope, target)) {
        Ok(()) => Ok(()),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(()),
        Err(error) => Err(error),
    }
}

#[cfg(test)]
mod tests;
