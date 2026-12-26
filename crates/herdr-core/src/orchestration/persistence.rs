//! Ordered writes for the orchestration files: a snapshot is queued under the
//! state lock and written by the registry writer's worker, so no disk IO is
//! held against the lock that terminals need.

use crate::orchestration::types::{AUTHORITY_FILE, AuthorityFile};
use crate::rpc::RpcError;
use crate::runtime::persistence::RegistryWriter;
use std::io;
use std::path::{Path, PathBuf};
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
        let target = path;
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

/// Ordered persistence wrapper for the durable authority grant table.
#[derive(Clone)]
pub struct AuthorityPersistence {
    path: PathBuf,
    writer: Writer,
}

impl AuthorityPersistence {
    pub fn new(dir: &Path) -> io::Result<Self> {
        let path = dir.join(AUTHORITY_FILE);
        let writer = Writer::new(path.clone())?;
        Ok(AuthorityPersistence { path, writer })
    }

    pub fn path(&self) -> &Path {
        &self.path
    }

    pub fn save_deferred(&self, file: AuthorityFile) -> u64 {
        self.writer.save_deferred(move || {
            serde_json::to_vec_pretty(&file).map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))
        })
    }

    pub fn flush_blocking(&self) -> io::Result<()> {
        self.writer.flush_blocking()
    }

    pub async fn flush(&self) -> io::Result<()> {
        self.writer.flush().await
    }
}

pub fn load_authority(dir: &Path) -> Result<AuthorityFile, RpcError> {
    let path = dir.join(AUTHORITY_FILE);
    let bytes = match std::fs::read(&path) {
        Ok(bytes) => bytes,
        Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(AuthorityFile::default()),
        Err(e) => return Err(RpcError::internal(format!("cannot read {}: {e}", path.display()))),
    };
    serde_json::from_slice(&bytes).map_err(|e| {
        RpcError::new(
            "recovery_required",
            format!("authority table {} is corrupt: {e}", path.display()),
            format!("inspect {} before restarting orchestration", path.display()),
        )
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::orchestration::authority::{
        AuthorityDomain, GrantStatus, PermissionGrant, PermissionRule, PermissionTier, Principal,
    };
    use std::collections::BTreeMap;

    fn scratch(tag: &str) -> PathBuf {
        let dir = std::env::temp_dir().join(format!("hc-auth-persist-{tag}-{}", crate::platform::random_hex()));
        std::fs::create_dir_all(&dir).expect("scratch");
        dir
    }

    #[test]
    fn authority_file_round_trips_via_ordered_writer_and_fails_closed_on_corrupt_json() {
        let dir = scratch("rt");
        assert_eq!(load_authority(&dir).expect("missing file defaults"), AuthorityFile::default());

        let grant = PermissionGrant {
            grant_id: "g-1".into(),
            parent_grant_id: None,
            issuer: Principal::Human("owner".into()),
            grantee: Principal::Agent("arch-1".into()),
            domain: AuthorityDomain::ProjectAuthority,
            rules: vec![PermissionRule::new("repo:read", "*", PermissionTier::Allow)],
            expires_at_ms: Some(9_000),
            budget_limit: Some(10),
            revocation_epoch: 1,
            one_time: false,
            consumed: false,
            status: GrantStatus::Active,
            bound_params_digest: None,
            preset: Some("Architect".into()),
            source: Some("builtin".into()),
            content_digest: None,
        };
        let file = AuthorityFile {
            grants: BTreeMap::from([(grant.grant_id.clone(), grant)]),
            pending_requests: BTreeMap::new(),
            node_writers: BTreeMap::from([("node-1".into(), vec!["exec-1".into()])]),
            ..AuthorityFile::default()
        };

        let persistence = AuthorityPersistence::new(&dir).expect("writer");
        persistence.save_deferred(file.clone());
        persistence.flush_blocking().expect("flush");
        assert_eq!(load_authority(&dir).expect("load"), file);

        std::fs::write(persistence.path(), b"{broken").expect("corrupt");
        let err = load_authority(&dir).expect_err("corrupt file must fail closed");
        assert_eq!(err.kind, "recovery_required");
        std::fs::remove_dir_all(dir).expect("clean up");
    }
}
