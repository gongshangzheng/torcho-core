//! Ordered registry persistence, without disk IO on the core state lock.
use crate::paths::{sync_dir, write_atomic};
use std::io::{self, Write};
use std::path::PathBuf;
use std::sync::{Arc, Condvar, Mutex};
use std::thread::JoinHandle;
use std::time::Duration;
use tokio::sync::watch;

const FIRST_RETRY: Duration = Duration::from_millis(100);
const MAX_RETRY: Duration = Duration::from_secs(5);

pub(crate) struct RegistryWriter {
    queue: Arc<(Mutex<Pending>, Condvar, Condvar)>,
    completed: watch::Receiver<Completion>,
    worker: Option<JoinHandle<()>>,
}

#[derive(Default)]
struct Pending {
    latest: Option<(u64, Vec<u8>, bool)>,
    submitted: u64,
    saved: u64,
    failed: Option<(u64, String)>,
    closed: bool,
}

#[derive(Default, Clone)]
struct Completion {
    saved: u64,
    failed: Option<(u64, String)>,
}

impl RegistryWriter {
    pub fn new(path: PathBuf) -> io::Result<Self> {
        Self::start_with_sync(move |bytes, do_sync| {
            write_atomic(&path, bytes)?;
            if do_sync {
                sync_dir(path.parent())?;
            }
            Ok(())
        })
    }

    #[cfg(test)]
    pub(crate) fn start(mut write: impl FnMut(&[u8]) -> io::Result<()> + Send + 'static) -> io::Result<Self> {
        Self::start_with_sync(move |bytes, _| write(bytes))
    }

    pub(crate) fn start_with_sync(
        mut write: impl FnMut(&[u8], bool) -> io::Result<()> + Send + 'static,
    ) -> io::Result<Self> {
        let queue = Arc::new((Mutex::new(Pending::default()), Condvar::new(), Condvar::new()));
        let (done, completed) = watch::channel(Completion::default());
        let work = queue.clone();
        let worker = std::thread::Builder::new().name("registry-writer".into()).spawn(move || {
            let (mutex, changed, completed_cv) = &*work;
            let mut pending = mutex.lock().unwrap();
            let mut retry = FIRST_RETRY;
            loop {
                if let Some((version, bytes, do_sync)) = pending.latest.take() {
                    drop(pending);
                    let result = write(&bytes, do_sync);
                    if let Err(e) = &result {
                        let _ = writeln!(io::stderr(), "core: cannot save terminals: {e}");
                    }
                    pending = mutex.lock().unwrap();
                    match result {
                        Ok(()) => {
                            pending.saved = version;
                            pending.failed = None;
                            done.send_replace(Completion { saved: version, failed: None });
                            completed_cv.notify_all();
                            retry = FIRST_RETRY;
                        }
                        Err(e) => {
                            let failure = (version, e.to_string());
                            pending.failed = Some(failure.clone());
                            done.send_modify(|done| done.failed = Some(failure));
                            completed_cv.notify_all();
                            if !pending.closed {
                                // A save submitted during the write already supersedes this one;
                                // preserve sync_dir if either write requested it.
                                match &mut pending.latest {
                                    Some((_, _, prev_sync)) => *prev_sync |= do_sync,
                                    None => pending.latest = Some((version, bytes, do_sync)),
                                }
                                pending = changed.wait_timeout_while(pending, retry, |p| !p.closed).unwrap().0;
                                retry = (retry * 2).min(MAX_RETRY);
                            }
                        }
                    }
                } else if pending.closed {
                    break;
                } else {
                    pending = changed.wait(pending).unwrap();
                }
            }
        })?;
        Ok(Self { queue, completed, worker: Some(worker) })
    }

    /// Called under the core lock: snapshots enter the queue in state order.
    pub fn save(&self, bytes: Vec<u8>) -> u64 {
        self.save_with(bytes, false)
    }

    /// Called under the core lock: snapshots enter the queue and fsync the parent directory.
    pub fn save_sync_dir(&self, bytes: Vec<u8>) -> u64 {
        self.save_with(bytes, true)
    }

    fn save_with(&self, bytes: Vec<u8>, sync_dir: bool) -> u64 {
        let (mutex, changed, _) = &*self.queue;
        let mut pending = mutex.lock().unwrap();
        pending.submitted += 1;
        let version = pending.submitted;
        let prev_sync = pending.latest.as_ref().is_some_and(|(_, _, s)| *s);
        pending.latest = Some((version, bytes, sync_dir || prev_sync));
        changed.notify_one();
        version
    }

    /// Wait for the current snapshot, not for unrelated future saves. Never hold the core lock.
    pub async fn flush(&self) -> io::Result<()> {
        let version = self.queue.0.lock().unwrap().submitted;
        self.flush_version(version).await
    }

    pub async fn flush_version(&self, version: u64) -> io::Result<()> {
        let mut completed = self.completed.clone();
        let result = completed
            .wait_for(|done| done.saved >= version || done.failed.as_ref().is_some_and(|(v, _)| *v >= version))
            .await
            .map_err(|_| io::Error::other("registry writer stopped"))?;
        if result.saved >= version {
            Ok(())
        } else {
            Err(io::Error::other(result.failed.as_ref().expect("failed version").1.clone()))
        }
    }

    pub fn flush_blocking(&self) -> io::Result<()> {
        let version = self.queue.0.lock().unwrap().submitted;
        self.flush_version_blocking(version)
    }

    pub fn flush_version_blocking(&self, version: u64) -> io::Result<()> {
        if version == 0 {
            return Ok(());
        }
        let (mutex, _, completed_cv) = &*self.queue;
        let mut pending = mutex.lock().unwrap();
        loop {
            if pending.saved >= version {
                return Ok(());
            }
            if let Some((v, msg)) = &pending.failed
                && *v >= version
            {
                return Err(io::Error::other(msg.clone()));
            }
            if pending.closed {
                return Err(io::Error::other("registry writer stopped"));
            }
            pending = completed_cv.wait(pending).unwrap();
        }
    }
}

impl Drop for RegistryWriter {
    fn drop(&mut self) {
        let (mutex, changed, completed_cv) = &*self.queue;
        mutex.lock().unwrap().closed = true;
        changed.notify_one();
        completed_cv.notify_all();
        if let Some(worker) = self.worker.take() {
            let _ = worker.join();
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::mpsc;
    use std::time::Duration;

    #[test]
    fn a_slow_write_keeps_only_the_newest_pending_snapshot_and_drop_flushes_it() {
        let (started, writes) = mpsc::channel();
        let (release, blocked) = mpsc::channel();
        let writer = RegistryWriter::start(move |bytes| {
            started.send(bytes.to_vec()).unwrap();
            blocked.recv_timeout(Duration::from_secs(5)).unwrap();
            Ok(())
        })
        .unwrap();
        writer.save(vec![1]);
        assert_eq!(writes.recv_timeout(Duration::from_secs(5)).unwrap(), [1]);
        writer.save(vec![2]);
        writer.save(vec![3]);
        let (finished, done) = mpsc::channel();
        let closing = std::thread::spawn(move || {
            drop(writer);
            finished.send(()).unwrap();
        });
        assert!(done.try_recv().is_err());
        release.send(()).unwrap();
        assert_eq!(writes.recv_timeout(Duration::from_secs(5)).unwrap(), [3]);
        assert!(done.try_recv().is_err());
        release.send(()).unwrap();
        done.recv_timeout(Duration::from_secs(5)).unwrap();
        closing.join().unwrap();
        assert!(writes.try_recv().is_err());
    }

    #[tokio::test]
    async fn flush_waits_for_the_atomic_replacement() {
        let root = std::env::temp_dir().join(format!("hc-writer-{}", crate::platform::random_hex()));
        std::fs::create_dir_all(&root).unwrap();
        let path = root.join("terminals.json");
        let writer = RegistryWriter::new(path.clone()).unwrap();
        writer.save(b"first".to_vec());
        writer.save(b"last".to_vec());
        writer.flush().await.unwrap();
        assert_eq!(std::fs::read(&path).unwrap(), b"last");
        assert!(!path.with_extension("tmp").exists());
        drop(writer);
        std::fs::remove_dir_all(root).unwrap();
    }

    #[tokio::test]
    async fn a_flush_does_not_wait_for_later_snapshots() {
        let (started, writes) = mpsc::channel();
        let (release, blocked) = mpsc::channel();
        let writer = RegistryWriter::start(move |bytes| {
            started.send(bytes.to_vec()).unwrap();
            blocked.recv_timeout(Duration::from_secs(5)).unwrap();
            Ok(())
        })
        .unwrap();
        writer.save(vec![1]);
        assert_eq!(writes.recv_timeout(Duration::from_secs(5)).unwrap(), [1]);
        {
            let waiting = writer.flush();
            tokio::pin!(waiting);
            assert!(tokio::time::timeout(Duration::from_millis(10), &mut waiting).await.is_err());
            writer.save(vec![2]);
            release.send(()).unwrap();
            assert_eq!(writes.recv_timeout(Duration::from_secs(5)).unwrap(), [2]);
            tokio::time::timeout(Duration::from_secs(1), &mut waiting).await.unwrap().unwrap();
        }
        release.send(()).unwrap();
        drop(writer);
    }

    #[tokio::test]
    async fn a_failed_flush_reports_the_error_and_retries_the_newest_snapshot() {
        let (started, writes) = mpsc::channel();
        let (release, blocked) = mpsc::channel();
        let writer = RegistryWriter::start(move |bytes| {
            started.send(bytes.to_vec()).unwrap();
            blocked.recv_timeout(Duration::from_secs(5)).unwrap()
        })
        .unwrap();
        writer.save(vec![1]);
        assert_eq!(writes.recv_timeout(Duration::from_secs(5)).unwrap(), [1]);
        let first = writer.flush();
        tokio::pin!(first);
        assert!(tokio::time::timeout(Duration::from_millis(10), &mut first).await.is_err());
        writer.save(vec![2]);
        writer.save(vec![3]);
        release.send(Err(io::Error::other("disk failed"))).unwrap();
        assert_eq!(first.await.unwrap_err().to_string(), "disk failed");
        assert_eq!(writes.recv_timeout(Duration::from_secs(5)).unwrap(), [3]);
        release.send(Ok(())).unwrap();
        writer.flush().await.unwrap();
    }
}
