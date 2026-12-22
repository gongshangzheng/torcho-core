#![cfg(target_os = "macos")]

mod common;

use common::binary::{
    cache_digest, cache_root_for, current_lease, entry_bytes, evict, publish_entry, signed_copy,
    signed_copy_with_limits, write_lease,
};
use std::os::unix::fs::{DirBuilderExt, PermissionsExt};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU32, Ordering};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

struct Scratch {
    root: PathBuf,
}

impl Scratch {
    fn new() -> Self {
        static NEXT: AtomicU32 = AtomicU32::new(0);
        let root = common::test_tmp().join(format!(
            "hc-binary-cache-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        let cache = root.join("cache");
        std::fs::create_dir_all(&cache).unwrap();
        std::fs::set_permissions(&cache, std::fs::Permissions::from_mode(0o700)).unwrap();
        std::fs::set_permissions(&root, std::fs::Permissions::from_mode(0o700)).unwrap();
        Self { root }
    }

    fn cache(&self) -> PathBuf {
        self.root.join("cache")
    }
}

impl Drop for Scratch {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.root);
    }
}

fn digest(index: u16) -> String {
    format!("{index:032x}")
}

#[test]
fn the_cache_override_is_used_verbatim_and_empty_values_fall_back() {
    let scratch = Scratch::new();
    let override_root = scratch.root.join("override");
    assert_eq!(
        cache_root_for(Some(override_root.clone().into_os_string())),
        override_root,
        "HC_TEST_BIN_CACHE selects the whole cache root"
    );
    let uid = unsafe { libc::geteuid() };
    let default = PathBuf::from(format!("/var/tmp/hc-test-bin-{uid}"));
    assert_eq!(cache_root_for(None), default);
    assert_eq!(cache_root_for(Some(std::ffi::OsString::new())), default);
}

fn mtime(offset: u64) -> SystemTime {
    UNIX_EPOCH + Duration::from_secs(1_600_000_000) + Duration::from_secs(offset)
}

fn set_mtime(path: &Path, time: SystemTime) {
    let times = std::fs::FileTimes::new().set_accessed(time).set_modified(time);
    std::fs::File::open(path).unwrap().set_times(times).unwrap();
}

fn entry(cache: &Path, index: u16, offset: u64, payload: &[u8]) -> PathBuf {
    let dir = cache.join(digest(index));
    std::fs::create_dir(&dir).unwrap();
    std::fs::write(dir.join("torcho"), payload).unwrap();
    set_mtime(&dir, mtime(offset));
    dir
}

fn valid_entries(cache: &Path) -> Vec<PathBuf> {
    std::fs::read_dir(cache)
        .unwrap()
        .flatten()
        .filter(|entry| entry.file_type().unwrap().is_dir())
        .map(|entry| entry.path())
        .filter(|path| {
            let name = path.file_name().unwrap().to_str().unwrap();
            name.len() == 32 && name.bytes().all(|byte| byte.is_ascii_hexdigit() && !byte.is_ascii_uppercase())
        })
        .collect()
}

#[test]
fn eviction_bounds_repeated_new_entries() {
    let scratch = Scratch::new();
    let cache = scratch.cache();
    let budget = 0;
    let keep = entry(&cache, 1, 1, b"x");
    for round in 0..5 {
        for index in 2..4 {
            entry(&cache, 100 + round * 10 + index, 10 + (round * 10) as u64 + index as u64, b"x");
        }
        evict(&cache, &keep, budget, 1);
        assert!(valid_entries(&cache).len() <= 2, "round {round}: {}", valid_entries(&cache).len());
    }
    assert!(keep.exists(), "the keep entry survives");
    assert!(!cache.join(digest(102)).exists(), "the oldest generated entry was evicted");
}

#[test]
fn held_entry_is_kept_until_its_lease_is_released() {
    let scratch = Scratch::new();
    let cache = scratch.cache();
    let held = entry(&cache, 1, 1, b"held");
    let next = entry(&cache, 2, 2, b"next");
    let newest = entry(&cache, 3, 3, b"newest");
    write_lease(&held, std::process::id(), common::binary::current_process_start()).unwrap();
    set_mtime(&held, mtime(1));

    evict(&cache, &newest, 0, 0);
    assert!(held.exists(), "the oldest entry is held by this process");
    assert!(!next.exists(), "the unleased next-oldest entry was evicted");

    std::fs::remove_file(current_lease(&held)).unwrap();
    set_mtime(&held, mtime(1));
    evict(&cache, &newest, 0, 0);
    assert!(!held.exists(), "released entry is evicted on the next pass");
}

#[test]
fn stale_and_live_leases_are_distinguished_by_pid_and_start_time() {
    let scratch = Scratch::new();
    let cache = scratch.cache();
    let stale = entry(&cache, 1, 1, b"stale");
    let live = entry(&cache, 2, 2, b"live");
    let keep = entry(&cache, 3, 3, b"keep");

    let mut child = std::process::Command::new("/bin/sleep").arg("30").spawn().unwrap();
    let pid = child.id();
    let start = common::binary::process_start(pid).expect("the child starts");
    write_lease(&stale, pid, start).unwrap();
    child.kill().unwrap();
    child.wait().unwrap();
    assert_eq!(common::binary::process_start(pid), None, "the child is no longer a live process");

    write_lease(&live, std::process::id(), common::binary::current_process_start()).unwrap();
    evict(&cache, &keep, 5_000, 0);
    assert!(!stale.exists(), "a lease for a dead process is reclaimable");
    assert!(live.exists(), "a lease with the exact live PID and start time is protected");
}

#[test]
fn a_live_pid_with_a_different_start_time_is_not_protected() {
    let scratch = Scratch::new();
    let cache = scratch.cache();
    let mismatched = entry(&cache, 1, 1, b"mismatched");
    let exact = entry(&cache, 2, 2, b"exact");
    let keep = entry(&cache, 3, 3, b"keep");

    let start = common::binary::current_process_start();
    write_lease(&mismatched, std::process::id(), (start.0.saturating_sub(1), start.1)).unwrap();
    write_lease(&exact, std::process::id(), start).unwrap();
    evict(&cache, &keep, 0, 0);
    assert!(!mismatched.exists(), "PID reuse is guarded by the start time");
    assert!(exact.exists(), "the exact identity remains protected");
}

#[test]
fn eviction_ignores_temporary_hidden_invalid_and_symlinked_names() {
    let scratch = Scratch::new();
    let cache = scratch.cache();
    let keep = entry(&cache, 1, 1, b"keep");
    let garbage = entry(&cache, 2, 2, b"garbage");
    let external = scratch.root.join("external");
    std::fs::create_dir(&external).unwrap();
    std::fs::write(external.join("precious"), b"do not delete").unwrap();

    std::fs::create_dir(cache.join(".tmp-123")).unwrap();
    std::fs::create_dir(cache.join(".hidden")).unwrap();
    std::fs::create_dir(cache.join("not-a-digest")).unwrap();
    std::fs::create_dir(cache.join(digest(0xab).to_uppercase())).unwrap();
    std::os::unix::fs::symlink(&external, cache.join(digest(4))).unwrap();

    evict(&cache, &keep, 0, 0);
    assert!(!garbage.exists(), "the only valid unleased non-keep entry is evicted");
    assert!(keep.exists(), "the keep entry survives");
    for name in [".tmp-123", ".hidden", "not-a-digest", &digest(0xab).to_uppercase()] {
        assert!(cache.join(name).exists(), "{name} is outside the eviction set");
    }
    assert!(cache.join(digest(4)).symlink_metadata().unwrap().file_type().is_symlink());
    assert!(external.join("precious").exists(), "the symlink target is untouched");
}

#[test]
fn physical_blocks_trigger_eviction_before_logical_bytes_do() {
    let scratch = Scratch::new();
    let cache = scratch.cache();
    let oldest = entry(&cache, 1, 1, b"x");
    let middle = entry(&cache, 2, 2, b"x");
    let keep = entry(&cache, 3, 3, b"x");

    let logical: u64 =
        [&oldest, &middle, &keep].into_iter().map(|path| std::fs::metadata(path.join("torcho")).unwrap().len()).sum();
    let physical: u64 = [&oldest, &middle, &keep].into_iter().map(|path| entry_bytes(path).unwrap()).sum();
    assert!(logical < 9_000, "logical bytes are {logical}");
    assert!(physical > 9_000, "physical blocks are {physical}");

    evict(&cache, &keep, 5_000, 0);
    assert!(!oldest.exists());
    assert!(!middle.exists());
    assert!(keep.exists());
    assert!(entry_bytes(&keep).unwrap() < 9_000);
}

#[test]
fn eviction_failure_returns_a_warning_and_keeps_the_target() {
    let scratch = Scratch::new();
    let cache = scratch.cache();
    let keep = entry(&cache, 1, 1, b"keep");
    write_lease(&keep, std::process::id(), common::binary::current_process_start()).unwrap();
    let unreadable = entry(&cache, 2, 2, b"blocked");
    std::fs::set_permissions(&unreadable, std::fs::Permissions::from_mode(0o000)).unwrap();

    let warning = evict(&cache, &keep, 0, 0);
    assert!(warning.is_some(), "an unreadable entry produces a cleanup warning");
    assert!(warning.unwrap().starts_with("warning: "), "the warning is one line on stderr");
    assert!(keep.exists(), "the target remains usable after a cleanup error");

    std::fs::set_permissions(&unreadable, std::fs::Permissions::from_mode(0o700)).unwrap();
}

#[test]
fn a_cleanup_failure_still_returns_the_published_target() {
    let scratch = Scratch::new();
    let source = scratch.root.join("source");
    std::fs::write(&source, b"#!/bin/sh\nexit 0\n").unwrap();
    let cache = scratch.cache();
    let unreadable = cache.join(digest(1));
    std::fs::create_dir(&unreadable).unwrap();
    std::fs::write(unreadable.join("old"), b"blocked").unwrap();
    std::fs::set_permissions(&unreadable, std::fs::Permissions::from_mode(0o000)).unwrap();

    let published = signed_copy_with_limits(&source, "dev.herdr.core.test", &cache, 0, 0);
    assert!(published.is_file(), "a cleanup error does not turn a successful publish into a test failure");
    assert!(published.starts_with(&cache), "the published target remains inside the cache");
    assert!(evict(&cache, published.parent().unwrap(), 0, 0).is_some(), "the same failure yields a warning");

    std::fs::set_permissions(&unreadable, std::fs::Permissions::from_mode(0o700)).unwrap();
}

#[test]
fn an_unsafe_cache_root_still_panics() {
    let scratch = Scratch::new();
    let source = scratch.root.join("source");
    std::fs::write(&source, b"#!/bin/sh\nexit 0\n").unwrap();
    let unsafe_cache = scratch.root.join("unsafe");
    std::fs::create_dir(&unsafe_cache).unwrap();
    std::fs::set_permissions(&unsafe_cache, std::fs::Permissions::from_mode(0o755)).unwrap();

    let panic = std::panic::catch_unwind(|| signed_copy(&source, "dev.herdr.core.test", &unsafe_cache)).unwrap_err();
    let message = panic.downcast_ref::<String>().map(String::as_str).unwrap_or_default();
    assert!(message.contains("unsafe test cache"), "{message}");
}

#[test]
fn a_hit_returns_the_existing_entry_without_replacing_it() {
    let scratch = Scratch::new();
    let source = scratch.root.join("source");
    std::fs::write(&source, b"#!/bin/sh\nexit 0\n").unwrap();
    let cache = scratch.cache();
    let digest = cache_digest(&source, "dev.herdr.core.test");
    let dir = cache.join(&digest);
    std::fs::create_dir(&dir).unwrap();
    let dest = dir.join("herdr-core");
    std::fs::write(&dest, b"sentinel-build").unwrap();
    std::fs::set_permissions(&dest, std::fs::Permissions::from_mode(0o400)).unwrap();
    let before = std::fs::metadata(&dest).unwrap().modified().unwrap();

    let hit = signed_copy(&source, "dev.herdr.core.test", &cache);
    assert_eq!(hit, dest);
    assert_eq!(std::fs::read(&dest).unwrap(), b"sentinel-build", "a hit does not re-sign or overwrite");
    assert_eq!(std::fs::metadata(&dest).unwrap().modified().unwrap(), before);
    assert!(current_lease(&dir).is_file(), "a hit records a lease for eviction");
}

#[test]
fn a_losing_rename_returns_the_winner_target() {
    let scratch = Scratch::new();
    let cache = scratch.cache();
    let dir = cache.join(digest(1));
    std::fs::create_dir(&dir).unwrap();
    let dest = dir.join("herdr-core");
    std::fs::write(&dest, b"winner").unwrap();
    let staging = cache.join(".tmp-racer");
    std::fs::create_dir(&staging).unwrap();
    std::fs::write(staging.join("herdr-core"), b"loser").unwrap();

    let published = publish_entry(&staging, &dir, &dest);
    assert_eq!(published, dest);
    assert_eq!(std::fs::read(&dest).unwrap(), b"winner");
    assert!(!staging.exists(), "the losing staging directory is removed");
}

#[test]
fn a_real_miss_signs_into_the_given_cache_and_evicts_its_neighbours() {
    let scratch = Scratch::new();
    let source = scratch.root.join("source");
    std::fs::write(&source, b"#!/bin/sh\nexit 0\n").unwrap();
    let cache = scratch.root.join("isolated-cache");
    for (index, offset) in [(1, 1), (2, 2), (3, 3)] {
        let dir = cache.join(digest(index));
        std::fs::DirBuilder::new().recursive(true).mode(0o700).create(&dir).unwrap();
        std::fs::write(dir.join("torcho"), b"old").unwrap();
        set_mtime(&dir, mtime(offset));
    }

    let published = signed_copy_with_limits(&source, "dev.herdr.core.test", &cache, 0, 0);
    assert!(published.is_file(), "the signed miss returns its published file");
    assert!(published.starts_with(&cache), "the published file stays inside the test cache");
    let entries = valid_entries(&cache);
    assert_eq!(entries, vec![published.parent().unwrap().to_path_buf()], "the miss evicted every old entry");
}
