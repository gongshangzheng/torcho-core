use std::path::{Path, PathBuf};
use std::sync::OnceLock;

#[allow(dead_code)]
pub const BIN: &str = env!("CARGO_BIN_EXE_herdr-core");

#[allow(dead_code)]
pub fn test_bin() -> &'static Path {
    static CACHE: OnceLock<PathBuf> = OnceLock::new();
    CACHE.get_or_init(|| prepare("HC_TEST_BIN", BIN, "dev.herdr.core.test"))
}

#[allow(dead_code)]
pub fn torcho_test_bin() -> &'static Path {
    static CACHE: OnceLock<PathBuf> = OnceLock::new();
    CACHE.get_or_init(|| prepare("HC_TEST_TORCHO", env!("CARGO_BIN_EXE_torcho"), "dev.herdr.torcho.test"))
}

fn prepare(override_var: &str, built: &str, _identifier: &str) -> PathBuf {
    let source = std::env::var_os(override_var).filter(|v| !v.is_empty()).map_or_else(|| built.into(), PathBuf::from);
    #[cfg(target_os = "macos")]
    return signed_copy(&source, _identifier, &cache_root());
    #[cfg(not(target_os = "macos"))]
    source
}

#[cfg(target_os = "macos")]
pub fn cache_root() -> PathBuf {
    cache_root_for(std::env::var_os("HC_TEST_BIN_CACHE"))
}

#[cfg(target_os = "macos")]
pub fn cache_root_for(value: Option<std::ffi::OsString>) -> PathBuf {
    value
        .filter(|value| !value.is_empty())
        .map_or_else(|| PathBuf::from(format!("/var/tmp/hc-test-bin-{}", unsafe { libc::geteuid() })), PathBuf::from)
}

// A signed debug build is about 100 MiB. 2 GiB keeps roughly 20 recent variants,
// enough for the branches and worktrees in flight, while bounding the 72.7 GiB
// accumulation observed before eviction existed.
#[cfg(target_os = "macos")]
pub const CACHE_BUDGET_BYTES: u64 = 2 * 1024 * 1024 * 1024;

// Keep a small rollback window: the newest four entries without a live lease
// survive even if they alone exceed the budget.
#[cfg(target_os = "macos")]
pub const CACHE_MIN_UNLEASED: usize = 4;

#[cfg(target_os = "macos")]
const DIGEST_HEX_LEN: usize = 32;

#[cfg(target_os = "macos")]
fn signing_identity() -> String {
    ["TORCHO_CODESIGN_IDENTITY", "TORCHO_LOCAL_SIGN_IDENTITY", "HERDR_MAC_SIGN_IDENTITY"]
        .into_iter()
        .find_map(|key| std::env::var(key).ok().filter(|name| !name.is_empty()))
        .unwrap_or_else(|| "Torcho Local Dev".into())
}

#[cfg(target_os = "macos")]
fn signing_cert(identity: &str) -> Option<String> {
    use std::process::Command;

    let identities =
        Command::new("/usr/bin/security").args(["find-identity", "-v", "-p", "codesigning"]).output().unwrap();
    let identities = String::from_utf8_lossy(&identities.stdout);
    identities.lines().find_map(|line| {
        let (index_and_hash, name) = line.trim_end().split_once(" \"")?;
        (name.strip_suffix('"')? == identity).then(|| index_and_hash.split_whitespace().last().unwrap().to_owned())
    })
}

#[cfg(target_os = "macos")]
fn digest(identifier: &str, cert: Option<&str>, data: &[u8]) -> String {
    use sha2::{Digest, Sha256};

    let hash = Sha256::new().chain_update(identifier).chain_update(cert.unwrap_or("-")).chain_update(data).finalize();
    hash[..16].iter().map(|byte| format!("{byte:02x}")).collect()
}

#[cfg(target_os = "macos")]
#[allow(dead_code)]
pub fn cache_digest(source: &Path, identifier: &str) -> String {
    let data = std::fs::read(source).unwrap();
    digest(identifier, signing_cert(&signing_identity()).as_deref(), &data)
}

#[cfg(target_os = "macos")]
fn valid_digest(name: &str) -> bool {
    name.len() == DIGEST_HEX_LEN && name.bytes().all(|byte| byte.is_ascii_hexdigit() && !byte.is_ascii_uppercase())
}

#[cfg(target_os = "macos")]
pub fn process_start(pid: u32) -> Option<(u64, u64)> {
    let mut info = unsafe { std::mem::zeroed::<libc::proc_bsdinfo>() };
    let size = std::mem::size_of::<libc::proc_bsdinfo>() as i32;
    let read = unsafe { libc::proc_pidinfo(pid as i32, libc::PROC_PIDTBSDINFO, 0, (&raw mut info).cast(), size) };
    (read == size && info.pbi_status != libc::SZOMB).then(|| (info.pbi_start_tvsec, info.pbi_start_tvusec))
}

#[cfg(target_os = "macos")]
pub fn current_process_start() -> (u64, u64) {
    process_start(std::process::id()).expect("reading the current process start time")
}

#[cfg(target_os = "macos")]
pub fn lease_path(dir: &Path, pid: u32, (start_sec, start_usec): (u64, u64)) -> PathBuf {
    dir.join(format!(".lease-{pid}-{start_sec}-{start_usec}"))
}

#[cfg(target_os = "macos")]
#[allow(dead_code)]
pub fn current_lease(dir: &Path) -> PathBuf {
    lease_path(dir, std::process::id(), current_process_start())
}

#[cfg(target_os = "macos")]
pub fn write_lease(dir: &Path, pid: u32, start: (u64, u64)) -> std::io::Result<()> {
    std::fs::write(lease_path(dir, pid, start), b"")
}

#[cfg(target_os = "macos")]
fn parse_lease(name: &str) -> Option<(u32, (u64, u64))> {
    let rest = name.strip_prefix(".lease-")?;
    let mut parts = rest.split('-');
    let pid = parts.next()?.parse().ok()?;
    let start_sec = parts.next()?.parse().ok()?;
    let start_usec = parts.next()?.parse().ok()?;
    parts.next().is_none().then_some((pid, (start_sec, start_usec)))
}

#[cfg(target_os = "macos")]
fn dir_has_live_lease(dir: &Path) -> std::io::Result<bool> {
    for entry in std::fs::read_dir(dir)? {
        let entry = entry?;
        if !entry.file_type()?.is_file() {
            continue;
        }
        let Some(lease) = entry.file_name().to_str().and_then(parse_lease) else {
            continue;
        };
        if process_start(lease.0) == Some(lease.1) {
            return Ok(true);
        }
    }
    Ok(false)
}

#[cfg(target_os = "macos")]
pub fn entry_bytes(path: &Path) -> std::io::Result<u64> {
    use std::os::unix::fs::MetadataExt;

    let meta = path.symlink_metadata()?;
    if meta.file_type().is_symlink() {
        return Ok(0);
    }
    let mut total = meta.blocks() * 512;
    if meta.is_dir() {
        for entry in std::fs::read_dir(path)? {
            total += entry_bytes(&entry?.path())?;
        }
    }
    Ok(total)
}

#[cfg(target_os = "macos")]
pub fn evict(cache_root: &Path, keep: &Path, budget: u64, min_unleased: usize) -> Option<String> {
    evict_entries(cache_root, keep, budget, min_unleased)
        .err()
        .map(|error| format!("warning: herdr test binary cache cleanup failed: {}", error.replace('\n', " ")))
}

#[cfg(target_os = "macos")]
fn evict_entries(cache_root: &Path, keep: &Path, budget: u64, min_unleased: usize) -> Result<(), String> {
    use std::collections::HashSet;
    use std::os::unix::fs::MetadataExt;

    let mut entries = Vec::new();
    for entry in std::fs::read_dir(cache_root).map_err(|error| format!("{cache_root:?}: {error}"))? {
        let entry = entry.map_err(|error| format!("{cache_root:?}: {error}"))?;
        if !entry.file_type().map_err(|error| format!("{:?}: {error}", entry.path()))?.is_dir() {
            continue;
        }
        let Some(name) = entry.file_name().to_str().map(str::to_owned) else {
            continue;
        };
        if !valid_digest(&name) {
            continue;
        }
        let path = entry.path();
        let meta = path.symlink_metadata().map_err(|error| format!("{path:?}: {error}"))?;
        if !meta.is_dir() {
            continue;
        }
        entries.push((
            path.clone(),
            meta.mtime(),
            entry_bytes(&path).map_err(|error| format!("{path:?}: {error}"))?,
            dir_has_live_lease(&path).map_err(|error| format!("{path:?}: {error}"))?,
        ));
    }

    let mut total = entries.iter().map(|entry| entry.2).sum::<u64>();
    if total < budget {
        return Ok(());
    }
    entries.sort_by(|left, right| left.1.cmp(&right.1).then_with(|| left.0.cmp(&right.0)));

    let latest_unleased: HashSet<PathBuf> = entries
        .iter()
        .rev()
        .filter(|entry| !entry.3 && entry.0 != keep)
        .take(min_unleased)
        .map(|entry| entry.0.clone())
        .collect();

    for (path, _, bytes, leased) in &entries {
        if path == keep || *leased || latest_unleased.contains(path) {
            continue;
        }
        if dir_has_live_lease(path).map_err(|error| format!("rechecking {path:?}: {error}"))? {
            continue;
        }
        std::fs::remove_dir_all(path).map_err(|error| format!("deleting {path:?}: {error}"))?;
        total = total.saturating_sub(*bytes);
        if total < budget {
            break;
        }
    }
    Ok(())
}

#[cfg(target_os = "macos")]
pub fn publish_entry(staging: &Path, dir: &Path, dest: &Path) -> PathBuf {
    match std::fs::rename(staging, dir) {
        Ok(()) => dest.to_path_buf(),
        Err(_) if dest.is_file() => {
            std::fs::remove_dir_all(staging).unwrap();
            dest.to_path_buf()
        }
        Err(error) => panic!("publishing the signed test binary: {error}"),
    }
}

#[cfg(target_os = "macos")]
pub fn signed_copy(source: &Path, identifier: &str, cache_root: &Path) -> PathBuf {
    signed_copy_with_limits(source, identifier, cache_root, CACHE_BUDGET_BYTES, CACHE_MIN_UNLEASED)
}

#[cfg(target_os = "macos")]
pub fn signed_copy_with_limits(
    source: &Path,
    identifier: &str,
    cache_root: &Path,
    budget: u64,
    min_unleased: usize,
) -> PathBuf {
    use std::os::unix::fs::{DirBuilderExt, MetadataExt, PermissionsExt};
    use std::process::Command;
    use std::sync::atomic::{AtomicU64, Ordering};

    let identity = signing_identity();
    let cert = signing_cert(&identity);
    let name = if identifier == "dev.herdr.core.test" { "herdr-core" } else { "torcho" };
    let data = std::fs::read(source).unwrap();
    let digest = digest(identifier, cert.as_deref(), &data);
    let uid = unsafe { libc::geteuid() };
    match std::fs::DirBuilder::new().mode(0o700).create(cache_root) {
        Ok(()) => (),
        Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => {
            let meta = cache_root.symlink_metadata().unwrap();
            assert!(
                meta.is_dir() && meta.uid() == uid && meta.mode() & 0o077 == 0,
                "unsafe test cache: {cache_root:?}"
            );
        }
        Err(e) => panic!("creating the test cache: {e}"),
    }
    let dir = cache_root.join(&digest);
    let dest = dir.join(name);
    if dest.is_file() {
        write_lease(&dir, std::process::id(), current_process_start()).unwrap();
        return dest;
    }
    static NEXT_STAGING: AtomicU64 = AtomicU64::new(0);
    let staging = cache_root.join(format!(
        ".tmp-{}-{}-{digest}",
        std::process::id(),
        NEXT_STAGING.fetch_add(1, Ordering::Relaxed)
    ));
    std::fs::create_dir(&staging).unwrap();
    let staged = staging.join(name);
    std::fs::write(&staged, data).unwrap();
    std::fs::set_permissions(&staged, PermissionsExt::from_mode(0o700)).unwrap();
    write_lease(&staging, std::process::id(), current_process_start()).unwrap();
    let out = Command::new("/bin/bash")
        .arg(concat!(env!("CARGO_MANIFEST_DIR"), "/../../scripts/mac-sign"))
        .arg(&staged)
        .arg(identifier)
        .current_dir(&staging)
        .env_remove("APPLE_CERTIFICATE_P12")
        .env_remove("APPLE_CERTIFICATE_PASSWORD")
        .env("TORCHO_CODESIGN_IDENTITY", &identity)
        .output()
        .unwrap();
    let signature = Command::new("/usr/bin/codesign").arg("-dvv").arg(&staged).output().unwrap();
    let info = String::from_utf8_lossy(&signature.stderr);
    let expected = cert.map_or_else(|| "Signature=adhoc".into(), |_| format!("Authority={identity}"));
    if !out.status.success() || !info.lines().any(|line| line == expected) {
        let _ = std::fs::remove_dir_all(&staging);
        panic!("test signature: {}\n{info}", String::from_utf8_lossy(&out.stderr));
    }
    let published = publish_entry(&staging, &dir, &dest);
    write_lease(published.parent().unwrap(), std::process::id(), current_process_start()).unwrap();
    if let Some(warning) = evict(cache_root, &dir, budget, min_unleased) {
        eprintln!("{warning}");
    }
    published
}
