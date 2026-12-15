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
    return signed_copy(&source, _identifier);
    #[cfg(not(target_os = "macos"))]
    source
}

#[cfg(target_os = "macos")]
fn signed_copy(source: &Path, identifier: &str) -> PathBuf {
    use sha2::{Digest, Sha256};
    use std::os::unix::fs::{DirBuilderExt, MetadataExt, PermissionsExt};
    use std::process::Command;

    let identity = ["TORCHO_CODESIGN_IDENTITY", "TORCHO_LOCAL_SIGN_IDENTITY", "HERDR_MAC_SIGN_IDENTITY"]
        .into_iter()
        .find_map(|key| std::env::var(key).ok().filter(|name| !name.is_empty()))
        .unwrap_or_else(|| "Torcho Local Dev".into());
    let identities =
        Command::new("/usr/bin/security").args(["find-identity", "-v", "-p", "codesigning"]).output().unwrap();
    let identities = String::from_utf8_lossy(&identities.stdout);
    let cert = identities.lines().find_map(|line| {
        let (index_and_hash, name) = line.trim_end().split_once(" \"")?;
        (name.strip_suffix('"')? == identity).then(|| index_and_hash.split_whitespace().last().unwrap())
    });
    let name = if identifier == "dev.herdr.core.test" { "herdr-core" } else { "torcho" };
    let data = std::fs::read(source).unwrap();
    let hash = Sha256::new().chain_update(identifier).chain_update(cert.unwrap_or("-")).chain_update(&data).finalize();
    let digest: String = hash[..16].iter().map(|b| format!("{b:02x}")).collect();
    let uid = unsafe { libc::geteuid() };
    let cache = PathBuf::from(format!("/var/tmp/hc-test-bin-{uid}"));
    match std::fs::DirBuilder::new().mode(0o700).create(&cache) {
        Ok(()) => (),
        Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => {
            let meta = cache.symlink_metadata().unwrap();
            assert!(meta.is_dir() && meta.uid() == uid && meta.mode() & 0o077 == 0, "unsafe test cache: {cache:?}");
        }
        Err(e) => panic!("creating the test cache: {e}"),
    }
    let dir = cache.join(&digest);
    let dest = dir.join(name);
    if dest.is_file() {
        return dest;
    }
    let staging = cache.join(format!(".tmp-{}-{digest}", std::process::id()));
    std::fs::create_dir(&staging).unwrap();
    let staged = staging.join(name);
    std::fs::write(&staged, data).unwrap();
    std::fs::set_permissions(&staged, PermissionsExt::from_mode(0o700)).unwrap();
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
    match std::fs::rename(&staging, &dir) {
        Ok(()) => dest,
        Err(_) if dest.is_file() => {
            std::fs::remove_dir_all(&staging).unwrap();
            dest
        }
        Err(e) => panic!("publishing the signed test binary: {e}"),
    }
}
