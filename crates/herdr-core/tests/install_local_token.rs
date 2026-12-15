#![cfg(unix)]

use std::fs;
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::process::{Command, Output};
use std::sync::atomic::{AtomicU32, Ordering};

static NEXT: AtomicU32 = AtomicU32::new(0);

struct Scratch {
    root: PathBuf,
}

impl Scratch {
    fn new(label: &str) -> Self {
        let base = std::env::var_os("HC_TEST_TMPDIR").map_or_else(|| PathBuf::from("/var/tmp"), PathBuf::from);
        let root = base.join(format!(
            "hc-install-token-{}-{}-{label}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        let _ = fs::remove_dir_all(&root);
        fs::create_dir_all(&root).unwrap();
        Scratch { root }
    }

    fn home(&self) -> PathBuf {
        self.root.join("home")
    }

    fn repo(&self) -> PathBuf {
        Path::new(env!("CARGO_MANIFEST_DIR")).join("../..")
    }

    fn command(&self, script: &str) -> Command {
        let mut cmd = Command::new("sh");
        cmd.arg(script)
            .current_dir(&self.root)
            .env_clear()
            .env("PATH", std::env::var_os("PATH").unwrap_or_else(|| "/usr/bin:/bin".into()))
            .env("HOME", self.home())
            .env("XDG_CONFIG_HOME", self.home().join(".config"));
        cmd
    }

    fn prepare(&self) -> Output {
        self.command("-c")
            .args([
                ". \"$1/scripts/install-local.sh\"; prepare_coordinator_token",
                "prepare-token",
                &self.repo().display().to_string(),
            ])
            .output()
            .unwrap()
    }
}

impl Drop for Scratch {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.root);
    }
}

fn mode(path: &Path) -> u32 {
    fs::metadata(path).unwrap().permissions().mode() & 0o777
}

#[test]
fn fresh_run_generates_mode_0600_token_in_mode_0700_directory() {
    let s = Scratch::new("fresh");
    let out = s.prepare();
    assert!(out.status.success(), "{}", String::from_utf8_lossy(&out.stderr));
    let dir = s.home().join(".config/torcho");
    let token = dir.join("coordinator.token");
    assert_eq!(mode(&dir), 0o700);
    assert_eq!(mode(&token), 0o600);
    let contents = fs::read_to_string(&token).unwrap();
    assert!(contents.ends_with('\n'), "generated token ends with a newline");
    assert_eq!(contents.len(), 65);
    let body = contents.trim_end_matches('\n');
    assert!(body.len() == 64 && body.bytes().all(|b| b.is_ascii_hexdigit()), "64 hexadecimal characters");
}

#[test]
fn second_run_leaves_token_bytes_unchanged() {
    let s = Scratch::new("idempotent");
    assert!(s.prepare().status.success());
    let token = s.home().join(".config/torcho/coordinator.token");
    let first = fs::read(&token).unwrap();
    let out = s.prepare();
    assert!(out.status.success(), "{}", String::from_utf8_lossy(&out.stderr));
    assert_eq!(fs::read(&token).unwrap(), first);
    assert_eq!(mode(&token), 0o600);
}

#[test]
fn old_mode_0600_token_migrates_to_new_path() {
    let s = Scratch::new("migrate");
    let old = s.home().join(".config/herdr-core/coordinator.token");
    fs::create_dir_all(old.parent().unwrap()).unwrap();
    let original = format!("{}\n", "ab".repeat(32));
    fs::write(&old, &original).unwrap();
    fs::set_permissions(&old, fs::Permissions::from_mode(0o600)).unwrap();
    let out = s.prepare();
    assert!(out.status.success(), "{}", String::from_utf8_lossy(&out.stderr));
    let new = s.home().join(".config/torcho/coordinator.token");
    assert_eq!(fs::read_to_string(&new).unwrap(), original);
    assert_eq!(mode(&new), 0o600);
    assert_eq!(mode(&s.home().join(".config/torcho")), 0o700);
    assert!(!old.exists(), "old token moved away");
}

#[test]
fn old_mode_0644_token_is_refused_and_left_in_place() {
    let s = Scratch::new("refuse");
    let old = s.home().join(".config/herdr-core/coordinator.token");
    fs::create_dir_all(old.parent().unwrap()).unwrap();
    fs::write(&old, format!("{}\n", "cd".repeat(32))).unwrap();
    fs::set_permissions(&old, fs::Permissions::from_mode(0o644)).unwrap();
    let out = s.prepare();
    assert!(!out.status.success(), "loose old token must fail");
    assert!(String::from_utf8_lossy(&out.stderr).contains("mode is not 0600"));
    assert_eq!(fs::read_to_string(&old).unwrap(), format!("{}\n", "cd".repeat(32)));
    assert_eq!(mode(&old), 0o644);
    assert!(!s.home().join(".config/torcho/coordinator.token").exists());
}

#[test]
fn rollback_keeps_the_installed_token() {
    let s = Scratch::new("rollback");
    assert!(s.prepare().status.success());
    let token = s.home().join(".config/torcho/coordinator.token");
    let installed = fs::read(&token).unwrap();
    let backup = s.root.join("backup");
    let bin = s.root.join("bin");
    fs::create_dir_all(&backup).unwrap();
    fs::create_dir_all(&bin).unwrap();
    fs::write(backup.join("install_dir.txt"), format!("{}\n", bin.display())).unwrap();
    for name in ["herdr-core", "hc", "torcho"] {
        fs::write(backup.join(format!("{name}.absent")), "").unwrap();
    }
    if cfg!(target_os = "macos") {
        let app = backup.join("Herdr Core.app");
        let macos = app.join("Contents/MacOS");
        fs::create_dir_all(&macos).unwrap();
        fs::write(
            app.join("Contents/Info.plist"),
            "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n<!DOCTYPE plist PUBLIC \"-//Apple//DTD PLIST 1.0//EN\" \"http://www.apple.com/DTDs/PropertyList-1.0.dtd\">\n<plist version=\"1.0\"><dict><key>CFBundleExecutable</key><string>herdr-core</string><key>CFBundleIdentifier</key><string>dev.herdr.core.fixture</string><key>CFBundlePackageType</key><string>APPL</string></dict></plist>\n",
        )
        .unwrap();
        fs::copy("/usr/bin/true", macos.join("herdr-core")).unwrap();
        let signed = Command::new("codesign").args(["--force", "--sign", "-"]).arg(&app).output().unwrap();
        assert!(signed.status.success(), "{}", String::from_utf8_lossy(&signed.stderr));
    }
    let out = s
        .command("-c")
        .arg("exec sh \"$1/scripts/rollback-local.sh\" \"$2\"")
        .arg("rollback")
        .arg(s.repo().display().to_string())
        .arg(backup.display().to_string())
        .env("HC_INSTALL_NO_RESTART", "1")
        .env("HC_INSTALL_DIR", &bin)
        .output()
        .unwrap();
    assert!(out.status.success(), "{}{}", String::from_utf8_lossy(&out.stdout), String::from_utf8_lossy(&out.stderr));
    assert_eq!(fs::read(&token).unwrap(), installed);
    assert_eq!(mode(&token), 0o600);
    assert!(!s.home().join(".config/herdr-core/coordinator.token").exists());
}
