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

    fn link_herdr_core(&self, bin: &Path, share: &Path) -> Output {
        self.command("-c")
            .arg(". \"$1/scripts/install-local.sh\"; link_herdr_core \"$2\" \"$3\"")
            .arg("link")
            .arg(self.repo().display().to_string())
            .arg(bin)
            .arg(share)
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
fn legacy_herdr_core_token_path_is_ignored_not_migrated() {
    let s = Scratch::new("migrate");
    let old = s.home().join(".config/herdr-core/coordinator.token");
    fs::create_dir_all(old.parent().unwrap()).unwrap();
    let original = format!("{}\n", "ab".repeat(32));
    fs::write(&old, &original).unwrap();
    fs::set_permissions(&old, fs::Permissions::from_mode(0o600)).unwrap();
    let out = s.prepare();
    assert!(out.status.success(), "{}", String::from_utf8_lossy(&out.stderr));
    let new = s.home().join(".config/torcho/coordinator.token");
    let generated = fs::read_to_string(&new).unwrap();
    assert_ne!(generated, original, "a fresh token is generated at the current path");
    assert_eq!(generated.trim_end_matches('\n').len(), 64);
    assert_eq!(mode(&new), 0o600);
    assert_eq!(mode(&s.home().join(".config/torcho")), 0o700);
    assert_eq!(fs::read_to_string(&old).unwrap(), original, "the legacy file is left untouched");
}

#[test]
fn install_local_links_herdr_core_when_absent() {
    let s = Scratch::new("link-absent");
    let bin = s.home().join(".local/bin");
    let share = s.home().join(".local/share/torcho-core");
    let target = share.join("current/Contents/MacOS/herdr-core");
    fs::create_dir_all(&bin).unwrap();
    fs::create_dir_all(target.parent().unwrap()).unwrap();
    fs::write(&target, "#!/bin/sh\n").unwrap();
    let out = s.link_herdr_core(&bin, &share);
    assert!(out.status.success(), "{}", String::from_utf8_lossy(&out.stderr));
    let link = bin.join("herdr-core");
    assert_eq!(fs::read_link(&link).unwrap(), target);
    assert_eq!(link.canonicalize().unwrap(), target.canonicalize().unwrap());
}

#[test]
fn install_local_keeps_existing_herdr_core_with_notice() {
    for kind in ["file", "symlink"] {
        let s = Scratch::new(&format!("link-existing-{kind}"));
        let bin = s.home().join(".local/bin");
        let share = s.home().join(".local/share/torcho-core");
        fs::create_dir_all(&bin).unwrap();
        let entry = bin.join("herdr-core");
        if kind == "file" {
            fs::write(&entry, "user herdr-core\n").unwrap();
        } else {
            std::os::unix::fs::symlink("/usr/bin/true", &entry).unwrap();
        }
        let out = s.link_herdr_core(&bin, &share);
        assert!(out.status.success(), "{kind}: {}", String::from_utf8_lossy(&out.stderr));
        let stdout = String::from_utf8_lossy(&out.stdout);
        assert!(
            stdout.contains("keeping existing") && stdout.contains(&format!("{}/herdr-core", bin.display())),
            "{kind}: {stdout}"
        );
        if kind == "file" {
            assert!(entry.is_file() && !entry.is_symlink());
            assert_eq!(fs::read_to_string(&entry).unwrap(), "user herdr-core\n");
        } else {
            assert_eq!(fs::read_link(&entry).unwrap(), Path::new("/usr/bin/true"));
        }
    }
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
    for name in ["hc", "torcho"] {
        fs::write(backup.join(format!("{name}.absent")), "").unwrap();
    }
    fs::write(backup.join("herdr-core.symlink"), "/usr/bin/true\n").unwrap();
    if cfg!(target_os = "macos") {
        let app = backup.join("Torcho Core.app");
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
    assert_eq!(fs::read_link(bin.join("herdr-core")).unwrap(), Path::new("/usr/bin/true"));
    assert!(!s.home().join(".config/herdr-core/coordinator.token").exists());
}
