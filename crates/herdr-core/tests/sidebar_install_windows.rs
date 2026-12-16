//! Windows mirror of scripts/install-sidebar.ps1: deploy, backup, idempotency,
//! layout switch through a running herdr-app, rollback on failed check, restore.
#![cfg(windows)]

use serde_json::Value;
use std::collections::BTreeMap;
use std::fs;
use std::path::{Path, PathBuf};
use std::process::{Command, Output};
use std::sync::atomic::{AtomicU32, Ordering};

const ROOT: &str = env!("CARGO_MANIFEST_DIR");
static NEXT: AtomicU32 = AtomicU32::new(0);

fn repo(rel: &str) -> PathBuf {
    Path::new(ROOT).join("../..").join(rel)
}

fn bundle() -> PathBuf {
    repo("packaging/herdr-sidebar")
}

fn system_root() -> String {
    std::env::var("SystemRoot").unwrap_or_else(|_| r"C:\Windows".to_owned())
}

fn powershell() -> PathBuf {
    Path::new(&system_root()).join(r"System32\WindowsPowerShell\v1.0\powershell.exe")
}

fn snapshot_dir(dir: &Path) -> BTreeMap<PathBuf, Vec<u8>> {
    fn visit(dir: &Path, rel: &Path, out: &mut BTreeMap<PathBuf, Vec<u8>>) {
        for entry in fs::read_dir(dir).unwrap() {
            let entry = entry.unwrap();
            let path = rel.join(entry.file_name());
            if entry.file_type().unwrap().is_dir() {
                visit(&entry.path(), &path, out);
            } else {
                out.insert(path, fs::read(entry.path()).unwrap());
            }
        }
    }
    let mut out = BTreeMap::new();
    visit(dir, Path::new(""), &mut out);
    out
}

struct Fixture {
    session: PathBuf,
    home: PathBuf,
    root: PathBuf,
}

impl Fixture {
    fn new() -> Fixture {
        let session = std::env::temp_dir().join(format!(
            "hc-sidebar-win-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::SeqCst)
        ));
        let _ = fs::remove_dir_all(&session);
        let home = session.join("home");
        let root = home.join(r".config\herdr-app");
        fs::create_dir_all(root.join("layouts")).unwrap();
        fs::create_dir_all(root.join(r"mods\other")).unwrap();
        fs::create_dir_all(root.join(r"mods\sheet-side-roles")).unwrap();
        fs::write(root.join(r"mods\other\keep.txt"), b"keep other mod\n").unwrap();
        fs::write(root.join(r"mods\sheet-side-roles\OLD"), b"old sheet marker\n").unwrap();
        fs::write(root.join("layouts/main-roles.json"), b"{\"id\":\"old-layout\"}\n").unwrap();
        fs::write(
            root.join("settings.json"),
            b"{\"layout\":\"main\",\"kit\":\"keep\",\"layouts\":{\"main\":{\"space_marks\":\"color\"}}}\n",
        )
        .unwrap();
        fs::write(root.join("shared.json"), b"{\"layout\":\"main\",\"keep\":1}\n").unwrap();
        Fixture { session, home, root }
    }

    fn run(&self, args: &[&str], extra_path: Option<&Path>) -> Output {
        let mut path = vec![
            Path::new(&system_root()).join("System32").display().to_string(),
            powershell().parent().unwrap().display().to_string(),
        ];
        if let Some(dir) = extra_path {
            path.insert(0, dir.display().to_string());
        }
        let mut command = Command::new(powershell());
        command
            .arg("-NoProfile")
            .arg("-ExecutionPolicy")
            .arg("Bypass")
            .arg("-File")
            .arg(repo("scripts/install-sidebar.ps1"))
            .args(args);
        command.env_clear();
        command.env("SystemRoot", system_root());
        command.env("PATH", path.join(";"));
        command.env("PATHEXT", ".COM;.EXE;.BAT;.CMD");
        command.env("HOME", &self.home);
        command.env("USERPROFILE", &self.home);
        command.env("TEMP", &self.session);
        command.env("TMP", &self.session);
        command.env("ComSpec", Path::new(&system_root()).join(r"System32\cmd.exe"));
        command.output().unwrap()
    }

    fn settings(&self) -> Value {
        serde_json::from_slice(&fs::read(self.root.join("settings.json")).unwrap()).unwrap()
    }

    fn shared(&self) -> Value {
        serde_json::from_slice(&fs::read(self.root.join("shared.json")).unwrap()).unwrap()
    }

    fn fake_herdr_app(&self, name: &str, script: &str) -> PathBuf {
        let dir = self.session.join(name);
        fs::create_dir_all(&dir).unwrap();
        fs::write(dir.join("herdr-app.cmd"), script.replace('\n', "\r\n")).unwrap();
        dir
    }

    fn assert_restored_original(&self) {
        assert_eq!(fs::read(self.root.join("layouts/main-roles.json")).unwrap(), b"{\"id\":\"old-layout\"}\n");
        assert_eq!(self.settings()["kit"], "keep");
        assert_eq!(self.settings()["layout"], "main");
        assert_eq!(self.settings()["layouts"]["main"]["space_marks"], "color");
        assert!(self.settings()["layouts"].get("main-roles").is_none());
        assert_eq!(self.shared()["layout"], "main");
        assert_eq!(self.shared()["keep"], 1);
        assert_eq!(
            snapshot_dir(&self.root.join(r"mods\sheet-side-roles")),
            BTreeMap::from([(PathBuf::from("OLD"), b"old sheet marker\n".to_vec())])
        );
        assert!(self.root.join(r"mods\other\keep.txt").is_file());
    }
}

impl Drop for Fixture {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.session);
    }
}

fn output_text(out: &Output) -> String {
    format!("stdout:\n{}\nstderr:\n{}", String::from_utf8_lossy(&out.stdout), String::from_utf8_lossy(&out.stderr))
}

#[test]
fn sidebar_install_windows_is_idempotent_and_restorable() {
    let f = Fixture::new();
    let backups = f.session.join("backups");
    let first = f.run(&[backups.join("b1").to_str().unwrap()], None);
    assert!(first.status.success(), "{}", output_text(&first));
    let stdout = String::from_utf8_lossy(&first.stdout);
    assert!(stdout.contains("backed up"), "{stdout}");
    assert!(stdout.contains("shared.json"), "{stdout}");
    assert!(stdout.contains("herdr-app is not on PATH"), "{stdout}");
    assert!(stdout.contains("deployed bundle"), "{stdout}");

    assert_eq!(
        snapshot_dir(&f.root.join(r"mods\sheet-side-roles")),
        snapshot_dir(&bundle().join(r"mods\sheet-side-roles")),
        "sheet-side-roles matches bundle"
    );
    assert_eq!(fs::read_to_string(f.root.join(r"mods\other\keep.txt")).unwrap(), "keep other mod\n");
    assert_eq!(
        fs::read(f.root.join("layouts/main-roles.json")).unwrap(),
        fs::read(bundle().join("layouts/main-roles.json")).unwrap()
    );
    let settings = f.settings();
    assert_eq!(settings["kit"], "keep");
    assert_eq!(settings["layout"], "main");
    assert_eq!(settings["layouts"]["main"]["space_marks"], "color");
    assert_eq!(settings["layouts"]["main-roles"]["space_marks"], "color");
    assert_eq!(settings["layouts"]["main-roles"]["helpers"], "show");
    let shared = f.shared();
    assert_eq!(shared["layout"], "main-roles");
    assert_eq!(shared["keep"], 1);

    let sidebar_backup = backups.join(r"b1\sidebar");
    assert!(sidebar_backup.join("meta.txt").is_file());
    assert!(sidebar_backup.join(r"mods\other\keep.txt").is_file());
    assert!(sidebar_backup.join(r"layouts\main-roles.json").is_file());
    assert!(sidebar_backup.join("settings.original.json").is_file());
    assert!(sidebar_backup.join("shared.original.json").is_file());
    let meta = fs::read_to_string(sidebar_backup.join("meta.txt")).unwrap();
    assert!(meta.contains("mods_kind=dir"), "{meta}");
    assert!(meta.contains("settings_kind=real"), "{meta}");
    assert!(meta.contains("shared_kind=file"), "{meta}");

    let deployed = snapshot_dir(&f.root.join("mods"));
    let second = f.run(&[backups.join("b2").to_str().unwrap()], None);
    assert!(second.status.success(), "{}", output_text(&second));
    assert_eq!(snapshot_dir(&f.root.join("mods")), deployed, "second install is idempotent");
    assert_eq!(f.settings(), settings, "settings merge is idempotent");
    assert_eq!(f.shared(), shared, "shared merge is idempotent");

    let restore = f.run(&["-Restore", sidebar_backup.to_str().unwrap()], None);
    assert!(restore.status.success(), "{}", output_text(&restore));
    assert!(String::from_utf8_lossy(&restore.stdout).contains("restored sidebar state"));
    f.assert_restored_original();
}

#[test]
fn sidebar_install_windows_switches_layout_through_running_herdr_app() {
    let f = Fixture::new();
    let log = f.session.join("herdr-app-args.txt");
    let script = format!(
        "@echo off\n\
         if \"%1\"==\"status\" exit /b 0\n\
         if \"%1\"==\"commands\" (echo [{{\"name\":\"layout.switch\"}}] & exit /b 0)\n\
         if \"%1\"==\"do\" (\n\
           echo %* > \"{}\"\n\
           exit /b 0\n\
         )\n\
         if \"%1\"==\"check\" (\n\
           echo check passed: %2\n\
           exit /b 0\n\
         )\n\
         exit /b 0\n",
        log.display()
    );
    let fake = f.fake_herdr_app("fakebin", &script);
    let out = f.run(&[], Some(&fake));
    assert!(out.status.success(), "{}", output_text(&out));
    let stdout = String::from_utf8_lossy(&out.stdout);
    assert!(stdout.contains("through herdr-app layout.switch"), "{stdout}");
    assert!(stdout.contains("check passed"), "{stdout}");
    let logged = fs::read_to_string(&log).unwrap();
    assert!(logged.contains("layout.switch") && logged.contains("main-roles"), "{logged}");
    assert_eq!(f.shared()["layout"], "main", "running-app switch leaves shared.json fallback untouched");
}

#[test]
fn sidebar_install_windows_rolls_back_when_herdr_app_check_fails() {
    let f = Fixture::new();
    let script = "@echo off\n\
                    if \"%1\"==\"status\" exit /b 2\n\
                    if \"%1\"==\"commands\" (echo [{\"name\":\"layout.switch\"}] & exit /b 0)\n\
                    if \"%1\"==\"check\" (\n\
                      echo check failed: boom 1>&2\n\
                      exit /b 1\n\
                    )\n\
                    exit /b 0\n";
    let fake = f.fake_herdr_app("fakebad", script);
    let backup = f.session.join(r"backups\b1");
    let out = f.run(&[backup.to_str().unwrap()], Some(&fake));
    assert!(!out.status.success(), "failing herdr-app check fails the deployment");
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(stderr.contains("check failed: boom"), "{stderr}");
    assert!(stderr.contains("rolling back"), "{stderr}");
    assert!(backup.join(r"sidebar\meta.txt").is_file(), "backup survives a failed deployment");
    f.assert_restored_original();
}
