//! Sidebar deployment, idempotency, backup, validation rollback, and restore.
#![cfg(unix)]

mod common;

use common::*;
use std::collections::BTreeMap;
use std::fs;
use std::os::unix::fs::{PermissionsExt, symlink};
use std::path::{Path, PathBuf};
use std::process::{Command, Output};

const ROOT: &str = env!("CARGO_MANIFEST_DIR");

fn repo(path: &str) -> PathBuf {
    Path::new(ROOT).join("../..").join(path)
}

fn bundle() -> PathBuf {
    repo("packaging/herdr-sidebar")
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

fn run_script(home: &Path, path: &str, args: &[&str], path_env: &str) -> Output {
    Command::new("/bin/sh")
        .arg(repo(path))
        .args(args)
        .env_clear()
        .env("HOME", home)
        .env("PATH", path_env)
        .env("TMPDIR", "/var/tmp")
        .env_remove("HERDR_APP_CONFIG_DIR")
        .env_remove("HERDR_APP_HOME")
        .env_remove("HC_INSTALL_NO_SIDEBAR")
        .env_remove("HC_ROLLBACK_DIR")
        .output()
        .unwrap()
}

struct Fixture {
    _session: Session,
    home: PathBuf,
    myconf: PathBuf,
    root: PathBuf,
}

fn fixture() -> Fixture {
    let session = Session::new();
    let home = session.root.clone();
    let myconf = home.join("myconf");
    let root = home.join(".config/herdr-app");
    fs::create_dir_all(myconf.join("mods/other")).unwrap();
    fs::create_dir_all(myconf.join("layouts")).unwrap();
    fs::create_dir_all(root.join("layouts")).unwrap();
    fs::write(myconf.join("mods/other/mod.json"), "{\"id\":\"other\"}\n").unwrap();
    fs::write(myconf.join("mods/other/keep.txt"), "keep other mod\n").unwrap();
    fs::create_dir_all(myconf.join("mods/sheet-side-roles")).unwrap();
    fs::write(myconf.join("mods/sheet-side-roles/OLD"), "old sheet marker\n").unwrap();
    fs::write(
        myconf.join("settings.json"),
        "{\"layout\":\"main\",\"kit\":\"keep\",\"layouts\":{\"main\":{\"space_marks\":\"color\"}}}\n",
    )
    .unwrap();
    fs::write(myconf.join("layouts/main-roles.json"), "{\"id\":\"old-layout\"}\n").unwrap();
    symlink(myconf.join("mods"), root.join("mods")).unwrap();
    symlink(myconf.join("settings.json"), root.join("settings.json")).unwrap();
    fs::write(root.join("layouts/main-roles.json"), "{\"id\":\"old-layout\"}\n").unwrap();
    fs::write(root.join("shared.json"), "{\"layout\":\"main\",\"keep\":1}\n").unwrap();
    Fixture { _session: session, home, myconf, root }
}

fn assert_restored_original(f: &Fixture, myconf_before: &BTreeMap<PathBuf, Vec<u8>>) {
    assert_eq!(
        fs::read_link(f.root.join("mods")).unwrap(),
        f.myconf.join("mods"),
        "mods symlink restored with its old target"
    );
    assert_eq!(
        fs::read_link(f.root.join("settings.json")).unwrap(),
        f.myconf.join("settings.json"),
        "settings symlink restored with its old target"
    );
    assert_eq!(fs::read(f.root.join("layouts/main-roles.json")).unwrap(), b"{\"id\":\"old-layout\"}\n");
    assert_eq!(fs::read(f.root.join("shared.json")).unwrap(), b"{\"layout\":\"main\",\"keep\":1}\n");
    assert_eq!(&snapshot_dir(&f.myconf), myconf_before, "MyConf source stays untouched");
}

#[test]
fn sidebar_install_is_idempotent_and_restorable() {
    let f = fixture();
    let myconf_before = snapshot_dir(&f.myconf);
    let backups = f.home.join(".local/share/herdr-core/backups");
    let first =
        run_script(&f.home, "scripts/install-sidebar.sh", &[backups.join("b1").to_str().unwrap()], "/usr/bin:/bin");
    assert!(
        first.status.success(),
        "{}{}",
        String::from_utf8_lossy(&first.stdout),
        String::from_utf8_lossy(&first.stderr)
    );
    let stdout = String::from_utf8_lossy(&first.stdout);
    assert!(stdout.contains("shared.json"), "activation fell back to shared.json: {stdout}");
    assert!(stdout.contains("herdr-app is not on PATH"), "{stdout}");
    assert!(stdout.contains("backed up"), "{stdout}");

    assert!(f.root.join("mods").is_dir() && !f.root.join("mods").is_symlink());
    assert_eq!(
        snapshot_dir(&f.root.join("mods/sheet-side-roles")),
        snapshot_dir(&bundle().join("mods/sheet-side-roles")),
        "sheet-side-roles matches bundle"
    );
    assert_eq!(
        snapshot_dir(&f.root.join("mods/other")),
        snapshot_dir(&f.myconf.join("mods/other")),
        "unrelated mod is preserved byte for byte"
    );
    assert!(f.myconf.join("mods/sheet-side-roles/OLD").is_file(), "MyConf mod source untouched");
    assert_eq!(
        fs::read(f.root.join("layouts/main-roles.json")).unwrap(),
        fs::read(bundle().join("layouts/main-roles.json")).unwrap()
    );
    assert!(f.root.join("settings.json").is_file() && !f.root.join("settings.json").is_symlink());
    let settings: serde_json::Value = serde_json::from_slice(&fs::read(f.root.join("settings.json")).unwrap()).unwrap();
    assert_eq!(settings["kit"], "keep");
    assert_eq!(settings["layout"], "main");
    assert_eq!(settings["layouts"]["main"]["space_marks"], "color");
    assert_eq!(settings["layouts"]["main-roles"]["helpers"], "show");
    assert_eq!(settings["layouts"]["main-roles"]["space_marks"], "color");
    let shared: serde_json::Value = serde_json::from_slice(&fs::read(f.root.join("shared.json")).unwrap()).unwrap();
    assert_eq!(shared["layout"], "main-roles");
    assert_eq!(shared["keep"], 1);
    assert_eq!(&snapshot_dir(&f.myconf), &myconf_before, "MyConf source stays untouched after deploy");

    let sidebar_backup = backups.join("b1/sidebar");
    assert!(sidebar_backup.join("meta.txt").is_file());
    assert!(sidebar_backup.join("mods/other/keep.txt").is_file());
    assert!(sidebar_backup.join("layouts/main-roles.json").is_file());
    assert!(sidebar_backup.join("settings.original.json").is_file());
    assert!(sidebar_backup.join("shared.original.json").is_file());
    let meta = fs::read_to_string(sidebar_backup.join("meta.txt")).unwrap();
    assert!(meta.contains("mods_kind=symlink"), "{meta}");
    assert!(meta.contains("settings_kind=symlink"), "{meta}");
    assert!(meta.contains(&format!("mods_target={}", f.myconf.join("mods").display())), "{meta}");

    let deployed_before = snapshot_dir(&f.root.join("mods"));
    let second =
        run_script(&f.home, "scripts/install-sidebar.sh", &[backups.join("b2").to_str().unwrap()], "/usr/bin:/bin");
    assert!(
        second.status.success(),
        "{}{}",
        String::from_utf8_lossy(&second.stdout),
        String::from_utf8_lossy(&second.stderr)
    );
    assert_eq!(snapshot_dir(&f.root.join("mods")), deployed_before, "second install is idempotent");
    assert_eq!(
        fs::read(f.root.join("layouts/main-roles.json")).unwrap(),
        fs::read(bundle().join("layouts/main-roles.json")).unwrap()
    );
    let settings_again: serde_json::Value =
        serde_json::from_slice(&fs::read(f.root.join("settings.json")).unwrap()).unwrap();
    assert_eq!(settings_again, settings, "settings merge is idempotent");
    assert_eq!(
        serde_json::from_slice::<serde_json::Value>(&fs::read(f.root.join("shared.json")).unwrap()).unwrap(),
        shared
    );

    let restore = run_script(
        &f.home,
        "scripts/install-sidebar.sh",
        &["--restore", sidebar_backup.to_str().unwrap()],
        "/usr/bin:/bin",
    );
    assert!(
        restore.status.success(),
        "{}{}",
        String::from_utf8_lossy(&restore.stdout),
        String::from_utf8_lossy(&restore.stderr)
    );
    assert_restored_original(&f, &myconf_before);
}

#[test]
fn rollback_local_restores_sidebar_alongside_binaries() {
    let f = fixture();
    let myconf_before = snapshot_dir(&f.myconf);
    let backups = f.home.join(".local/share/herdr-core/backups");
    let backup = backups.join("b1");
    let out = run_script(&f.home, "scripts/install-sidebar.sh", &[backup.to_str().unwrap()], "/usr/bin:/bin");
    assert!(out.status.success(), "{}", String::from_utf8_lossy(&out.stderr));
    let bin = f.home.join(".local/bin");
    fs::create_dir_all(&bin).unwrap();
    fs::write(bin.join("herdr-core"), "new-core").unwrap();
    fs::write(backup.join("install_dir.txt"), format!("{}\n", bin.display())).unwrap();
    fs::write(backup.join("herdr-core.bin"), "old-core").unwrap();
    fs::write(backup.join("torcho.bin"), "old-torcho").unwrap();
    fs::write(backup.join("hc.absent"), "").unwrap();

    let fakebin = f.home.join("fakebin");
    fs::create_dir_all(&fakebin).unwrap();
    let uname = fakebin.join("uname");
    fs::write(&uname, "#!/bin/sh\necho Linux\n").unwrap();
    fs::set_permissions(&uname, fs::Permissions::from_mode(0o755)).unwrap();
    let out = Command::new("/bin/sh")
        .arg(repo("scripts/rollback-local.sh"))
        .arg(&backup)
        .env_clear()
        .env("HOME", &f.home)
        .env("PATH", format!("{}:/usr/bin:/bin", fakebin.display()))
        .env("HC_INSTALL_NO_RESTART", "1")
        .env_remove("HC_INSTALL_DIR")
        .env_remove("HERDR_APP_CONFIG_DIR")
        .output()
        .unwrap();
    assert!(out.status.success(), "{}{}", String::from_utf8_lossy(&out.stdout), String::from_utf8_lossy(&out.stderr));
    let stdout = String::from_utf8_lossy(&out.stdout);
    assert!(stdout.contains("restored sidebar state"), "{stdout}");
    assert_eq!(fs::read(bin.join("herdr-core")).unwrap(), b"old-core");
    assert_eq!(fs::read(bin.join("torcho")).unwrap(), b"old-torcho");
    assert_restored_original(&f, &myconf_before);
}

#[test]
fn sidebar_install_prefers_herdr_app_layout_switch_when_running() {
    let f = fixture();
    let fakebin = f.home.join("fakebin");
    fs::create_dir_all(&fakebin).unwrap();
    let args_log = f.home.join("herdr-app-args.txt");
    let herdr_app = fakebin.join("herdr-app");
    fs::write(
        &herdr_app,
        format!(
            "#!/bin/sh\ncase \"$1\" in\n  status) exit 0 ;;\n  commands) printf '[{{\"name\":\"layout.switch\"}}]\\n' ;;\n  do) printf '%s\\n' \"$@\" > '{}' ;;\n  check) echo \"check passed: $2\" ;;\nesac\nexit 0\n",
            args_log.display()
        ),
    )
    .unwrap();
    fs::set_permissions(&herdr_app, fs::Permissions::from_mode(0o755)).unwrap();
    let out = run_script(&f.home, "scripts/install-sidebar.sh", &[], &format!("{}:/usr/bin:/bin", fakebin.display()));
    assert!(out.status.success(), "{}{}", String::from_utf8_lossy(&out.stdout), String::from_utf8_lossy(&out.stderr));
    let stdout = String::from_utf8_lossy(&out.stdout);
    assert!(stdout.contains("through herdr-app layout.switch"), "{stdout}");
    assert!(stdout.contains("check passed"), "{stdout}");
    let logged = fs::read_to_string(&args_log).unwrap();
    assert!(logged.contains("layout.switch") && logged.contains("main-roles"), "{logged}");
    let shared: serde_json::Value = serde_json::from_slice(&fs::read(f.root.join("shared.json")).unwrap()).unwrap();
    assert_eq!(shared["layout"], "main", "running-app switch leaves shared.json fallback untouched");
}

#[test]
fn sidebar_install_rolls_back_when_herdr_app_check_fails() {
    let f = fixture();
    let myconf_before = snapshot_dir(&f.myconf);
    let fakebin = f.home.join("fakebin");
    fs::create_dir_all(&fakebin).unwrap();
    let herdr_app = fakebin.join("herdr-app");
    fs::write(
        &herdr_app,
        "#!/bin/sh\ncase \"$1\" in\n  status) exit 2 ;;\n  check) echo 'check failed: boom' >&2; exit 1 ;;\n  commands) printf '[{\"name\":\"layout.switch\"}]\\n' ;;\nesac\nexit 0\n",
    )
    .unwrap();
    fs::set_permissions(&herdr_app, fs::Permissions::from_mode(0o755)).unwrap();
    let backups = f.home.join(".local/share/herdr-core/backups");
    let backup = backups.join("b1");
    let out = run_script(
        &f.home,
        "scripts/install-sidebar.sh",
        &[backup.to_str().unwrap()],
        &format!("{}:/usr/bin:/bin", fakebin.display()),
    );
    assert!(!out.status.success(), "failing herdr-app check fails the deployment");
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(stderr.contains("check failed: boom"), "{stderr}");
    assert!(stderr.contains("rolling back"), "{stderr}");
    assert!(backup.join("sidebar/meta.txt").is_file(), "backup survives a failed deployment");
    assert_restored_original(&f, &myconf_before);
}

#[test]
fn sidebar_skip_switch_and_root_guard_leave_config_untouched() {
    let f = fixture();
    let myconf_before = snapshot_dir(&f.myconf);
    let out = Command::new("/bin/sh")
        .arg(repo("scripts/install-sidebar.sh"))
        .env_clear()
        .env("HOME", &f.home)
        .env("PATH", "/usr/bin:/bin")
        .env("HC_INSTALL_NO_SIDEBAR", "1")
        .output()
        .unwrap();
    assert!(out.status.success(), "{}", String::from_utf8_lossy(&out.stderr));
    assert!(String::from_utf8_lossy(&out.stdout).contains("HC_INSTALL_NO_SIDEBAR=1"));
    assert_restored_original(&f, &myconf_before);
    assert!(!f.home.join(".local/share/herdr-core/backups").exists());
}
