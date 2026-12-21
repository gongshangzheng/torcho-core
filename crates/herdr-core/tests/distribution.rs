//! Releases: the install script, `hc update` from the release list, and hc
//! on a machine of another OS or CPU, all against a fake releases site
//! (python3's http.server) built from this very binary.

#![cfg(unix)] // Windows: tests/windows.rs

mod common;

use common::*;
use std::path::{Path, PathBuf};
use std::process::{Child, Command};

const ROOT: &str = env!("CARGO_MANIFEST_DIR");
/// This build's version: what scripts/manifest writes, what hc says it is.
const THIS: &str = env!("CARGO_PKG_VERSION");

#[cfg(target_os = "macos")]
fn live_executable(pid: i64) -> PathBuf {
    use std::os::unix::ffi::OsStrExt;
    let mut buf = [0u8; 4096];
    let len = unsafe { libc::proc_pidpath(pid as i32, buf.as_mut_ptr().cast(), buf.len() as u32) };
    assert!(len > 0);
    let len = buf.iter().position(|b| *b == 0).unwrap();
    PathBuf::from(std::ffi::OsStr::from_bytes(&buf[..len]))
}

/// A releases site with this build as `version`, for `targets`.
struct Releases {
    root: PathBuf,
    url: String,
    server: Child,
}

impl Releases {
    fn new(s: &Session, version: &str, targets: &[&str]) -> Releases {
        let root = s.root.join("releases");
        std::fs::create_dir_all(&root).unwrap();
        let ready = root.join("server-port");
        let script = s.root.join("releases_server.py");
        std::fs::write(&script, include_bytes!("releases_server.py")).unwrap();
        let server = s
            .program("python3")
            .arg(script)
            .arg(&ready)
            .current_dir(&root)
            .stdin(std::process::Stdio::piped())
            .stdout(std::process::Stdio::null())
            .stderr(std::process::Stdio::inherit())
            .spawn()
            .unwrap();
        let mut r = Releases { root, url: String::new(), server };
        let mut port = None;
        wait_until("the releases site", || {
            assert!(r.server.try_wait().unwrap().is_none(), "the releases site exited before becoming ready");
            port = std::fs::read_to_string(&ready).ok().and_then(|text| text.parse::<u16>().ok());
            port.is_some()
        });
        r.url = format!("http://127.0.0.1:{}", port.unwrap());
        let dir = r.root.join("download").join(format!("v{version}"));
        std::fs::create_dir_all(&dir).unwrap();
        let binary = test_bin();
        let bin_dir = binary.parent().unwrap();
        for t in targets {
            let tar = dir.join(format!("herdr-core-{t}.tar.gz"));
            if cfg!(target_os = "macos") && t.starts_with("macos-") {
                let app = s.root.join("Torcho Core.app");
                let standalone = s.root.join("herdr-core");
                let torcho = s.root.join("torcho");
                std::fs::copy(test_bin(), &standalone).unwrap();
                std::fs::copy(common::binary::torcho_test_bin(), &torcho).unwrap();
                for path in [&standalone, &torcho] {
                    use std::os::unix::fs::PermissionsExt;
                    std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o755)).unwrap();
                }
                let id = PathBuf::from("dev.herdr.core");
                let torcho_id = PathBuf::from("dev.herdr.torcho");
                for (script, args) in [
                    ("mac-bundle", vec![standalone.clone(), app.clone(), id.clone()]),
                    ("mac-sign", vec![app.clone(), id.clone()]),
                    ("mac-sign", vec![standalone, id]),
                    ("mac-sign", vec![torcho.clone(), torcho_id]),
                    ("package", vec![app, torcho, tar]),
                ] {
                    let out = Command::new("bash")
                        .current_dir(&s.root)
                        .env("TMPDIR", &s.root)
                        .arg(format!("{ROOT}/../../scripts/{script}"))
                        .args(args)
                        .env_remove("APPLE_CERTIFICATE_P12")
                        .env_remove("APPLE_CERTIFICATE_PASSWORD")
                        .env("TORCHO_CODESIGN_IDENTITY", "Item66 Wave3B Missing Identity")
                        .output()
                        .unwrap();
                    assert!(out.status.success(), "{script}: {out:?}");
                }
                continue;
            }
            let torcho_dir = common::binary::torcho_test_bin().parent().unwrap();
            assert!(
                Command::new("tar")
                    .arg("-czf")
                    .arg(&tar)
                    .arg("-C")
                    .arg(bin_dir)
                    .arg("herdr-core")
                    .arg("-C")
                    .arg(torcho_dir)
                    .arg("torcho")
                    .status()
                    .unwrap()
                    .success()
            );
        }
        r.write_manifest(&dir, version);
        r
    }

    fn write_manifest(&self, dir: &Path, version: &str) {
        let out = Command::new(format!("{ROOT}/../../scripts/manifest"))
            .arg(dir)
            .env("RELEASES_URL", &self.url)
            .output()
            .unwrap();
        assert!(out.status.success(), "{}", String::from_utf8_lossy(&out.stderr));
        // Dressed up as `version`: its field and its links.
        let manifest = String::from_utf8(out.stdout)
            .unwrap()
            .replace(&format!("\"version\": \"{THIS}\""), &format!("\"version\": \"{version}\""))
            .replace(&format!("/download/v{THIS}/"), &format!("/download/v{version}/"));
        std::fs::write(dir.join("manifest.json"), &manifest).unwrap();
        let latest = self.root.join("latest/download/latest.json");
        std::fs::create_dir_all(latest.parent().unwrap()).unwrap();
        std::fs::write(latest, &manifest).unwrap();
    }
}

impl Drop for Releases {
    fn drop(&mut self) {
        let _ = self.server.kill();
        let _ = self.server.wait();
    }
}

#[test]
fn releases_server_exits_when_its_parent_is_killed() {
    let s = Session::new();
    std::fs::write(s.root.join("releases_server.py"), include_bytes!("releases_server.py")).unwrap();
    let mut parent = s
        .program("sh")
        .args([
            "-c",
            "mkfifo parent; python3 releases_server.py port <parent & echo $! >server-pid; exec sleep 100 >parent",
        ])
        .spawn()
        .unwrap();
    let mut server: Option<i32> = None;
    wait_until("the releases server pid and port", || {
        server = std::fs::read_to_string(s.root.join("server-pid")).ok().and_then(|p| p.trim().parse().ok());
        server.is_some() && s.root.join("port").is_file()
    });
    parent.kill().unwrap();
    parent.wait().unwrap();
    wait_until("the releases server exits at EOF", || {
        let out = Command::new("/bin/ps").args(["-o", "stat=", "-p", &server.unwrap().to_string()]).output().unwrap();
        let state = String::from_utf8_lossy(&out.stdout);
        state.trim().is_empty() || state.trim_start().starts_with('Z')
    });
}

fn here() -> String {
    let arch = if std::env::consts::ARCH == "aarch64" { "aarch64" } else { "x86_64" };
    format!("{}-{arch}", std::env::consts::OS)
}

#[test]
fn the_install_script_installs_and_then_updates_without_stopping_anything() {
    let mut s = Session::new();
    let r = Releases::new(&s, THIS, &[&here()]);
    let bin = s.root.join("bin");
    let install = |s: &Session| {
        // A PATH without the hc this machine already has: else no `hc` link is added.
        let mut cmd = s.program("sh");
        cmd.arg(format!("{ROOT}/../../distribution/install.sh")).env("PATH", "/usr/bin:/bin");
        let out = cmd.env("TORCHO_RELEASES_URL", &r.url).env("HC_INSTALL_DIR", &bin).output().unwrap();
        assert!(
            out.status.success(),
            "{}{}",
            String::from_utf8_lossy(&out.stdout),
            String::from_utf8_lossy(&out.stderr)
        );
        String::from_utf8(out.stdout).unwrap()
    };
    let first = install(&s);
    assert!(first.contains("installed"), "{first}");
    assert!(first.contains(".agents/skills/torcho"), "the skill refresh names the global target: {first}");
    let skill = s.program(bin.join("torcho")).args(["config", "skill", "check", "--global"]).output().unwrap();
    assert!(skill.status.success(), "a fresh install refreshes the global skill: {skill:?}");
    assert!(s.root.join(".agents/skills/torcho/SKILL.md").is_file());
    if cfg!(target_os = "macos") {
        assert!(bin.join("hc").is_symlink() && bin.join("torcho").is_symlink());
        assert!(bin.join("herdr-core").is_symlink(), "a fresh bundle install creates the herdr-core link");
        assert_eq!(
            std::fs::read_link(bin.join("herdr-core")).unwrap(),
            s.root.join(".local/share/torcho-core/current/Contents/MacOS/herdr-core")
        );
        let bundle = s.root.join(".local/share/torcho-core/active/Torcho Core.app");
        assert!(bundle.join("Contents/Info.plist").is_file());
        assert_eq!(
            bin.join("hc").canonicalize().unwrap(),
            bundle.join("Contents/MacOS/herdr-core").canonicalize().unwrap()
        );
        assert_eq!(
            bin.join("torcho").canonicalize().unwrap(),
            bundle.join("Contents/MacOS/torcho").canonicalize().unwrap()
        );
    } else {
        assert!(bin.join("herdr-core").is_file() && bin.join("hc").is_symlink() && bin.join("torcho").is_file());
    }

    s.bin = bin.join("hc");
    if cfg!(target_os = "macos") {
        let (_, err) = s.err(&["update", "--from", test_bin().to_str().unwrap()]);
        assert_eq!(err["error"]["kind"], "refused");
        assert!(err["error"]["hint"].as_str().unwrap().contains("Torcho Core.app"));
        let source = s.root.join("Torcho Core.app");
        assert_eq!(s.json(&["update", "--from", source.to_str().unwrap()])["now"], format!("hc {THIS}"));
    }
    let t = run(&s, &["sh", "-c", "while read l; do echo got-$l; done"]);
    use std::os::unix::fs::MetadataExt;
    let holder_inode = std::fs::metadata(&s.bin).unwrap().ino();
    let holder_path = s.bin.canonicalize().unwrap();
    let status = s.json(&["server", "status"]);
    let pid = status["pid"].clone();
    assert!(install(&s).contains("updated"), "again: an update");
    if cfg!(target_os = "macos") {
        assert!(bin.join("herdr-core").is_symlink(), "an update keeps the herdr-core link");
        assert_eq!(
            std::fs::read_link(bin.join("herdr-core")).unwrap(),
            s.root.join(".local/share/torcho-core/current/Contents/MacOS/herdr-core")
        );
    }
    assert_ne!(s.json(&["server", "status"])["pid"], pid, "the planned restart");
    s.json(&["send", &t, "still"]);
    wait_until("the terminal kept running", || text(&s, &t).contains("got-still"));
    if cfg!(target_os = "macos") {
        assert_eq!(s.bin.canonicalize().unwrap(), holder_path, "the newest bundle has one fixed physical path");
        assert_ne!(std::fs::metadata(&holder_path).unwrap().ino(), holder_inode, "the fixed path has the new image");
        let previous = s.root.join(".local/share/torcho-core/versions");
        let retained: Vec<_> = std::fs::read_dir(&previous)
            .unwrap()
            .map(|e| e.unwrap().path())
            .filter(|slot| {
                std::fs::metadata(slot.join("Torcho Core.app/Contents/MacOS/herdr-core"))
                    .is_ok_and(|m| m.ino() == holder_inode)
            })
            .collect();
        assert_eq!(retained.len(), 1, "the original holder's bundle is still on disk");
        #[cfg(target_os = "macos")]
        {
            let resolved = live_executable(status["holder"]["pid"].as_i64().unwrap());
            assert!(resolved.starts_with(retained[0].canonicalize().unwrap()));
            assert_eq!(std::fs::metadata(&resolved).unwrap().ino(), holder_inode);
        }
        let second = run(&s, &["sh", "-c", "while read l; do echo second-$l; done"]);
        let second_inode = std::fs::metadata(&s.bin).unwrap().ino();
        assert!(install(&s).contains("updated"));
        assert_eq!(s.bin.canonicalize().unwrap(), holder_path);
        assert_ne!(std::fs::metadata(&s.bin).unwrap().ino(), second_inode);
        // Further installs must retain both old holders, not just the last version.
        assert!(retained.iter().all(|slot| slot.exists()));
        for (id, expected) in [(&t, "got-third"), (&second, "second-third")] {
            s.json(&["send", id, "third"]);
            wait_until("old shells survive repeated updates", || text(&s, id).contains(expected));
        }
        let archived = retained[0].join("Torcho Core.app/Contents/MacOS/herdr-core");
        let out = s.program(archived.to_str().unwrap()).args(["server", "restart"]).output().unwrap();
        assert!(out.status.success(), "a retained executable can restart the newest core: {out:?}");
        #[cfg(target_os = "macos")]
        assert_eq!(live_executable(s.json(&["server", "status"])["pid"].as_i64().unwrap()), holder_path);
        let newest = run(&s, &["sh", "-c", "echo newest"]);
        wait_until("new terminals use the newest core", || text(&s, &newest).contains("newest"));
    }
    drop(r);
}

#[test]
fn a_macos_system_install_uses_the_standalone_release() {
    use std::os::unix::fs::PermissionsExt;
    let s = Session::new();
    let tools = s.root.join("sudo-tools");
    std::fs::create_dir(&tools).unwrap();
    let r = Releases::new(&s, THIS, &["macos-x86_64"]);
    for (name, script) in [("uname", "if [ \"$1\" = -s ]; then echo Darwin; else echo x86_64; fi"), ("id", "echo 0")] {
        let path = tools.join(name);
        std::fs::write(&path, format!("#!/bin/sh\n{script}\n")).unwrap();
        std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o755)).unwrap();
    }
    let out = s
        .program("sh")
        .arg(format!("{ROOT}/../../distribution/install.sh"))
        .env("PATH", format!("{}:/usr/bin:/bin", tools.display()))
        .env("TORCHO_RELEASES_URL", &r.url)
        .env("HC_INSTALL_DIR", s.root.join("system-bin"))
        .output()
        .unwrap();
    assert!(out.status.success(), "{out:?}");
    assert!(s.root.join("system-bin/herdr-core").is_file());
    assert!(s.root.join("system-bin/torcho").is_file());
    assert!(!s.root.join("system-bin/herdr-core").is_symlink());
    assert!(!s.root.join(".local/share/torcho-core/current").exists());
    let stdout = String::from_utf8_lossy(&out.stdout);
    assert!(stdout.contains("skipping torcho skill refresh") && stdout.contains("root"), "{stdout}");
    assert!(!s.root.join(".agents/skills/torcho").exists(), "root installs write no skill tree");
}

#[cfg(target_os = "linux")]
#[test]
fn bundle_completion_skips_releases_without_a_bundle() {
    let s = Session::new();
    let r = Releases::new(&s, THIS, &[&here()]);
    let bin = s.root.join("not-installed");
    let out = s
        .program("sh")
        .arg(format!("{ROOT}/../../distribution/install.sh"))
        .env("PATH", "/usr/bin:/bin")
        .env("TORCHO_RELEASES_URL", &r.url)
        .env("HC_INSTALL_DIR", &bin)
        .env("HC_BUNDLE_ONLY", "1")
        .output()
        .unwrap();
    assert!(out.status.success(), "{out:?}");
    assert!(!bin.exists(), "no binary swap or restart for a pre-bundle release");
}

#[cfg(target_os = "linux")]
#[test]
fn the_install_script_installs_when_the_temp_dir_cannot_execute() {
    // The bug, reproduced as it happens on a host with a noexec /tmp: the
    // installer downloads and extracts fine, but the first `--version`
    // check is refused by the mount (EACCES). It must stage the binary on
    // the destination filesystem and install, not cry "wrong machine".
    let s = Session::new();
    let r = Releases::new(&s, THIS, &[&here()]);
    let bin = s.root.join("bin");
    let tmp = s.root.join("noexec-tmp");
    std::fs::create_dir(&tmp).unwrap();
    // The runner may forbid user namespaces (hardened CI): probe with a
    // no-op before relying on it, and skip when unprivileged mounting is out.
    let probe = Command::new("unshare").args(["-rm", "--map-root-user", "true"]).output().unwrap();
    if !probe.status.success() {
        return;
    }
    // Root inside a fresh mount namespace: a noexec tmpfs for TMPDIR, the
    // install dir on a normal filesystem. (Root cannot bypass noexec: the
    // refusal is a mount flag, not a permission bit.)
    let script = format!(
        "set -e; mount --make-rprivate /; mount -t tmpfs -o size=256M,noexec tmpfs {}; \
         export TAR_OPTIONS=--no-same-owner; \
         export HC_INSTALL_DIR={} TMPDIR={} TORCHO_RELEASES_URL={}; \
         /usr/bin/sh {}/../../distribution/install.sh; \
         /usr/bin/sh {}/../../distribution/install.sh",
        tmp.display(),
        bin.display(),
        tmp.display(),
        r.url,
        ROOT,
        ROOT
    );
    let out = s
        .program("unshare")
        .env("PATH", "/usr/bin:/bin")
        .args(["-rm", "--map-root-user", "sh", "-c", &script])
        .output()
        .unwrap();
    let stdout = String::from_utf8_lossy(&out.stdout);
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(!stderr.contains("does not run"), "the noexec mount was read as a wrong machine: {stdout}{stderr}");
    assert!(out.status.success(), "{stdout}{stderr}");
    assert!(stdout.contains("installed"));
    assert!(stdout.contains("updated"));
    assert!(bin.join("herdr-core").is_file());
    assert!(!bin.join("herdr-core.staged").exists(), "the stage is cleaned up");
}

#[cfg(target_os = "macos")]
#[test]
fn machine_installs_keep_the_complete_bundle_and_aliases() {
    for cross_arch in [false, true] {
        use std::os::unix::fs::PermissionsExt;
        let mut remote = Session::new();
        remote.bin = remote.root.join(".local/bin/hc");
        let mut local = Session::new();
        let target = if cross_arch { "macos-x86_64" } else { &here() };
        let r = Releases::new(&local, THIS, &[target]);
        let source = local.root.join("Torcho Core.app/Contents/MacOS/herdr-core");
        let installed = local.root.join(".local/bin/hc");
        std::fs::create_dir_all(installed.parent().unwrap()).unwrap();
        let out = local
            .program(&source)
            .arg("--hc-install-bundle")
            .arg(&source)
            .arg(&installed)
            .env("PATH", "/usr/bin:/bin")
            .output()
            .unwrap();
        assert!(out.status.success(), "local bundle install: {out:?}");
        local.bin = installed.with_file_name("hc");
        assert!(local.bin.is_symlink());
        local.env.push(("TORCHO_RELEASES_URL".into(), r.url.clone()));
        local.env.push(fake_ssh(&local, &[("bare", &remote)]));
        if cross_arch {
            // Force the released-build branch regardless of the test host CPU.
            let fake = remote.root.join("fakebin");
            std::fs::create_dir(&fake).unwrap();
            std::fs::write(fake.join("uname"), "#!/bin/sh\necho Darwin x86_64\n").unwrap();
            std::fs::set_permissions(fake.join("uname"), std::fs::Permissions::from_mode(0o755)).unwrap();
            // On Intel hosts use the other target instead.
            if std::env::consts::ARCH == "x86_64" {
                continue;
            }
            // A downloaded unnotarized bundle is refused under the strict policy.
            let (_, error) = local.err(&["--json", "machine", "add", "bare", "--install"]);
            assert_eq!(error["error"]["kind"], "refused", "{error}");
            assert!(error["error"]["message"].as_str().unwrap().contains("invalid release signature"), "{error}");
            assert!(!remote.root.join(".local/share/torcho-core/current").exists());
            continue;
        }
        let added = local.json(&["machine", "add", "bare", "--install"]);
        assert_eq!(added["name"], "bare");
        let current = remote.root.join(".local/share/torcho-core/current");
        assert!(current.join("Contents/Info.plist").is_file());
        let hc = remote.root.join(".local/bin/hc");
        let torcho = remote.root.join(".local/bin/torcho");
        let herdr = remote.root.join(".local/bin/herdr-core");
        let herdr_target = remote.root.join(".local/share/torcho-core/current/Contents/MacOS/herdr-core");
        assert_eq!(hc.canonicalize().unwrap(), current.join("Contents/MacOS/herdr-core").canonicalize().unwrap());
        assert_eq!(torcho.canonicalize().unwrap(), current.join("Contents/MacOS/torcho").canonicalize().unwrap());
        assert_eq!(
            std::fs::read_link(&herdr).unwrap(),
            herdr_target,
            "a fresh remote install creates the herdr-core link"
        );
        local.json(&["machine", "update", "bare"]);
        assert_eq!(hc.canonicalize().unwrap(), current.join("Contents/MacOS/herdr-core").canonicalize().unwrap());
        assert_eq!(torcho.canonicalize().unwrap(), current.join("Contents/MacOS/torcho").canonicalize().unwrap());
        assert_eq!(std::fs::read_link(&herdr).unwrap(), herdr_target, "an update keeps the herdr-core link");
        if !cross_arch {
            let bundled = hc.canonicalize().unwrap();
            let before = std::fs::read(&bundled).unwrap();
            local.bin = local.root.join("herdr-core");
            let (_, error) = local.err(&["--json", "machine", "update", "bare"]);
            assert_eq!(error["error"]["kind"], "install_failed");
            assert!(error["error"]["message"].as_str().unwrap().contains("complete bundle"), "{error}");
            assert_eq!(hc.canonicalize().unwrap(), bundled);
            assert_eq!(std::fs::read(&bundled).unwrap(), before);
        }
        local.json(&["machine", "rm", "bare"]);
    }
}

#[cfg(target_os = "macos")]
#[test]
fn machine_bundle_install_keeps_an_existing_herdr_core() {
    for kind in ["file", "symlink"] {
        let mut remote = Session::new();
        remote.bin = remote.root.join(".local/bin/hc");
        let mut local = Session::new();
        let r = Releases::new(&local, THIS, &[&here()]);
        let source = local.root.join("Torcho Core.app/Contents/MacOS/herdr-core");
        let installed = local.root.join(".local/bin/hc");
        std::fs::create_dir_all(installed.parent().unwrap()).unwrap();
        let out = local
            .program(&source)
            .arg("--hc-install-bundle")
            .arg(&source)
            .arg(&installed)
            .env("PATH", "/usr/bin:/bin")
            .output()
            .unwrap();
        assert!(out.status.success(), "local bundle install: {out:?}");
        local.bin = installed.with_file_name("hc");
        let bin = remote.root.join(".local/bin");
        std::fs::create_dir_all(&bin).unwrap();
        let entry = bin.join("herdr-core");
        if kind == "file" {
            std::fs::write(&entry, "user herdr-core\n").unwrap();
        } else {
            std::os::unix::fs::symlink("/usr/bin/true", &entry).unwrap();
        }
        local.env.push(("TORCHO_RELEASES_URL".into(), r.url.clone()));
        local.env.push(fake_ssh(&local, &[("bare", &remote)]));
        let out = local.hc(&["--json", "machine", "add", "bare", "--install"]);
        assert!(out.status.success(), "{kind}: {}", String::from_utf8_lossy(&out.stderr));
        let stderr = String::from_utf8_lossy(&out.stderr);
        assert!(
            stderr.contains("keeping existing") && stderr.contains(&format!("{}/herdr-core", bin.display())),
            "{kind}: {stderr}"
        );
        let added: serde_json::Value = serde_json::from_slice(&out.stdout).unwrap();
        assert_eq!(added["name"], "bare");
        if kind == "file" {
            assert!(entry.is_file() && !entry.is_symlink());
            assert_eq!(std::fs::read_to_string(&entry).unwrap(), "user herdr-core\n");
        } else {
            assert_eq!(std::fs::read_link(&entry).unwrap(), Path::new("/usr/bin/true"));
        }
        local.json(&["machine", "rm", "bare"]);
    }
}

#[cfg(target_os = "macos")]
#[test]
fn a_root_remote_gets_the_independently_signed_standalone_release() {
    use std::os::unix::fs::PermissionsExt;
    let mut remote = Session::new();
    remote.bin = remote.root.join(".local/bin/herdr-core");
    let tools = remote.root.join("fakebin");
    std::fs::create_dir(&tools).unwrap();
    std::fs::write(tools.join("id"), "#!/bin/sh\necho 0\n").unwrap();
    std::fs::set_permissions(tools.join("id"), std::fs::Permissions::from_mode(0o755)).unwrap();
    let mut local = Session::new();
    let r = Releases::new(&local, THIS, &[&here()]);
    let source = local.root.join("Torcho Core.app/Contents/MacOS/herdr-core");
    local.bin = local.root.join(".local/bin/hc");
    std::fs::create_dir_all(local.bin.parent().unwrap()).unwrap();
    std::os::unix::fs::symlink(&source, &local.bin).unwrap();
    local.env.push(("TORCHO_RELEASES_URL".into(), r.url.clone()));
    local.env.push(fake_ssh(&local, &[("root", &remote)]));
    local.json(&["machine", "add", "root", "--install"]);
    for update in [false, true] {
        if update {
            local.json(&["machine", "update", "root"]);
        }
        assert!(!remote.bin.is_symlink());
        assert!(!remote.root.join(".local/share/torcho-core/current").exists());
        assert_eq!(remote.bin.with_file_name("hc").canonicalize().unwrap(), remote.bin.canonicalize().unwrap());
        let out = Command::new("/usr/bin/codesign").args(["--verify", "--strict"]).arg(&remote.bin).output().unwrap();
        assert!(out.status.success(), "standalone signature: {out:?}");
    }
    local.json(&["machine", "rm", "root"]);
}

#[cfg(target_os = "macos")]
#[test]
fn concurrent_bundle_installers_and_a_self_update_share_one_active_path() {
    let s = Session::new();
    let _r = Releases::new(&s, THIS, &[&here()]);
    let bin = s.root.join("bin/hc");
    std::fs::create_dir_all(bin.parent().unwrap()).unwrap();
    let source = s.root.join("Torcho Core.app/Contents/MacOS/herdr-core");
    let spawn =
        || s.program(source.to_str().unwrap()).arg("--hc-install-bundle").arg(&source).arg(&bin).spawn().unwrap();
    let mut first = spawn();
    let mut second = spawn();
    assert!(first.wait().unwrap().success());
    assert!(second.wait().unwrap().success());
    let active =
        s.root.join(".local/share/torcho-core/active/Torcho Core.app/Contents/MacOS/herdr-core").canonicalize().unwrap();
    assert_eq!(bin.canonicalize().unwrap(), active);
    // The source may be the same active bundle being replaced. Its copied
    // candidate must be complete before exchanging the live directories.
    assert!(
        s.program(bin.to_str().unwrap())
            .arg("--hc-install-bundle")
            .arg(&active)
            .arg(&active)
            .status()
            .unwrap()
            .success()
    );
    assert_eq!(bin.canonicalize().unwrap(), active);
    assert!(s.program(bin.to_str().unwrap()).arg("--version").status().unwrap().success());
}

#[cfg(target_os = "macos")]
#[test]
fn a_bundle_update_preserves_read_only_aliases_to_the_active_executable() {
    use std::os::unix::fs::{PermissionsExt, symlink};
    let s = Session::new();
    let _r = Releases::new(&s, THIS, &[&here()]);
    let bin = s.root.join("bin/hc");
    std::fs::create_dir_all(bin.parent().unwrap()).unwrap();
    let source = s.root.join("Torcho Core.app/Contents/MacOS/herdr-core");
    let path_bin = s.root.join("path-bin");
    std::fs::create_dir(&path_bin).unwrap();
    let install = |dest: &Path| {
        s.program(source.to_str().unwrap())
            .arg("--hc-install-bundle")
            .arg(&source)
            .arg(dest)
            .env("HC_INSTALL_DIR", bin.parent().unwrap())
            .env("PATH", format!("{}:/usr/bin:/bin", path_bin.display()))
            .output()
            .unwrap()
    };
    assert!(install(&bin).status.success());
    let active = bin.canonicalize().unwrap();
    std::fs::set_permissions(bin.parent().unwrap(), std::fs::Permissions::from_mode(0o555)).unwrap();
    let out = install(&active);
    std::fs::set_permissions(bin.parent().unwrap(), std::fs::Permissions::from_mode(0o755)).unwrap();
    assert!(out.status.success(), "already-correct links need no writes: {out:?}");
    let alias = bin.with_file_name("hc");
    std::fs::remove_file(&alias).unwrap();
    symlink(&active, &alias).unwrap();
    let path_alias = path_bin.join("hc");
    symlink(&alias, &path_alias).unwrap();
    std::fs::set_permissions(bin.parent().unwrap(), std::fs::Permissions::from_mode(0o555)).unwrap();
    std::fs::set_permissions(&path_bin, std::fs::Permissions::from_mode(0o555)).unwrap();
    let out = install(&active);
    std::fs::set_permissions(bin.parent().unwrap(), std::fs::Permissions::from_mode(0o755)).unwrap();
    std::fs::set_permissions(&path_bin, std::fs::Permissions::from_mode(0o755)).unwrap();
    assert!(out.status.success(), "correct direct and chained PATH aliases need no writes: {out:?}");
    assert_eq!(std::fs::read_link(&alias).unwrap(), active);
    assert_eq!(std::fs::read_link(&path_alias).unwrap(), alias);
    assert_eq!(path_alias.canonicalize().unwrap(), active);
}

#[cfg(target_os = "macos")]
#[test]
fn a_bundle_installer_never_replaces_a_host_application() {
    let s = Session::new();
    let _r = Releases::new(&s, THIS, &[&here()]);
    let host = s.root.join("Host.app/Contents/MacOS/herdr-core");
    std::fs::create_dir_all(host.parent().unwrap()).unwrap();
    std::fs::copy(test_bin(), &host).unwrap();
    let source = s.root.join("Torcho Core.app/Contents/MacOS/herdr-core");
    let before = std::fs::read(&host).unwrap();
    let out = s.program(source.to_str().unwrap()).arg("--hc-install-bundle").arg(&source).arg(&host).output().unwrap();
    assert!(!out.status.success());
    assert!(String::from_utf8_lossy(&out.stderr).contains("host application"));
    assert_eq!(std::fs::read(host).unwrap(), before);
}

#[cfg(target_os = "macos")]
#[test]
fn a_bundle_install_preserves_an_unrelated_hc_symlink() {
    let mut s = Session::new();
    let r = Releases::new(&s, THIS, &[&here()]);
    let bin = s.root.join("bin");
    std::fs::create_dir_all(&bin).unwrap();
    std::os::unix::fs::symlink("/usr/bin/true", bin.join("hc")).unwrap();
    let out = s
        .program("sh")
        .arg(format!("{ROOT}/../../distribution/install.sh"))
        .env("PATH", "/usr/bin:/bin")
        .env("TORCHO_RELEASES_URL", &r.url)
        .env("HC_INSTALL_DIR", &bin)
        .output()
        .unwrap();
    assert!(out.status.success(), "{out:?}");
    s.bin = bin.join("herdr-core");
    assert_eq!(std::fs::read_link(bin.join("hc")).unwrap(), Path::new("/usr/bin/true"));
}

#[cfg(target_os = "macos")]
#[test]
fn a_bundle_install_keeps_an_existing_herdr_core_file_or_symlink() {
    for kind in ["file", "symlink"] {
        let s = Session::new();
        let r = Releases::new(&s, THIS, &[&here()]);
        let bin = s.root.join("bin");
        std::fs::create_dir_all(&bin).unwrap();
        let entry = bin.join("herdr-core");
        if kind == "file" {
            std::fs::write(&entry, "user herdr-core\n").unwrap();
        } else {
            std::os::unix::fs::symlink("/usr/bin/true", &entry).unwrap();
        }
        let out = s
            .program("sh")
            .arg(format!("{ROOT}/../../distribution/install.sh"))
            .env("PATH", "/usr/bin:/bin")
            .env("TORCHO_RELEASES_URL", &r.url)
            .env("HC_INSTALL_DIR", &bin)
            .output()
            .unwrap();
        assert!(out.status.success(), "{kind}: {out:?}");
        let stdout = String::from_utf8_lossy(&out.stdout);
        assert!(
            stdout.contains("keeping existing") && stdout.contains(&format!("{}/herdr-core", bin.display())),
            "{kind}: {stdout}"
        );
        if kind == "file" {
            assert!(entry.is_file() && !entry.is_symlink());
            assert_eq!(std::fs::read_to_string(&entry).unwrap(), "user herdr-core\n");
        } else {
            assert_eq!(std::fs::read_link(&entry).unwrap(), Path::new("/usr/bin/true"));
        }
    }
}

#[cfg(target_os = "macos")]
#[test]
fn a_bare_development_core_never_downloads_or_migrates_on_startup() {
    let mut s = Session::new();
    let bin = s.root.join(".local/bin");
    std::fs::create_dir_all(&bin).unwrap();
    std::fs::copy(test_bin(), bin.join("herdr-core")).unwrap();
    s.bin = bin.join("herdr-core");
    s.env.push(("TORCHO_RELEASES_URL".into(), format!("file://{}/missing", s.root.display())));
    let pid = s.json(&["server", "status"])["pid"].clone();
    let t = run(&s, &["sh", "-c", "echo no-download"]);
    wait_until("a working bare core", || text(&s, &t).contains("no-download"));
    assert_eq!(s.json(&["server", "status"])["pid"], pid);
    assert!(!s.bin.is_symlink());
    assert!(!s.root.join(".local/share/torcho-core/Torcho Core.app").exists());
}

#[cfg(target_os = "macos")]
#[test]
fn an_explicit_bundle_upgrade_restarts_before_its_first_new_holder() {
    let mut s = Session::new();
    let r = Releases::new(&s, THIS, &[&here()]);
    let bin = s.root.join(".local/bin");
    std::fs::create_dir_all(&bin).unwrap();
    std::fs::copy(s.root.join("herdr-core"), bin.join("herdr-core")).unwrap();
    let existing = std::fs::read(bin.join("herdr-core")).unwrap();
    s.bin = bin.join("herdr-core");
    s.env.push(("TORCHO_RELEASES_URL".into(), r.url.clone()));
    let pid = s.json(&["server", "status"])["pid"].clone();
    s.json(&["update", "--from", s.root.join("Torcho Core.app").to_str().unwrap()]);
    assert!(bin.join("hc").is_symlink() && bin.join("torcho").is_symlink());
    assert!(
        bin.join("herdr-core").is_file() && !bin.join("herdr-core").is_symlink(),
        "an existing herdr-core file is kept"
    );
    assert_eq!(
        std::fs::read(bin.join("herdr-core")).unwrap(),
        existing,
        "an existing herdr-core file is left unchanged"
    );
    assert_ne!(s.json(&["server", "status"])["pid"], pid);
    // No holder existed before migration: its first spawn must match the new
    // core, not the now-replaced bare executable's inode-based build identity.
    let t = run(&s, &["sh", "-c", "while read l; do echo got-$l; done"]);
    assert!(s.root.join(".local/share/torcho-core/current/Contents/Info.plist").is_file());
    assert!(
        s.root.join(".local/share/torcho-core/Torcho Core.app").symlink_metadata().is_err(),
        "the old layout alias is never created"
    );
    s.json(&["server", "restart"]);
    s.json(&["send", &t, "migrated"]);
    wait_until("terminal survives migration and later restart", || text(&s, &t).contains("got-migrated"));
}

/// The URL the install script downloads hc from, for a list giving `url`,
/// with curl stubbed to record it (the download itself fails).
fn install_script_downloads(s: &Session, url: &str, releases: &str, installed: bool) -> String {
    let dir = s.root.join(format!(
        "marker-{}",
        std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap().as_nanos()
    ));
    let (stub, bin) = (dir.join("stub"), dir.join("bin"));
    std::fs::create_dir_all(&stub).unwrap();
    std::fs::create_dir_all(&bin).unwrap();
    if installed {
        std::fs::write(bin.join("herdr-core"), "#!/bin/sh\n").unwrap();
        Command::new("chmod").arg("755").arg(bin.join("herdr-core")).status().unwrap();
    }
    let list = dir.join("latest.json");
    std::fs::write(
        &list,
        format!(r#"{{"version":"1.0.0","generation":1,"targets":{{"{}":{{"url":"{url}","sha256":"x"}}}}}}"#, here()),
    )
    .unwrap();
    let log = dir.join("urls");
    std::fs::write(
        stub.join("curl"),
        format!(
            "#!/bin/sh\nout=; url=; prev=\nfor a; do\n  if [ \"$prev\" = -o ]; then out=$a; else case $a in -*) ;; *) url=$a ;; esac; fi\n  prev=$a\ndone\necho \"$url\" >> {log}\ncase $url in */latest.json) cp {list} \"$out\"; exit 0 ;; esac\nexit 22\n",
            log = log.display(),
            list = list.display()
        ),
    )
    .unwrap();
    Command::new("chmod").arg("755").arg(stub.join("curl")).status().unwrap();
    let out = Command::new("sh")
        .arg(format!("{ROOT}/../../distribution/install.sh"))
        .env("HOME", &s.root)
        .env("PATH", format!("{}:/usr/bin:/bin", stub.display()))
        .env("TORCHO_RELEASES_URL", releases)
        .env_remove("HC_VERSION")
        .env("HC_INSTALL_DIR", &bin)
        .output()
        .unwrap();
    assert!(
        String::from_utf8_lossy(&out.stderr).contains("download failed"),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    std::fs::read_to_string(log).unwrap().lines().last().unwrap().to_owned()
}

/// Plain release URLs on the configured release server say install or update;
/// a mirror's query (a signed URL) or fragment, or another host, is fetched
/// exactly as the list gives it.
#[test]
fn the_install_script_marks_only_plain_release_downloads() {
    let s = Session::new();
    let r = "https://releases.example";
    let tarball = format!("{r}/download/v1.0.0/herdr-core-{}.tar.gz", here());
    assert_eq!(install_script_downloads(&s, &tarball, r, false), format!("{tarball}?src=install"));
    assert_eq!(install_script_downloads(&s, &tarball, r, true), format!("{tarball}?src=update"));
    for url in [
        format!("{tarball}?sig=a%2Fb&exp=1"),
        format!("{tarball}?src=install"),
        format!("{tarball}#x"),
        "https://mirror.example/download/v1.0.0/hc.tar.gz".to_owned(),
        "https://releases.example.evil/download/v1.0.0/hc.tar.gz".to_owned(),
    ] {
        assert_eq!(install_script_downloads(&s, &url, r, false), url);
    }
}

#[test]
fn hc_install_no_skill_leaves_a_tampered_skill_tree_untouched() {
    let s = Session::new();
    let r = Releases::new(&s, THIS, &[&here()]);
    let bin = s.root.join("bin");
    let skill = s.root.join(".agents/skills/torcho/SKILL.md");
    std::fs::create_dir_all(skill.parent().unwrap()).unwrap();
    std::fs::write(&skill, b"tampered tree").unwrap();
    let out = s
        .program("sh")
        .arg(format!("{ROOT}/../../distribution/install.sh"))
        .env("PATH", "/usr/bin:/bin")
        .env("TORCHO_RELEASES_URL", &r.url)
        .env("HC_INSTALL_DIR", &bin)
        .env("HC_INSTALL_NO_SKILL", "1")
        .output()
        .unwrap();
    assert!(out.status.success(), "{}{}", String::from_utf8_lossy(&out.stdout), String::from_utf8_lossy(&out.stderr));
    let stdout = String::from_utf8_lossy(&out.stdout);
    assert!(stdout.contains("skipping torcho skill refresh") && stdout.contains("HC_INSTALL_NO_SKILL=1"), "{stdout}");
    assert_eq!(std::fs::read(&skill).unwrap(), b"tampered tree", "skip leaves the tree byte-identical");
    if cfg!(target_os = "macos") {
        assert!(bin.join("hc").is_symlink() && bin.join("torcho").is_symlink());
    } else {
        assert!(bin.join("herdr-core").is_file() && bin.join("torcho").is_file());
    }
}

#[test]
fn a_failed_skill_refresh_reports_both_binaries_and_exits_nonzero() {
    let s = Session::new();
    let r = Releases::new(&s, THIS, &[&here()]);
    let bin = s.root.join("bin");
    std::fs::write(s.root.join(".agents"), b"not a directory").unwrap();
    let out = s
        .program("sh")
        .arg(format!("{ROOT}/../../distribution/install.sh"))
        .env("PATH", "/usr/bin:/bin")
        .env("TORCHO_RELEASES_URL", &r.url)
        .env("HC_INSTALL_DIR", &bin)
        .output()
        .unwrap();
    assert!(!out.status.success(), "a failed skill refresh exits non-zero");
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(stderr.contains("both herdr-core and torcho are installed"), "{stderr}");
    if cfg!(target_os = "macos") {
        assert!(bin.join("hc").is_symlink() && bin.join("torcho").is_symlink());
    } else {
        assert!(bin.join("herdr-core").is_file() && bin.join("torcho").is_file());
    }
}

#[test]
fn an_install_directory_outside_home_skips_the_skill_refresh() {
    let s = Session::new();
    let r = Releases::new(&s, THIS, &[&here()]);
    let bin = s.root.join("bin");
    let home = s.root.join("outside-home");
    std::fs::create_dir_all(&home).unwrap();
    let out = s
        .program("sh")
        .arg(format!("{ROOT}/../../distribution/install.sh"))
        .env("HOME", &home)
        .env("PATH", "/usr/bin:/bin")
        .env("TORCHO_RELEASES_URL", &r.url)
        .env("HC_INSTALL_DIR", &bin)
        .output()
        .unwrap();
    assert!(out.status.success(), "{}{}", String::from_utf8_lossy(&out.stdout), String::from_utf8_lossy(&out.stderr));
    let stdout = String::from_utf8_lossy(&out.stdout);
    assert!(stdout.contains("skipping torcho skill refresh") && stdout.contains("outside"), "{stdout}");
    assert!(!home.join(".agents/skills/torcho").exists(), "outside-home installs write no skill tree");
    assert!(bin.join("herdr-core").is_file() && bin.join("torcho").is_file());
}

#[test]
fn public_install_scripts_use_github_releases_and_refresh_skills() {
    let sh = std::fs::read_to_string(format!("{ROOT}/../../distribution/install.sh")).unwrap();
    let ps1 = std::fs::read_to_string(format!("{ROOT}/../../distribution/install.ps1")).unwrap();
    for (name, text) in [("install.sh", &sh), ("install.ps1", &ps1)] {
        assert!(
            text.contains("https://github.com/gongshangzheng/torcho-core/releases"),
            "{name} defaults to GitHub Releases"
        );
        assert!(text.contains("TORCHO_RELEASES_URL"), "{name} reads the new release source variable");
        assert!(text.contains("latest/download/latest.json"), "{name} reads the latest manifest path");
        assert!(text.contains("/download/v"), "{name} reads the versioned manifest path");
        assert!(text.contains("HC_INSTALL_NO_SKILL"), "{name} has the skill opt-out");
        assert!(
            text.contains("config skill install --global") && text.contains("config skill check --global"),
            "{name} refreshes and checks the skill"
        );
        assert!(!text.contains("releases.herdr.dev"), "{name} no longer names the old default");
        assert!(!text.contains("HERDR_RELEASES_URL"), "{name} no longer reads the old variable");
    }
    assert!(sh.contains("torcho.new") && sh.contains("outside $HOME"), "install.sh reports the skip reasons");
    assert!(
        ps1.contains("torcho.exe") && ps1.contains("zip handoff") && ps1.contains("user home"),
        "install.ps1 carries torcho and skip reasons"
    );
}

#[test]
fn release_workflow_publishes_dual_binary_archives_to_github_releases() {
    let workflow = std::fs::read_to_string(format!("{ROOT}/../../.github/workflows/release.yml")).unwrap();
    for needed in [
        "contents: write",
        "scripts/package \"$bin\" \"$torcho\"",
        "torcho.exe",
        "scripts/manifest",
        "install.sh",
        "install.ps1",
        "latest.json",
        "gh release",
    ] {
        assert!(workflow.contains(needed), "workflow carries {needed}");
    }
    for forbidden in ["ogulcancelik", "R2_", "CLOUDFLARE", "AZURE", "environment: release", "releases.herdr.dev"] {
        assert!(!workflow.contains(forbidden), "workflow carries no {forbidden}");
    }
}

#[cfg(target_os = "macos")]
#[test]
fn the_macos_install_script_refuses_a_bundle_with_another_identifier() {
    let s = Session::new();
    let r = Releases::new(&s, THIS, &[&here()]);
    let dir = r.root.join(format!("download/v{THIS}"));
    let staging = s.root.join("staging");
    std::fs::create_dir(&staging).unwrap();
    let tar = dir.join(format!("herdr-core-{}.tar.gz", here()));
    assert!(Command::new("tar").arg("-xzf").arg(&tar).arg("-C").arg(&staging).status().unwrap().success());
    let app = staging.join("Torcho Core.app");
    for path in [app.join("Contents/MacOS/herdr-core"), app.clone()] {
        let out = Command::new("/usr/bin/codesign")
            .args(["--force", "--sign", "-", "--identifier", "dev.wrong"])
            .arg(&path)
            .output()
            .unwrap();
        assert!(out.status.success(), "resign with another identifier: {out:?}");
    }
    let torcho = staging.join("torcho");
    let listing = ["herdr-core", "torcho", "Torcho Core.app", "LICENSE", "THIRD-PARTY-NOTICES"];
    let out = Command::new("tar").arg("-czf").arg(&tar).arg("-C").arg(&staging).args(listing).output().unwrap();
    assert!(out.status.success(), "repack: {out:?}");
    assert!(torcho.is_file());
    r.write_manifest(&dir, THIS);
    let bin = s.root.join("bin");
    let out = s
        .program("sh")
        .arg(format!("{ROOT}/../../distribution/install.sh"))
        .env("PATH", "/usr/bin:/bin")
        .env("TORCHO_RELEASES_URL", &r.url)
        .env("HC_INSTALL_DIR", &bin)
        .output()
        .unwrap();
    assert!(!out.status.success(), "a bundle with another identifier is refused: {out:?}");
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(stderr.contains("not a signed Torcho Core bundle"), "{stderr}");
    assert!(!bin.join("herdr-core").exists() && !bin.join("torcho").exists());
}

#[test]
fn a_machine_of_another_cpu_gets_the_released_build_for_it() {
    let mut odd = Session::new();
    odd.bin = odd.root.join("bin/herdr-core"); // no hc there yet
    std::fs::create_dir_all(odd.root.join("fakebin")).unwrap();
    let other = if std::env::consts::ARCH == "aarch64" { "x86_64" } else { "aarch64" };
    let os = if std::env::consts::OS == "macos" { "Darwin" } else { "Linux" };
    let uname = odd.root.join("fakebin/uname");
    std::fs::write(&uname, format!("#!/bin/sh\necho '{os} {other}'\n")).unwrap();
    std::fs::set_permissions(&uname, std::os::unix::fs::PermissionsExt::from_mode(0o755)).unwrap();
    if cfg!(target_os = "macos") {
        // Root remote: the standalone release is installed without the bundle signature gate.
        let id = odd.root.join("fakebin/id");
        std::fs::write(&id, "#!/bin/sh\necho 0\n").unwrap();
        std::fs::set_permissions(&id, std::os::unix::fs::PermissionsExt::from_mode(0o755)).unwrap();
    }

    let mut s = Session::new();
    // The "other CPU" build is this binary, so it runs on the fake machine.
    let target = format!("{}-{other}", std::env::consts::OS);
    let r = Releases::new(&s, THIS, &[&target]);
    s.env.push(fake_ssh(&s, &[("odd", &odd)]));
    s.env.push(("TORCHO_RELEASES_URL".into(), r.url.clone()));
    let t = run(&s, &["sh", "-c", &format!("{} machine add odd; echo added-$?; sleep 100", test_bin().display())]);
    wait_until_for("the offer", std::time::Duration::from_secs(60), || text(&s, &t).contains("[Y/n]"));
    s.json(&["send", &t, "y"]);
    wait_until_for("added", std::time::Duration::from_secs(60), || text(&s, &t).contains("added-0"));
    assert!(odd.root.join(".local/bin/herdr-core").is_file());
    odd.bin = odd.root.join(".local/bin/herdr-core");
    drop(r);
}
