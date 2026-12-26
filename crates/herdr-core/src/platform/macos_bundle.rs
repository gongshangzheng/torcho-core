//! The independently signed core bundle. Installation never downloads on startup.

use std::io;
use std::path::{Path, PathBuf};
use std::process::Command;

pub const EXECUTABLE: &str = "Contents/MacOS/herdr-core";
pub const TORCHO_EXECUTABLE: &str = "Contents/MacOS/torcho";
const BUNDLE_NAME: &str = "Torcho Core.app";
const REQUIREMENT: &str =
    "=identifier \"dev.herdr.core\" and anchor apple generic and certificate leaf[subject.OU] = \"2W9652Q7QR\"";
const BUNDLE_ID: &str = "dev.herdr.core";
const TEST_REQUIREMENT: &str = "=identifier \"dev.herdr.core.test\"";
const OFFICIAL_TEAM: &str = "2W9652Q7QR";
const DEFAULT_LOCAL_IDENTITY: &str = "Torcho Local Dev";
const LSREGISTER: &str =
    "/System/Library/Frameworks/CoreServices.framework/Frameworks/LaunchServices.framework/Support/lsregister";

fn bundle(exe: &Path) -> Option<&Path> {
    let root = exe.parent()?.parent()?.parent()?;
    (exe.strip_prefix(root).ok()? == Path::new(EXECUTABLE) && root.file_name()? == BUNDLE_NAME).then_some(root)
}

fn checked(program: &str, args: &[&std::ffi::OsStr]) -> io::Result<()> {
    let out = Command::new(program).args(args).output()?;
    if out.status.success() {
        Ok(())
    } else {
        Err(io::Error::other(format!("{program}: {}", String::from_utf8_lossy(&out.stderr))))
    }
}

fn local_identity() -> String {
    local_identity_from(std::env::var("TORCHO_CODESIGN_IDENTITY").ok())
}

fn local_identity_from(value: Option<String>) -> String {
    value.filter(|name| valid_local_identity(name)).unwrap_or_else(|| DEFAULT_LOCAL_IDENTITY.to_string())
}

fn valid_local_identity(name: &str) -> bool {
    !name.is_empty() && !name.contains(['\n', '\r', '"'])
}

fn local_requirement(identity: &str) -> String {
    let escaped = identity.replace('\\', "\\\\").replace('"', "\\\"");
    format!("=identifier \"{BUNDLE_ID}\" and certificate leaf[subject.CN] = \"{escaped}\"")
}

struct SigningInfo<'a> {
    identifier: Option<&'a str>,
    authorities: Vec<&'a str>,
    adhoc: bool,
}

fn signing_info<'a>(text: &'a str) -> SigningInfo<'a> {
    let mut info = SigningInfo { identifier: None, authorities: Vec::new(), adhoc: false };
    for line in text.lines() {
        if let Some(value) = line.strip_prefix("Identifier=") {
            info.identifier = Some(value.trim());
        } else if let Some(value) = line.strip_prefix("Authority=") {
            info.authorities.push(value.trim());
        } else if line == "Signature=adhoc" {
            info.adhoc = true;
        }
    }
    info
}

fn signature_allowed(local: bool, info: &SigningInfo<'_>, local_identity: &str) -> bool {
    if info.identifier != Some(BUNDLE_ID) {
        return false;
    }
    let official = info
        .authorities
        .iter()
        .any(|authority| authority.starts_with("Developer ID Application:") && authority.contains(OFFICIAL_TEAM));
    if official {
        return true;
    }
    if !local {
        return false;
    }
    if info.adhoc {
        return true;
    }
    info.authorities.contains(&local_identity)
}

pub fn verify(path: &Path, local: bool) -> io::Result<()> {
    let verify = |requirement: &str| {
        checked(
            "/usr/bin/codesign",
            &["--verify".as_ref(), "--strict".as_ref(), "-R".as_ref(), requirement.as_ref(), path.as_os_str()],
        )
    };
    if verify(REQUIREMENT).is_ok() {
        return Ok(());
    }
    // Test bundles can only be installed by a locally running test build.
    if local
        && let Ok(exe) = std::env::current_exe()
        && checked(
            "/usr/bin/codesign",
            &["--verify".as_ref(), "-R".as_ref(), TEST_REQUIREMENT.as_ref(), bundle(&exe).unwrap_or(&exe).as_os_str()],
        )
        .is_ok()
    {
        return verify(TEST_REQUIREMENT);
    }
    // Explicit local builds can be ad-hoc or signed with the stable local
    // identity, but another team's signature is never ours. The remote path
    // (`local = false`) never reaches this branch.
    if local {
        let identity = local_identity();
        if verify(&local_requirement(&identity)).is_ok() {
            return Ok(());
        }
        let out = Command::new("/usr/bin/codesign").arg("-dvv").arg(path).output()?;
        let text = String::from_utf8_lossy(&out.stderr);
        let info = signing_info(&text);
        if signature_allowed(true, &info, &identity) {
            return verify(&format!("=identifier \"{BUNDLE_ID}\""));
        }
    }
    Err(io::Error::other("expected Torcho Core's Developer ID signature (dev.herdr.core, team 2W9652Q7QR)"))
}

struct Link {
    dest: PathBuf,
    staged: PathBuf,
    backup: PathBuf,
    existed: bool,
    published: bool,
}

impl Link {
    fn stage(target: &Path, dest: &Path) -> io::Result<Option<Self>> {
        if std::fs::read_link(dest).ok().as_deref() == Some(target) {
            return Ok(None);
        }
        let link = Self {
            dest: dest.to_path_buf(),
            staged: dest.with_file_name(format!(".hc-link-{}", super::random_hex())),
            backup: dest.with_file_name(format!(".hc-backup-{}", super::random_hex())),
            existed: dest.symlink_metadata().is_ok(),
            published: false,
        };
        std::os::unix::fs::symlink(target, &link.staged)?;
        if link.existed {
            std::fs::hard_link(dest, &link.backup)?;
        }
        Ok(Some(link))
    }

    fn publish(&mut self) -> io::Result<()> {
        std::fs::rename(&self.staged, &self.dest)?;
        self.published = true;
        Ok(())
    }

    fn rollback(&self) -> io::Result<()> {
        if !self.published {
            return Ok(());
        }
        if self.existed { std::fs::rename(&self.backup, &self.dest) } else { std::fs::remove_file(&self.dest) }
    }
}

impl Drop for Link {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.staged);
        let _ = std::fs::remove_file(&self.backup);
    }
}

pub fn bundle_destination(dest: &Path) -> bool {
    (unsafe { libc::geteuid() != 0 }) && std::env::var_os("HOME").is_some_and(|home| dest.starts_with(home))
}

fn executable_is_gone(error: &io::Error) -> bool {
    matches!(error.raw_os_error(), Some(libc::ESRCH) | Some(libc::ENOENT))
}

fn live_executables() -> io::Result<Vec<PathBuf>> {
    use std::os::unix::ffi::OsStrExt;
    const PROC_ALL_PIDS: u32 = 1; // libproc.h; libc exposes the function but not this selector.
    let bytes = unsafe { libc::proc_listpids(PROC_ALL_PIDS, 0, std::ptr::null_mut(), 0) };
    if bytes <= 0 {
        return Err(io::Error::last_os_error());
    }
    let mut pids = vec![0i32; bytes as usize / 4 + 4096];
    let capacity = (pids.len() * 4) as i32;
    let bytes = unsafe { libc::proc_listpids(PROC_ALL_PIDS, 0, pids.as_mut_ptr().cast(), capacity) };
    if bytes <= 0 || bytes >= capacity {
        return Err(io::Error::other("incomplete process list"));
    }
    pids.truncate(bytes as usize / 4);
    let mut paths = Vec::new();
    for pid in pids.into_iter().filter(|pid| *pid > 0) {
        let mut buf = [0u8; 4096];
        let len = unsafe { libc::proc_pidpath(pid, buf.as_mut_ptr().cast(), buf.len() as u32) };
        if len <= 0 {
            let error = io::Error::last_os_error();
            // An unlinked executable cannot live in a retained bundle that still exists.
            if executable_is_gone(&error) {
                continue;
            }
            return Err(error); // An unreadable live process means we cannot safely reclaim anything.
        }
        let len = buf.iter().position(|b| *b == 0).unwrap_or(buf.len());
        paths.push(PathBuf::from(std::ffi::OsStr::from_bytes(&buf[..len])));
    }
    Ok(paths)
}

fn reclaim(previous: &Path, live: io::Result<Vec<PathBuf>>) -> io::Result<()> {
    let Ok(live) = live else { return Ok(()) };
    for entry in std::fs::read_dir(previous)? {
        let path = entry?.path();
        if path.is_dir() && !path.is_symlink() && !live.iter().any(|exe| exe.starts_with(&path)) {
            std::fs::remove_dir_all(path)?;
        }
    }
    Ok(())
}

fn base_directory(root: &Path) -> &Path {
    let parent = root.parent().unwrap();
    if parent.parent().is_some_and(|p| p.file_name().is_some_and(|n| n == "versions")) {
        parent.parent().unwrap().parent().unwrap()
    } else if parent.file_name().is_some_and(|n| n == "active") {
        parent.parent().unwrap()
    } else {
        parent
    }
}

fn activate(staged: &Path, active: &Path) -> io::Result<()> {
    if !active.exists() {
        return std::fs::rename(staged, active);
    }
    use std::os::unix::ffi::OsStrExt;
    let staged = std::ffi::CString::new(staged.as_os_str().as_bytes())?;
    let active = std::ffi::CString::new(active.as_os_str().as_bytes())?;
    // The old executable's vnode stays reachable in the staging slot. A crash
    // leaves either the old or new active bundle, never a missing active entry.
    if unsafe {
        libc::renameatx_np(libc::AT_FDCWD, staged.as_ptr(), libc::AT_FDCWD, active.as_ptr(), libc::RENAME_SWAP)
    } != 0
    {
        return Err(io::Error::last_os_error());
    }
    Ok(())
}

/// Keep the newest bundle at one physical path. Old live executables remain
/// reachable after an atomic rename into retained storage.
pub fn install(source: &Path, dest: &Path, works: impl Fn(&Path) -> bool) -> io::Result<()> {
    if unsafe { libc::geteuid() } == 0 {
        return Err(io::Error::other("install Torcho Core as your user, not with sudo"));
    }
    let dest_is_symlink = dest.symlink_metadata().is_ok_and(|meta| meta.file_type().is_symlink());
    if dest.exists()
        && !(dest.file_name() == Some(std::ffi::OsStr::new("hc")) && dest_is_symlink)
        && let Some(manager) = crate::client::installed_by_path(dest)
    {
        return Err(io::Error::other(format!(
            "{} belongs to {manager}; update it with its package manager",
            dest.display()
        )));
    }
    let source = bundle(source).ok_or_else(|| io::Error::other("source is not a core app bundle"))?;
    verify(source, true)?;
    let enclosing_app = dest.ancestors().find(|p| p.extension().is_some_and(|e| e == "app"));
    if let Some(app) = enclosing_app {
        if bundle(dest) != Some(app) {
            return Err(io::Error::other("refusing to replace a host application"));
        }
        verify(app, true)?;
    }
    let home = std::env::var_os("HOME").ok_or_else(|| io::Error::other("HOME is unset"))?;
    let home = PathBuf::from(home);
    let base = if let Some(root) = bundle(dest) {
        base_directory(root).to_path_buf()
    } else {
        home.join(".local/share/torcho-core")
    };
    std::fs::create_dir_all(&base)?;
    let base = base.canonicalize()?;
    let lock = std::fs::OpenOptions::new().create(true).truncate(false).write(true).open(base.join("install.lock"))?;
    if unsafe { libc::flock(std::os::fd::AsRawFd::as_raw_fd(&lock), libc::LOCK_EX) } != 0 {
        return Err(io::Error::last_os_error());
    }
    let versions = base.join("versions");
    let current = base.join("current");
    std::fs::create_dir_all(&versions)?;
    let active = base.join("active").join(BUNDLE_NAME);
    std::fs::create_dir_all(active.parent().unwrap())?;
    // Keep the installed version even when no core is running. An unreadable
    // process means nothing is reclaimed, rather than risking a live bundle.
    let live = live_executables().and_then(|mut live| {
        if let Ok(path) = current.canonicalize() {
            live.push(path.join(EXECUTABLE));
        }
        live.push(source.join(EXECUTABLE).canonicalize()?);
        if bundle(dest).is_some() {
            live.push(dest.to_path_buf());
        }
        Ok(live)
    });
    let _ = reclaim(&versions, live);
    let mut entries: Vec<(PathBuf, &'static str)> = Vec::new();
    if bundle(dest).is_none() {
        let entry = if dest.file_name() == Some(std::ffi::OsStr::new("herdr-core")) {
            dest.with_file_name("hc")
        } else {
            dest.to_path_buf()
        };
        let ours = std::fs::read_link(&entry).ok().map_or_else(
            || entry.canonicalize().ok().is_some_and(|path| path.starts_with(&base)),
            |target| {
                let absolute =
                    if target.is_absolute() { target } else { entry.parent().unwrap_or(Path::new("")).join(target) };
                absolute.starts_with(&base) || absolute.to_string_lossy().contains("Contents/MacOS/herdr-core")
            },
        );
        if entry.symlink_metadata().is_err() || ours {
            entries.push((entry.clone(), EXECUTABLE));
        }
        if source.join(TORCHO_EXECUTABLE).is_file() {
            entries.push((entry.with_file_name("torcho"), TORCHO_EXECUTABLE));
        }
    }
    let slot = versions.join(super::random_hex());
    std::fs::create_dir(&slot)?;
    let staged = slot.join(BUNDLE_NAME);
    let mut activated = false;
    let result = (|| {
        checked("/usr/bin/ditto", &[source.as_os_str(), staged.as_os_str()])?;
        verify(&staged, true)?;
        if !works(&staged.join(EXECUTABLE)) {
            return Err(io::ErrorKind::InvalidData.into());
        }
        if staged.join(TORCHO_EXECUTABLE).is_file()
            && !Command::new(staged.join(TORCHO_EXECUTABLE))
                .arg("--version")
                .output()
                .is_ok_and(|output| output.status.success())
        {
            return Err(io::ErrorKind::InvalidData.into());
        }
        let mut links = Vec::new();
        for (target, entry) in std::iter::once((active.clone(), current.clone()))
            .chain(entries.into_iter().map(|(entry, relative)| (current.join(relative), entry)))
        {
            if let Some(link) = Link::stage(&target, &entry)? {
                links.push(link);
            }
        }
        let replacing = active.exists();
        activate(&staged, &active)?;
        activated = true;
        for index in 0..links.len() {
            if let Err(error) = links[index].publish() {
                let mut rollback_error = None;
                for link in links[..index].iter().rev() {
                    if let Err(error) = link.rollback() {
                        rollback_error = Some(error);
                    }
                }
                let restored = if replacing { activate(&staged, &active) } else { std::fs::rename(&active, &staged) };
                restored?;
                activated = false;
                return Err(rollback_error.unwrap_or(error));
            }
        }
        Ok(())
    })();
    if !activated {
        let _ = std::fs::remove_dir_all(slot);
    }
    // LaunchServices doesn't find apps in hidden folders by itself. Unknown to
    // it, the first Local Network prompt names `herdr-core` with Apple's generic text.
    if result.is_ok() {
        let _ = Command::new(LSREGISTER).arg("-f").arg(&active).output();
    }
    result
}

pub fn select_core_candidate(exe: &Path) -> (PathBuf, super::core_exe::ExecutableSource) {
    if is_torcho(exe)
        && let Some(core) = exe.parent().map(|macos| macos.join("herdr-core"))
        && core.is_file()
    {
        return (core, super::core_exe::ExecutableSource::SiblingCore);
    }
    if let Some(root) = bundle(exe) {
        let base = base_directory(root);
        let current = base.join("current").join(EXECUTABLE);
        if current.exists() {
            return (current, super::core_exe::ExecutableSource::BundleCurrent);
        }
    }
    (exe.to_path_buf(), super::core_exe::ExecutableSource::RunningExe)
}

pub fn probe_bundle_identity(exe: &Path) -> (Option<String>, Option<String>, bool) {
    let Some(root) = bundle(exe) else {
        return (None, None, false);
    };
    let actual_bundle_id = Command::new("/usr/bin/codesign")
        .arg("-dvv")
        .arg(root)
        .output()
        .ok()
        .and_then(|out| {
            let text = String::from_utf8_lossy(&out.stderr);
            signing_info(&text).identifier.map(str::to_string)
        });
    let verified = verify(root, true).is_ok();
    let expected = if verified && actual_bundle_id.as_deref() == Some("dev.herdr.core.test") {
        "dev.herdr.core.test".to_string()
    } else {
        BUNDLE_ID.to_string()
    };
    (Some(expected), actual_bundle_id, verified)
}

pub fn core_executable(exe: &Path) -> PathBuf {
    // `torcho` ships beside the core in the same bundle: a client that starts a
    // core must run `herdr-core`, or its `serve` and `--hc-launchd` are usage errors.
    if is_torcho(exe)
        && let Some(core) = exe.parent().map(|macos| macos.join("herdr-core"))
        && core.is_file()
    {
        return core;
    }
    if let Some(root) = bundle(exe) {
        let base = base_directory(root);
        let current = base.join("current").join(EXECUTABLE);
        if current.is_file() && verify(&base.join("current"), true).is_ok() {
            return current;
        }
    }
    exe.to_path_buf()
}

fn is_torcho(exe: &Path) -> bool {
    exe.file_name() == Some(std::ffi::OsStr::new("torcho"))
}

pub fn installer_startup() -> bool {
    if std::env::args_os().nth(1).as_deref() != Some(std::ffi::OsStr::new("--hc-install-bundle")) {
        return false;
    }
    let args: Vec<_> = std::env::args_os().skip(2).collect();
    let result = if args.len() == 2 {
        install(Path::new(&args[0]), Path::new(&args[1]), |exe| {
            Command::new(exe).arg("--version").output().is_ok_and(|out| out.status.success())
        })
    } else {
        Err(io::Error::other("expected source executable and destination entry point"))
    };
    if let Err(error) = result {
        eprintln!("hc: bundle install failed: {error}");
        std::process::exit(1);
    }
    std::process::exit(0)
}

pub fn source_is_bundle(path: &Path) -> bool {
    bundle(path).is_some()
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn only_the_exact_bundle_executable_has_a_bundle_root() {
        assert_eq!(
            bundle(Path::new("/share/Torcho Core.app/Contents/MacOS/herdr-core")),
            Some(Path::new("/share/Torcho Core.app"))
        );
        for path in [
            "/bin/herdr-core",
            "/x.app/Contents/MacOS/herdr-core",
            "/x/Contents/MacOS/herdr-core",
            "/Torcho Core.app/Contents/MacOS/hc",
        ] {
            assert!(bundle(Path::new(path)).is_none(), "{path}");
        }
    }

    #[test]
    fn a_bundled_torcho_starts_the_core_beside_it() {
        let dir = crate::test_tmp().join(format!("bundle-core-exe-{}", std::process::id()));
        let macos = dir.join("Torcho Core.app/Contents/MacOS");
        std::fs::create_dir_all(&macos).unwrap();
        std::fs::write(macos.join("torcho"), b"not run here").unwrap();
        std::fs::write(macos.join("herdr-core"), b"not run here").unwrap();
        assert_eq!(core_executable(&macos.join("torcho")), macos.join("herdr-core"));
        std::fs::remove_file(macos.join("herdr-core")).unwrap();
        // A lone copy of torcho keeps running itself: there is no core beside it to start.
        assert_eq!(core_executable(&macos.join("torcho")), macos.join("torcho"));
        let _ = std::fs::remove_dir_all(&dir);
    }
    #[test]
    fn only_missing_processes_or_executables_are_safe_to_skip() {
        for code in [libc::ESRCH, libc::ENOENT] {
            assert!(executable_is_gone(&io::Error::from_raw_os_error(code)), "errno {code}");
        }
        for code in [libc::EPERM, libc::EACCES, libc::EIO] {
            assert!(!executable_is_gone(&io::Error::from_raw_os_error(code)), "errno {code}");
        }
        assert!(!executable_is_gone(&io::Error::other("unknown failure")));
    }

    #[test]
    fn live_paths_include_this_process() {
        let paths = live_executables().unwrap();
        assert!(paths.contains(&std::env::current_exe().unwrap().canonicalize().unwrap()));
    }

    #[test]
    fn local_path_allows_the_stable_local_identity_and_official_or_adhoc_signatures() {
        let info = signing_info("Identifier=dev.herdr.core\nAuthority=Torcho Local Dev\n");
        assert!(signature_allowed(true, &info, "Torcho Local Dev"));
        let adhoc = signing_info("Identifier=dev.herdr.core\nSignature=adhoc\n");
        assert!(signature_allowed(true, &adhoc, "Torcho Local Dev"));
        let official = signing_info(
            "Identifier=dev.herdr.core\nAuthority=Developer ID Application: Herdr (2W9652Q7QR)\nAuthority=Apple Root CA\n",
        );
        assert!(signature_allowed(true, &official, "Torcho Local Dev"));
        assert!(signature_allowed(false, &official, "Torcho Local Dev"));
    }

    #[test]
    fn remote_path_rejects_the_local_identity_and_adhoc_signatures() {
        let local = signing_info("Identifier=dev.herdr.core\nAuthority=Torcho Local Dev\n");
        assert!(!signature_allowed(false, &local, "Torcho Local Dev"));
        let adhoc = signing_info("Identifier=dev.herdr.core\nSignature=adhoc\n");
        assert!(!signature_allowed(false, &adhoc, "Torcho Local Dev"));
    }

    #[test]
    fn mismatched_bundle_id_or_certificate_identity_is_rejected() {
        let wrong_id = signing_info("Identifier=com.example.other\nAuthority=Torcho Local Dev\n");
        assert!(!signature_allowed(true, &wrong_id, "Torcho Local Dev"));
        let wrong_cert = signing_info("Identifier=dev.herdr.core\nAuthority=Other Local Dev\n");
        assert!(!signature_allowed(true, &wrong_cert, "Torcho Local Dev"));
        let wrong_team =
            signing_info("Identifier=dev.herdr.core\nAuthority=Developer ID Application: X (OTHERTEAM1)\n");
        assert!(!signature_allowed(true, &wrong_team, "Torcho Local Dev"));
        assert_eq!(local_identity_from(None), "Torcho Local Dev");
        assert_eq!(local_identity_from(Some("Custom Dev".to_string())), "Custom Dev");
        assert_eq!(local_identity_from(Some(String::new())), "Torcho Local Dev");
        assert_eq!(local_identity_from(Some("bad\"name".to_string())), "Torcho Local Dev");
        assert_eq!(
            local_requirement("Torcho Local Dev"),
            "=identifier \"dev.herdr.core\" and certificate leaf[subject.CN] = \"Torcho Local Dev\""
        );
    }

    #[test]
    fn another_vendor_is_not_a_core_release() {
        assert!(verify(Path::new("/bin/ls"), true).is_err());
    }

    #[test]
    fn bundle_base_is_shared_by_active_and_retained_paths() {
        for path in ["/share/core/active/Torcho Core.app", "/share/core/versions/123/Torcho Core.app"] {
            assert_eq!(base_directory(Path::new(path)), Path::new("/share/core"));
        }
    }

    #[test]
    fn atomic_activation_preserves_old_inodes_and_recovers_interrupted_slots() {
        use std::os::unix::fs::MetadataExt;
        let root = std::env::temp_dir().join(format!("hc-activation-{}", super::super::random_hex()));
        let active = root.join("active/Torcho Core.app");
        let versions = root.join("versions");
        let first = versions.join("first/Torcho Core.app");
        std::fs::create_dir_all(&first).unwrap();
        std::fs::create_dir_all(active.parent().unwrap()).unwrap();
        std::fs::write(first.join("image"), "A").unwrap();
        activate(&first, &active).unwrap();
        let inode = std::fs::metadata(active.join("image")).unwrap().ino();
        let second = versions.join("second/Torcho Core.app");
        std::fs::create_dir_all(&second).unwrap();
        std::fs::write(second.join("image"), "B").unwrap();
        activate(&second, &active).unwrap();
        assert_eq!(std::fs::read_to_string(active.join("image")).unwrap(), "B");
        assert_eq!(std::fs::metadata(second.join("image")).unwrap().ino(), inode);
        assert!(activate(&root.join("missing"), &active).is_err());
        assert_eq!(std::fs::read_to_string(active.join("image")).unwrap(), "B");
        // A crash after the exchange leaves the old app in its staging slot.
        // Unknown process inventory must preserve it, just like a live holder.
        reclaim(&versions, Err(io::Error::other("unreadable process"))).unwrap();
        assert!(second.exists());
        reclaim(&versions, Ok(vec![second.join(EXECUTABLE)])).unwrap();
        assert!(second.exists());
        reclaim(&versions, Ok(vec![])).unwrap();
        assert!(!second.exists());
        assert!(active.exists());
        std::fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn reclaim_keeps_live_bundles_and_removes_unused_ones() {
        let root = std::env::temp_dir().join(format!("hc-previous-{}", super::super::random_hex()));
        let active = root.join("active/Torcho Core.app/Contents/MacOS");
        std::fs::create_dir_all(&active).unwrap();
        std::fs::create_dir_all(root.join("unused/Torcho Core.app")).unwrap();
        reclaim(&root, Ok(vec![active.join("herdr-core")])).unwrap();
        assert!(active.exists());
        assert!(!root.join("unused").exists());
        std::fs::remove_dir_all(root).unwrap();
    }
}

