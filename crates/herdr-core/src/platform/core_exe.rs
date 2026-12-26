//! Verified executable resolution for Core autostart.
//!
//! Selection never consults `PATH`, shell aliases, relative paths, or the
//! current working directory. Failures belong to a closed four-variant set.

use std::fmt;
use std::io;
use std::path::{Path, PathBuf};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ExecutableSource {
    RunningExe,
    SiblingCore,
    BundleCurrent,
    AuthorizedInstallRoot,
}

impl ExecutableSource {
    pub fn name(self) -> &'static str {
        match self {
            Self::RunningExe => "running_exe",
            Self::SiblingCore => "sibling_core",
            Self::BundleCurrent => "bundle_current",
            Self::AuthorizedInstallRoot => "authorized_install_root",
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ExecutableEvidence {
    pub path: PathBuf,
    pub source: ExecutableSource,
    pub version: String,
    pub bundle_id: Option<String>,
    pub inode: Option<u64>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ResolveExecutableError {
    MissingExecutable {
        path: PathBuf,
        reason: String,
    },
    WrongBundle {
        path: PathBuf,
        expected_bundle_id: String,
        actual_bundle_id: Option<String>,
        reason: String,
    },
    PermissionDenied {
        path: PathBuf,
        reason: String,
    },
    VersionMismatch {
        path: PathBuf,
        expected: String,
        actual: String,
    },
}

impl ResolveExecutableError {
    pub fn kind(&self) -> &'static str {
        match self {
            Self::MissingExecutable { .. } => "missing_executable",
            Self::WrongBundle { .. } => "wrong_bundle",
            Self::PermissionDenied { .. } => "permission_denied",
            Self::VersionMismatch { .. } => "version_mismatch",
        }
    }

    pub fn into_io_error(self) -> io::Error {
        let kind = match &self {
            Self::MissingExecutable { .. } => io::ErrorKind::NotFound,
            Self::PermissionDenied { .. } => io::ErrorKind::PermissionDenied,
            Self::WrongBundle { .. } | Self::VersionMismatch { .. } => io::ErrorKind::InvalidData,
        };
        io::Error::new(kind, format!("{}: {self}", self.kind()))
    }
}

impl fmt::Display for ResolveExecutableError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::MissingExecutable { path, reason } => write!(f, "{} ({reason})", path.display()),
            Self::WrongBundle { path, expected_bundle_id, actual_bundle_id, reason } => write!(
                f,
                "{} expected bundle {expected_bundle_id:?}, observed {} ({reason})",
                path.display(),
                actual_bundle_id.as_deref().unwrap_or("none")
            ),
            Self::PermissionDenied { path, reason } => write!(f, "{} ({reason})", path.display()),
            Self::VersionMismatch { path, expected, actual } => {
                write!(f, "{} expected version {expected:?}, observed {actual:?}", path.display())
            }
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ExecutableProbe {
    pub path: PathBuf,
    pub source: ExecutableSource,
    pub exists: bool,
    pub is_file: bool,
    pub is_absolute: bool,
    pub readable: bool,
    pub executable: bool,
    pub is_wrapper_script: bool,
    pub version: Option<String>,
    pub expected_bundle_id: Option<String>,
    pub actual_bundle_id: Option<String>,
    pub bundle_verified: bool,
    pub inode: Option<u64>,
}

/// Pure decision function: rejects relative paths, missing targets, wrapper
/// scripts, unreadable/non-executable files, mismatched bundle identities, and
/// version mismatches without consulting `PATH` or the working directory.
pub fn decide_executable(
    probe: &ExecutableProbe,
    expected_version: &str,
) -> Result<ExecutableEvidence, ResolveExecutableError> {
    if !probe.is_absolute {
        return Err(ResolveExecutableError::MissingExecutable {
            path: probe.path.clone(),
            reason: "relative paths are rejected; PATH and working directory are never consulted".into(),
        });
    }
    if !probe.exists || !probe.is_file {
        return Err(ResolveExecutableError::MissingExecutable {
            path: probe.path.clone(),
            reason: "executable file does not exist".into(),
        });
    }
    if !probe.readable || !probe.executable {
        return Err(ResolveExecutableError::PermissionDenied {
            path: probe.path.clone(),
            reason: if !probe.readable { "file is not readable" } else { "file is not executable" }.into(),
        });
    }
    if probe.is_wrapper_script {
        return Err(ResolveExecutableError::MissingExecutable {
            path: probe.path.clone(),
            reason: "wrapper scripts are not valid core executables".into(),
        });
    }
    if let Some(expected_bundle_id) = &probe.expected_bundle_id
        && (!probe.bundle_verified || probe.actual_bundle_id.as_deref() != Some(expected_bundle_id.as_str()))
    {
        return Err(ResolveExecutableError::WrongBundle {
            path: probe.path.clone(),
            expected_bundle_id: expected_bundle_id.clone(),
            actual_bundle_id: probe.actual_bundle_id.clone(),
            reason: if probe.actual_bundle_id.as_deref() != Some(expected_bundle_id.as_str()) {
                "bundle identifier mismatch"
            } else {
                "bundle signature verification failed"
            }
            .into(),
        });
    }
    if let Some(actual_version) = &probe.version
        && actual_version != expected_version
    {
        return Err(ResolveExecutableError::VersionMismatch {
            path: probe.path.clone(),
            expected: expected_version.to_string(),
            actual: actual_version.clone(),
        });
    }
    Ok(ExecutableEvidence {
        path: probe.path.clone(),
        source: probe.source,
        version: probe.version.clone().unwrap_or_else(|| expected_version.to_string()),
        bundle_id: probe.actual_bundle_id.clone(),
        inode: probe.inode,
    })
}

fn is_wrapper_script(path: &Path) -> (bool, bool) {
    use std::io::Read;
    let Ok(mut file) = std::fs::File::open(path) else {
        return (false, false);
    };
    let mut prefix = [0u8; 2];
    match file.read(&mut prefix) {
        Ok(2) => (true, prefix == *b"#!"),
        Ok(_) => (true, false),
        Err(_) => (false, false),
    }
}

fn probe_executable(path: PathBuf, source: ExecutableSource) -> ExecutableProbe {
    let is_absolute = path.is_absolute();
    let meta = std::fs::metadata(&path);
    let (exists, is_file, executable, inode) = match meta {
        Ok(meta) => {
            #[cfg(unix)]
            let (executable, inode) = {
                use std::os::unix::fs::MetadataExt;
                use std::os::unix::fs::PermissionsExt;
                (meta.permissions().mode() & 0o111 != 0, Some(meta.ino()))
            };
            #[cfg(not(unix))]
            let (executable, inode) = (meta.is_file(), None);
            (true, meta.is_file(), executable, inode)
        }
        Err(_) => (false, false, false, None),
    };
    let (readable, is_wrapper_script) =
        if exists && is_file { is_wrapper_script(&path) } else { (false, false) };
    #[cfg(target_os = "macos")]
    let (expected_bundle_id, actual_bundle_id, bundle_verified) =
        if exists && is_file { super::macos_bundle::probe_bundle_identity(&path) } else { (None, None, false) };
    #[cfg(not(target_os = "macos"))]
    let (expected_bundle_id, actual_bundle_id, bundle_verified) = (None, None, false);
    ExecutableProbe {
        path,
        source,
        exists,
        is_file,
        is_absolute,
        readable,
        executable,
        is_wrapper_script,
        version: None,
        expected_bundle_id,
        actual_bundle_id,
        bundle_verified,
        inode,
    }
}

fn probe_executable_version(path: &Path) -> Option<String> {
    let name = path.file_name()?.to_str()?;
    if name != "herdr-core" && name != "herdr-core.exe" {
        return None;
    }
    let out = std::process::Command::new(path).arg("--version").output().ok()?;
    if !out.status.success() {
        return None;
    }
    let text = String::from_utf8_lossy(&out.stdout);
    text.split_whitespace().last().map(str::to_string)
}

/// Resolve and verify the Core executable to launch for autostart.
pub fn resolve_core_executable(
    running_exe: &Path,
    authorized_root: Option<&Path>,
    expected_version: &str,
) -> Result<ExecutableEvidence, ResolveExecutableError> {
    let (candidate, source) = if let Some(root) = authorized_root {
        if !root.is_absolute() {
            return Err(ResolveExecutableError::MissingExecutable {
                path: root.to_path_buf(),
                reason: "authorized install root must be absolute".into(),
            });
        }
        #[cfg(target_os = "macos")]
        let path = root.join(super::macos_bundle::EXECUTABLE);
        #[cfg(all(not(target_os = "macos"), not(windows)))]
        let path = root.join("herdr-core");
        #[cfg(windows)]
        let path = root.join("herdr-core.exe");
        (path, ExecutableSource::AuthorizedInstallRoot)
    } else {
        #[cfg(target_os = "macos")]
        {
            super::macos_bundle::select_core_candidate(running_exe)
        }
        #[cfg(not(target_os = "macos"))]
        {
            (running_exe.to_path_buf(), ExecutableSource::RunningExe)
        }
    };
    let mut probe = probe_executable(candidate, source);
    let initial = decide_executable(&probe, expected_version)?;
    if probe.version.is_none() {
        probe.version = probe_executable_version(&initial.path);
        return decide_executable(&probe, expected_version);
    }
    Ok(initial)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn valid_probe(path: &str) -> ExecutableProbe {
        ExecutableProbe {
            path: PathBuf::from(path),
            source: ExecutableSource::RunningExe,
            exists: true,
            is_file: true,
            is_absolute: true,
            readable: true,
            executable: true,
            is_wrapper_script: false,
            version: Some("0.1.23".into()),
            expected_bundle_id: None,
            actual_bundle_id: None,
            bundle_verified: false,
            inode: Some(42),
        }
    }

    #[test]
    fn decision_rejects_relative_missing_wrapper_permissions_bundle_and_version_errors() {
        let mut rel = valid_probe("herdr-core");
        rel.is_absolute = false;
        assert_eq!(decide_executable(&rel, "0.1.23").unwrap_err().kind(), "missing_executable");

        let mut missing = valid_probe("/opt/torcho/herdr-core");
        missing.exists = false;
        assert_eq!(decide_executable(&missing, "0.1.23").unwrap_err().kind(), "missing_executable");

        let mut wrapper = valid_probe("/opt/torcho/herdr-core");
        wrapper.is_wrapper_script = true;
        assert_eq!(decide_executable(&wrapper, "0.1.23").unwrap_err().kind(), "missing_executable");

        let mut denied = valid_probe("/opt/torcho/herdr-core");
        denied.executable = false;
        assert_eq!(decide_executable(&denied, "0.1.23").unwrap_err().kind(), "permission_denied");

        let mut unreadable = valid_probe("/opt/torcho/herdr-core");
        unreadable.readable = false;
        assert_eq!(decide_executable(&unreadable, "0.1.23").unwrap_err().kind(), "permission_denied");

        let mut wrong_bundle = valid_probe("/opt/Torcho Core.app/Contents/MacOS/herdr-core");
        wrong_bundle.expected_bundle_id = Some("dev.herdr.core".into());
        wrong_bundle.actual_bundle_id = Some("com.example.other".into());
        wrong_bundle.bundle_verified = true;
        let err = decide_executable(&wrong_bundle, "0.1.23").unwrap_err();
        assert_eq!(err.kind(), "wrong_bundle");
        match err {
            ResolveExecutableError::WrongBundle { expected_bundle_id, actual_bundle_id, .. } => {
                assert_eq!(expected_bundle_id, "dev.herdr.core");
                assert_eq!(actual_bundle_id.as_deref(), Some("com.example.other"));
            }
            other => panic!("expected WrongBundle, got {other:?}"),
        }

        let mut mismatch = valid_probe("/opt/torcho/herdr-core");
        mismatch.version = Some("0.1.22".into());
        assert_eq!(decide_executable(&mismatch, "0.1.23").unwrap_err().kind(), "version_mismatch");

        let ok = decide_executable(&valid_probe("/opt/torcho/herdr-core"), "0.1.23").unwrap();
        assert_eq!(ok.path, Path::new("/opt/torcho/herdr-core"));
        assert_eq!(ok.source, ExecutableSource::RunningExe);
        assert_eq!(ok.version, "0.1.23");
        assert_eq!(ok.inode, Some(42));
    }

    #[cfg(unix)]
    #[test]
    fn resolve_ignores_nearby_cwd_binary_and_rejects_wrapper_and_non_executable() {
        use std::os::unix::fs::PermissionsExt;
        let root = crate::test_tmp().join(format!("hc-core-exe-{}", super::super::random_hex()));
        std::fs::create_dir_all(&root).unwrap();
        let wrapper = root.join("herdr-core-wrapper");
        std::fs::write(&wrapper, b"#!/bin/sh\nexec /bin/false\n").unwrap();
        std::fs::set_permissions(&wrapper, std::fs::Permissions::from_mode(0o755)).unwrap();
        assert_eq!(
            resolve_core_executable(&wrapper, None, env!("CARGO_PKG_VERSION")).unwrap_err().kind(),
            "missing_executable"
        );

        let noexec = root.join("herdr-core-noexec");
        std::fs::write(&noexec, b"\x7fELFnot-run").unwrap();
        std::fs::set_permissions(&noexec, std::fs::Permissions::from_mode(0o644)).unwrap();
        assert_eq!(
            resolve_core_executable(&noexec, None, env!("CARGO_PKG_VERSION")).unwrap_err().kind(),
            "permission_denied"
        );

        let running = std::env::current_exe().unwrap().canonicalize().unwrap();
        let evidence = resolve_core_executable(&running, None, env!("CARGO_PKG_VERSION")).unwrap();
        assert_eq!(evidence.path, running);
        assert_eq!(evidence.source, ExecutableSource::RunningExe);
        assert!(evidence.inode.is_some());

        let rel_root = Path::new("relative-install-root");
        assert_eq!(
            resolve_core_executable(&running, Some(rel_root), env!("CARGO_PKG_VERSION")).unwrap_err().kind(),
            "missing_executable"
        );

        let _ = std::fs::remove_dir_all(&root);
    }
}
