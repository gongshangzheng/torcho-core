//! Shared dependency lockfile byte-for-byte verification, Python editable
//! boundary checks, isolated writeback guards, and worktree-scoped package
//! manager environment variables.

use crate::orchestration::provisioning::rules::{NormalizedRelPath, map_fs_link_error};
use crate::orchestration::provisioning::{KIND_DEPS_WRITEBACK, KIND_LOCKFILE_DRIFT};
use crate::platform::fs_link::{self, EntryKind};
use crate::rpc::RpcError;
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

pub const DEPS_GUARD_DIR: &str = ".torcho-deps";
pub const ENV_PNPM_HOME: &str = "PNPM_HOME";
pub const ENV_NPM_STORE_DIR: &str = "npm_config_store_dir";
pub const ENV_NPM_CACHE: &str = "npm_config_cache";
pub const ENV_NPM_PREFER_OFFLINE: &str = "npm_config_prefer_offline";

pub const RESERVED_GUARD_ENV_KEYS: &[&str] = &[ENV_PNPM_HOME, ENV_NPM_STORE_DIR, ENV_NPM_CACHE, ENV_NPM_PREFER_OFFLINE];

pub fn guard_env_for_worktree(worktree_root: &Path) -> BTreeMap<String, String> {
    let base = worktree_root.join(DEPS_GUARD_DIR);
    BTreeMap::from([
        (ENV_PNPM_HOME.to_string(), base.join("pnpm").to_string_lossy().into_owned()),
        (ENV_NPM_STORE_DIR.to_string(), base.join("pnpm-store").to_string_lossy().into_owned()),
        (ENV_NPM_CACHE.to_string(), base.join("npm-cache").to_string_lossy().into_owned()),
        (ENV_NPM_PREFER_OFFLINE.to_string(), "true".to_string()),
    ])
}

fn lockfile_drift(message: impl Into<String>) -> RpcError {
    RpcError::new(
        KIND_LOCKFILE_DRIFT,
        message,
        "align lockfiles with the main checkout or switch dependency strategy to \"isolated\"",
    )
}

fn read_contained_regular_file(root: &Path, rel: &NormalizedRelPath, side: &str) -> Result<Vec<u8>, RpcError> {
    let resolved = fs_link::ensure_contained_within(root, rel.as_path()).map_err(map_fs_link_error)?;
    let inspection = fs_link::inspect_link(&resolved).map_err(map_fs_link_error)?;
    match inspection.kind {
        EntryKind::File => std::fs::read(&resolved).map_err(|e| {
            lockfile_drift(format!("failed to read lockfile {rel} in {side} ({}): {e}", resolved.display()))
        }),
        EntryKind::Missing => Err(lockfile_drift(format!("lockfile {rel} is missing in {side}"))),
        other => Err(lockfile_drift(format!("lockfile {rel} in {side} must be a regular file (found {other})"))),
    }
}

pub fn verify_lockfiles_byte_for_byte(
    main_checkout: &Path,
    worktree_path: &Path,
    lockfiles: &[NormalizedRelPath],
) -> Result<(), RpcError> {
    if lockfiles.is_empty() {
        return Err(lockfile_drift(
            "shared dependency linking requires at least one declared lockfile for byte-for-byte verification",
        ));
    }
    for lf in lockfiles {
        let main_bytes = read_contained_regular_file(main_checkout, lf, "main checkout")?;
        let wt_bytes = read_contained_regular_file(worktree_path, lf, "target worktree")?;
        if main_bytes != wt_bytes {
            return Err(lockfile_drift(format!(
                "lockfile {lf} differs byte-for-byte between main checkout and target worktree"
            )));
        }
    }
    Ok(())
}

pub fn check_isolated_no_main_link_writeback(
    main_checkout: &Path,
    worktree_path: &Path,
    dep_rel: &NormalizedRelPath,
) -> Result<(), RpcError> {
    let dest = fs_link::ensure_parent_within(worktree_path, dep_rel.as_path()).map_err(map_fs_link_error)?;
    let inspection = fs_link::inspect_link(&dest).map_err(map_fs_link_error)?;
    if !inspection.is_link() {
        return Ok(());
    }
    let canonical_main = fs_link::resolve_physical_ancestor(main_checkout).map_err(map_fs_link_error)?;
    let resolved_target = match inspection.resolved_target {
        Some(target) => target,
        None => match inspection.target {
            Some(raw) => {
                let anchored = if raw.is_absolute() { raw } else { dest.parent().unwrap_or(worktree_path).join(raw) };
                fs_link::resolve_physical_ancestor(&anchored).map_err(map_fs_link_error)?
            }
            None => return Ok(()),
        },
    };
    if resolved_target == canonical_main || resolved_target.starts_with(&canonical_main) {
        return Err(RpcError::new(
            KIND_DEPS_WRITEBACK,
            format!(
                "isolated dependency path {dep_rel} links into main checkout ({}), risking store writeback",
                resolved_target.display()
            ),
            "remove the link to the main checkout before provisioning an isolated dependency environment",
        ));
    }
    Ok(())
}

pub fn verify_python_shared_env(
    main_checkout: &Path,
    worktree_path: &Path,
    venv_dir: &Path,
    check_editable_boundary: bool,
) -> Result<(), RpcError> {
    let has_venv_cfg = venv_dir.join("pyvenv.cfg").is_file();
    let has_conda_meta = venv_dir.join("conda-meta").is_dir();
    if !has_venv_cfg && !has_conda_meta {
        return Err(lockfile_drift(format!(
            "shared python environment {} lacks both pyvenv.cfg and conda-meta",
            venv_dir.display()
        )));
    }
    if !check_editable_boundary {
        return Ok(());
    }

    let canonical_main = fs_link::resolve_physical_ancestor(main_checkout).map_err(map_fs_link_error)?;
    let canonical_worktree = fs_link::resolve_physical_ancestor(worktree_path).map_err(map_fs_link_error)?;

    for site_packages in find_site_packages_dirs(venv_dir) {
        check_site_packages_editable_entries(&site_packages, &canonical_main, &canonical_worktree)?;
    }
    Ok(())
}

fn find_site_packages_dirs(venv_dir: &Path) -> Vec<PathBuf> {
    let mut found = Vec::new();
    let win_site = venv_dir.join("Lib").join("site-packages");
    if win_site.is_dir() {
        found.push(win_site);
    }
    for lib_name in ["lib", "lib64"] {
        let lib_dir = venv_dir.join(lib_name);
        let Ok(entries) = std::fs::read_dir(&lib_dir) else { continue };
        for entry in entries.flatten() {
            let name = entry.file_name();
            if name.to_string_lossy().starts_with("python") {
                let sp = entry.path().join("site-packages");
                if sp.is_dir() {
                    found.push(sp);
                }
            }
        }
    }
    found
}

fn check_site_packages_editable_entries(
    site_packages: &Path,
    canonical_main: &Path,
    canonical_worktree: &Path,
) -> Result<(), RpcError> {
    let Ok(entries) = std::fs::read_dir(site_packages) else { return Ok(()) };
    for entry in entries.flatten() {
        let path = entry.path();
        let name = entry.file_name().to_string_lossy().into_owned();
        if name.ends_with(".egg-link") && path.is_file() {
            if let Ok(text) = std::fs::read_to_string(&path)
                && let Some(first) = text.lines().map(str::trim).find(|line| !line.is_empty())
            {
                assert_editable_not_in_main(
                    &resolve_editable_ref(site_packages, first),
                    &path,
                    canonical_main,
                    canonical_worktree,
                )?;
            }
        } else if name.ends_with(".pth") && path.is_file() {
            if let Ok(text) = std::fs::read_to_string(&path) {
                for line in text.lines().map(str::trim) {
                    if line.is_empty()
                        || line.starts_with('#')
                        || line.starts_with("import ")
                        || line.starts_with("import\t")
                    {
                        continue;
                    }
                    assert_editable_not_in_main(
                        &resolve_editable_ref(site_packages, line),
                        &path,
                        canonical_main,
                        canonical_worktree,
                    )?;
                }
            }
        } else if name.ends_with(".dist-info") && path.is_dir() {
            let direct_url = path.join("direct_url.json");
            if direct_url.is_file()
                && let Ok(text) = std::fs::read_to_string(&direct_url)
                && let Ok(val) = serde_json::from_str::<serde_json::Value>(&text)
                && val.get("dir_info").and_then(|d| d.get("editable")).and_then(|e| e.as_bool()) == Some(true)
                && let Some(url) = val.get("url").and_then(|u| u.as_str())
                && let Some(decoded) = parse_file_url_path(url)
            {
                assert_editable_not_in_main(&decoded, &direct_url, canonical_main, canonical_worktree)?;
            }
        }
    }
    Ok(())
}

fn resolve_editable_ref(site_packages: &Path, raw: &str) -> PathBuf {
    let p = PathBuf::from(raw);
    if p.is_absolute() { p } else { site_packages.join(p) }
}

fn parse_file_url_path(url: &str) -> Option<PathBuf> {
    let rest = url.strip_prefix("file://")?;
    let stripped = rest.strip_prefix("localhost").unwrap_or(rest);
    let decoded = percent_decode(stripped);
    let bytes = decoded.as_bytes();
    if bytes.len() >= 3 && bytes[0] == b'/' && bytes[1].is_ascii_alphabetic() && bytes[2] == b':' {
        Some(PathBuf::from(&decoded[1..]))
    } else {
        Some(PathBuf::from(decoded))
    }
}

fn percent_decode(input: &str) -> String {
    let bytes = input.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'%'
            && i + 2 < bytes.len()
            && let (Some(hi), Some(lo)) = (hex_val(bytes[i + 1]), hex_val(bytes[i + 2]))
        {
            out.push((hi << 4) | lo);
            i += 3;
            continue;
        }
        out.push(bytes[i]);
        i += 1;
    }
    String::from_utf8_lossy(&out).into_owned()
}

fn hex_val(b: u8) -> Option<u8> {
    match b {
        b'0'..=b'9' => Some(b - b'0'),
        b'a'..=b'f' => Some(b - b'a' + 10),
        b'A'..=b'F' => Some(b - b'A' + 10),
        _ => None,
    }
}

fn assert_editable_not_in_main(
    target: &Path,
    descriptor: &Path,
    canonical_main: &Path,
    canonical_worktree: &Path,
) -> Result<(), RpcError> {
    let resolved = fs_link::resolve_physical_ancestor(target).unwrap_or_else(|_| target.to_path_buf());
    if resolved.starts_with(canonical_main) && !resolved.starts_with(canonical_worktree) {
        return Err(lockfile_drift(format!(
            "python shared venv editable install in {} points into main checkout ({}) instead of target worktree",
            descriptor.display(),
            resolved.display()
        )));
    }
    Ok(())
}
