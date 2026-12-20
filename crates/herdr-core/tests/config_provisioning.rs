use herdr_core::config::{
    Config, ENV_SHARED_ROOT, ENV_WORKTREE_ROOT, KIND_PROVISIONING_OVERRIDE_UNCONFIGURED, KIND_SHARED_ROOT_UNCONFIGURED,
    KIND_WORKTREE_ROOT_UNCONFIGURED, load, resolve_host_provisioning_roots, resolve_provisioning_override,
    resolve_provisioning_overrides, resolve_shared_root, resolve_worktree_root,
};
use std::collections::BTreeMap;
use std::ffi::{OsStr, OsString};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::{Mutex, MutexGuard};

const LEGACY_WORKTREE_ROOT_ENV: &str = "HC_ORCH_WORKTREE_ROOT";
static ENV_LOCK: Mutex<()> = Mutex::new(());

struct EnvGuard {
    _lock: MutexGuard<'static, ()>,
    saved: Vec<(&'static str, Option<OsString>)>,
}

impl EnvGuard {
    fn clear() -> Self {
        let lock = ENV_LOCK.lock().unwrap_or_else(|e| e.into_inner());
        let keys = [ENV_WORKTREE_ROOT, ENV_SHARED_ROOT, LEGACY_WORKTREE_ROOT_ENV];
        let saved = keys.iter().map(|&k| (k, std::env::var_os(k))).collect();
        for &k in &keys {
            // SAFETY: serialized by `ENV_LOCK` across all tests in this binary.
            unsafe { std::env::remove_var(k) };
        }
        Self { _lock: lock, saved }
    }

    fn set(&self, key: &'static str, value: impl AsRef<OsStr>) {
        // SAFETY: `self._lock` holds `ENV_LOCK` for the lifetime of this guard.
        unsafe { std::env::set_var(key, value) };
    }

    fn remove(&self, key: &'static str) {
        // SAFETY: `self._lock` holds `ENV_LOCK` for the lifetime of this guard.
        unsafe { std::env::remove_var(key) };
    }
}

impl Drop for EnvGuard {
    fn drop(&mut self) {
        for (k, v) in self.saved.drain(..) {
            // SAFETY: `self._lock` is still held until after `drop` returns.
            unsafe {
                match v {
                    Some(val) => std::env::set_var(k, val),
                    None => std::env::remove_var(k),
                }
            }
        }
    }
}

struct TempDir {
    path: PathBuf,
}

impl TempDir {
    fn new(tag: &str) -> Self {
        static NEXT: AtomicU32 = AtomicU32::new(0);
        let base = std::env::var_os("HC_TEST_TMPDIR")
            .map(PathBuf::from)
            .unwrap_or_else(|| if cfg!(unix) { PathBuf::from("/var/tmp") } else { std::env::temp_dir() });
        let path =
            base.join(format!("hc-cfg-prov-{tag}-{}-{}", std::process::id(), NEXT.fetch_add(1, Ordering::Relaxed)));
        let _ = std::fs::remove_dir_all(&path);
        std::fs::create_dir_all(&path).unwrap();
        Self { path }
    }

    fn config_path(&self) -> PathBuf {
        self.path.join("config.toml")
    }

    fn write_config(&self, content: &str) -> PathBuf {
        let path = self.config_path();
        std::fs::write(&path, content).unwrap();
        path
    }

    fn abs(&self, name: &str) -> PathBuf {
        self.path.join(name)
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.path);
    }
}

fn toml_string(path: &Path) -> String {
    serde_json::to_string(path.to_string_lossy().as_ref()).unwrap()
}

#[test]
fn worktree_root_env_overrides_config_and_ignores_legacy_env() {
    let env = EnvGuard::clear();
    let dir = TempDir::new("worktree");
    let cfg = dir.config_path();

    assert_eq!(resolve_worktree_root(&cfg).unwrap_err().kind, KIND_WORKTREE_ROOT_UNCONFIGURED);

    let legacy_dir = dir.abs("legacy-worktrees");
    env.set(LEGACY_WORKTREE_ROOT_ENV, &legacy_dir);
    assert_eq!(resolve_worktree_root(&cfg).unwrap_err().kind, KIND_WORKTREE_ROOT_UNCONFIGURED);

    let cfg_dir = dir.abs("cfg-worktrees");
    dir.write_config(&format!("worktree_root = {}\n", toml_string(&cfg_dir)));
    assert_eq!(resolve_worktree_root(&cfg).unwrap(), cfg_dir);

    let env_dir = dir.abs("env-worktrees");
    env.set(ENV_WORKTREE_ROOT, &env_dir);
    assert_eq!(resolve_worktree_root(&cfg).unwrap(), env_dir);

    env.set(ENV_WORKTREE_ROOT, "   ");
    assert_eq!(resolve_worktree_root(&cfg).unwrap(), cfg_dir);

    env.set(ENV_WORKTREE_ROOT, "relative/worktrees");
    assert_eq!(resolve_worktree_root(&cfg).unwrap_err().kind, "invalid_params");

    env.remove(ENV_WORKTREE_ROOT);
    for bad in ["relative/worktrees", "./worktrees", "../worktrees", "~/worktrees"] {
        dir.write_config(&format!("worktree_root = {bad:?}\n"));
        assert_eq!(resolve_worktree_root(&cfg).unwrap_err().kind, "invalid_params", "{bad}");
    }
}

#[test]
fn shared_root_env_overrides_config_and_fails_closed_when_unconfigured() {
    let env = EnvGuard::clear();
    let dir = TempDir::new("shared");
    let cfg = dir.config_path();

    assert_eq!(resolve_shared_root(&cfg).unwrap_err().kind, KIND_SHARED_ROOT_UNCONFIGURED);

    env.set(LEGACY_WORKTREE_ROOT_ENV, dir.abs("legacy-worktrees"));
    env.set(ENV_WORKTREE_ROOT, dir.abs("worktrees"));
    assert_eq!(resolve_shared_root(&cfg).unwrap_err().kind, KIND_SHARED_ROOT_UNCONFIGURED);

    dir.write_config("shared_root = \"   \"\n");
    assert_eq!(resolve_shared_root(&cfg).unwrap_err().kind, KIND_SHARED_ROOT_UNCONFIGURED);

    let cfg_shared = dir.abs("cfg-shared");
    dir.write_config(&format!("shared_root = {}\n", toml_string(&cfg_shared)));
    assert_eq!(resolve_shared_root(&cfg).unwrap(), cfg_shared);

    let env_shared = dir.abs("env-shared");
    env.set(ENV_SHARED_ROOT, &env_shared);
    assert_eq!(resolve_shared_root(&cfg).unwrap(), env_shared);

    env.set(ENV_SHARED_ROOT, " \t ");
    assert_eq!(resolve_shared_root(&cfg).unwrap(), cfg_shared);

    env.set(ENV_SHARED_ROOT, "relative/shared");
    assert_eq!(resolve_shared_root(&cfg).unwrap_err().kind, "invalid_params");

    env.remove(ENV_SHARED_ROOT);
    for bad in ["relative/shared", "./shared", "../shared", "~/shared"] {
        dir.write_config(&format!("shared_root = {bad:?}\n"));
        assert_eq!(resolve_shared_root(&cfg).unwrap_err().kind, "invalid_params", "{bad}");
    }
}

#[test]
fn host_provisioning_roots_allows_unset_shared_root_until_referenced() {
    let env = EnvGuard::clear();
    let dir = TempDir::new("roots");
    let cfg = dir.config_path();

    let empty = resolve_host_provisioning_roots(&cfg).unwrap();
    assert_eq!(empty.shared_root, None);
    assert!(empty.overrides.is_empty());
    assert_eq!(empty.shared_root().unwrap_err().kind, KIND_SHARED_ROOT_UNCONFIGURED);
    assert_eq!(empty.resolve_logical_root("shared").unwrap_err().kind, KIND_SHARED_ROOT_UNCONFIGURED);
    assert_eq!(empty.resolve_logical_root("datasets_nvme").unwrap_err().kind, KIND_PROVISIONING_OVERRIDE_UNCONFIGURED);

    let nvme = dir.abs("nvme-datasets");
    dir.write_config(&format!("[provisioning.overrides]\ndatasets_nvme = {}\n", toml_string(&nvme)));
    let overrides_only = resolve_host_provisioning_roots(&cfg).unwrap();
    assert_eq!(overrides_only.shared_root, None);
    assert_eq!(overrides_only.resolve_logical_root("datasets_nvme").unwrap(), nvme.as_path());
    assert_eq!(overrides_only.resolve_logical_root("shared").unwrap_err().kind, KIND_SHARED_ROOT_UNCONFIGURED);

    let cfg_shared = dir.abs("cfg-shared");
    let env_shared = dir.abs("env-shared");
    dir.write_config(&format!(
        "shared_root = {}\n\n[provisioning.overrides]\ndatasets_nvme = {}\n",
        toml_string(&cfg_shared),
        toml_string(&nvme)
    ));
    env.set(ENV_SHARED_ROOT, &env_shared);
    let combined = resolve_host_provisioning_roots(&cfg).unwrap();
    assert_eq!(combined.resolve_logical_root("shared").unwrap(), env_shared.as_path());
    assert_eq!(combined.resolve_logical_root("datasets_nvme").unwrap(), nvme.as_path());
}

#[test]
fn provisioning_overrides_resolve_absolute_paths_and_reject_invalid_entries() {
    let _env = EnvGuard::clear();
    let dir = TempDir::new("overrides");
    let nvme = dir.abs("datasets-nvme");
    let models = dir.abs("models-local");
    let cache = dir.abs("hf-cache");
    let cfg = dir.write_config(&format!(
        "[provisioning.overrides]\n\
         datasets_nvme = {}\n\
         models-local = {}\n\
         \"hf.cache\" = {}\n",
        toml_string(&nvme),
        serde_json::to_string(&format!("  {}  ", models.display())).unwrap(),
        toml_string(&cache),
    ));

    let expected = BTreeMap::from([
        ("datasets_nvme".to_string(), nvme.clone()),
        ("hf.cache".to_string(), cache.clone()),
        ("models-local".to_string(), models.clone()),
    ]);
    assert_eq!(resolve_provisioning_overrides(&cfg).unwrap(), expected);
    assert_eq!(resolve_provisioning_override(&cfg, "datasets_nvme").unwrap(), nvme);
    assert_eq!(resolve_provisioning_override(&cfg, "models-local").unwrap(), models);
    assert_eq!(resolve_provisioning_override(&cfg, "hf.cache").unwrap(), cache);
    assert_eq!(
        resolve_provisioning_override(&cfg, "missing_ref").unwrap_err().kind,
        KIND_PROVISIONING_OVERRIDE_UNCONFIGURED
    );

    for bad_path in ["relative/datasets", "./datasets", "../datasets", "~/datasets", "", "   "] {
        dir.write_config(&format!("[provisioning.overrides]\ndatasets_nvme = {bad_path:?}\n"));
        assert_eq!(resolve_provisioning_overrides(&cfg).unwrap_err().kind, "invalid_params", "{bad_path}");
        assert_eq!(resolve_host_provisioning_roots(&cfg).unwrap_err().kind, "invalid_params", "{bad_path}");
    }

    for bad_key in ["shared", "main_checkout", "", "   ", " datasets ", "dir/sub", "dir\\sub", ".", "..", "has space"] {
        dir.write_config(&format!(
            "[provisioning.overrides]\n{} = {}\n",
            serde_json::to_string(bad_key).unwrap(),
            toml_string(&nvme)
        ));
        assert_eq!(resolve_provisioning_overrides(&cfg).unwrap_err().kind, "invalid_params", "{bad_key:?}");
    }

    dir.write_config("[provisioning]\nunknown_setting = true\n");
    assert_eq!(load(&cfg).unwrap_err().kind, "config");
}

#[test]
fn pure_config_deciding_methods_work_without_process_env() {
    let dir = TempDir::new("pure");
    let cfg_wt = dir.abs("cfg-wt");
    let env_wt = dir.abs("env-wt");
    let cfg_shared = dir.abs("cfg-shared");
    let env_shared = dir.abs("env-shared");
    let nvme = dir.abs("nvme");

    let config: Config = toml::from_str(&format!(
        "worktree_root = {}\n\
         shared_root = {}\n\n\
         [provisioning.overrides]\n\
         datasets_nvme = {}\n",
        toml_string(&cfg_wt),
        toml_string(&cfg_shared),
        toml_string(&nvme)
    ))
    .unwrap();

    assert_eq!(config.resolve_worktree_root_from(None).unwrap(), cfg_wt);
    assert_eq!(config.resolve_worktree_root_from(Some(env_wt.as_os_str())).unwrap(), env_wt);
    assert_eq!(config.resolve_shared_root_from(None).unwrap(), cfg_shared);
    assert_eq!(config.resolve_shared_root_from(Some(env_shared.as_os_str())).unwrap(), env_shared);

    let roots = config.host_provisioning_roots_from(Some(env_shared.as_os_str())).unwrap();
    assert_eq!(roots.resolve_logical_root("shared").unwrap(), env_shared.as_path());
    assert_eq!(roots.resolve_logical_root("datasets_nvme").unwrap(), nvme.as_path());
    assert_eq!(roots.resolve_logical_root("main_checkout").unwrap_err().kind, "invalid_params");
}

#[test]
fn corrupt_config_fails_closed_unless_env_root_overrides_directly() {
    let env = EnvGuard::clear();
    let dir = TempDir::new("corrupt");
    let cfg = dir.write_config("shared_root = [not valid toml\n");

    assert_eq!(resolve_worktree_root(&cfg).unwrap_err().kind, "config");
    assert_eq!(resolve_shared_root(&cfg).unwrap_err().kind, "config");
    assert_eq!(resolve_provisioning_overrides(&cfg).unwrap_err().kind, "config");
    assert_eq!(resolve_host_provisioning_roots(&cfg).unwrap_err().kind, "config");

    let env_wt = dir.abs("env-wt");
    let env_shared = dir.abs("env-shared");
    env.set(ENV_WORKTREE_ROOT, &env_wt);
    env.set(ENV_SHARED_ROOT, &env_shared);
    assert_eq!(resolve_worktree_root(&cfg).unwrap(), env_wt);
    assert_eq!(resolve_shared_root(&cfg).unwrap(), env_shared);
}
