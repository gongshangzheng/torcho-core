//! `~/.config/herdr-core/config.toml`. A missing file means defaults.

use crate::rpc::RpcError;
use serde::Deserialize;
use std::collections::BTreeMap;
use std::ffi::OsStr;
use std::io::{self, Write};
use std::path::{Path, PathBuf};
use std::time::Duration;

pub const ENV_WORKTREE_ROOT: &str = "TORCHO_WORKTREE_ROOT";
pub const ENV_SHARED_ROOT: &str = "TORCHO_SHARED_ROOT";
pub const KIND_WORKTREE_ROOT_UNCONFIGURED: &str = "worktree_root_unconfigured";
pub const KIND_SHARED_ROOT_UNCONFIGURED: &str = "shared_root_unconfigured";
pub const KIND_PROVISIONING_OVERRIDE_UNCONFIGURED: &str = "provisioning_override_unconfigured";

#[derive(Deserialize, Default, Debug, Clone, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct ProvisioningHostConfig {
    /// Host-local directory overrides keyed by repository logical root name.
    #[serde(default)]
    pub overrides: BTreeMap<String, String>,
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct HostProvisioningRoots {
    pub shared_root: Option<PathBuf>,
    pub overrides: BTreeMap<String, PathBuf>,
}

impl HostProvisioningRoots {
    pub fn shared_root(&self) -> Result<&Path, RpcError> {
        self.shared_root.as_deref().ok_or_else(shared_root_unconfigured)
    }

    pub fn override_root(&self, logical_name: &str) -> Result<&Path, RpcError> {
        let key = validate_override_key(logical_name)?;
        self.overrides.get(key).map(PathBuf::as_path).ok_or_else(|| {
            RpcError::new(
                KIND_PROVISIONING_OVERRIDE_UNCONFIGURED,
                format!("provisioning override {key:?} is not configured"),
                format!("set [provisioning.overrides].{key} in $HOME/.config/herdr-core/config.toml"),
            )
        })
    }

    pub fn resolve_logical_root(&self, logical_name: &str) -> Result<&Path, RpcError> {
        if logical_name == "shared" { self.shared_root() } else { self.override_root(logical_name) }
    }
}

#[derive(Deserialize, Default, Debug)]
pub struct Config {
    /// Executable and arguments for new shells (default: this machine's shell).
    pub shell: Option<Vec<String>>,
    /// The chord that detaches `hc attach`: `ctrl+<key>`, default `ctrl+\`.
    pub detach_key: Option<String>,
    /// Seconds a `wait` runs before it checks in (default 180).
    pub wait_timeout: Option<f64>,
    /// Notes to parent agents and `<hc>` tags on messages between agents, on
    /// or off (default on). Off: hc types nothing on its own.
    pub notes: Option<bool>,
    /// Seconds of quiet before a note (default 3); after Enter or a clear it goes in at once.
    #[serde(default, deserialize_with = "seconds")]
    pub notes_quiet: Option<Duration>,
    /// Seconds an unfinished draft holds sends and notes after the last key (default 60); 0 disables it.
    #[serde(default, deserialize_with = "seconds")]
    pub draft_wait: Option<Duration>,
    /// Initial size for terminals started without a size, `COLSxROWS` (default 200x120).
    pub headless: Option<String>,
    /// Scrollback kept per live terminal, in MB (default 5).
    pub history_mb: Option<f64>,
    /// After a kept program is lost, show its last saved screen above its replacement (default off).
    pub restore_screen: Option<bool>,
    /// Where the core listens (default under $XDG_RUNTIME_DIR). `HC_SOCKET` wins.
    pub socket: Option<String>,
    /// Seconds another machine gets to answer a call (a wait gets its own
    /// timeout on top), and to send anything at all before its line is
    /// given up and dialed again (default 30).
    pub machine_timeout: Option<f64>,
    /// Hosted Torcho Cloud control plane URL (default https://cloud.herdr.dev).
    pub cloud_url: Option<String>,
    /// Shared parent directory for `torcho` git worktrees; each workspace lives
    /// at `<worktree_root>/<repo>/<workspace>`. `TORCHO_WORKTREE_ROOT` wins.
    pub worktree_root: Option<String>,
    /// Host shared root directory for `torcho` worktree provisioning. `TORCHO_SHARED_ROOT` wins.
    pub shared_root: Option<String>,
    /// Host-local provisioning settings (`[provisioning.overrides]`).
    #[serde(default)]
    pub provisioning: ProvisioningHostConfig,
}

fn seconds<'de, D: serde::Deserializer<'de>>(d: D) -> Result<Option<Duration>, D::Error> {
    Option::<f64>::deserialize(d)?
        .map(|s| {
            if !s.is_finite() {
                return Err(serde::de::Error::custom("seconds must be finite and fit in a duration"));
            }
            Duration::try_from_secs_f64(s.max(0.0))
                .map_err(|_| serde::de::Error::custom("seconds must be finite and fit in a duration"))
        })
        .transpose()
}

impl Config {
    pub fn shell(&self) -> Result<Vec<String>, RpcError> {
        match &self.shell {
            None => Ok(crate::platform::own_shell()),
            Some(argv) if argv.first().is_some_and(|exe| !exe.is_empty()) => Ok(argv.clone()),
            Some(_) => Err(invalid("shell: give an executable and optional arguments, like [\"nu\"]".into())),
        }
    }

    pub fn headless(&self) -> Result<(u16, u16), RpcError> {
        let Some(spec) = &self.headless else { return Ok((200, 120)) };
        spec.split_once('x')
            .and_then(|(c, r)| Some((c.trim().parse().ok()?, r.trim().parse().ok()?)))
            .filter(|(c, r): &(u16, u16)| *c > 0 && *r > 0)
            .ok_or_else(|| invalid(format!("headless {spec:?}: use COLSxROWS, like \"200x120\"")))
    }

    pub fn machine_timeout(&self) -> std::time::Duration {
        std::time::Duration::from_secs_f64(self.machine_timeout.filter(|s| s.is_finite() && *s > 0.0).unwrap_or(30.0))
    }

    pub fn history_bytes(&self) -> usize {
        (self.history_mb.unwrap_or(5.0).max(0.0) * 1024.0 * 1024.0) as usize
    }

    pub fn cloud_url(&self) -> String {
        self.cloud_url
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .unwrap_or(crate::network::DEFAULT_CLOUD_URL)
            .to_string()
    }

    pub fn resolve_worktree_root_from(&self, env_value: Option<&OsStr>) -> Result<PathBuf, RpcError> {
        resolve_root_from("worktree_root", env_value, self.worktree_root.as_deref(), worktree_root_unconfigured)
    }

    pub fn resolve_shared_root_from(&self, env_value: Option<&OsStr>) -> Result<PathBuf, RpcError> {
        resolve_root_from("shared_root", env_value, self.shared_root.as_deref(), shared_root_unconfigured)
    }

    pub fn provisioning_overrides(&self) -> Result<BTreeMap<String, PathBuf>, RpcError> {
        let mut resolved = BTreeMap::new();
        for (key, raw) in &self.provisioning.overrides {
            let key = validate_override_key(key)?;
            let trimmed = raw.trim();
            if trimmed.is_empty() {
                return Err(RpcError::invalid_params(format!(
                    "provisioning.overrides.{key} must be a non-empty absolute path"
                )));
            }
            let path = validate_absolute_path(&format!("provisioning.overrides.{key}"), trimmed)?;
            resolved.insert(key.to_string(), path);
        }
        Ok(resolved)
    }

    pub fn host_provisioning_roots_from(
        &self,
        env_shared_root: Option<&OsStr>,
    ) -> Result<HostProvisioningRoots, RpcError> {
        let shared_root = match non_empty_os(env_shared_root).or_else(|| non_empty_str(self.shared_root.as_deref())) {
            Some(raw) => Some(validate_absolute_path("shared_root", &raw)?),
            None => None,
        };
        let overrides = self.provisioning_overrides()?;
        Ok(HostProvisioningRoots { shared_root, overrides })
    }
}

fn invalid(message: String) -> RpcError {
    RpcError::new("config", message, "fix ~/.config/herdr-core/config.toml")
}

pub fn load(path: &Path) -> Result<Config, RpcError> {
    match std::fs::read_to_string(path) {
        Ok(text) => toml::from_str(&text).map_err(|e| invalid(format!("{}: {e}", path.display()))),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(Config::default()),
        Err(e) => Err(invalid(format!("{}: {e}", path.display()))),
    }
}

fn worktree_root_unconfigured() -> RpcError {
    RpcError::new(
        KIND_WORKTREE_ROOT_UNCONFIGURED,
        "worktree_root is not configured",
        "set worktree_root in $HOME/.config/herdr-core/config.toml to the shared worktrees directory or set TORCHO_WORKTREE_ROOT",
    )
}

fn shared_root_unconfigured() -> RpcError {
    RpcError::new(
        KIND_SHARED_ROOT_UNCONFIGURED,
        "shared_root is not configured",
        "set shared_root in $HOME/.config/herdr-core/config.toml or set TORCHO_SHARED_ROOT",
    )
}

fn non_empty_os(value: Option<&OsStr>) -> Option<String> {
    value.map(|v| v.to_string_lossy().trim().to_string()).filter(|s| !s.is_empty())
}

fn non_empty_str(value: Option<&str>) -> Option<String> {
    value.map(str::trim).filter(|s| !s.is_empty()).map(str::to_string)
}

fn validate_absolute_path(label: &str, raw: &str) -> Result<PathBuf, RpcError> {
    if raw.contains('\0') {
        return Err(RpcError::invalid_params(format!("{label} {raw:?} must not contain NUL bytes")));
    }
    let path = PathBuf::from(raw);
    if !path.is_absolute() {
        return Err(RpcError::invalid_params(format!("{label} {raw:?} must be an absolute path")));
    }
    Ok(path)
}

fn validate_override_key(key: &str) -> Result<&str, RpcError> {
    let trimmed = key.trim();
    if trimmed.is_empty() || trimmed != key {
        return Err(RpcError::invalid_params(format!(
            "provisioning.overrides key {key:?} must be a non-empty identifier without surrounding whitespace"
        )));
    }
    if key == "shared" {
        return Err(RpcError::invalid_params(
            "provisioning.overrides key \"shared\" is reserved; configure shared_root or TORCHO_SHARED_ROOT instead",
        ));
    }
    if key == "main_checkout" {
        return Err(RpcError::invalid_params(
            "provisioning.overrides key \"main_checkout\" is reserved for the repository main checkout",
        ));
    }
    if matches!(key, "." | "..") || key.chars().any(|c| c.is_control() || c.is_whitespace() || matches!(c, '/' | '\\'))
    {
        return Err(RpcError::invalid_params(format!(
            "provisioning.overrides key {key:?} must be a logical root name without whitespace or path separators"
        )));
    }
    Ok(key)
}

fn resolve_root_from(
    label: &str,
    env_value: Option<&OsStr>,
    config_value: Option<&str>,
    missing: fn() -> RpcError,
) -> Result<PathBuf, RpcError> {
    let raw = non_empty_os(env_value).or_else(|| non_empty_str(config_value)).ok_or_else(missing)?;
    validate_absolute_path(label, &raw)
}

/// Resolves the managed worktree root from `TORCHO_WORKTREE_ROOT` or `config.toml`.
/// Refuses fail-closed with `worktree_root_unconfigured` when neither is set.
pub fn resolve_worktree_root(config_path: &Path) -> Result<PathBuf, RpcError> {
    if let Some(raw) = non_empty_os(std::env::var_os(ENV_WORKTREE_ROOT).as_deref()) {
        return validate_absolute_path("worktree_root", &raw);
    }
    load(config_path)?.resolve_worktree_root_from(None)
}

/// Resolves the host shared root from `TORCHO_SHARED_ROOT` or `config.toml`.
/// Refuses fail-closed with `shared_root_unconfigured` when neither is set.
pub fn resolve_shared_root(config_path: &Path) -> Result<PathBuf, RpcError> {
    if let Some(raw) = non_empty_os(std::env::var_os(ENV_SHARED_ROOT).as_deref()) {
        return validate_absolute_path("shared_root", &raw);
    }
    load(config_path)?.resolve_shared_root_from(None)
}

/// Resolves validated `[provisioning.overrides]` entries from `config.toml`.
pub fn resolve_provisioning_overrides(config_path: &Path) -> Result<BTreeMap<String, PathBuf>, RpcError> {
    load(config_path)?.provisioning_overrides()
}

/// Resolves a single logical root override from `[provisioning.overrides]` in `config.toml`.
pub fn resolve_provisioning_override(config_path: &Path, logical_name: &str) -> Result<PathBuf, RpcError> {
    let roots = HostProvisioningRoots { shared_root: None, overrides: resolve_provisioning_overrides(config_path)? };
    roots.override_root(logical_name).map(Path::to_path_buf)
}

/// Resolves host-side provisioning roots (`shared_root` optional until referenced,
/// plus validated `[provisioning.overrides]`).
pub fn resolve_host_provisioning_roots(config_path: &Path) -> Result<HostProvisioningRoots, RpcError> {
    let config = load(config_path)?;
    config.host_provisioning_roots_from(std::env::var_os(ENV_SHARED_ROOT).as_deref())
}

/// Delivery must keep running even while the config is being fixed.
pub fn delivery(path: &Path) -> Config {
    load(path).unwrap_or_else(|error| {
        static WARNED: std::sync::Once = std::sync::Once::new();
        WARNED.call_once(|| {
            let _ = writeln!(io::stderr(), "core: {}; using delivery defaults", error.message);
        });
        Config::default()
    })
}

/// A detach chord: the control byte it sends, and its key code for the
/// kitty and modifyOtherKeys encodings.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct DetachKey {
    pub byte: u8,
    pub code: u32,
}

impl Config {
    pub fn detach_key(&self) -> Result<DetachKey, RpcError> {
        let spec = self.detach_key.as_deref().unwrap_or("ctrl+\\");
        let key = spec.strip_prefix("ctrl+").and_then(|k| {
            let mut chars = k.chars();
            let c = chars.next()?.to_ascii_lowercase();
            (chars.next().is_none() && (c.is_ascii_lowercase() || "@[\\]^_".contains(c))).then_some(c)
        });
        let c = key.ok_or_else(|| {
            invalid(format!("detach_key {spec:?}: use a ctrl chord like \"ctrl+\\\\\" or \"ctrl+]\""))
        })?;
        Ok(DetachKey { byte: c as u8 & 0x1f, code: c as u32 })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn key(spec: &str) -> Result<DetachKey, RpcError> {
        Config { detach_key: Some(spec.into()), ..Default::default() }.detach_key()
    }

    #[test]
    fn delivery_seconds_keep_negative_quiet_compatible_and_reject_nonfinite_or_overflow() {
        let c: Config = toml::from_str("notes_quiet = -1\nshell = ['sh']").unwrap();
        assert_eq!(c.notes_quiet, Some(Duration::ZERO));
        assert_eq!(c.shell().unwrap(), ["sh"]);
        for setting in ["notes_quiet", "draft_wait"] {
            for value in ["nan", "inf", "-inf", "1e100"] {
                assert!(toml::from_str::<Config>(&format!("{setting} = {value}")).is_err());
            }
        }
    }

    #[test]
    fn detach_keys_are_ctrl_chords_only() {
        assert_eq!(Config::default().detach_key().unwrap(), DetachKey { byte: 0x1c, code: 92 });
        assert_eq!(key("ctrl+]").unwrap(), DetachKey { byte: 0x1d, code: 93 });
        assert_eq!(key("ctrl+A").unwrap(), DetachKey { byte: 0x01, code: 97 });
        for bad in ["alt+x", "ctrl+", "ctrl+ab", "ctrl+1", "x"] {
            assert_eq!(key(bad).unwrap_err().kind, "config", "{bad}");
        }
    }

    #[test]
    fn resolve_worktree_root_reads_config_and_refuses_when_unset() {
        let dir = crate::test_tmp().join(format!("hc-cfg-root-{}", crate::platform::random_hex()));
        std::fs::create_dir_all(&dir).unwrap();
        let cfg = dir.join("config.toml");
        if std::env::var_os("TORCHO_WORKTREE_ROOT").is_none() {
            let err = resolve_worktree_root(&cfg).unwrap_err();
            assert_eq!(err.kind, "worktree_root_unconfigured");

            std::fs::write(&cfg, "worktree_root = \"/var/tmp/hc-worktrees\"\n").unwrap();
            assert_eq!(resolve_worktree_root(&cfg).unwrap(), PathBuf::from("/var/tmp/hc-worktrees"));

            std::fs::write(&cfg, "worktree_root = \"relative/path\"\n").unwrap();
            assert_eq!(resolve_worktree_root(&cfg).unwrap_err().kind, "invalid_params");
        }
        let _ = std::fs::remove_dir_all(dir);
    }
}
