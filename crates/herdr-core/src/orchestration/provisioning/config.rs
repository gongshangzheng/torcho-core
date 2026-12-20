//! Narrow repository provisioning contract (`.torcho/provisioning.toml`).
//! Rejects unknown fields, absolute paths, invalid version numbers, and legacy
//! config filenames without fallback.

use crate::orchestration::provisioning::KIND_UNSUPPORTED_CONFIG;
use crate::orchestration::provisioning::deps_guard::RESERVED_GUARD_ENV_KEYS;
use crate::orchestration::provisioning::rules::{
    NormalizedRelPath, check_no_overlaps, normalize_repo_rel_path, validate_env_name, validate_logical_root_name,
};
use crate::orchestration::types::CheckoutMode;
use crate::rpc::RpcError;
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use std::collections::BTreeSet;
use std::path::Path;

pub const REPO_CONFIG_REL_PATH: &str = ".torcho/provisioning.toml";
pub const SUPPORTED_CONFIG_VERSION: u32 = 1;
pub const LEGACY_CONFIG_FILES: &[&str] = &[".worktree.json", ".worktree-share.json", "pi-worktree.json"];

fn default_node_path() -> String {
    "node_modules".to_string()
}

fn default_python_path() -> String {
    ".venv".to_string()
}

fn default_true() -> bool {
    true
}

#[derive(Serialize, Deserialize, JsonSchema, Clone, Debug, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct RepoProvisioningConfig {
    pub version: u32,
    #[serde(default)]
    pub checkout: CheckoutConfig,
    #[serde(default)]
    pub env: Vec<EnvBindingRule>,
    #[serde(default)]
    pub paths: Vec<PathRule>,
    #[serde(default)]
    pub deps: DepsConfig,
}

impl Default for RepoProvisioningConfig {
    fn default() -> Self {
        Self {
            version: SUPPORTED_CONFIG_VERSION,
            checkout: CheckoutConfig::default(),
            env: Vec::new(),
            paths: Vec::new(),
            deps: DepsConfig::default(),
        }
    }
}

#[derive(Serialize, Deserialize, JsonSchema, Clone, Debug, Default, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct CheckoutConfig {
    #[serde(default)]
    pub mode: CheckoutMode,
    #[serde(default)]
    pub exclude: Vec<String>,
    #[serde(default)]
    pub read_only_paths: Vec<String>,
}

#[derive(Serialize, Deserialize, JsonSchema, Clone, Debug, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct EnvBindingRule {
    pub name: String,
    pub root: String,
    #[serde(default)]
    pub source: Option<String>,
    #[serde(default)]
    pub base: Option<String>,
}

#[derive(Serialize, Deserialize, JsonSchema, Clone, Copy, Debug, PartialEq, Eq)]
#[serde(rename_all = "kebab-case", deny_unknown_fields)]
pub enum PathMode {
    Shared,
    PerTask,
    Copy,
    Forbidden,
}

#[derive(Serialize, Deserialize, JsonSchema, Clone, Debug, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct PathRule {
    pub path: String,
    pub mode: PathMode,
    #[serde(default)]
    pub root: Option<String>,
    #[serde(default)]
    pub source: Option<String>,
    #[serde(default)]
    pub base: Option<String>,
}

#[derive(Serialize, Deserialize, JsonSchema, Clone, Debug, Default, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct DepsConfig {
    #[serde(default)]
    pub node: Option<NodeDepsConfig>,
    #[serde(default)]
    pub python: Option<PythonDepsConfig>,
}

#[derive(Serialize, Deserialize, JsonSchema, Clone, Copy, Debug, PartialEq, Eq)]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
pub enum DepsStrategy {
    Isolated,
    Shared,
}

#[derive(Serialize, Deserialize, JsonSchema, Clone, Debug, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct NodeDepsConfig {
    pub strategy: DepsStrategy,
    #[serde(default = "default_node_path")]
    pub path: String,
    #[serde(default)]
    pub lockfiles: Vec<String>,
    #[serde(default = "default_true")]
    pub forbid_main_store_link_writeback: bool,
}

#[derive(Serialize, Deserialize, JsonSchema, Clone, Debug, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct PythonDepsConfig {
    pub strategy: DepsStrategy,
    #[serde(default = "default_python_path")]
    pub path: String,
    #[serde(default)]
    pub lockfiles: Vec<String>,
    #[serde(default = "default_true")]
    pub check_editable_boundary: bool,
}

fn unsupported(message: impl Into<String>) -> RpcError {
    RpcError::new(
        KIND_UNSUPPORTED_CONFIG,
        message,
        format!("fix {REPO_CONFIG_REL_PATH} to match the version {SUPPORTED_CONFIG_VERSION} narrow schema"),
    )
}

impl RepoProvisioningConfig {
    pub fn validate(&self) -> Result<(), RpcError> {
        if self.version != SUPPORTED_CONFIG_VERSION {
            return Err(unsupported(format!(
                "unsupported provisioning config version {}; expected {SUPPORTED_CONFIG_VERSION}",
                self.version
            )));
        }

        for exclude in &self.checkout.exclude {
            normalize_repo_rel_path("checkout.exclude", exclude)?;
        }
        for ro in &self.checkout.read_only_paths {
            normalize_repo_rel_path("checkout.read_only_paths", ro)?;
        }

        let mut seen_env = BTreeSet::new();
        for binding in &self.env {
            let name = validate_env_name(&binding.name)?;
            if RESERVED_GUARD_ENV_KEYS.contains(&name) {
                return Err(unsupported(format!(
                    "env binding {name:?} conflicts with reserved dependency guard variable"
                )));
            }
            if !seen_env.insert(name) {
                return Err(unsupported(format!("duplicate env binding {name:?}")));
            }
            validate_logical_root_name(&format!("env[{name}].root"), &binding.root)?;
            if binding.source.is_some() && binding.base.is_some() {
                return Err(unsupported(format!("env binding {name:?} must not set both source and base")));
            }
            if let Some(source) = &binding.source {
                normalize_repo_rel_path(&format!("env[{name}].source"), source)?;
            }
            if let Some(base) = &binding.base {
                normalize_repo_rel_path(&format!("env[{name}].base"), base)?;
            }
        }

        let mut worktree_paths: Vec<(String, NormalizedRelPath)> = Vec::new();
        for (idx, rule) in self.paths.iter().enumerate() {
            let norm = normalize_repo_rel_path(&format!("paths[{idx}].path"), &rule.path)?;
            match rule.mode {
                PathMode::Shared | PathMode::Copy => {
                    let root = rule.root.as_deref().ok_or_else(|| {
                        unsupported(format!("paths[{idx}] ({norm}) requires `root` for mode {:?}", rule.mode))
                    })?;
                    validate_logical_root_name(&format!("paths[{idx}].root"), root)?;
                    let source = rule.source.as_deref().ok_or_else(|| {
                        unsupported(format!("paths[{idx}] ({norm}) requires `source` for mode {:?}", rule.mode))
                    })?;
                    normalize_repo_rel_path(&format!("paths[{idx}].source"), source)?;
                    if rule.base.is_some() {
                        return Err(unsupported(format!(
                            "paths[{idx}] ({norm}) must not set `base` for mode {:?}",
                            rule.mode
                        )));
                    }
                }
                PathMode::PerTask => {
                    let root = rule.root.as_deref().ok_or_else(|| {
                        unsupported(format!("paths[{idx}] ({norm}) requires `root` for mode per-task"))
                    })?;
                    validate_logical_root_name(&format!("paths[{idx}].root"), root)?;
                    let base = rule.base.as_deref().ok_or_else(|| {
                        unsupported(format!("paths[{idx}] ({norm}) requires `base` for mode per-task"))
                    })?;
                    normalize_repo_rel_path(&format!("paths[{idx}].base"), base)?;
                    if rule.source.is_some() {
                        return Err(unsupported(format!(
                            "paths[{idx}] ({norm}) must not set `source` for mode per-task"
                        )));
                    }
                }
                PathMode::Forbidden => {
                    if rule.root.is_some() || rule.source.is_some() || rule.base.is_some() {
                        return Err(unsupported(format!(
                            "paths[{idx}] ({norm}) with mode forbidden must not set root, source, or base"
                        )));
                    }
                }
            }
            worktree_paths.push((format!("paths[{idx}]"), norm));
        }

        if let Some(node) = &self.deps.node {
            let norm = normalize_repo_rel_path("deps.node.path", &node.path)?;
            for lf in &node.lockfiles {
                normalize_repo_rel_path("deps.node.lockfiles", lf)?;
            }
            if node.strategy == DepsStrategy::Shared {
                worktree_paths.push(("deps.node".to_string(), norm));
            }
        }
        if let Some(python) = &self.deps.python {
            let norm = normalize_repo_rel_path("deps.python.path", &python.path)?;
            for lf in &python.lockfiles {
                normalize_repo_rel_path("deps.python.lockfiles", lf)?;
            }
            if python.strategy == DepsStrategy::Shared {
                worktree_paths.push(("deps.python".to_string(), norm));
            }
        }

        check_no_overlaps(&worktree_paths)?;
        Ok(())
    }
}

pub fn parse_repo_config(toml_text: &str) -> Result<RepoProvisioningConfig, RpcError> {
    let config: RepoProvisioningConfig =
        toml::from_str(toml_text).map_err(|e| unsupported(format!("invalid {REPO_CONFIG_REL_PATH}: {e}")))?;
    config.validate()?;
    Ok(config)
}

pub fn load_repo_config_file(path: &Path) -> Result<RepoProvisioningConfig, RpcError> {
    if let Some(name) = path.file_name().and_then(|n| n.to_str())
        && LEGACY_CONFIG_FILES.contains(&name)
    {
        return Err(unsupported(format!(
            "legacy provisioning config {name:?} is unsupported; migrate to {REPO_CONFIG_REL_PATH}"
        )));
    }
    let text = std::fs::read_to_string(path)
        .map_err(|e| unsupported(format!("cannot read provisioning config {}: {e}", path.display())))?;
    parse_repo_config(&text)
}

pub fn load_repo_config(repo_root: &Path) -> Result<Option<RepoProvisioningConfig>, RpcError> {
    for legacy in LEGACY_CONFIG_FILES {
        if repo_root.join(legacy).symlink_metadata().is_ok() {
            return Err(unsupported(format!(
                "legacy provisioning config {legacy:?} found in {}; remove it and migrate to {REPO_CONFIG_REL_PATH}",
                repo_root.display()
            )));
        }
    }
    let config_path = repo_root.join(REPO_CONFIG_REL_PATH);
    match std::fs::read_to_string(&config_path) {
        Ok(text) => parse_repo_config(&text).map(Some),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(None),
        Err(e) => Err(unsupported(format!("cannot read {}: {e}", config_path.display()))),
    }
}
