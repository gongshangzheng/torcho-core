//! Worktree provisioning engine: narrow repository config, tracked checkout
//! shaping, read-only planning with physical ancestor containment, LIFO undo
//! application, and shared dependency lockfile verification.

pub mod apply;
pub(crate) mod boundary;
pub mod checkout;
pub mod config;
pub mod deps_guard;
pub mod planner;
pub mod rules;

pub const KIND_INVALID_PATH: &str = "invalid_provisioning_path";
pub const KIND_ABSOLUTE_PATH_FORBIDDEN: &str = "absolute_path_forbidden_in_repo_config";
pub const KIND_UNSUPPORTED_CONFIG: &str = "unsupported_provisioning_config";
pub const KIND_OVERLAPPING_PATHS: &str = "overlapping_provisioning_paths";
pub const KIND_PATH_ESCAPE: &str = "path_escape_refused";
pub const KIND_COPY_CONFLICT: &str = "copy_conflict";
pub const KIND_FORBIDDEN_PRESENT: &str = "forbidden_path_present";
pub const KIND_PER_TASK_CONFLICT: &str = "per_task_output_conflict";
pub const KIND_PER_TASK_UNPROTECTED: &str = "per_task_base_unprotected";
pub const KIND_LOCKFILE_DRIFT: &str = "lockfile_drift";
pub const KIND_DEPS_WRITEBACK: &str = "deps_writeback_refused";
pub const KIND_SHARED_LINK_CONFLICT: &str = "shared_link_conflict";
pub const KIND_INVALID_SOURCE: &str = "invalid_provisioning_source";

pub const WARNING_SHARED_LINK_NOT_OS_READONLY: &str = "shared_link_not_os_readonly";

pub use apply::{ProvisionUndoStack, UndoEntry, apply_provision};
pub use checkout::{CheckoutPlan, apply_checkout, apply_sparse_rules, plan_checkout};
pub use config::{
    CheckoutConfig, DepsConfig, DepsStrategy, EnvBindingRule, LEGACY_CONFIG_FILES, NodeDepsConfig, PathMode, PathRule,
    PythonDepsConfig, REPO_CONFIG_REL_PATH, RepoProvisioningConfig, SUPPORTED_CONFIG_VERSION, load_repo_config,
    load_repo_config_file, parse_repo_config,
};
pub use deps_guard::{
    DEPS_GUARD_DIR, ENV_NPM_CACHE, ENV_NPM_PREFER_OFFLINE, ENV_NPM_STORE_DIR, ENV_PNPM_HOME, RESERVED_GUARD_ENV_KEYS,
    guard_env_for_worktree,
};
pub use planner::{ProvisionAction, ProvisionPlan, ProvisionPlanRequest, plan_provision};
pub use rules::{NormalizedRelPath, check_no_overlaps, normalize_repo_rel_path, validate_partition_key};
