//! Tracked checkout shaping: default full checkout, repository exclude lists
//! via non-cone sparse-checkout, and opt-in sparse whitelist mode.

use crate::orchestration::git;
use crate::orchestration::graph::pattern::Pattern;
use crate::orchestration::provisioning::KIND_INVALID_PATH;
use crate::orchestration::provisioning::config::CheckoutConfig;
use crate::orchestration::provisioning::rules::{is_absolute_or_unc_or_drive, normalize_rel_path_with_abs_kind};
use crate::orchestration::types::CheckoutMode;
use crate::rpc::RpcError;
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use std::collections::BTreeSet;
use std::path::Path;

#[derive(Serialize, Deserialize, JsonSchema, Clone, Debug, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct CheckoutPlan {
    pub mode: CheckoutMode,
    pub uses_sparse_checkout: bool,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub sparse_rules: Vec<String>,
}

fn validate_sparse_write_domain(raw: &str) -> Result<String, RpcError> {
    if raw.is_empty() || raw.trim().is_empty() {
        return Err(RpcError::new(
            KIND_INVALID_PATH,
            "sparse write domain must be a non-empty repository-relative path or pattern",
            "provide concrete directory or glob patterns inside the repository",
        ));
    }
    if raw != raw.trim() || raw.chars().any(|c| c.is_control() || c == '\0') {
        return Err(RpcError::new(
            KIND_INVALID_PATH,
            format!("sparse write domain {raw:?} contains whitespace or control characters"),
            "remove surrounding whitespace and control characters",
        ));
    }
    if is_absolute_or_unc_or_drive(raw) {
        return Err(RpcError::new(
            KIND_INVALID_PATH,
            format!("sparse write domain {raw:?} must be repository-relative"),
            "remove leading slashes, drive letters, and UNC prefixes",
        ));
    }
    if raw.starts_with('!') || raw.starts_with('#') {
        return Err(RpcError::new(
            KIND_INVALID_PATH,
            format!("sparse write domain {raw:?} must not start with '!' or '#'"),
            "use positive repository-relative paths in sparse write domains",
        ));
    }
    if raw.contains('\\') || raw.contains(':') || raw.contains('[') || raw.contains(']') {
        return Err(RpcError::new(
            KIND_INVALID_PATH,
            format!("sparse write domain {raw:?} contains forbidden path or bracket syntax"),
            "use forward-slash relative patterns without character classes",
        ));
    }
    let trimmed = raw.strip_suffix('/').unwrap_or(raw);
    if trimmed.is_empty() {
        return Err(RpcError::new(
            KIND_INVALID_PATH,
            format!("sparse write domain {raw:?} cannot target repository root"),
            "declare concrete subdirectories or files in write domains",
        ));
    }
    let segments: Vec<&str> = trimmed.split('/').collect();
    for seg in &segments {
        if seg.is_empty() || *seg == "." || *seg == ".." {
            return Err(RpcError::new(
                KIND_INVALID_PATH,
                format!("sparse write domain {raw:?} contains invalid segment {seg:?}"),
                "remove '.', '..', and empty segments from write domains",
            ));
        }
        if seg.eq_ignore_ascii_case(".git") {
            return Err(RpcError::new(
                KIND_INVALID_PATH,
                format!("sparse write domain {raw:?} must not reference .git"),
                "remove .git segments from sparse write domains",
            ));
        }
    }
    if segments[0].contains('*') || segments[0].contains('?') {
        return Err(RpcError::new(
            KIND_INVALID_PATH,
            format!("sparse write domain {raw:?} has an unbounded leading wildcard"),
            "anchor sparse write domains under a concrete top-level directory or file",
        ));
    }
    if Pattern::parse(trimmed).is_none() {
        return Err(RpcError::new(
            KIND_INVALID_PATH,
            format!("sparse write domain {raw:?} is not a valid write-domain pattern"),
            "use a repository-relative path or glob accepted by orchestration write domains",
        ));
    }
    Ok(format!("/{trimmed}"))
}

fn push_unique(rules: &mut Vec<String>, seen: &mut BTreeSet<String>, rule: String) {
    if seen.insert(rule.clone()) {
        rules.push(rule);
    }
}

pub fn plan_checkout(
    config: &CheckoutConfig,
    mode_override: Option<CheckoutMode>,
    write_domains: &[String],
) -> Result<CheckoutPlan, RpcError> {
    let mode = mode_override.unwrap_or(config.mode);

    let mut excludes = Vec::with_capacity(config.exclude.len());
    for raw in &config.exclude {
        let norm = normalize_rel_path_with_abs_kind("checkout.exclude", raw, KIND_INVALID_PATH)?;
        excludes.push(norm);
    }

    let mut read_only = Vec::with_capacity(config.read_only_paths.len());
    for raw in &config.read_only_paths {
        let norm = normalize_rel_path_with_abs_kind("checkout.read_only_paths", raw, KIND_INVALID_PATH)?;
        read_only.push(norm);
    }

    let mut sparse_rules = Vec::new();
    let mut seen = BTreeSet::new();

    match mode {
        CheckoutMode::Full => {
            if excludes.is_empty() {
                return Ok(CheckoutPlan { mode, uses_sparse_checkout: false, sparse_rules });
            }
            push_unique(&mut sparse_rules, &mut seen, "/*".to_string());
            for ex in excludes {
                push_unique(&mut sparse_rules, &mut seen, format!("!/{ex}/"));
            }
            Ok(CheckoutPlan { mode, uses_sparse_checkout: true, sparse_rules })
        }
        CheckoutMode::Sparse => {
            for domain in write_domains {
                let rule = validate_sparse_write_domain(domain)?;
                push_unique(&mut sparse_rules, &mut seen, rule);
            }
            for ro in read_only {
                push_unique(&mut sparse_rules, &mut seen, format!("/{ro}"));
            }
            if sparse_rules.is_empty() {
                return Err(RpcError::new(
                    KIND_INVALID_PATH,
                    "sparse checkout mode requires at least one write domain or checkout.read_only_paths entry",
                    "provide task write domains or declare checkout.read_only_paths in .torcho/provisioning.toml",
                ));
            }
            for ex in excludes {
                push_unique(&mut sparse_rules, &mut seen, format!("!/{ex}/"));
            }
            Ok(CheckoutPlan { mode, uses_sparse_checkout: true, sparse_rules })
        }
    }
}

pub async fn apply_sparse_rules(worktree_path: &Path, plan: &CheckoutPlan) -> Result<(), RpcError> {
    if !plan.uses_sparse_checkout {
        return Ok(());
    }
    git::sparse_checkout_init_non_cone(worktree_path).await?;
    git::sparse_checkout_set(worktree_path, &plan.sparse_rules).await?;
    git::checkout_head(worktree_path).await?;
    Ok(())
}

pub async fn apply_checkout(
    main_checkout: &Path,
    worktree_path: &Path,
    branch: &str,
    base: Option<&str>,
    plan: &CheckoutPlan,
) -> Result<(), RpcError> {
    if !plan.uses_sparse_checkout {
        return match base {
            Some(base_ref) => git::worktree_add_new_branch(main_checkout, worktree_path, branch, base_ref).await,
            None => git::worktree_add_existing_branch(main_checkout, worktree_path, branch).await,
        };
    }

    let branch_existed = git::branch_exists(main_checkout, branch).await;
    git::worktree_add_no_checkout(main_checkout, worktree_path, branch, base).await?;
    if let Err(err) = apply_sparse_rules(worktree_path, plan).await {
        let _ = git::worktree_remove(main_checkout, worktree_path).await;
        if !branch_existed && base.is_some() {
            let _ = git::branch_delete(main_checkout, branch).await;
        }
        return Err(err);
    }
    Ok(())
}
