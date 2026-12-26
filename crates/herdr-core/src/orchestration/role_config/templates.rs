//! Four-source role permission templates (`builtin` -> user `roles.json` ->
//! repo `.torcho/config/roles.json` -> dispatch `--role-file`/inline JSON),
//! strict allowlist validation (`deny_unknown_fields`), strictest-tier folding,
//! and strict-proper-subset expansion against a parent grant.

use crate::orchestration::authority::{
    ACTION_CODE_WRITE, ACTION_VERIFICATION_PASSED, GLOBAL_DENY_ACTIONS, GrantStatus, KIND_ATTENUATION_VIOLATION,
    PermissionGrant, PermissionRule, PermissionTier, Principal, is_global_deny_action, permission_denied_error,
    validate_attenuation,
};
use crate::orchestration::role_config::{KIND_INVALID_ROLE_PROFILE, Roots};
use crate::orchestration::roles::{Operation, WorkRole, holds};
use crate::rpc::RpcError;
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

pub const SOURCE_BUILTIN: &str = "builtin";
pub const SOURCE_USER_ROLES_JSON: &str = "user_roles_json";
pub const SOURCE_REPO_ROLES_JSON: &str = "repo_roles_json";
pub const SOURCE_DISPATCH_ROLE_FILE: &str = "dispatch_role_file";
pub const SOURCE_DISPATCH_INLINE_JSON: &str = "dispatch_inline_json";

pub const ACTION_CAN_DELEGATE: &str = "can_delegate";
pub const ACTION_CAN_GRANT_DELEGATION: &str = "can_grant_delegation";
pub const DELEGATION_KEYS: [&str; 2] = [ACTION_CAN_DELEGATE, ACTION_CAN_GRANT_DELEGATION];
const ACTION_DELEGATE_CHILD: &str = "delegate:child";

#[derive(Serialize, Deserialize, JsonSchema, Clone, Debug, Default, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct PermissionsSpec {
    #[serde(default)]
    pub base: Option<String>,
    #[serde(default)]
    pub extends: Vec<String>,
    #[serde(default)]
    pub rules: BTreeMap<String, PermissionTier>,
}

#[derive(Serialize, Deserialize, JsonSchema, Clone, Debug, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct RoleTemplateJson {
    pub name: String,
    pub permissions: PermissionsSpec,
    #[serde(default)]
    pub identity_prompt: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ResolvedRoleTemplate {
    pub name: String,
    pub work_roles: std::collections::BTreeSet<String>,
    pub rules: BTreeMap<String, PermissionTier>,
    pub identity_prompt: Option<String>,
    pub source: &'static str,
    pub content_digest: String,
    pub preset: Option<String>,
}

impl ResolvedRoleTemplate {
    pub fn work_role(&self) -> Option<WorkRole> {
        let mut roles = self.work_roles.iter();
        let role = WorkRole::parse(roles.next()?).ok()?;
        roles.next().is_none().then_some(role)
    }
}

pub enum DispatchRoleInput<'a> {
    RoleFile(&'a Path),
    InlineJson(&'a str),
}

fn template_error(label: &str, detail: impl Into<String>) -> RpcError {
    RpcError::new(
        KIND_INVALID_ROLE_PROFILE,
        format!("{label}: {}", detail.into()),
        "use valid roles.json entries with only name, permissions, and optional identity_prompt",
    )
}

fn canonical_digest(entry: &RoleTemplateJson) -> String {
    let bytes = serde_json::to_vec(entry).unwrap_or_default();
    Sha256::digest(&bytes).iter().map(|b| format!("{b:02x}")).collect()
}

pub fn user_roles_json_path(roots: &Roots) -> Option<PathBuf> {
    let base = roots
        .xdg_config_home
        .as_ref()
        .filter(|path| !path.as_os_str().is_empty())
        .cloned()
        .or_else(|| roots.home.as_ref().map(|home| home.join(".config")))?;
    Some(base.join("torcho").join("roles.json"))
}

pub fn repo_roles_json_path(roots: &Roots) -> PathBuf {
    roots.checkout.join(".torcho").join("config").join("roles.json")
}

fn preset_rules(name: &str) -> Option<(BTreeMap<String, PermissionTier>, &'static str)> {
    use PermissionTier::{Allow, Ask, Deny};
    let (rows, prompt): ([(&str, PermissionTier); 14], &'static str) = match name {
        "Architect" => (
            [
                ("repo:read", Allow),
                (ACTION_CODE_WRITE, Allow),
                ("openspec:edit", Allow),
                ("task:set_state", Allow),
                (ACTION_VERIFICATION_PASSED, Allow),
                ("test:run", Allow),
                (ACTION_CAN_DELEGATE, Allow),
                (ACTION_CAN_GRANT_DELEGATION, Allow),
                ("role:switch_child", Allow),
                ("worktree:merge_remove", Allow),
                ("git:push", Allow),
                ("policy:edit_grant", Allow),
                ("grant:issue_wider", Ask),
                ("secrets:read coordinator.token", Deny),
            ],
            "你是 Architect，负责架构设计与全局协调；默认倾向委派给下级执行与验收。",
        ),
        "Planner" => (
            [
                ("repo:read", Allow),
                (ACTION_CODE_WRITE, Allow),
                ("openspec:edit", Allow),
                ("task:set_state", Allow),
                (ACTION_VERIFICATION_PASSED, Allow),
                ("test:run", Allow),
                (ACTION_CAN_DELEGATE, Allow),
                (ACTION_CAN_GRANT_DELEGATION, Deny),
                ("role:switch_child", Ask),
                ("worktree:merge_remove", Ask),
                ("git:push", Deny),
                ("policy:edit_grant", Deny),
                ("grant:issue_wider", Ask),
                ("secrets:read coordinator.token", Deny),
            ],
            "你是 Planner，负责规划拆解与进度推进；默认倾向委派给 Executor 与 Verifier。",
        ),
        "Executor" => (
            [
                ("repo:read", Allow),
                (ACTION_CODE_WRITE, Allow),
                ("openspec:edit", Deny),
                ("task:set_state", Deny),
                (ACTION_VERIFICATION_PASSED, Deny),
                ("test:run", Allow),
                (ACTION_CAN_DELEGATE, Deny),
                (ACTION_CAN_GRANT_DELEGATION, Deny),
                ("role:switch_child", Deny),
                ("worktree:merge_remove", Deny),
                ("git:push", Deny),
                ("policy:edit_grant", Deny),
                ("grant:issue_wider", Ask),
                ("secrets:read coordinator.token", Deny),
            ],
            "你是 Executor，负责在授权作用域内实现任务并完成自检。",
        ),
        "Verifier" => (
            [
                ("repo:read", Allow),
                (ACTION_CODE_WRITE, Deny),
                ("openspec:edit", Deny),
                ("task:set_state", Deny),
                (ACTION_VERIFICATION_PASSED, Allow),
                ("test:run", Allow),
                (ACTION_CAN_DELEGATE, Deny),
                (ACTION_CAN_GRANT_DELEGATION, Deny),
                ("role:switch_child", Deny),
                ("worktree:merge_remove", Deny),
                ("git:push", Deny),
                ("policy:edit_grant", Deny),
                ("grant:issue_wider", Deny),
                ("secrets:read coordinator.token", Deny),
            ],
            "你是 Verifier，负责独立验收并提交客观验证结论。",
        ),
        "Researcher" => (
            [
                ("repo:read", Allow),
                (ACTION_CODE_WRITE, Deny),
                ("openspec:edit", Deny),
                ("task:set_state", Deny),
                (ACTION_VERIFICATION_PASSED, Deny),
                ("test:run", Ask),
                (ACTION_CAN_DELEGATE, Deny),
                (ACTION_CAN_GRANT_DELEGATION, Deny),
                ("role:switch_child", Deny),
                ("worktree:merge_remove", Deny),
                ("git:push", Deny),
                ("policy:edit_grant", Deny),
                ("grant:issue_wider", Deny),
                ("secrets:read coordinator.token", Deny),
            ],
            "你是 Researcher，负责只读调研并给出可核验证据与结论。",
        ),
        _ => return None,
    };
    let mut map: BTreeMap<String, PermissionTier> = rows.into_iter().map(|(k, v)| (k.to_string(), v)).collect();
    let work_role = WorkRole::parse(&name.to_ascii_lowercase()).expect("built-in role is valid");
    for operation in Operation::ALL {
        map.insert(
            operation.grant_action().into(),
            if holds(work_role.default_permission(), operation) { Allow } else { Deny },
        );
    }
    Some((map, prompt))
}

fn preset_for(work_role: WorkRole) -> Option<&'static str> {
    match work_role {
        WorkRole::Architect => Some("Architect"),
        WorkRole::Planner => Some("Planner"),
        WorkRole::Executor => Some("Executor"),
        WorkRole::Reviewer => Some("Verifier"),
        WorkRole::Researcher => Some("Researcher"),
        WorkRole::Explorer | WorkRole::Verifier | WorkRole::Writer => None,
    }
}

/// A work role's built-in preset tier for one action; a missing preset or rule reads as `Deny`.
pub fn preset_tier(work_role: WorkRole, action: &str) -> PermissionTier {
    preset_for(work_role)
        .and_then(preset_rules)
        .and_then(|(rules, _)| rules.get(action).copied())
        .unwrap_or(PermissionTier::Deny)
}

pub fn builtin_templates() -> BTreeMap<String, ResolvedRoleTemplate> {
    let mut out = BTreeMap::new();
    for name in ["Architect", "Planner", "Executor", "Verifier", "Researcher"] {
        let (rules, prompt) = preset_rules(name).expect("builtin preset exists");
        let entry = RoleTemplateJson {
            name: name.into(),
            permissions: PermissionsSpec { base: None, extends: Vec::new(), rules: rules.clone() },
            identity_prompt: Some(prompt.into()),
        };
        out.insert(
            name.into(),
            ResolvedRoleTemplate {
                name: name.into(),
                work_roles: [name.to_ascii_lowercase()].into_iter().collect(),
                rules,
                identity_prompt: Some(prompt.into()),
                source: SOURCE_BUILTIN,
                content_digest: canonical_digest(&entry),
                preset: Some(name.into()),
            },
        );
    }
    out
}

pub fn role_catalog(roots: &Roots) -> Result<BTreeMap<String, ResolvedRoleTemplate>, RpcError> {
    let mut catalog = builtin_templates();
    if let Some(user_path) = user_roles_json_path(roots) {
        for tpl in parse_roles_file(&user_path, &catalog, SOURCE_USER_ROLES_JSON)? {
            catalog.insert(tpl.name.clone(), tpl);
        }
    }
    let repo_path = repo_roles_json_path(roots);
    for tpl in parse_roles_file(&repo_path, &catalog, SOURCE_REPO_ROLES_JSON)? {
        catalog.insert(tpl.name.clone(), tpl);
    }
    Ok(catalog)
}

pub fn fold_template_rules(layers: &[&BTreeMap<String, PermissionTier>]) -> BTreeMap<String, PermissionTier> {
    let mut folded: BTreeMap<String, PermissionTier> = BTreeMap::new();
    for layer in layers {
        for (action, tier) in *layer {
            folded
                .entry(action.clone())
                .and_modify(|existing| *existing = existing.fold_strictest(*tier))
                .or_insert(*tier);
        }
    }
    for action in GLOBAL_DENY_ACTIONS {
        folded.insert(action.into(), PermissionTier::Deny);
    }
    folded
}

fn compile_entry(
    entry: RoleTemplateJson,
    catalog: &BTreeMap<String, ResolvedRoleTemplate>,
    source: &'static str,
    label: &str,
) -> Result<ResolvedRoleTemplate, RpcError> {
    if entry.name.trim().is_empty() {
        return Err(template_error(label, "role name must be non-blank"));
    }
    for (action, tier) in &entry.permissions.rules {
        if action.trim().is_empty() {
            return Err(template_error(label, "permission action must be non-blank"));
        }
        if action == ACTION_DELEGATE_CHILD {
            return Err(RpcError::invalid_params(format!(
                "{label}: {ACTION_DELEGATE_CHILD} is retired; use {ACTION_CAN_DELEGATE} and {ACTION_CAN_GRANT_DELEGATION}"
            )));
        }
        if DELEGATION_KEYS.contains(&action.as_str()) && *tier == PermissionTier::Ask {
            return Err(RpcError::invalid_params(format!(
                "{label}: delegation key {action:?} has no Ask tier; use allow or deny"
            )));
        }
        if is_global_deny_action(action) && *tier != PermissionTier::Deny {
            return Err(permission_denied_error(format!(
                "{label}: global deny redline {action:?} cannot be set to {tier:?}"
            )));
        }
    }
    let digest = canonical_digest(&entry);
    let mut base_maps: Vec<BTreeMap<String, PermissionTier>> = Vec::new();
    let mut has_preset = false;
    let mut work_roles = std::collections::BTreeSet::new();
    let mut refs = Vec::new();
    if let Some(base) = &entry.permissions.base {
        refs.push(base.as_str());
    }
    for ext in &entry.permissions.extends {
        refs.push(ext.as_str());
    }
    for r in refs {
        let Some(found) = catalog.get(r) else {
            return Err(template_error(label, format!("unknown base preset {r:?}")));
        };
        has_preset = true;
        work_roles.extend(found.work_roles.iter().cloned());
        base_maps.push(found.rules.clone());
    }
    base_maps.push(entry.permissions.rules);
    let refs_to_fold: Vec<&BTreeMap<String, PermissionTier>> = base_maps.iter().collect();
    let rules = fold_template_rules(&refs_to_fold);
    let preset = if has_preset { Some(entry.name.clone()) } else { None };
    Ok(ResolvedRoleTemplate {
        name: entry.name,
        work_roles,
        rules,
        identity_prompt: entry.identity_prompt,
        source,
        content_digest: digest,
        preset,
    })
}

fn parse_roles_file(
    path: &Path,
    catalog: &BTreeMap<String, ResolvedRoleTemplate>,
    source: &'static str,
) -> Result<Vec<ResolvedRoleTemplate>, RpcError> {
    let text = match std::fs::read_to_string(path) {
        Ok(text) => text,
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => return Ok(Vec::new()),
        Err(err) => return Err(template_error(&path.display().to_string(), format!("cannot read roles.json: {err}"))),
    };
    let entries: Vec<RoleTemplateJson> = serde_json::from_str(&text)
        .map_err(|err| template_error(&path.display().to_string(), format!("invalid roles.json schema: {err}")))?;
    let mut resolved = Vec::with_capacity(entries.len());
    for entry in entries {
        resolved.push(compile_entry(entry, catalog, source, &path.display().to_string())?);
    }
    Ok(resolved)
}

pub fn parse_dispatch_role_json(
    text: &str,
    catalog: &BTreeMap<String, ResolvedRoleTemplate>,
    source: &'static str,
    label: &str,
) -> Result<ResolvedRoleTemplate, RpcError> {
    let entry: RoleTemplateJson =
        serde_json::from_str(text).map_err(|err| template_error(label, format!("invalid role JSON schema: {err}")))?;
    compile_entry(entry, catalog, source, label)
}

/// Resolves role templates across all four sources in order:
/// builtin -> user `roles.json` -> repo `.torcho/config/roles.json` -> optional dispatch JSON.
pub fn resolve_role_template(
    name: &str,
    roots: &Roots,
    dispatch: Option<DispatchRoleInput<'_>>,
) -> Result<ResolvedRoleTemplate, RpcError> {
    let mut catalog = role_catalog(roots)?;
    if let Some(input) = dispatch {
        return match input {
            DispatchRoleInput::RoleFile(path) => {
                let text = std::fs::read_to_string(path).map_err(|err| {
                    template_error(&path.display().to_string(), format!("cannot read role file: {err}"))
                })?;
                parse_dispatch_role_json(&text, &catalog, SOURCE_DISPATCH_ROLE_FILE, &path.display().to_string())
            }
            DispatchRoleInput::InlineJson(text) => {
                parse_dispatch_role_json(text, &catalog, SOURCE_DISPATCH_INLINE_JSON, "inline role JSON")
            }
        };
    }
    catalog.remove(name).ok_or_else(|| template_error(name, format!("unknown role template {name:?}")))
}

/// Expands a resolved role template into a candidate `PermissionGrant` and validates
/// strict-proper-subset attenuation (`child ⊂ parent`) against `parent`.
#[allow(clippy::too_many_arguments)]
pub fn expand_against_parent(
    template: &ResolvedRoleTemplate,
    parent: &PermissionGrant,
    grant_id: impl Into<String>,
    grantee: Principal,
    scope: &str,
    expires_at_ms: Option<u64>,
    budget_limit: Option<u64>,
    now_ms: u64,
) -> Result<PermissionGrant, RpcError> {
    for key in DELEGATION_KEYS {
        let child_tier = template.rules.get(key).copied().unwrap_or(PermissionTier::Deny);
        let parent_tier = parent
            .rules
            .iter()
            .filter(|rule| rule.action == key)
            .map(|rule| rule.tier)
            .reduce(PermissionTier::fold_strictest)
            .unwrap_or(PermissionTier::Deny);
        if child_tier < parent_tier {
            return Err(RpcError::new(
                KIND_ATTENUATION_VIOLATION,
                format!("child rule ({key}, {scope}) relaxes tier from {parent_tier:?} to {child_tier:?}"),
                format!("set {key} to {parent_tier:?} or stricter, or deny it when the parent has no {key} rule"),
            ));
        }
    }
    let rules = template
        .rules
        .iter()
        .filter(|(action, _)| {
            !DELEGATION_KEYS.contains(&action.as_str())
                || parent.rules.iter().any(|rule| rule.action.as_str() == action.as_str())
        })
        .map(|(action, tier)| PermissionRule::new(action.clone(), scope.to_string(), *tier))
        .collect();
    let child = PermissionGrant {
        grant_id: grant_id.into(),
        parent_grant_id: Some(parent.grant_id.clone()),
        issuer: parent.grantee.clone(),
        grantee,
        domain: parent.domain,
        rules,
        expires_at_ms,
        budget_limit,
        revocation_epoch: parent.revocation_epoch,
        one_time: false,
        consumed: false,
        status: GrantStatus::Active,
        bound_params_digest: None,
        preset: template.preset.clone(),
        source: Some(template.source.into()),
        content_digest: Some(template.content_digest.clone()),
    };
    validate_attenuation(parent, &child, now_ms)?;
    Ok(child)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::orchestration::authority::{AuthorityDomain, KIND_ATTENUATION_VIOLATION, KIND_PERMISSION_DENIED};

    fn scratch(tag: &str) -> PathBuf {
        let dir = std::env::temp_dir().join(format!("hc-role-tpl-{tag}-{}", crate::platform::random_hex()));
        std::fs::create_dir_all(&dir).expect("scratch");
        dir
    }

    fn roots_at(dir: &Path) -> Roots {
        Roots { home: Some(dir.join("home")), xdg_config_home: Some(dir.join("xdg")), checkout: dir.join("repo") }
    }

    #[test]
    fn builtin_presets_satisfy_strict_proper_subset_hierarchy() {
        let builtins = builtin_templates();
        let rank = |t: PermissionTier| t;
        let check = |parent: &str, child: &str| {
            let p = &builtins[parent].rules;
            let c = &builtins[child].rules;
            let mut strictly_narrower = false;
            for (action, c_tier) in c {
                let p_tier = p[action];
                assert!(rank(*c_tier) >= rank(p_tier), "{child}.{action} ({c_tier:?}) relaxes {parent} ({p_tier:?})");
                if rank(*c_tier) > rank(p_tier) {
                    strictly_narrower = true;
                }
            }
            assert!(strictly_narrower, "{child} must be strictly narrower than {parent}");
            assert_eq!(c["secrets:read coordinator.token"], PermissionTier::Deny);
        };
        check("Architect", "Planner");
        check("Planner", "Executor");
        check("Planner", "Verifier");
        check("Planner", "Researcher");
        assert_eq!(builtins["Architect"].rules[ACTION_CODE_WRITE], PermissionTier::Allow);
        assert_eq!(builtins["Planner"].rules[ACTION_CODE_WRITE], PermissionTier::Allow);
        assert_eq!(builtins["Architect"].rules[ACTION_VERIFICATION_PASSED], PermissionTier::Allow);
        assert_eq!(builtins["Planner"].rules[ACTION_VERIFICATION_PASSED], PermissionTier::Allow);
    }

    #[test]
    fn delegation_keys_follow_the_two_key_preset_table() {
        let builtins = builtin_templates();
        let expected = [
            ("Architect", PermissionTier::Allow, PermissionTier::Allow),
            ("Planner", PermissionTier::Allow, PermissionTier::Deny),
            ("Executor", PermissionTier::Deny, PermissionTier::Deny),
            ("Verifier", PermissionTier::Deny, PermissionTier::Deny),
            ("Researcher", PermissionTier::Deny, PermissionTier::Deny),
        ];
        for (name, can_delegate, can_grant) in expected {
            let rules = &builtins[name].rules;
            assert_eq!(rules[ACTION_CAN_DELEGATE], can_delegate, "{name}");
            assert_eq!(rules[ACTION_CAN_GRANT_DELEGATION], can_grant, "{name}");
            assert!(!rules.contains_key(ACTION_DELEGATE_CHILD), "{name} still carries delegate:child");
        }
        assert_eq!(preset_tier(WorkRole::Architect, ACTION_CAN_GRANT_DELEGATION), PermissionTier::Allow);
        assert_eq!(preset_tier(WorkRole::Planner, ACTION_CAN_GRANT_DELEGATION), PermissionTier::Deny);
        assert_eq!(preset_tier(WorkRole::Executor, ACTION_CAN_DELEGATE), PermissionTier::Deny);
        assert_eq!(preset_tier(WorkRole::Verifier, ACTION_CAN_DELEGATE), PermissionTier::Deny);
    }

    #[test]
    fn compile_entry_refuses_delegate_child_in_both_roles_json_sources() {
        let dir = scratch("legacy-key");
        let roots = roots_at(&dir);
        for file in [user_roles_json_path(&roots).unwrap(), repo_roles_json_path(&roots)] {
            std::fs::create_dir_all(file.parent().unwrap()).unwrap();
            std::fs::write(&file, r#"[{"name":"Legacy","permissions":{"rules":{"delegate:child":"allow"}}}]"#).unwrap();
            let err = resolve_role_template("Legacy", &roots, None).unwrap_err();
            assert_eq!(err.kind, "invalid_params", "{}", file.display());
            assert!(err.message.contains("delegate:child"), "{}", err.message);
        }
        let ask = r#"{"name":"Asker","permissions":{"rules":{"can_delegate":"ask"}}}"#;
        let err = resolve_role_template("Asker", &roots, Some(DispatchRoleInput::InlineJson(ask))).unwrap_err();
        assert_eq!(err.kind, "invalid_params");
        assert!(err.message.contains("can_delegate"), "{}", err.message);
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn expand_against_parent_attenuates_both_delegation_keys_independently() {
        let builtins = builtin_templates();
        let grant = |grant_id: &str, rules: Vec<PermissionRule>| PermissionGrant {
            grant_id: grant_id.into(),
            parent_grant_id: None,
            issuer: Principal::Human("owner".into()),
            grantee: Principal::Agent("caller-1".into()),
            domain: AuthorityDomain::ProjectAuthority,
            rules,
            expires_at_ms: Some(10_000),
            budget_limit: Some(100),
            revocation_epoch: 0,
            one_time: false,
            consumed: false,
            status: GrantStatus::Active,
            bound_params_digest: None,
            preset: None,
            source: None,
            content_digest: None,
        };
        let rules_of = |name: &str, omitted: Option<&str>| {
            builtins[name]
                .rules
                .iter()
                .filter(|(action, _)| Some(action.as_str()) != omitted)
                .map(|(action, tier)| PermissionRule::new(action.clone(), "*", *tier))
                .collect::<Vec<_>>()
        };
        let expand = |template: &str, parent: &PermissionGrant| {
            expand_against_parent(
                &builtins[template],
                parent,
                "g-child",
                Principal::Agent("child-1".into()),
                "crates/herdr-core",
                Some(8_000),
                Some(50),
                1_000,
            )
        };

        let parent_without_grant = grant("g-planner", rules_of("Planner", Some(ACTION_CAN_GRANT_DELEGATION)));
        let wider = expand("Architect", &parent_without_grant).unwrap_err();
        assert_eq!(wider.kind, KIND_ATTENUATION_VIOLATION);
        assert!(wider.message.contains(ACTION_CAN_GRANT_DELEGATION), "{}", wider.message);
        let denied = expand("Planner", &parent_without_grant).unwrap();
        assert!(denied.rules.iter().all(|rule| rule.action != ACTION_CAN_GRANT_DELEGATION));

        let mut denying_rules = rules_of("Planner", None);
        for rule in &mut denying_rules {
            if rule.action == ACTION_CAN_DELEGATE {
                rule.tier = PermissionTier::Deny;
            }
        }
        let denying_parent = grant("g-denied-delegate", denying_rules);
        let relaxed = expand("Planner", &denying_parent).unwrap_err();
        assert_eq!(relaxed.kind, KIND_ATTENUATION_VIOLATION);
        assert!(relaxed.message.contains(ACTION_CAN_DELEGATE), "{}", relaxed.message);
        let narrower = expand("Executor", &denying_parent).unwrap();
        assert!(
            narrower.rules.iter().any(|rule| rule.action == ACTION_CAN_DELEGATE && rule.tier == PermissionTier::Deny)
        );
    }

    #[test]
    fn four_layer_resolution_enforces_allowlist_redlines_and_strictest_fold() {
        let dir = scratch("layers");
        let roots = roots_at(&dir);
        let user_file = user_roles_json_path(&roots).unwrap();
        let repo_file = repo_roles_json_path(&roots);
        std::fs::create_dir_all(user_file.parent().unwrap()).unwrap();
        std::fs::create_dir_all(repo_file.parent().unwrap()).unwrap();

        std::fs::write(
            &user_file,
            r#"[{"name":"DocReviewer","permissions":{"base":"Verifier","rules":{"openspec:edit":"ask"}}}]"#,
        )
        .unwrap();
        std::fs::write(
            &repo_file,
            r#"[{"name":"DocReviewer","permissions":{"extends":["Executor","Verifier"],"rules":{"test:run":"allow"}}}]"#,
        )
        .unwrap();

        let repo_tpl = resolve_role_template("DocReviewer", &roots, None).unwrap();
        assert_eq!(repo_tpl.source, SOURCE_REPO_ROLES_JSON);
        assert_eq!(repo_tpl.rules[ACTION_CODE_WRITE], PermissionTier::Deny);
        assert_eq!(repo_tpl.rules[ACTION_VERIFICATION_PASSED], PermissionTier::Deny);
        assert_eq!(repo_tpl.rules["test:run"], PermissionTier::Allow);

        let inline = r#"{"name":"AdHoc","permissions":{"rules":{"repo:read":"allow","code:write":"allow"}},"identity_prompt":"custom"}"#;
        let inline_tpl = resolve_role_template("ignored", &roots, Some(DispatchRoleInput::InlineJson(inline))).unwrap();
        assert_eq!(inline_tpl.source, SOURCE_DISPATCH_INLINE_JSON);
        assert_eq!(inline_tpl.preset, None);
        assert!(!inline_tpl.content_digest.is_empty());

        let unknown_field = r#"{"name":"Bad","permissions":{"rules":{}},"extra":true}"#;
        assert_eq!(
            resolve_role_template("Bad", &roots, Some(DispatchRoleInput::InlineJson(unknown_field))).unwrap_err().kind,
            KIND_INVALID_ROLE_PROFILE
        );

        let redline = r#"{"name":"Bad","permissions":{"rules":{"secrets:read coordinator.token":"allow"}}}"#;
        assert_eq!(
            resolve_role_template("Bad", &roots, Some(DispatchRoleInput::InlineJson(redline))).unwrap_err().kind,
            KIND_PERMISSION_DENIED
        );

        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn expand_against_parent_enforces_strict_proper_subset() {
        let builtins = builtin_templates();
        let arch = &builtins["Architect"];
        let parent = PermissionGrant {
            grant_id: "g-arch".into(),
            parent_grant_id: None,
            issuer: Principal::Human("owner".into()),
            grantee: Principal::Agent("arch-1".into()),
            domain: AuthorityDomain::ProjectAuthority,
            rules: arch.rules.iter().map(|(a, t)| PermissionRule::new(a.clone(), "*", *t)).collect(),
            expires_at_ms: Some(10_000),
            budget_limit: Some(100),
            revocation_epoch: 0,
            one_time: false,
            consumed: false,
            status: GrantStatus::Active,
            bound_params_digest: None,
            preset: Some("Architect".into()),
            source: Some(SOURCE_BUILTIN.into()),
            content_digest: None,
        };

        let ok = expand_against_parent(
            &builtins["Planner"],
            &parent,
            "g-plan",
            Principal::Agent("plan-1".into()),
            "crates/herdr-core",
            Some(8_000),
            Some(50),
            1_000,
        )
        .unwrap();
        assert_eq!(ok.parent_grant_id.as_deref(), Some("g-arch"));

        let equal_err = expand_against_parent(
            arch,
            &parent,
            "g-equal",
            Principal::Agent("arch-2".into()),
            "*",
            Some(10_000),
            Some(100),
            1_000,
        )
        .unwrap_err();
        assert_eq!(equal_err.kind, KIND_ATTENUATION_VIOLATION);
    }
}
