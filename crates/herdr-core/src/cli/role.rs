//! Offline `torcho authority roles`: one work role's permissions, lifecycle defaults,
//! and resolved profile. Reads files only; connects to no core, reads no token,
//! writes nothing.

use super::Out;
use crate::orchestration::role_config::{self, Roots};
use crate::orchestration::roles::{
    LEGAL_ROLES, Operation, Role, WorkRole, caller_delegation_keys, delegation_guidance, delegation_targets, holds,
};
use crate::orchestration::run::policy;
use crate::orchestration::run::{ReclaimPolicy, Survival};
use crate::rpc::RpcError;
use clap::Args;
use serde_json::{Value, json};
use std::path::PathBuf;

#[derive(Args)]
pub struct RoleArgs {
    /// Work role to describe; omitted lists all eight, exits 1 when any profile is invalid.
    pub role: Option<String>,
    /// Checkout whose .torcho/roles and .torcho/config/roles.json profiles are read; defaults to the current directory.
    #[arg(long)]
    pub checkout: Option<PathBuf>,
    /// Inspect a fourth-source role JSON file offline under strict allowlist validation.
    #[arg(long = "role-file")]
    pub role_file: Option<PathBuf>,
    /// Inspect an inline fourth-source role JSON payload offline under strict allowlist validation.
    #[arg(long = "role-json")]
    pub role_json: Option<String>,
}

pub fn run(args: RoleArgs, _json: bool) -> Result<(Option<Out>, i32), RpcError> {
    let checkout = checkout(args.checkout)?;
    let roots = Roots::from_env(&checkout);
    if args.role_file.is_some() && args.role_json.is_some() {
        return Err(RpcError::invalid_params("pass either --role-file or --role-json, not both"));
    }
    if args.role_file.is_some() || args.role_json.is_some() {
        let input = match (args.role_file.as_deref(), args.role_json.as_deref()) {
            (Some(path), None) => role_config::templates::DispatchRoleInput::RoleFile(path),
            (None, Some(text)) => role_config::templates::DispatchRoleInput::InlineJson(text),
            _ => unreachable!("checked mutual exclusion above"),
        };
        let tpl =
            role_config::templates::resolve_role_template(args.role.as_deref().unwrap_or(""), &roots, Some(input))?;
        let preset = tpl.preset.as_deref().unwrap_or("none");
        let mut human = format!(
            "name: {}\nsource: {}\npreset: {}\ncontent_digest: {}\n",
            tpl.name, tpl.source, preset, tpl.content_digest
        );
        for (action, tier) in &tpl.rules {
            human.push_str(&format!("  {action}: {tier:?}\n"));
        }
        human.push_str("note: identity_prompt and derived summaries are read-only and never grant authority; deny cannot be requested (permission_denied); ask suspends with needs_authority\n");
        let value = json!({
            "name": tpl.name,
            "source": tpl.source,
            "preset": preset,
            "content_digest": tpl.content_digest,
            "rules": tpl.rules,
            "identity_prompt": tpl.identity_prompt,
        });
        return Ok((Some(Out { human, json: value }), 0));
    }
    match args.role {
        Some(word) => detail(&roots, WorkRole::parse(&word)?),
        None => list(&roots),
    }
}

pub(super) fn resolve_checkout(given: Option<PathBuf>) -> Result<Option<PathBuf>, RpcError> {
    given
        .map(|path| {
            std::path::absolute(&path).map_err(|error| {
                RpcError::new(
                    "unavailable",
                    format!("cannot resolve checkout {}: {error}", path.display()),
                    "pass an absolute --checkout <path>",
                )
            })
        })
        .transpose()
}

pub(super) fn checkout(given: Option<PathBuf>) -> Result<PathBuf, RpcError> {
    let path = match given {
        Some(path) => path,
        None => std::env::current_dir().map_err(|error| {
            RpcError::new(
                "unavailable",
                format!("cannot resolve the current directory: {error}"),
                "pass --checkout <path>",
            )
        })?,
    };
    std::path::absolute(&path).map_err(|error| {
        RpcError::new(
            "unavailable",
            format!("cannot resolve checkout {}: {error}", path.display()),
            "pass an absolute --checkout <path>",
        )
    })
}

fn lifecycle(work_role: WorkRole, permission: Role) -> (ReclaimPolicy, Survival) {
    policy::defaults_for(Some(work_role.name()), permission.name())
}

fn lifecycle_kind(reclaim: ReclaimPolicy, survival: Survival) -> &'static str {
    if reclaim == ReclaimPolicy::Never && survival == Survival::Independent { "long-lived" } else { "one-shot" }
}

fn detail(roots: &Roots, work_role: WorkRole) -> Result<(Option<Out>, i32), RpcError> {
    let (profile, level) = role_config::resolve_leveled(work_role, roots)?;
    let default_permission = work_role.default_permission();
    let ceiling = work_role.ceiling();
    let lowered = profile.permission != default_permission;
    let (reclaim_policy, survival) = lifecycle(work_role, profile.permission);
    let permitted: Vec<&str> =
        Operation::ALL.iter().filter(|operation| holds(profile.permission, **operation)).map(Operation::name).collect();
    let denied: Vec<&str> = Operation::ALL
        .iter()
        .filter(|operation| !holds(profile.permission, **operation))
        .map(Operation::name)
        .collect();
    let (can_delegate, can_grant_delegation) = caller_delegation_keys(work_role, profile.permission);
    let (targets, delegation_targets) = delegation_targets(work_role, profile.permission);
    let guidance = delegation_guidance(work_role, profile.permission);

    let mut human = format!(
        "work_role: {}\ndefault_permission: {}\nceiling: {}\n",
        work_role.name(),
        default_permission.name(),
        ceiling.name()
    );
    let permission_note = if lowered {
        format!("lowered from {} to {}", default_permission.name(), profile.permission.name())
    } else {
        "matches default and ceiling".to_string()
    };
    human.push_str(&format!("effective_permission: {} ({permission_note})\n", profile.permission.name()));
    human.push_str(&format!(
        "lifecycle: reclaim_policy {} survival {} ({}) (decided by work role; delegate --survival and --reclaim-policy override explicitly)\n",
        reclaim_policy.name(),
        survival.name(),
        lifecycle_kind(reclaim_policy, survival)
    ));
    match (&profile.source, level) {
        (Some(source), level) => {
            human.push_str(&format!("profile_source: {} ({level})\n", source.display()));
        }
        (None, _) => {
            human.push_str("profile_source: none (no profile file; built-in role contract applies)\n");
        }
    }
    if profile.body.is_empty() {
        human.push_str("role_body: (empty)\n");
    } else {
        human.push_str(&format!("role_body:\n{}\n", profile.body));
    }
    if profile.skill_entries.is_empty() {
        human.push_str("skills: none\n");
    } else {
        human.push_str("skills:\n");
        for (entry, path) in profile.skill_entries.iter().zip(&profile.skills) {
            human.push_str(&format!("  {entry} -> {}\n", path.display()));
        }
    }
    human.push_str(&format!("permitted_operations: {}\n", join_or_none(&permitted)));
    human.push_str(&format!("denied_operations: {}\n", join_or_none(&denied)));
    human.push_str(&format!(
        "delegation: can_delegate={can_delegate} can_grant_delegation={can_grant_delegation} targets={} delegation_targets={}\n",
        join_or_none(&targets),
        join_or_none(&delegation_targets)
    ));
    if let Some(guidance) = guidance {
        human.push_str(&format!("delegation_guidance: {guidance}\n"));
    }

    let value = json!({
        "checkout": roots.checkout.display().to_string(),
        "work_role": work_role.name(),
        "default_permission": default_permission.name(),
        "ceiling": ceiling.name(),
        "effective_permission": profile.permission.name(),
        "permission_lowered": lowered,
        "lifecycle": {"reclaim_policy": reclaim_policy, "survival": survival},
        "profile": {
            "source": profile.source.as_ref().map(|path| path.display().to_string()),
            "level": level,
            "body": profile.body,
            "skill_entries": profile.skill_entries,
            "skills": profile.skills.iter().map(|path| path.display().to_string()).collect::<Vec<_>>(),
        },
        "operations": {"permitted": permitted, "denied": denied},
        "delegation": {
            "can_delegate": can_delegate,
            "can_grant_delegation": can_grant_delegation,
            "targets": targets,
            "delegation_targets": delegation_targets,
            "guidance": guidance,
        },
    });
    Ok((Some(Out { human, json: value }), 0))
}

fn list(roots: &Roots) -> Result<(Option<Out>, i32), RpcError> {
    let mut rows = Vec::new();
    let mut lines = Vec::new();
    let mut any_invalid = false;
    for word in LEGAL_ROLES {
        let work_role = WorkRole::parse(word).expect("LEGAL_ROLES holds work roles");
        let default_permission = work_role.default_permission();
        let ceiling = work_role.ceiling();
        let (reclaim_policy, survival) = lifecycle(work_role, default_permission);
        let kind = lifecycle_kind(reclaim_policy, survival);
        let (row, line) = match role_config::resolve_leveled(work_role, roots) {
            Ok((profile, level)) => {
                let lowered = profile.permission != default_permission;
                let effective = profile.permission.name();
                let effective_text = if lowered {
                    format!("{effective} (lowered from {})", default_permission.name())
                } else {
                    effective.to_string()
                };
                let source = profile.source.as_ref().map(|path| path.display().to_string());
                let profile_text = match &source {
                    Some(path) => format!("{level} ({path})"),
                    None => level.to_string(),
                };
                let (can_delegate, can_grant_delegation) = caller_delegation_keys(work_role, profile.permission);
                let (targets, delegation_targets) = delegation_targets(work_role, profile.permission);
                let guidance = delegation_guidance(work_role, profile.permission);
                let line = format!(
                    "{}: default_permission={} lifecycle={kind} profile={profile_text} effective_permission={effective_text}",
                    work_role.name(),
                    default_permission.name(),
                );
                (
                    json!({
                        "work_role": work_role.name(),
                        "default_permission": default_permission.name(),
                        "ceiling": ceiling.name(),
                        "effective_permission": effective,
                        "permission_lowered": lowered,
                        "lifecycle": {"reclaim_policy": reclaim_policy, "survival": survival},
                        "profile": {
                            "source": source,
                            "level": level,
                            "error": null,
                        },
                        "delegation": {
                            "can_delegate": can_delegate,
                            "can_grant_delegation": can_grant_delegation,
                            "targets": targets,
                            "delegation_targets": delegation_targets,
                            "guidance": guidance,
                        },
                    }),
                    line,
                )
            }
            Err(error) => {
                any_invalid = true;
                let line = format!(
                    "{}: default_permission={} lifecycle={kind} profile=invalid ({}: {}) effective_permission=-",
                    work_role.name(),
                    default_permission.name(),
                    error.kind,
                    error.message,
                );
                (
                    json!({
                        "work_role": work_role.name(),
                        "default_permission": default_permission.name(),
                        "ceiling": ceiling.name(),
                        "effective_permission": Value::Null,
                        "permission_lowered": Value::Null,
                        "lifecycle": {"reclaim_policy": reclaim_policy, "survival": survival},
                        "profile": {
                            "source": null,
                            "level": null,
                            "error": {"kind": error.kind, "message": error.message, "hint": error.hint},
                        },
                        "delegation": Value::Null,
                    }),
                    line,
                )
            }
        };
        rows.push(row);
        lines.push(line);
    }
    let value = json!({"checkout": roots.checkout.display().to_string(), "roles": rows});
    Ok((Some(Out { human: lines.join("\n"), json: value }), if any_invalid { 1 } else { 0 }))
}

fn join_or_none<T: AsRef<str>>(names: &[T]) -> String {
    if names.is_empty() {
        "none".to_string()
    } else {
        names.iter().map(|name| name.as_ref()).collect::<Vec<&str>>().join(", ")
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::fs;
    use std::path::Path;

    fn scratch() -> PathBuf {
        let root = crate::test_tmp().join(format!("torcho-role-{}", crate::platform::random_hex()));
        fs::create_dir_all(root.join("checkout")).expect("checkout");
        root
    }

    fn roots(root: &Path) -> Roots {
        Roots {
            home: Some(root.join("home")),
            xdg_config_home: Some(root.join("xdg")),
            checkout: root.join("checkout"),
        }
    }

    fn write_profile(root: &Path, base: &str, role: &str, text: &str) -> PathBuf {
        let path = root.join(base).join("roles").join(format!("{role}.md"));
        fs::create_dir_all(path.parent().expect("parent")).expect("role dir");
        fs::write(&path, text).expect("role profile");
        path
    }

    fn write_skill(root: &Path, base: &str, name: &str) -> PathBuf {
        let dir = root.join(base).join(name);
        fs::create_dir_all(&dir).expect("skill dir");
        fs::write(dir.join("SKILL.md"), format!("---\nname: {name}\n---\n")).expect("skill file");
        dir
    }

    #[test]
    fn detail_without_a_profile_reports_defaults_and_builtin_contract() {
        let root = scratch();
        let (out, code) = detail(&roots(&root), WorkRole::Architect).expect("default detail");
        assert_eq!(code, 0);
        let out = out.expect("out");
        for needle in [
            "work_role: architect",
            "default_permission: planner",
            "ceiling: planner",
            "effective_permission: planner (matches default and ceiling)",
            "lifecycle: reclaim_policy never survival independent (long-lived)",
            "profile_source: none (no profile file; built-in role contract applies)",
            "role_body:\n## Role contract: architect",
            "## Report contract",
            "Conclusion:",
            "Evidence:",
            "Uncovered:",
            "skills: none",
            "permitted_operations: delegate, workspace.create, workspace.preflight, run.report (own attempt), swarm.post, swarm.wait, run.read",
            "denied_operations: workspace.merge, workspace.remove",
            "delegation: can_delegate=true can_grant_delegation=true targets=executor, reviewer, explorer, verifier, writer, researcher delegation_targets=architect, planner",
            "delegation_guidance: prefer delegating a planner for planned work; direct delegation of any allowed role is permitted",
        ] {
            assert!(out.human.contains(needle), "missing {needle:?}: {}", out.human);
        }
        assert_eq!(out.json["work_role"], "architect");
        assert_eq!(out.json["default_permission"], "planner");
        assert_eq!(out.json["ceiling"], "planner");
        assert_eq!(out.json["effective_permission"], "planner");
        assert_eq!(out.json["permission_lowered"], false);
        assert_eq!(out.json["lifecycle"], json!({"reclaim_policy": "never", "survival": "independent"}));
        assert_eq!(out.json["profile"]["source"], Value::Null);
        assert_eq!(out.json["profile"]["level"], "none");
        let body = out.json["profile"]["body"].as_str().expect("body");
        assert!(body.contains("AGENTS.md is the only repository file you may write"));
        assert_eq!(body.matches("Conclusion:").count(), 1);
        assert_eq!(out.json["profile"]["skill_entries"], json!([]));
        assert_eq!(out.json["profile"]["skills"], json!([]));
        assert_eq!(
            out.json["operations"]["permitted"],
            json!([
                "delegate",
                "workspace.create",
                "workspace.preflight",
                "run.report (own attempt)",
                "swarm.post",
                "swarm.wait",
                "run.read"
            ])
        );
        assert_eq!(out.json["operations"]["denied"].as_array().expect("denied").len(), 13);
        assert_eq!(out.json["delegation"]["can_delegate"], true);
        assert_eq!(out.json["delegation"]["can_grant_delegation"], true);
        assert_eq!(
            out.json["delegation"]["targets"],
            json!(["executor", "reviewer", "explorer", "verifier", "writer", "researcher"])
        );
        assert_eq!(out.json["delegation"]["delegation_targets"], json!(["architect", "planner"]));
        assert_eq!(
            out.json["delegation"]["guidance"],
            "prefer delegating a planner for planned work; direct delegation of any allowed role is permitted"
        );
        fs::remove_dir_all(root).expect("clean up");
    }

    #[test]
    fn detail_reports_lowered_permission_and_project_profile_with_skills() {
        let root = scratch();
        let skill = write_skill(&root, "checkout/.agents/skills", "review-skill");
        let profile = write_profile(
            &root,
            "checkout/.torcho",
            "planner",
            "---\npermission: reviewer\nskills: review-skill\n---\nline one\nline two\n",
        );
        let (out, code) = detail(&roots(&root), WorkRole::Planner).expect("lowered detail");
        let out = out.expect("out");
        assert_eq!(code, 0);
        for needle in [
            "effective_permission: reviewer (lowered from planner to reviewer)".to_string(),
            "lifecycle: reclaim_policy never survival independent (long-lived)".to_string(),
            format!("profile_source: {} (project)", profile.display()),
            "## Profile supplement\n\nline one\nline two".to_string(),
            format!("  review-skill -> {}", skill.display()),
            "permitted_operations: workspace.preflight, run.report (own attempt), swarm.post, swarm.wait, run.read"
                .to_string(),
            "delegation: can_delegate=false can_grant_delegation=false targets=none delegation_targets=none"
                .to_string(),
        ] {
            assert!(out.human.contains(&needle), "missing {needle:?}: {}", out.human);
        }
        assert!(out.human.contains("denied_operations: delegate, workspace.create"), "{}", out.human);
        assert_eq!(out.json["work_role"], "planner");
        assert_eq!(out.json["default_permission"], "planner");
        assert_eq!(out.json["ceiling"], "planner");
        assert_eq!(out.json["effective_permission"], "reviewer");
        assert_eq!(out.json["permission_lowered"], true);
        assert_eq!(out.json["lifecycle"], json!({"reclaim_policy": "never", "survival": "independent"}));
        assert_eq!(out.json["profile"]["source"], profile.display().to_string());
        assert_eq!(out.json["profile"]["level"], "project");
        assert!(out.json["profile"]["body"].as_str().unwrap().contains("## Role contract: planner"));
        assert!(out.json["profile"]["body"].as_str().unwrap().ends_with("## Profile supplement\n\nline one\nline two"));
        assert_eq!(out.json["profile"]["skill_entries"], json!(["review-skill"]));
        assert_eq!(out.json["profile"]["skills"], json!([skill.display().to_string()]));
        assert_eq!(
            out.json["operations"]["permitted"],
            json!(["workspace.preflight", "run.report (own attempt)", "swarm.post", "swarm.wait", "run.read"])
        );
        assert_eq!(out.json["operations"]["denied"].as_array().expect("denied").len(), 15);
        assert_eq!(out.json["delegation"]["can_delegate"], false);
        assert_eq!(out.json["delegation"]["can_grant_delegation"], false);
        assert_eq!(out.json["delegation"]["targets"], json!([]));
        assert_eq!(out.json["delegation"]["delegation_targets"], json!([]));
        assert_eq!(out.json["delegation"]["guidance"], Value::Null);
        fs::remove_dir_all(root).expect("clean up");
    }

    #[test]
    fn detail_for_researcher_reports_read_only_permission_and_no_delegate_targets() {
        let root = scratch();
        let (out, code) = detail(&roots(&root), WorkRole::Researcher).expect("researcher detail");
        assert_eq!(code, 0);
        let out = out.expect("out");
        for needle in [
            "work_role: researcher",
            "default_permission: reviewer",
            "ceiling: reviewer",
            "effective_permission: reviewer (matches default and ceiling)",
            "lifecycle: reclaim_policy when_done survival ephemeral_parent (one-shot)",
            "## Role contract: researcher",
            "Write no files",
            "Conclusion:",
            "Evidence:",
            "Uncovered:",
            "permitted_operations: workspace.preflight, run.report (own attempt), swarm.post, swarm.wait, run.read",
            "denied_operations: delegate, workspace.create",
            "delegation: can_delegate=false can_grant_delegation=false targets=none delegation_targets=none",
        ] {
            assert!(out.human.contains(needle), "missing {needle:?}: {}", out.human);
        }
        let permitted = out.json["operations"]["permitted"].as_array().expect("permitted");
        let denied = out.json["operations"]["denied"].as_array().expect("denied");
        for operation in ["delegate", "workspace.create", "workspace.merge", "workspace.remove"] {
            assert!(
                denied.iter().any(|value| value.as_str() == Some(operation)),
                "researcher denied misses {operation}"
            );
            assert!(!permitted.iter().any(|value| value.as_str() == Some(operation)), "researcher permits {operation}");
        }
        assert_eq!(out.json["delegation"]["can_delegate"], false);
        assert_eq!(out.json["delegation"]["can_grant_delegation"], false);
        assert_eq!(out.json["delegation"]["targets"], json!([]));
        assert_eq!(out.json["delegation"]["delegation_targets"], json!([]));
        assert_eq!(out.json["lifecycle"], json!({"reclaim_policy": "when_done", "survival": "ephemeral_parent"}));
        fs::remove_dir_all(root).expect("clean up");
    }

    #[test]
    fn detail_reads_the_user_profile_and_the_project_profile_overrides_it() {
        let root = scratch();
        let user = write_profile(&root, "xdg/torcho-core", "executor", "---\n---\nuser body\n");
        let (out, _) = detail(&roots(&root), WorkRole::Executor).expect("user detail");
        let out = out.expect("out");
        assert!(out.human.contains(&format!("profile_source: {} (user)", user.display())), "{}", out.human);
        assert_eq!(out.json["profile"]["level"], "user");
        let body = out.json["profile"]["body"].as_str().expect("user body");
        assert!(body.contains("## Role contract: executor"));
        assert!(body.ends_with("## Profile supplement\n\nuser body"), "{body}");
        assert_eq!(out.json["effective_permission"], "worker");
        assert_eq!(out.json["lifecycle"], json!({"reclaim_policy": "when_done", "survival": "ephemeral_parent"}));
        let project = write_profile(&root, "checkout/.torcho", "executor", "---\n---\nproject body\n");
        let (out, _) = detail(&roots(&root), WorkRole::Executor).expect("project detail");
        let out = out.expect("out");
        assert!(out.human.contains(&format!("profile_source: {} (project)", project.display())), "{}", out.human);
        assert_eq!(out.json["profile"]["level"], "project");
        let body = out.json["profile"]["body"].as_str().expect("project body");
        assert!(body.contains("## Role contract: executor"));
        assert!(body.ends_with("## Profile supplement\n\nproject body"), "{body}");
        fs::remove_dir_all(root).expect("clean up");
    }

    #[test]
    fn list_reports_eight_roles_and_marks_an_invalid_profile_without_hiding_the_rest() {
        let root = scratch();
        write_profile(&root, "checkout/.torcho", "verifier", "---\npermission: reviewer\n---\n");
        let roots = roots(&root);
        let (out, code) = list(&roots).expect("list");
        assert_eq!(code, 1, "an invalid profile makes the listing exit 1");
        let out = out.expect("out");
        let lines: Vec<&str> = out.human.lines().collect();
        assert_eq!(lines.len(), 8, "{}", out.human);
        for word in LEGAL_ROLES {
            let line = lines.iter().find(|line| line.starts_with(&format!("{word}: "))).expect("row present");
            assert!(line.contains("default_permission="), "{line}");
            assert!(line.contains("effective_permission="), "{line}");
        }
        let long_lived = ["architect", "planner"];
        for word in LEGAL_ROLES {
            let line = lines.iter().find(|line| line.starts_with(&format!("{word}: "))).unwrap();
            let kind = if long_lived.contains(&word) { "lifecycle=long-lived" } else { "lifecycle=one-shot" };
            assert!(line.contains(kind), "{word}: {line}");
        }
        let verifier_line = lines.iter().find(|line| line.starts_with("verifier: ")).unwrap();
        assert!(verifier_line.contains("profile=invalid"), "{verifier_line}");
        assert!(verifier_line.contains("invalid_role_profile"), "{verifier_line}");
        assert!(verifier_line.contains("effective_permission=-"), "{verifier_line}");
        let architect_line = lines.iter().find(|line| line.starts_with("architect: ")).unwrap();
        assert!(architect_line.contains("profile=none"), "{architect_line}");
        assert!(architect_line.contains("effective_permission=planner"), "{architect_line}");
        let rows = out.json["roles"].as_array().expect("rows");
        assert_eq!(rows.len(), 8);
        assert_eq!(out.json["checkout"], roots.checkout.display().to_string());
        let verifier = rows.iter().find(|row| row["work_role"] == "verifier").expect("verifier row");
        assert!(verifier["effective_permission"].is_null());
        assert!(verifier["permission_lowered"].is_null());
        assert_eq!(verifier["profile"]["error"]["kind"], "invalid_role_profile");
        assert!(verifier["profile"]["error"]["message"].as_str().unwrap().contains("ceiling"));
        assert!(!verifier["profile"]["error"]["hint"].as_str().unwrap().is_empty());
        let architect = rows.iter().find(|row| row["work_role"] == "architect").expect("architect row");
        assert_eq!(architect["effective_permission"], "planner");
        assert_eq!(architect["lifecycle"], json!({"reclaim_policy": "never", "survival": "independent"}));
        assert_eq!(architect["profile"]["level"], "none");
        assert!(architect["profile"]["error"].is_null());
        assert_eq!(architect["delegation"]["can_delegate"], true);
        assert_eq!(architect["delegation"]["can_grant_delegation"], true);
        assert_eq!(architect["delegation"]["targets"].as_array().expect("architect targets").len(), 6);
        assert_eq!(architect["delegation"]["delegation_targets"], json!(["architect", "planner"]));
        assert!(
            architect["delegation"]["guidance"].as_str().expect("guidance").contains("prefer delegating a planner")
        );
        let researcher = rows.iter().find(|row| row["work_role"] == "researcher").expect("researcher row");
        assert_eq!(researcher["delegation"]["can_delegate"], false);
        assert_eq!(researcher["delegation"]["can_grant_delegation"], false);
        assert_eq!(researcher["delegation"]["targets"], json!([]));
        assert_eq!(researcher["delegation"]["delegation_targets"], json!([]));
        assert_eq!(verifier["delegation"], Value::Null);
        fs::remove_dir_all(root).expect("clean up");
    }

    #[test]
    fn detail_fails_with_the_existing_profile_errors() {
        let root = scratch();
        let roots = roots(&root);
        for (role, text, kind, needle) in [
            ("verifier", "---\npermission: reviewer\n---\n", "invalid_role_profile", "ceiling"),
            ("architect", "---\npermission: planner\n", "invalid_role_profile", "never closes"),
            ("executor", "---\nunknown: value\n---\n", "invalid_role_profile", "unknown frontmatter key"),
            ("reviewer", "---\nskills: missing-skill\n---\n", "role_skill_not_found", "missing-skill"),
        ] {
            write_profile(&root, "checkout/.torcho", role, text);
            let error = detail(&roots, WorkRole::parse(role).expect("legal role")).err().expect("fails");
            assert_eq!(error.kind, kind, "{role}");
            assert!(error.message.contains(needle), "{role}: {}", error.message);
            assert!(!error.hint.is_empty(), "{role}");
        }
        fs::remove_dir_all(root).expect("clean up");
    }

    #[test]
    fn unknown_role_words_are_refused_with_the_legal_set() {
        let error = WorkRole::parse("supervisor").expect_err("unknown role");
        assert_eq!(error.kind, "invalid_params");
        assert!(error.message.contains("supervisor"), "{}", error.message);
        for word in LEGAL_ROLES {
            assert!(error.hint.contains(word), "hint misses {word}: {}", error.hint);
        }
    }
}
