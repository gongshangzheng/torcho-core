//! Two-level role profiles: user and project markdown files with template-style
//! frontmatter, deterministic skill resolution and role description rendering.

pub mod templates;

use crate::orchestration::role_defaults;
use crate::orchestration::roles::{Role, WorkRole};
use crate::rpc::RpcError;
use std::path::{Path, PathBuf};

pub const KIND_INVALID_ROLE_PROFILE: &str = "invalid_role_profile";
pub const KIND_ROLE_SKILL_NOT_FOUND: &str = "role_skill_not_found";
pub const LEVEL_PROJECT: &str = "project";
pub const LEVEL_USER: &str = "user";
pub const LEVEL_NONE: &str = "none";

pub const BUILTIN_PLANNER_PROFILE: &str = include_str!("../../../../roles/planner.md");

const VERIFICATION_RULES_FILES: &[(&str, &str)] = &[
    ("SKILL.md", include_str!("../../../../skills/verification-rules/SKILL.md")),
    (
        "references/verification-design.md",
        include_str!("../../../../skills/verification-rules/references/verification-design.md"),
    ),
    (
        "references/runtime-probes.md",
        include_str!("../../../../skills/verification-rules/references/runtime-probes.md"),
    ),
    (
        "references/spec-and-review.md",
        include_str!("../../../../skills/verification-rules/references/spec-and-review.md"),
    ),
];

#[derive(Clone, Debug, PartialEq)]
pub struct Roots {
    pub home: Option<PathBuf>,
    pub xdg_config_home: Option<PathBuf>,
    pub checkout: PathBuf,
}

impl Roots {
    pub fn from_env(checkout: &Path) -> Roots {
        let non_empty = |name: &str| std::env::var_os(name).filter(|value| !value.is_empty()).map(PathBuf::from);
        Roots {
            home: non_empty("HOME"),
            xdg_config_home: non_empty("XDG_CONFIG_HOME"),
            checkout: checkout.to_path_buf(),
        }
    }
}

#[derive(Clone, Debug, PartialEq)]
pub struct RoleProfile {
    pub work_role: WorkRole,
    pub permission: Role,
    pub skills: Vec<PathBuf>,
    pub skill_entries: Vec<String>,
    pub body: String,
    pub source: Option<PathBuf>,
}

fn invalid(path: &Path, detail: impl Into<String>) -> RpcError {
    RpcError::new(
        KIND_INVALID_ROLE_PROFILE,
        format!("{}: {}", path.display(), detail.into()),
        "fix the role profile frontmatter or remove the file; recognized keys are permission and skills",
    )
}

fn compose_body(work_role: WorkRole, supplement: &str) -> String {
    let baseline = role_defaults::built_in_body(work_role);
    let supplement = supplement.trim();
    if supplement.is_empty() { baseline } else { format!("{baseline}\n\n## Profile supplement\n\n{supplement}") }
}

fn skill_not_found(entry: &str, searched: &[PathBuf]) -> RpcError {
    let roots = searched.iter().map(|path| path.display().to_string()).collect::<Vec<_>>().join(", ");
    RpcError::new(
        KIND_ROLE_SKILL_NOT_FOUND,
        format!("skill {entry:?} has no valid SKILL.md at {roots}"),
        "create the skill directory with a SKILL.md, or fix the skills entry in the role profile",
    )
}

pub fn user_torcho_core_root(roots: &Roots) -> Option<PathBuf> {
    let base = roots
        .xdg_config_home
        .as_ref()
        .filter(|path| !path.as_os_str().is_empty())
        .cloned()
        .or_else(|| roots.home.as_ref().map(|home| home.join(".config")))?;
    Some(base.join("torcho-core"))
}

fn user_profile_path(work_role: WorkRole, roots: &Roots) -> Option<PathBuf> {
    Some(user_torcho_core_root(roots)?.join("roles").join(format!("{}.md", work_role.name())))
}

fn write_if_missing(path: &Path, content: &str) -> Result<(), RpcError> {
    match std::fs::symlink_metadata(path) {
        Ok(_) => Ok(()),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
            if let Some(parent) = path.parent() {
                std::fs::create_dir_all(parent)
                    .map_err(|err| invalid(parent, format!("cannot create default config directory: {err}")))?;
            }
            std::fs::write(path, content)
                .map_err(|err| invalid(path, format!("cannot materialize default file: {err}")))
        }
        Err(error) => Err(invalid(path, format!("cannot inspect default file: {error}"))),
    }
}

pub fn materialize_default_config(roots: &Roots) -> Result<(), RpcError> {
    let Some(root) = user_torcho_core_root(roots) else { return Ok(()) };
    for dir in [root.join("templates"), root.join("roles")] {
        std::fs::create_dir_all(&dir)
            .map_err(|err| invalid(&dir, format!("cannot create default config directory: {err}")))?;
    }
    write_if_missing(&root.join("roles").join("planner.md"), BUILTIN_PLANNER_PROFILE)?;
    if let Some(home) = roots.home.as_ref().filter(|path| !path.as_os_str().is_empty()) {
        let skill_root = home.join(".agents").join("skills").join("verification-rules");
        for (rel, body) in VERIFICATION_RULES_FILES {
            write_if_missing(&skill_root.join(rel), body)?;
        }
    }
    Ok(())
}

fn read_if_present(path: &Path) -> Result<Option<String>, RpcError> {
    match std::fs::symlink_metadata(path) {
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(None),
        Err(error) => Err(invalid(path, format!("cannot inspect role profile: {error}"))),
        Ok(_) => std::fs::read_to_string(path)
            .map(Some)
            .map_err(|error| invalid(path, format!("cannot read role profile: {error}"))),
    }
}

fn validate_skill_entry(path: &Path, entry: &str) -> Result<(), RpcError> {
    if entry.chars().any(|c| c == '\0' || c.is_control()) {
        return Err(invalid(path, format!("skill entry {entry:?} contains a control character")));
    }
    if entry.contains('/') {
        if entry.split('/').any(|segment| segment == "..") {
            return Err(invalid(path, format!("skill path {entry:?} contains a .. traversal segment")));
        }
        return Ok(());
    }
    if entry.contains("..") {
        return Err(invalid(path, format!("skill name {entry:?} contains ..")));
    }
    let mut chars = entry.chars();
    let valid_first = chars.next().is_some_and(|c| c.is_ascii_alphanumeric());
    let valid_rest = chars.all(|c| c.is_ascii_alphanumeric() || matches!(c, '.' | '_' | '-'));
    if !(valid_first && valid_rest) {
        return Err(invalid(path, format!("skill name {entry:?} is not [A-Za-z0-9][A-Za-z0-9._-]*")));
    }
    Ok(())
}

fn valid_skill_target(target: &Path) -> bool {
    match std::fs::metadata(target) {
        Ok(meta) if meta.is_dir() => target.join("SKILL.md").is_file(),
        Ok(meta) if meta.is_file() => target.file_name().is_some_and(|name| name == "SKILL.md"),
        _ => false,
    }
}

fn resolve_skill(entry: &str, roots: &Roots) -> Result<PathBuf, RpcError> {
    if entry.contains('/') {
        let target = if entry.starts_with('/') { PathBuf::from(entry) } else { roots.checkout.join(entry) };
        if valid_skill_target(&target) {
            return Ok(target);
        }
        return Err(skill_not_found(entry, &[target]));
    }
    let mut candidates =
        vec![roots.checkout.join(".agents/skills").join(entry), roots.checkout.join(".pi/skills").join(entry)];
    if let Some(home) = &roots.home {
        candidates.push(home.join(".pi/agent/skills").join(entry));
        candidates.push(home.join(".agents/skills").join(entry));
    }
    if let Some(found) = candidates.iter().find(|candidate| valid_skill_target(candidate)) {
        return Ok(found.clone());
    }
    Err(skill_not_found(entry, &candidates))
}

fn parse_profile(work_role: WorkRole, path: &Path, text: &str, roots: &Roots) -> Result<RoleProfile, RpcError> {
    let normalized = text.replace("\r\n", "\n");
    let mut lines = normalized.split('\n');
    if lines.next() != Some("---") {
        return Err(invalid(path, "frontmatter must start with --- on the first line"));
    }
    let mut front = Vec::new();
    let mut body_lines = Vec::new();
    let mut closed = false;
    for line in lines {
        if !closed && line == "---" {
            closed = true;
            continue;
        }
        if closed {
            body_lines.push(line);
        } else {
            front.push(line);
        }
    }
    if !closed {
        return Err(invalid(path, "frontmatter never closes with ---"));
    }
    let mut permission = work_role.default_permission();
    let mut skill_entries = Vec::new();
    for line in front {
        if line.trim().is_empty() {
            continue;
        }
        let Some((key, value)) = line.split_once(':') else {
            return Err(invalid(path, format!("frontmatter line is not `key: value`: {line:?}")));
        };
        match key.trim() {
            "permission" => {
                let value = value.trim();
                let parsed = Role::parse(value).map_err(|_| {
                    invalid(path, format!("permission {value:?} is not one of planner, reviewer, worker"))
                })?;
                if !work_role.permits(parsed) {
                    return Err(invalid(
                        path,
                        format!(
                            "permission {value:?} raises {} above its ceiling {}",
                            work_role.name(),
                            work_role.ceiling().name()
                        ),
                    ));
                }
                permission = parsed;
            }
            "skills" => {
                for raw in value.split(',') {
                    let entry = raw.trim();
                    if entry.is_empty() {
                        continue;
                    }
                    validate_skill_entry(path, entry)?;
                    skill_entries.push(entry.to_string());
                }
            }
            other => {
                return Err(invalid(
                    path,
                    format!("unknown frontmatter key {other:?}; recognized keys are permission and skills"),
                ));
            }
        }
    }
    let mut skills = Vec::with_capacity(skill_entries.len());
    for entry in &skill_entries {
        skills.push(resolve_skill(entry, roots)?);
    }
    let supplement = body_lines.join("\n");
    Ok(RoleProfile {
        work_role,
        permission,
        skills,
        skill_entries,
        body: compose_body(work_role, &supplement),
        source: Some(path.to_path_buf()),
    })
}

fn select(work_role: WorkRole, roots: &Roots) -> Result<Option<(PathBuf, &'static str, String)>, RpcError> {
    materialize_default_config(roots)?;
    let project = roots.checkout.join(".torcho").join("roles").join(format!("{}.md", work_role.name()));
    if let Some(text) = read_if_present(&project)? {
        return Ok(Some((project, LEVEL_PROJECT, text)));
    }
    let Some(path) = user_profile_path(work_role, roots) else { return Ok(None) };
    Ok(read_if_present(&path)?.map(|text| (path, LEVEL_USER, text)))
}

pub fn resolve(work_role: WorkRole, roots: &Roots) -> Result<RoleProfile, RpcError> {
    Ok(resolve_leveled(work_role, roots)?.0)
}

/// The resolved profile together with the level that supplied it: `project`, `user`, or `none`.
pub fn resolve_leveled(work_role: WorkRole, roots: &Roots) -> Result<(RoleProfile, &'static str), RpcError> {
    match select(work_role, roots)? {
        Some((path, level, text)) => Ok((parse_profile(work_role, &path, &text, roots)?, level)),
        None => Ok((
            RoleProfile {
                work_role,
                permission: work_role.default_permission(),
                skills: Vec::new(),
                skill_entries: Vec::new(),
                body: role_defaults::built_in_body(work_role),
                source: None,
            },
            LEVEL_NONE,
        )),
    }
}

pub fn render_description(profile: &RoleProfile, title: &str, run_id: &str) -> String {
    let mut text = format!(
        "role: {}\npermission: {}\ntitle: {}\nrun: {}\nskills: {}\n\n",
        profile.work_role.name(),
        profile.permission.name(),
        title,
        run_id,
        profile.skill_entries.join(",")
    );
    let body = profile.body.trim();
    if !body.is_empty() {
        text.push_str(body);
        text.push('\n');
    }
    text
}

pub fn render_artifact(profile: &RoleProfile, title: &str, run_id: &str) -> String {
    let mut text = render_description(profile, title, run_id);
    let mut pointers = Vec::new();
    if let Some(source) = &profile.source {
        pointers.push(format!("- role_profile: {}", source.display()));
    }
    for skill in &profile.skills {
        let target = if skill.is_dir() { skill.join("SKILL.md") } else { skill.clone() };
        pointers.push(format!("- skill: {}", target.display()));
    }
    if !pointers.is_empty() {
        text.push_str("\nExpand on demand:\n");
        for pointer in pointers {
            text.push_str(&pointer);
            text.push('\n');
        }
    }
    text
}

pub fn self_check_command(checkout: &Path) -> String {
    format!("torcho role self --checkout {}", single_quote(&checkout.display().to_string()))
}

pub fn absolute_checkout(path: &Path) -> Result<PathBuf, RpcError> {
    std::path::absolute(path).map_err(|error| {
        RpcError::new(
            "unavailable",
            format!("cannot resolve checkout {}: {error}", path.display()),
            "pass --checkout <path>",
        )
    })
}

fn single_quote(value: &str) -> String {
    format!("'{}'", value.replace('\'', "'\\''"))
}

#[cfg(test)]
mod tests;
