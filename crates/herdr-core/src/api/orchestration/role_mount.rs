use crate::api::types::Label;
use crate::orchestration::role_config::{self, RoleProfile};
use crate::orchestration::roles::{Role, WorkRole};
use crate::rpc::RpcError;
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

pub(super) const TITLE_LIMIT: usize = 80;

pub(super) fn clean_title(title: &str, fallback: &str) -> String {
    let primary = normalize_title(title);
    if primary.is_empty() { normalize_title(fallback) } else { primary }
}

fn normalize_title(value: &str) -> String {
    let mut out = String::new();
    let mut space = false;
    for ch in value.chars() {
        if matches!(ch, '\n' | '\r' | '\t') {
            continue;
        }
        if ch.is_control() || ch.is_whitespace() {
            if !out.is_empty() {
                space = true;
            }
            continue;
        }
        if space {
            out.push(' ');
            space = false;
        }
        out.push(ch);
    }
    out.chars().take(TITLE_LIMIT).collect()
}

pub(super) fn terminal_name(work_role: WorkRole, run_id: &str) -> String {
    format!("{}-{}", work_role.name(), run_id.get(..12).unwrap_or(run_id))
}

pub(super) fn labels(
    work_role: WorkRole,
    permission: Role,
    permission_role: &str,
    title: &str,
    run_id: &str,
) -> Vec<Label> {
    vec![
        Label("torcho.role".into(), work_role.name().into()),
        Label("torcho.permission_role".into(), permission_role.into()),
        Label("torcho.perm".into(), permission.name().into()),
        Label("torcho.title".into(), title.into()),
        Label("torcho.run".into(), run_id.into()),
    ]
}

pub(super) fn role_file_path(state: &Path, run_id: &str) -> PathBuf {
    state.join(crate::orchestration::DIR).join("roles").join(format!("{run_id}.md"))
}

pub(in crate::api) fn first_message_role_body(profile_body: &str, role_file: Option<&Path>) -> String {
    let Some(role_file) = role_file else { return profile_body.to_string() };
    format!(
        "Read {} for the role contract and expanded guidance. Act only within the current task boundary and declared write scope; stop and report when the task or requested decision is complete. Acceptance and verification commands, when required, are in the task prompt.",
        role_file.display()
    )
}

pub(super) struct RoleMount {
    pub title: String,
    pub role_file: Option<PathBuf>,
}

impl RoleMount {
    pub fn prepare(
        state: &Path,
        run_id: &str,
        profile: &RoleProfile,
        leaf_title: &str,
        leaf_id: &str,
    ) -> Result<RoleMount, RpcError> {
        let title = clean_title(leaf_title, leaf_id);
        let role_file = Some(write_role_file(state, run_id, profile, &title)?);
        Ok(RoleMount { title, role_file })
    }

    pub fn insert_env(
        &self,
        env: &mut BTreeMap<String, String>,
        work_role: WorkRole,
        permission: Role,
        run_id: &str,
        agent_uuid: &str,
        profile: &RoleProfile,
    ) {
        env.insert("TORCHO_ROLE".into(), work_role.name().into());
        env.insert("TORCHO_PERM".into(), permission.name().into());
        env.insert("TORCHO_TITLE".into(), self.title.clone());
        env.insert("TORCHO_RUN_ID".into(), run_id.into());
        env.insert(crate::orchestration::retarget::ENV_LEASE_AGENT_ID.into(), agent_uuid.into());
        env.insert("TORCHO_SKILLS".into(), profile.skill_entries.join(","));
        env.insert(
            "TORCHO_ROLE_FILE".into(),
            self.role_file.as_ref().map(|path| path.display().to_string()).unwrap_or_default(),
        );
    }

    pub fn labels(&self, work_role: WorkRole, permission: Role, permission_role: &str, run_id: &str) -> Vec<Label> {
        labels(work_role, permission, permission_role, &self.title, run_id)
    }
}

fn write_role_file(state: &Path, run_id: &str, profile: &RoleProfile, title: &str) -> Result<PathBuf, RpcError> {
    let path = role_file_path(state, run_id);
    let dir = path.parent().expect("role file path has a parent");
    crate::platform::private_dir(dir).map_err(|error| role_file_error(&path, error))?;
    let text = role_config::render_artifact(profile, title, run_id);
    crate::paths::write_secret(&path, text.as_bytes()).map_err(|error| {
        let _ = std::fs::remove_file(&path);
        role_file_error(&path, error)
    })?;
    Ok(path)
}

fn role_file_error(path: &Path, error: std::io::Error) -> RpcError {
    RpcError::new(
        "unavailable",
        format!("cannot write role description file {}: {error}", path.display()),
        "check that the session state directory is writable",
    )
}

pub(super) struct RoleFileGuard {
    path: Option<PathBuf>,
}

impl RoleFileGuard {
    pub fn new(role_file: Option<&Path>) -> RoleFileGuard {
        RoleFileGuard { path: role_file.map(Path::to_path_buf) }
    }

    pub fn disarm(&mut self) {
        self.path = None;
    }
}

impl Drop for RoleFileGuard {
    fn drop(&mut self) {
        if let Some(path) = &self.path {
            let _ = std::fs::remove_file(path);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn title_cleans_controls_whitespace_and_falls_back_to_leaf_id() {
        assert_eq!(clean_title("  line\none\t\x07 two   three  ", "leaf-1"), "lineone two three");
        assert_eq!(clean_title("\n\x07\t", "leaf-1"), "leaf-1");
        assert_eq!(clean_title("   ", " leaf-1 "), "leaf-1");
    }

    #[test]
    fn title_truncates_to_eighty_unicode_characters() {
        let long = format!("{}尾", "角".repeat(90));
        let clean = clean_title(&long, "leaf-1");
        assert_eq!(clean.chars().count(), TITLE_LIMIT);
        assert!(clean.starts_with("角角角"));
        assert_eq!(clean_title("短标题", "leaf-1"), "短标题");
    }

    #[test]
    fn terminal_name_uses_work_role_and_short_run_id() {
        assert_eq!(terminal_name(WorkRole::Architect, "0123456789abcdef"), "architect-0123456789ab");
        assert_eq!(terminal_name(WorkRole::Verifier, "short"), "verifier-short");
    }

    #[test]
    fn first_message_names_role_artifact_without_copying_expanded_body() {
        let profile_body = "Duty and detailed rules.\n\nHistorical scenario not active in this task.";
        let role_file = Path::new("/state/orchestration/roles/run-1.md");
        let body = first_message_role_body(profile_body, Some(role_file));
        assert!(body.contains("/state/orchestration/roles/run-1.md"), "{body}");
        assert!(body.contains("current task boundary"));
        assert!(body.contains("Acceptance and verification commands"));
        assert!(!body.contains("detailed rules"));
        assert!(!body.contains("Historical scenario"));
        assert_eq!(first_message_role_body(profile_body, None), profile_body);
    }

    #[test]
    fn insert_env_keeps_run_id_and_agent_uuid_distinct() {
        let mount = RoleMount {
            title: "Task title".into(),
            role_file: Some(PathBuf::from("/state/orchestration/roles/run-uuid-1.md")),
        };
        let profile = RoleProfile {
            work_role: WorkRole::Executor,
            permission: Role::Worker,
            skills: Vec::new(),
            skill_entries: vec!["s1".into()],
            body: "body".into(),
            source: None,
        };
        let mut env = BTreeMap::new();
        mount.insert_env(&mut env, WorkRole::Executor, Role::Worker, "run-uuid-1", "agent-uuid-1", &profile);
        assert_eq!(env.get("TORCHO_RUN_ID").map(String::as_str), Some("run-uuid-1"));
        assert_eq!(
            env.get(crate::orchestration::retarget::ENV_LEASE_AGENT_ID).map(String::as_str),
            Some("agent-uuid-1")
        );
        assert_eq!(env.get("TORCHO_ROLE").map(String::as_str), Some("executor"));
        assert_eq!(env.get("TORCHO_PERM").map(String::as_str), Some("worker"));
        assert_eq!(env.get("TORCHO_TITLE").map(String::as_str), Some("Task title"));
        assert_eq!(env.get("TORCHO_SKILLS").map(String::as_str), Some("s1"));
    }

    #[test]
    fn role_mount_writes_artifact_with_on_demand_pointers_and_minimal_first_message() {
        let root = std::env::temp_dir().join(format!("hc-role-mount-{}", crate::platform::random_hex()));
        let skill_dir = root.join("skills/s1");
        std::fs::create_dir_all(&skill_dir).unwrap();
        std::fs::write(skill_dir.join("SKILL.md"), "---\nname: s1\n---\nEXPANDED_SKILL_SENTINEL\n").unwrap();
        let profile_path = root.join("roles/executor.md");
        let profile = RoleProfile {
            work_role: WorkRole::Executor,
            permission: Role::Worker,
            skills: vec![skill_dir.clone()],
            skill_entries: vec!["s1".into()],
            body: "Role contract summary.".into(),
            source: Some(profile_path.clone()),
        };
        let state = root.join("state");
        let mount = RoleMount::prepare(&state, "run-disclosure", &profile, "Task title", "leaf-1").unwrap();
        let role_file = mount.role_file.as_deref().expect("role file");
        let written = std::fs::read_to_string(role_file).unwrap();
        assert!(written.contains("Role contract summary."), "{written}");
        assert!(written.contains(&format!("- role_profile: {}", profile_path.display())), "{written}");
        assert!(written.contains(&format!("- skill: {}", skill_dir.join("SKILL.md").display())), "{written}");
        assert!(!written.contains("EXPANDED_SKILL_SENTINEL"), "{written}");

        let prompt = first_message_role_body(&profile.body, Some(role_file));
        assert!(prompt.contains(&role_file.display().to_string()), "{prompt}");
        assert!(!prompt.contains("Role contract summary."), "{prompt}");
        assert!(!prompt.contains("EXPANDED_SKILL_SENTINEL"), "{prompt}");
        std::fs::remove_dir_all(root).unwrap();
    }
}
