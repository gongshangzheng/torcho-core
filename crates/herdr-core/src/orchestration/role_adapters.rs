//! Agent adapters: pure argument transforms applied after template expansion and
//! before a run terminal starts. First registered adapter targets pi.

mod pi;

use crate::orchestration::authority::{EffectivePermissionSnapshot, PermissionTier};
use crate::rpc::RpcError;
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use std::path::{Path, PathBuf};

pub const KIND_FORK_UNSUPPORTED: &str = "fork_unsupported";

/// Native session identity copied onto an `AgentRow` and read by `--fork`,
/// Handoff Mode A, and `compact_control`. `agent` names the agent kind whose
/// adapter produced this session and must not be blank.
#[derive(Serialize, Deserialize, JsonSchema, Clone, Debug, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct SessionRef {
    pub agent: String,
    pub native_session_id: String,
    pub provider: String,
    pub model: String,
    pub account_home: String,
}

impl SessionRef {
    pub fn validate(&self) -> Result<(), RpcError> {
        if self.agent.trim().is_empty() {
            return Err(RpcError::invalid_params("session agent kind must not be blank"));
        }
        if self.agent == "codex" {
            self.validate_codex()?;
        }
        Ok(())
    }

    fn validate_codex(&self) -> Result<(), RpcError> {
        if !is_thread_uuid(&self.native_session_id) {
            return Err(RpcError::invalid_params(
                "codex session native_session_id must be a Codex thread UUID",
            ));
        }
        if self.provider.trim().is_empty() || self.model.trim().is_empty() {
            return Err(RpcError::invalid_params("codex session requires non-blank provider and model"));
        }
        if self.account_home.trim().is_empty() || !Path::new(&self.account_home).is_absolute() {
            return Err(RpcError::invalid_params("codex session account_home must be an absolute path"));
        }
        Ok(())
    }

    pub fn codex(
        native_session_id: impl Into<String>,
        provider: impl Into<String>,
        model: impl Into<String>,
        account_home: impl Into<String>,
    ) -> SessionRef {
        SessionRef {
            agent: "codex".into(),
            native_session_id: native_session_id.into(),
            provider: provider.into(),
            model: model.into(),
            account_home: account_home.into(),
        }
    }
}

fn is_thread_uuid(value: &str) -> bool {
    let groups: Vec<&str> = value.split('-').collect();
    if groups.len() != 5 {
        return false;
    }
    [8usize, 4, 4, 4, 12].iter().zip(groups).all(|(length, group)| {
        group.len() == *length && group.bytes().all(|byte| byte.is_ascii_hexdigit())
    })
}

/// Source session plus the optional fork cut point passed to `fork_args`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ForkLaunch {
    pub source: SessionRef,
    pub through: Option<String>,
}

#[derive(Clone, Debug, PartialEq)]
pub enum Invocation<'a> {
    Argv(&'a [String]),
    Command(&'a str),
}

#[derive(Clone, Debug, PartialEq)]
pub enum AdaptedProgram {
    Argv(Vec<String>),
    Command(String),
}

pub struct AdapterInput<'a> {
    pub role_file: Option<&'a Path>,
    pub skills: &'a [PathBuf],
    pub fork: Option<ForkLaunch>,
}

pub fn adapt(invocation: Invocation<'_>, input: &AdapterInput<'_>) -> AdaptedProgram {
    match invocation {
        Invocation::Argv(argv) => {
            let base = pi::adapt_argv(argv, input.role_file, input.skills).unwrap_or_else(|| argv.to_vec());
            match &input.fork {
                Some(launch) => AdaptedProgram::Argv(fork_argv(&base, launch).unwrap_or(base)),
                None => AdaptedProgram::Argv(base),
            }
        }
        Invocation::Command(command) => AdaptedProgram::Command(
            pi::adapt_command(command, input.role_file, input.skills).unwrap_or_else(|| command.to_string()),
        ),
    }
}

pub fn launch_argv(harness: &str, model: Option<&str>, effort: Option<&str>) -> Result<Vec<String>, RpcError> {
    const CODEX_EFFORTS: &[&str] = &["none", "minimal", "low", "medium", "high", "xhigh", "max", "ultra", "persistent"];
    const PI_EFFORTS: &[&str] = &["off", "minimal", "low", "medium", "high", "xhigh", "max"];
    let (program, effort_levels) = match harness {
        "codex" => ("codex", CODEX_EFFORTS),
        "pi" => ("pi", PI_EFFORTS),
        other => {
            return Err(RpcError::new(
                "unknown_harness",
                format!("unsupported harness {other:?}"),
                "pass --harness codex or --harness pi",
            ));
        }
    };
    let mut argv = vec![program.to_string()];
    if let Some(model) = model {
        if model.trim().is_empty() {
            return Err(RpcError::invalid_params("--model must not be blank").with_hint("pass a non-blank model id"));
        }
        argv.push("--model".to_string());
        argv.push(model.to_string());
    }
    if let Some(level) = effort {
        if !effort_levels.contains(&level) {
            return Err(RpcError::invalid_params(format!("unsupported --effort {level:?} for harness {program}"))
                .with_hint(format!("supported effort levels for {program}: {}", effort_levels.join(", "))));
        }
        if program == "codex" {
            argv.push("-c".to_string());
            argv.push(format!("model_reasoning_effort=\"{level}\""));
        } else {
            argv.push("--thinking".to_string());
            argv.push(level.to_string());
        }
    }
    Ok(argv)
}

pub fn pi_result_command(command: &str, extension: &Path) -> Option<String> {
    let program = command.split_whitespace().next()?;
    if !pi::is_pi(program) {
        return None;
    }
    if pi::has_extension(command, extension) == Some(true) {
        return Some(command.to_string());
    }
    let quoted = format!("'{}'", extension.display().to_string().replace('\'', "'\\''"));
    Some(format!("{command} --extension {quoted}"))
}

/// One-way short prompt rendered strictly from `EffectivePermissionSnapshot`.
/// The rendered text and any optional `identity_prompt` framing never act as
/// an authorization source.
pub fn render_permission_prompt(snapshot: &EffectivePermissionSnapshot, identity_prompt: Option<&str>) -> String {
    let mut allow = Vec::new();
    let mut ask = Vec::new();
    let mut deny = Vec::new();
    for rule in &snapshot.effective_rules {
        let entry = format!("{} ({})", rule.action, rule.scope);
        match rule.tier {
            PermissionTier::Allow => allow.push(entry),
            PermissionTier::Ask => ask.push(entry),
            PermissionTier::Deny => deny.push(entry),
        }
    }
    let join_or_none = |items: &[String]| if items.is_empty() { "无".into() } else { items.join("、") };
    let mut out = String::new();
    if let Some(prompt) = identity_prompt.map(str::trim).filter(|s| !s.is_empty()) {
        out.push_str(prompt);
        out.push_str("\n\n");
    }
    out.push_str("有效权限摘要（仅作只读说明，不构成授权依据）：\n");
    out.push_str(&format!("- 允许（allow）：{}\n", join_or_none(&allow)));
    out.push_str(&format!("- 可申请（ask）：{}\n", join_or_none(&ask)));
    out.push_str(&format!("- 禁止（deny，不可申请）：{}\n", join_or_none(&deny)));
    out
}

/// Inserts the fork arguments `fork_args` computes for the program's agent
/// kind right after the program name; returns None when the agent forks
/// without argv additions or is unknown.
fn fork_argv(argv: &[String], launch: &ForkLaunch) -> Option<Vec<String>> {
    let program = argv.first()?;
    let agent = Path::new(program).file_name()?.to_str()?;
    let extra = fork_args(agent, launch).ok()?;
    if extra.is_empty() {
        return None;
    }
    let mut out = Vec::with_capacity(argv.len() + extra.len());
    out.push(program.clone());
    out.extend(extra);
    out.extend(argv[1..].iter().cloned());
    Some(out)
}

/// Fork arguments appended to the launch argv for the agents whose fork is
/// argv-shaped. Codex, OpenCode, and ACP fork through their own protocol
/// calls and add no argv; model and provider flags are never emitted.
pub fn fork_args(agent: &str, launch: &ForkLaunch) -> Result<Vec<String>, RpcError> {
    launch.source.validate()?;
    match agent.trim() {
        "claude" => {
            let mut args = vec![
                "--resume".to_string(),
                launch.source.native_session_id.clone(),
                "--fork-session".to_string(),
            ];
            if let Some(through) = launch.through.as_deref() {
                args.push("--resume-session-at".to_string());
                args.push(through.to_string());
            }
            Ok(args)
        }
        "pi" => pi::fork_args(&launch.source),
        "codex" | "opencode" | "acp" => Ok(Vec::new()),
        other => Err(RpcError::new(
            KIND_FORK_UNSUPPORTED,
            format!("agent {other:?} does not support fork"),
            "fork only from an agent kind with native fork support",
        )),
    }
}

#[cfg(test)]
mod tests;
