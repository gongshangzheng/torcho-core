//! Agent adapters: pure argument transforms applied after template expansion and
//! before a run terminal starts. First registered adapter targets pi.

mod pi;

use crate::orchestration::authority::{EffectivePermissionSnapshot, PermissionTier};
use std::path::{Path, PathBuf};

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
}

pub fn adapt(invocation: Invocation<'_>, input: &AdapterInput<'_>) -> AdaptedProgram {
    match invocation {
        Invocation::Argv(argv) => {
            AdaptedProgram::Argv(pi::adapt_argv(argv, input.role_file, input.skills).unwrap_or_else(|| argv.to_vec()))
        }
        Invocation::Command(command) => AdaptedProgram::Command(
            pi::adapt_command(command, input.role_file, input.skills).unwrap_or_else(|| command.to_string()),
        ),
    }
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

#[cfg(test)]
mod tests;
