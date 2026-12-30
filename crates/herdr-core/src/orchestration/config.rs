//! `~/.config/torcho/config.toml` peer declarations and cross-machine logical
//! policy digests (`roles.json` and `.torcho/provisioning.toml`).
//!
//! Host-local absolute paths and `coordinator.token` are excluded from both
//! digest calculation and peer sync payloads.

use crate::orchestration::authority::{
    PermissionTier, PolicyEffect, PolicyFile, PolicyLayer, PolicyRule, PolicySelector, is_global_deny_action,
    permission_denied_error,
};
use crate::orchestration::provisioning::config::{REPO_CONFIG_REL_PATH, parse_repo_config};
use crate::orchestration::role_config::templates::RoleTemplateJson;
use crate::rpc::RpcError;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, BTreeSet};
use std::io;
use std::path::{Path, PathBuf};

pub const CONFIG_FILE_NAME: &str = "config.toml";
pub const POLICY_RULES_FILE_NAME: &str = "policy.yaml";
pub const KIND_INVALID_CONFIG: &str = "invalid_config";
pub const KIND_CONFIG_DRIFT: &str = "config_drift";
pub const SLOT_USER_ROLES_JSON: &str = "user_roles_json";
pub const SLOT_REPO_ROLES_JSON: &str = "repo_roles_json";
pub const SLOT_REPO_PROVISIONING_TOML: &str = "repo_provisioning_toml";
pub const SLOT_USER_POLICY_YAML: &str = "user_policy_yaml";
pub const SLOT_REPO_POLICY_YAML: &str = "repo_policy_yaml";
pub const SYNC_HINT: &str = "run `torcho config sync` to align roles.json and provisioning.toml across peers";

const ALLOWED_SLOTS: &[&str] = &[
    SLOT_USER_ROLES_JSON,
    SLOT_REPO_ROLES_JSON,
    SLOT_REPO_PROVISIONING_TOML,
    SLOT_USER_POLICY_YAML,
    SLOT_REPO_POLICY_YAML,
];

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TorchoConfig {
    /// Peer host names reusing Torcho/Orca machine identifiers.
    #[serde(default)]
    pub peers: Vec<String>,
    /// Experimental switches, all off by default.
    #[serde(default)]
    pub experimental: ExperimentalConfig,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ExperimentalConfig {
    /// Reuse an Idle agent holding a Leased worktree when its write scope
    /// covers the task; off means every dispatch creates a new agent.
    #[serde(default)]
    pub reuse_idle_agent_by_write_scope: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PolicyDigestSummary {
    pub digest: String,
    pub slot_digests: BTreeMap<String, String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PolicyBundle {
    pub digest: String,
    pub slot_digests: BTreeMap<String, String>,
    pub slots: BTreeMap<String, String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DriftReport {
    pub peer: String,
    pub local_digest: String,
    pub remote_digest: String,
    pub differing_slots: Vec<String>,
}

pub fn torcho_config_dir(xdg_config_home: Option<&Path>, home: Option<&Path>) -> Option<PathBuf> {
    let root = xdg_config_home
        .filter(|path| !path.as_os_str().is_empty())
        .map(Path::to_path_buf)
        .or_else(|| home.filter(|path| !path.as_os_str().is_empty()).map(|home| home.join(".config")))?;
    Some(root.join("torcho"))
}

pub fn torcho_config_path(xdg_config_home: Option<&Path>, home: Option<&Path>) -> Option<PathBuf> {
    torcho_config_dir(xdg_config_home, home).map(|dir| dir.join(CONFIG_FILE_NAME))
}

pub fn user_roles_path(config_dir: &Path) -> PathBuf {
    match config_dir.parent() {
        Some(base) => base.join("torcho-core").join("templates").join("roles.json"),
        None => config_dir.join("torcho-core").join("templates").join("roles.json"),
    }
}

pub fn repo_roles_path(checkout: &Path) -> PathBuf {
    checkout.join(".torcho").join("config").join("roles.json")
}

pub fn repo_provisioning_path(checkout: &Path) -> PathBuf {
    checkout.join(REPO_CONFIG_REL_PATH)
}

pub fn user_policy_path(config_dir: &Path) -> PathBuf {
    config_dir.join(POLICY_RULES_FILE_NAME)
}

pub fn repo_policy_path(checkout: &Path) -> PathBuf {
    checkout.join(".torcho").join("config").join(POLICY_RULES_FILE_NAME)
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct LoadedPolicyRules {
    pub global: Vec<PolicyRule>,
    pub project: Vec<PolicyRule>,
}

pub fn validate_peer_name(name: &str) -> Result<(), RpcError> {
    let trimmed = name.trim();
    if trimmed.is_empty()
        || trimmed != name
        || trimmed.starts_with('-')
        || trimmed.contains('/')
        || trimmed.contains('\\')
        || trimmed.contains("..")
        || trimmed.chars().any(|ch| ch.is_whitespace() || ch.is_control())
    {
        return Err(RpcError::new(
            KIND_INVALID_CONFIG,
            format!("invalid peer name {name:?}"),
            "use a plain Torcho/Orca host identifier with no whitespace, slashes, or leading '-'",
        ));
    }
    Ok(())
}

pub fn parse_torcho_config(toml_text: &str) -> Result<TorchoConfig, RpcError> {
    let config: TorchoConfig = toml::from_str(toml_text).map_err(|error| {
        RpcError::new(
            KIND_INVALID_CONFIG,
            format!("invalid torcho {CONFIG_FILE_NAME}: {error}"),
            "only `peers` and `[experimental]` switches are allowed in ~/.config/torcho/config.toml",
        )
    })?;
    let mut seen = BTreeSet::new();
    for peer in &config.peers {
        validate_peer_name(peer)?;
        if !seen.insert(peer.as_str()) {
            return Err(RpcError::new(
                KIND_INVALID_CONFIG,
                format!("duplicate peer {peer:?} in torcho {CONFIG_FILE_NAME}"),
                "list each peer once in `peers`",
            ));
        }
    }
    Ok(config)
}

pub fn load_torcho_config(path: &Path) -> Result<TorchoConfig, RpcError> {
    match std::fs::read_to_string(path) {
        Ok(text) => parse_torcho_config(&text),
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(TorchoConfig::default()),
        Err(error) => Err(RpcError::new(
            KIND_INVALID_CONFIG,
            format!("cannot read {}: {error}", path.display()),
            "check file permissions on ~/.config/torcho/config.toml",
        )),
    }
}

fn sha256_hex(bytes: &[u8]) -> String {
    Sha256::digest(bytes).iter().map(|byte| format!("{byte:02x}")).collect()
}

pub fn overall_digest(slot_digests: &BTreeMap<String, String>) -> String {
    let bytes = serde_json::to_vec(slot_digests).expect("BTreeMap<String, String> serializes");
    sha256_hex(&bytes)
}

fn normalize_roles_json(text: &str, label: &str) -> Result<(String, String), RpcError> {
    let mut entries: Vec<RoleTemplateJson> = serde_json::from_str(text).map_err(|error| {
        RpcError::new(
            KIND_INVALID_CONFIG,
            format!("{label}: invalid roles.json schema: {error}"),
            "use valid roles.json entries with only name, permissions, and optional identity_prompt",
        )
    })?;
    for entry in &mut entries {
        if entry.name.trim().is_empty() {
            return Err(RpcError::new(
                KIND_INVALID_CONFIG,
                format!("{label}: role name must be non-blank"),
                "set a non-empty name for every role entry",
            ));
        }
        for (action, tier) in &entry.permissions.rules {
            if action.trim().is_empty() {
                return Err(RpcError::new(
                    KIND_INVALID_CONFIG,
                    format!("{label}: permission action must be non-blank"),
                    "remove blank permission action keys from roles.json",
                ));
            }
            if is_global_deny_action(action) && *tier != PermissionTier::Deny {
                return Err(permission_denied_error(format!(
                    "{label}: global deny redline {action:?} cannot be set to {tier:?}"
                )));
            }
        }
        entry.permissions.extends.sort();
    }
    entries.sort_by(|left, right| left.name.cmp(&right.name));
    let canonical = serde_json::to_vec(&entries).expect("RoleTemplateJson serializes");
    let mut pretty = serde_json::to_string_pretty(&entries).expect("RoleTemplateJson serializes");
    pretty.push('\n');
    Ok((sha256_hex(&canonical), pretty))
}

fn normalize_provisioning_toml(text: &str, label: &str) -> Result<(String, String), RpcError> {
    let parsed = parse_repo_config(text)
        .map_err(|error| RpcError::new(KIND_INVALID_CONFIG, format!("{label}: {}", error.message), error.hint))?;
    let canonical = serde_json::to_vec(&parsed).expect("RepoProvisioningConfig serializes");
    let normalized_text = if text.ends_with('\n') { text.to_string() } else { format!("{text}\n") };
    Ok((sha256_hex(&canonical), normalized_text))
}

fn policy_cfg_err(label: &str, message: impl Into<String>) -> RpcError {
    RpcError::new(
        KIND_INVALID_CONFIG,
        format!("{label}: {}", message.into()),
        "use valid policy.yaml with rules using when.command_prefix or joint when.action + when.path_glob",
    )
}

struct YamlLine<'a> {
    no: usize,
    indent: usize,
    text: &'a str,
}

fn strip_inline_yaml_comment(line: &str) -> &str {
    let (mut in_single, mut in_double, mut escaped, mut prev_ws) = (false, false, false, false);
    for (idx, ch) in line.char_indices() {
        if in_double {
            if escaped {
                escaped = false;
            } else if ch == '\\' {
                escaped = true;
            } else if ch == '"' {
                in_double = false;
            }
            prev_ws = false;
        } else if in_single {
            if ch == '\'' {
                in_single = false;
            }
            prev_ws = false;
        } else if ch == '"' {
            in_double = true;
            prev_ws = false;
        } else if ch == '\'' {
            in_single = true;
            prev_ws = false;
        } else if ch == '#' && prev_ws {
            return line[..idx].trim_end();
        } else {
            prev_ws = ch.is_ascii_whitespace();
        }
    }
    line.trim_end()
}

fn preprocess_yaml_lines<'a>(text: &'a str, label: &str) -> Result<Vec<YamlLine<'a>>, RpcError> {
    let mut lines = Vec::new();
    for (idx, raw) in text.lines().enumerate() {
        let no = idx + 1;
        let raw = raw.strip_suffix('\r').unwrap_or(raw);
        let indent = raw.bytes().take_while(|b| *b == b' ').count();
        if raw.as_bytes().get(indent) == Some(&b'\t') {
            return Err(policy_cfg_err(label, format!("line {no}: use spaces, not tabs, for indentation")));
        }
        let content = &raw[indent..];
        if content.is_empty() || content.starts_with('#') {
            continue;
        }
        let stripped = strip_inline_yaml_comment(content);
        if !stripped.is_empty() {
            lines.push(YamlLine { no, indent, text: stripped });
        }
    }
    Ok(lines)
}

fn split_yaml_key_value<'a>(text: &'a str, label: &str, line_no: usize) -> Result<(&'a str, &'a str), RpcError> {
    let bytes = text.as_bytes();
    for (idx, b) in bytes.iter().enumerate() {
        if *b == b':' && bytes.get(idx + 1).is_none_or(u8::is_ascii_whitespace) {
            let key = text[..idx].trim();
            if key.is_empty() {
                return Err(policy_cfg_err(label, format!("line {line_no}: empty mapping key")));
            }
            return Ok((key, text[idx + 1..].trim()));
        }
    }
    Err(policy_cfg_err(label, format!("line {line_no}: expected 'key: value' mapping entry")))
}

fn take_double_quoted<'a>(rest: &'a str, label: &str, line_no: usize) -> Result<(String, &'a str), RpcError> {
    let mut chars = rest.char_indices();
    let mut out = String::new();
    while let Some((idx, ch)) = chars.next() {
        if ch == '"' {
            return Ok((out, &rest[idx + 1..]));
        }
        if ch == '\\' {
            match chars.next().map(|(_, esc)| esc) {
                Some('"') => out.push('"'),
                Some('\\') => out.push('\\'),
                Some('n') => out.push('\n'),
                Some('t') => out.push('\t'),
                Some('r') => out.push('\r'),
                _ => return Err(policy_cfg_err(label, format!("line {line_no}: unsupported escape sequence"))),
            }
        } else {
            out.push(ch);
        }
    }
    Err(policy_cfg_err(label, format!("line {line_no}: unterminated double-quoted string")))
}

fn take_single_quoted<'a>(rest: &'a str, label: &str, line_no: usize) -> Result<(String, &'a str), RpcError> {
    let mut chars = rest.char_indices().peekable();
    let mut out = String::new();
    while let Some((idx, ch)) = chars.next() {
        if ch == '\'' {
            if chars.peek().is_some_and(|(_, next)| *next == '\'') {
                let _ = chars.next();
                out.push('\'');
            } else {
                return Ok((out, &rest[idx + 1..]));
            }
        } else {
            out.push(ch);
        }
    }
    Err(policy_cfg_err(label, format!("line {line_no}: unterminated single-quoted string")))
}

fn parse_yaml_scalar(raw: &str, label: &str, line_no: usize) -> Result<String, RpcError> {
    let s = raw.trim();
    if s.is_empty() {
        return Err(policy_cfg_err(label, format!("line {line_no}: expected scalar value")));
    }
    if let Some(rest) = s.strip_prefix('"') {
        let (val, tail) = take_double_quoted(rest, label, line_no)?;
        if !tail.trim().is_empty() {
            return Err(policy_cfg_err(label, format!("line {line_no}: unexpected text after quoted scalar")));
        }
        return Ok(val);
    }
    if let Some(rest) = s.strip_prefix('\'') {
        let (val, tail) = take_single_quoted(rest, label, line_no)?;
        if !tail.trim().is_empty() {
            return Err(policy_cfg_err(label, format!("line {line_no}: unexpected text after quoted scalar")));
        }
        return Ok(val);
    }
    if matches!(s.chars().next(), Some('[' | ']' | '{' | '}' | ',' | '|' | '>')) {
        return Err(policy_cfg_err(label, format!("line {line_no}: unsupported YAML scalar syntax {s:?}")));
    }
    Ok(s.to_string())
}

fn parse_yaml_flow_list(raw: &str, label: &str, line_no: usize) -> Result<Vec<String>, RpcError> {
    let Some(after_open) = raw.trim().strip_prefix('[') else {
        return Err(policy_cfg_err(label, format!("line {line_no}: expected flow list [...]")));
    };
    let mut rest = after_open.trim_start();
    if let Some(after_close) = rest.strip_prefix(']') {
        if !after_close.trim().is_empty() {
            return Err(policy_cfg_err(label, format!("line {line_no}: unexpected text after ']'")));
        }
        return Ok(Vec::new());
    }
    let mut items = Vec::new();
    loop {
        let (item, tail) = if let Some(q) = rest.strip_prefix('"') {
            take_double_quoted(q, label, line_no)?
        } else if let Some(q) = rest.strip_prefix('\'') {
            take_single_quoted(q, label, line_no)?
        } else {
            let Some(end) = rest.find([',', ']']) else {
                return Err(policy_cfg_err(label, format!("line {line_no}: unterminated flow list")));
            };
            let val = rest[..end].trim();
            if val.is_empty() || val.contains(['[', '{', '}']) {
                return Err(policy_cfg_err(label, format!("line {line_no}: invalid flow list entry")));
            }
            (val.to_string(), &rest[end..])
        };
        items.push(item);
        let tail = tail.trim_start();
        if let Some(next) = tail.strip_prefix(',') {
            rest = next.trim_start();
            if rest.is_empty() || rest.starts_with(']') {
                return Err(policy_cfg_err(label, format!("line {line_no}: trailing comma in flow list")));
            }
        } else if let Some(after_close) = tail.strip_prefix(']') {
            if !after_close.trim().is_empty() {
                return Err(policy_cfg_err(label, format!("line {line_no}: unexpected text after ']'")));
            }
            return Ok(items);
        } else {
            return Err(policy_cfg_err(label, format!("line {line_no}: expected ',' or ']' in flow list")));
        }
    }
}

fn parse_yaml_string_list(
    lines: &[YamlLine<'_>],
    idx: &mut usize,
    key_indent: usize,
    val: &str,
    label: &str,
    line_no: usize,
) -> Result<Vec<String>, RpcError> {
    if !val.is_empty() {
        return parse_yaml_flow_list(val, label, line_no);
    }
    let mut items = Vec::new();
    while *idx < lines.len() && lines[*idx].indent >= key_indent {
        let item_line = &lines[*idx];
        let Some(after_dash) = item_line.text.strip_prefix('-').filter(|r| r.is_empty() || r.starts_with(' ')) else {
            break;
        };
        items.push(parse_yaml_scalar(after_dash, label, item_line.no)?);
        *idx += 1;
    }
    Ok(items)
}

fn parse_yaml_when(
    lines: &[YamlLine<'_>],
    idx: &mut usize,
    when_indent: usize,
    label: &str,
) -> Result<PolicySelector, RpcError> {
    if *idx >= lines.len() || lines[*idx].indent <= when_indent {
        return Err(policy_cfg_err(label, "when selector must contain command_prefix or action + path_glob"));
    }
    let key_indent = lines[*idx].indent;
    let mut command_prefix: Option<Vec<String>> = None;
    let mut action: Option<String> = None;
    let mut path_glob: Option<Vec<String>> = None;
    while *idx < lines.len() && lines[*idx].indent == key_indent {
        let line = &lines[*idx];
        *idx += 1;
        let (key, val) = split_yaml_key_value(line.text, label, line.no)?;
        match key {
            "command_prefix" => {
                if command_prefix.is_some() {
                    return Err(policy_cfg_err(label, format!("line {}: duplicate command_prefix", line.no)));
                }
                command_prefix = Some(parse_yaml_string_list(lines, idx, line.indent, val, label, line.no)?);
            }
            "action" => {
                if action.replace(parse_yaml_scalar(val, label, line.no)?).is_some() {
                    return Err(policy_cfg_err(label, format!("line {}: duplicate action", line.no)));
                }
            }
            "path_glob" => {
                if path_glob.is_some() {
                    return Err(policy_cfg_err(label, format!("line {}: duplicate path_glob", line.no)));
                }
                path_glob = Some(parse_yaml_string_list(lines, idx, line.indent, val, label, line.no)?);
            }
            other => {
                return Err(policy_cfg_err(label, format!("line {}: unsupported selector {other:?}", line.no)));
            }
        }
    }
    if *idx < lines.len() && lines[*idx].indent > key_indent {
        return Err(policy_cfg_err(label, format!("line {}: unexpected indentation in when", lines[*idx].no)));
    }
    Ok(PolicySelector {
        command_prefix: command_prefix.unwrap_or_default(),
        action,
        path_glob: path_glob.unwrap_or_default(),
    })
}

fn parse_yaml_effect(raw: &str, label: &str, line_no: usize) -> Result<PolicyEffect, RpcError> {
    match parse_yaml_scalar(raw, label, line_no)?.as_str() {
        "escalate_parent" => Ok(PolicyEffect::EscalateParent),
        "ask_human" => Ok(PolicyEffect::AskHuman),
        "deny" => Ok(PolicyEffect::Deny),
        other => Err(policy_cfg_err(
            label,
            format!("line {line_no}: invalid effect {other:?} (expected escalate_parent, ask_human, or deny)"),
        )),
    }
}

fn parse_yaml_rule(lines: &[YamlLine<'_>], idx: &mut usize, label: &str) -> Result<PolicyRule, RpcError> {
    let dash_line = &lines[*idx];
    let after_dash = dash_line
        .text
        .strip_prefix('-')
        .filter(|r| r.is_empty() || r.starts_with(' '))
        .ok_or_else(|| policy_cfg_err(label, format!("line {}: expected rule list item '-'", dash_line.no)))?;
    *idx += 1;
    let (field_indent, mut pending) = if after_dash.trim().is_empty() {
        if *idx >= lines.len() || lines[*idx].indent <= dash_line.indent {
            return Err(policy_cfg_err(label, format!("line {}: empty rule entry", dash_line.no)));
        }
        (lines[*idx].indent, None)
    } else {
        let spaces = after_dash.len() - after_dash.trim_start_matches(' ').len();
        (dash_line.indent + 1 + spaces, Some((dash_line.no, &after_dash[spaces..])))
    };
    let (mut name, mut when, mut effect, mut reason) = (None, None, None, None);
    loop {
        let (line_no, text) = if let Some(first) = pending.take() {
            first
        } else if *idx < lines.len() && lines[*idx].indent == field_indent {
            let line = &lines[*idx];
            *idx += 1;
            if line.text == "-" || line.text.starts_with("- ") {
                return Err(policy_cfg_err(label, format!("line {}: unexpected sequence item", line.no)));
            }
            (line.no, line.text)
        } else {
            break;
        };
        let (key, val) = split_yaml_key_value(text, label, line_no)?;
        match key {
            "name" => {
                if name.replace(parse_yaml_scalar(val, label, line_no)?).is_some() {
                    return Err(policy_cfg_err(label, format!("line {line_no}: duplicate field 'name'")));
                }
            }
            "reason" => {
                if reason.replace(parse_yaml_scalar(val, label, line_no)?).is_some() {
                    return Err(policy_cfg_err(label, format!("line {line_no}: duplicate field 'reason'")));
                }
            }
            "effect" => {
                if effect.replace(parse_yaml_effect(val, label, line_no)?).is_some() {
                    return Err(policy_cfg_err(label, format!("line {line_no}: duplicate field 'effect'")));
                }
            }
            "when" => {
                if !val.is_empty() {
                    return Err(policy_cfg_err(label, format!("line {line_no}: 'when' must be a nested mapping")));
                }
                if when.replace(parse_yaml_when(lines, idx, field_indent, label)?).is_some() {
                    return Err(policy_cfg_err(label, format!("line {line_no}: duplicate field 'when'")));
                }
            }
            other => return Err(policy_cfg_err(label, format!("line {line_no}: unknown rule field {other:?}"))),
        }
    }
    if *idx < lines.len() && lines[*idx].indent > field_indent {
        return Err(policy_cfg_err(label, format!("line {}: unexpected indentation in rule", lines[*idx].no)));
    }
    Ok(PolicyRule {
        name: name.ok_or_else(|| policy_cfg_err(label, format!("line {}: rule missing 'name'", dash_line.no)))?,
        when: when.ok_or_else(|| policy_cfg_err(label, format!("line {}: rule missing 'when'", dash_line.no)))?,
        effect: effect
            .ok_or_else(|| policy_cfg_err(label, format!("line {}: rule missing 'effect'", dash_line.no)))?,
        reason: reason
            .ok_or_else(|| policy_cfg_err(label, format!("line {}: rule missing 'reason'", dash_line.no)))?,
    })
}

/// Parses a declarative policy YAML file (or JSON equivalent) with strict
/// unknown-field and duplicate-key rejection, failing closed with `invalid_config`.
pub fn parse_policy_yaml(text: &str, label: &str, layer: PolicyLayer) -> Result<PolicyFile, RpcError> {
    let trimmed = text.trim();
    if trimmed.is_empty() {
        return Ok(PolicyFile { rules: Vec::new() });
    }
    if trimmed.starts_with('{') {
        let file: PolicyFile = serde_json::from_str(text)
            .map_err(|error| policy_cfg_err(label, format!("invalid policy JSON/YAML schema: {error}")))?;
        file.validate(layer).map_err(|error| policy_cfg_err(label, error.message))?;
        return Ok(file);
    }
    let lines = preprocess_yaml_lines(text, label)?;
    if lines.is_empty() {
        return Ok(PolicyFile { rules: Vec::new() });
    }
    let header = &lines[0];
    let (key, val) = split_yaml_key_value(header.text, label, header.no)?;
    if key != "rules" {
        return Err(policy_cfg_err(label, format!("line {}: unknown top-level key {key:?}", header.no)));
    }
    let mut idx = 1;
    let mut rules = Vec::new();
    if !val.is_empty() {
        let inline = parse_yaml_flow_list(val, label, header.no)?;
        if !inline.is_empty() {
            return Err(policy_cfg_err(label, format!("line {}: rules must be a sequence of rule objects", header.no)));
        }
        if idx < lines.len() {
            return Err(policy_cfg_err(label, format!("line {}: unexpected content after rules: []", lines[idx].no)));
        }
    } else {
        while idx < lines.len() {
            if lines[idx].indent < header.indent {
                return Err(policy_cfg_err(label, format!("line {}: unexpected indentation", lines[idx].no)));
            }
            if !lines[idx].text.starts_with('-') {
                return Err(policy_cfg_err(
                    label,
                    format!("line {}: expected rule list item or EOF", lines[idx].no),
                ));
            }
            rules.push(parse_yaml_rule(&lines, &mut idx, label)?);
        }
    }
    let file = PolicyFile { rules };
    file.validate(layer).map_err(|error| policy_cfg_err(label, error.message))?;
    Ok(file)
}

fn normalize_policy_yaml(text: &str, label: &str, layer: PolicyLayer) -> Result<(String, String), RpcError> {
    let parsed = parse_policy_yaml(text, label, layer)?;
    let canonical = serde_json::to_vec(&parsed).expect("PolicyFile serializes");
    let normalized_text = if text.ends_with('\n') { text.to_string() } else { format!("{text}\n") };
    Ok((sha256_hex(&canonical), normalized_text))
}

pub fn load_policy_layer(path: &Path, layer: PolicyLayer) -> Result<Vec<PolicyRule>, RpcError> {
    let Some(text) = read_optional_file(path)? else {
        return Ok(Vec::new());
    };
    Ok(parse_policy_yaml(&text, &path.display().to_string(), layer)?.rules)
}

pub fn load_policy_rules(config_dir: Option<&Path>, checkout: Option<&Path>) -> Result<LoadedPolicyRules, RpcError> {
    let global = match config_dir {
        Some(dir) => load_policy_layer(&user_policy_path(dir), PolicyLayer::Global)?,
        None => Vec::new(),
    };
    let project = match checkout {
        Some(root) => load_policy_layer(&repo_policy_path(root), PolicyLayer::Project)?,
        None => Vec::new(),
    };
    Ok(LoadedPolicyRules { global, project })
}

fn read_optional_file(path: &Path) -> Result<Option<String>, RpcError> {
    match std::fs::symlink_metadata(path) {
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(None),
        Err(error) => Err(RpcError::new(
            KIND_INVALID_CONFIG,
            format!("cannot inspect {}: {error}", path.display()),
            "check path permissions and retry",
        )),
        Ok(meta) if meta.file_type().is_symlink() => Err(RpcError::new(
            KIND_INVALID_CONFIG,
            format!("{} is a symlink; refusing to read policy config through a symlink", path.display()),
            "replace it with a regular file or manage it explicitly",
        )),
        Ok(_) => std::fs::read_to_string(path).map(Some).map_err(|error| {
            RpcError::new(
                KIND_INVALID_CONFIG,
                format!("cannot read {}: {error}", path.display()),
                "check file permissions and retry",
            )
        }),
    }
}

/// Builds a canonical logical policy bundle for the selected scope.
/// Never reads `coordinator.token` or host-local `config.toml` paths.
pub fn collect_policy_bundle(config_dir: Option<&Path>, checkout: Option<&Path>) -> Result<PolicyBundle, RpcError> {
    let mut slot_digests = BTreeMap::new();
    let mut slots = BTreeMap::new();

    if let Some(dir) = config_dir {
        let path = user_roles_path(dir);
        if let Some(text) = read_optional_file(&path)? {
            let (digest, content) = normalize_roles_json(&text, &path.display().to_string())?;
            slot_digests.insert(SLOT_USER_ROLES_JSON.to_string(), digest);
            slots.insert(SLOT_USER_ROLES_JSON.to_string(), content);
        }
        let policy_path = user_policy_path(dir);
        if let Some(text) = read_optional_file(&policy_path)? {
            let (digest, content) =
                normalize_policy_yaml(&text, &policy_path.display().to_string(), PolicyLayer::Global)?;
            slot_digests.insert(SLOT_USER_POLICY_YAML.to_string(), digest);
            slots.insert(SLOT_USER_POLICY_YAML.to_string(), content);
        }
    }

    if let Some(root) = checkout {
        let roles_path = repo_roles_path(root);
        if let Some(text) = read_optional_file(&roles_path)? {
            let (digest, content) = normalize_roles_json(&text, &roles_path.display().to_string())?;
            slot_digests.insert(SLOT_REPO_ROLES_JSON.to_string(), digest);
            slots.insert(SLOT_REPO_ROLES_JSON.to_string(), content);
        }
        let prov_path = repo_provisioning_path(root);
        if let Some(text) = read_optional_file(&prov_path)? {
            let (digest, content) = normalize_provisioning_toml(&text, &prov_path.display().to_string())?;
            slot_digests.insert(SLOT_REPO_PROVISIONING_TOML.to_string(), digest);
            slots.insert(SLOT_REPO_PROVISIONING_TOML.to_string(), content);
        }
        let policy_path = repo_policy_path(root);
        if let Some(text) = read_optional_file(&policy_path)? {
            let (digest, content) =
                normalize_policy_yaml(&text, &policy_path.display().to_string(), PolicyLayer::Project)?;
            slot_digests.insert(SLOT_REPO_POLICY_YAML.to_string(), digest);
            slots.insert(SLOT_REPO_POLICY_YAML.to_string(), content);
        }
    }

    let digest = overall_digest(&slot_digests);
    Ok(PolicyBundle { digest, slot_digests, slots })
}

impl PolicyBundle {
    pub fn summary(&self) -> PolicyDigestSummary {
        PolicyDigestSummary { digest: self.digest.clone(), slot_digests: self.slot_digests.clone() }
    }

    /// Re-validates every slot name, schema, redline, and digest integrity on receipt.
    pub fn validate(&self, allow_repo_slots: bool) -> Result<PolicyBundle, RpcError> {
        let mut slot_digests = BTreeMap::new();
        let mut slots = BTreeMap::new();
        for (slot, content) in &self.slots {
            if slot.contains("coordinator.token") || !ALLOWED_SLOTS.contains(&slot.as_str()) {
                return Err(RpcError::new(
                    KIND_INVALID_CONFIG,
                    format!("disallowed policy bundle slot {slot:?}"),
                    "only logical roles.json and provisioning.toml slots may be synced; coordinator.token and absolute paths are forbidden",
                ));
            }
            if !allow_repo_slots && slot != SLOT_USER_ROLES_JSON && slot != SLOT_USER_POLICY_YAML {
                return Err(RpcError::new(
                    KIND_INVALID_CONFIG,
                    format!("repo slot {slot:?} requires --checkout on the receiver"),
                    "pass --remote-checkout <path> when syncing repo-level policy configs",
                ));
            }
            let (digest, normalized) = match slot.as_str() {
                SLOT_USER_ROLES_JSON | SLOT_REPO_ROLES_JSON => normalize_roles_json(content, slot)?,
                SLOT_REPO_PROVISIONING_TOML => normalize_provisioning_toml(content, slot)?,
                SLOT_USER_POLICY_YAML => normalize_policy_yaml(content, slot, PolicyLayer::Global)?,
                SLOT_REPO_POLICY_YAML => normalize_policy_yaml(content, slot, PolicyLayer::Project)?,
                _ => unreachable!("checked ALLOWED_SLOTS above"),
            };
            slot_digests.insert(slot.clone(), digest);
            slots.insert(slot.clone(), normalized);
        }
        for key in self.slot_digests.keys() {
            if !self.slots.contains_key(key) {
                return Err(RpcError::new(
                    KIND_INVALID_CONFIG,
                    format!("policy bundle lists digest for missing slot {key:?}"),
                    "regenerate the bundle with `torcho config sync`",
                ));
            }
        }
        if slot_digests != self.slot_digests {
            return Err(RpcError::new(
                KIND_INVALID_CONFIG,
                "policy bundle slot digest mismatch",
                "regenerate the bundle with `torcho config sync`",
            ));
        }
        let digest = overall_digest(&slot_digests);
        if digest != self.digest {
            return Err(RpcError::new(
                KIND_INVALID_CONFIG,
                format!("policy bundle overall digest mismatch (expected {}, computed {digest})", self.digest),
                "regenerate the bundle with `torcho config sync`",
            ));
        }
        Ok(PolicyBundle { digest, slot_digests, slots })
    }
}

pub fn diff_digests(local: &PolicyDigestSummary, remote: &PolicyDigestSummary, peer: &str) -> Option<DriftReport> {
    if local == remote {
        return None;
    }
    let mut keys = BTreeSet::new();
    keys.extend(local.slot_digests.keys().cloned());
    keys.extend(remote.slot_digests.keys().cloned());
    let differing_slots: Vec<String> =
        keys.into_iter().filter(|key| local.slot_digests.get(key) != remote.slot_digests.get(key)).collect();
    Some(DriftReport {
        peer: peer.to_string(),
        local_digest: local.digest.clone(),
        remote_digest: remote.digest.clone(),
        differing_slots,
    })
}

/// Fail-closed gate for cross-machine policy-dependent commands.
pub fn check_peer_digest_match(
    local: &PolicyDigestSummary,
    remote: &PolicyDigestSummary,
    peer: &str,
) -> Result<(), RpcError> {
    if let Some(report) = diff_digests(local, remote, peer) {
        let slots = if report.differing_slots.is_empty() {
            "overall".to_string()
        } else {
            report.differing_slots.join(", ")
        };
        return Err(RpcError::new(
            KIND_CONFIG_DRIFT,
            format!(
                "policy config drift against peer {peer:?} in [{slots}] (local={}, remote={})",
                &report.local_digest[..report.local_digest.len().min(12)],
                &report.remote_digest[..report.remote_digest.len().min(12)],
            ),
            SYNC_HINT,
        ));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicU32, Ordering};

    static SEQ: AtomicU32 = AtomicU32::new(0);

    fn temp_dir(label: &str) -> PathBuf {
        let dir = std::env::temp_dir().join(format!(
            "torcho-orch-config-test-{}-{}-{label}",
            std::process::id(),
            SEQ.fetch_add(1, Ordering::Relaxed)
        ));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        dir
    }

    #[test]
    fn parse_torcho_config_validates_peers_and_rejects_unknown_fields() {
        let parsed = parse_torcho_config("peers = [\"rohan\", \"gondor\"]\n").unwrap();
        assert_eq!(parsed.peers, vec!["rohan", "gondor"]);
        assert!(parse_torcho_config("extra = true\n").is_err());
        assert!(parse_torcho_config("peers = [\"-bad\"]\n").is_err());
        assert!(parse_torcho_config("peers = [\"a/b\"]\n").is_err());
        assert!(parse_torcho_config("peers = [\"rohan\", \"rohan\"]\n").is_err());
    }

    #[test]
    fn experimental_switch_defaults_off_and_loads_under_deny_unknown_fields() {
        let default = parse_torcho_config("peers = []\n").unwrap();
        assert!(!default.experimental.reuse_idle_agent_by_write_scope);
        let enabled = parse_torcho_config("[experimental]\nreuse_idle_agent_by_write_scope = true\n").unwrap();
        assert!(enabled.experimental.reuse_idle_agent_by_write_scope);
        let disabled = parse_torcho_config("[experimental]\nreuse_idle_agent_by_write_scope = false\n").unwrap();
        assert!(!disabled.experimental.reuse_idle_agent_by_write_scope);
        assert!(parse_torcho_config("[experimental]\nunknown_switch = true\n").is_err());
    }

    #[test]
    fn logical_digest_ignores_formatting_paths_and_coordinator_token() {
        let a = temp_dir("a");
        let b = temp_dir("b");
        let (cfg_a, cfg_b) = (a.join("cfg"), b.join("cfg"));
        let (repo_a, repo_b) = (a.join("repo-alpha"), b.join("repo-beta"));
        std::fs::create_dir_all(&cfg_a).unwrap();
        std::fs::create_dir_all(&cfg_b).unwrap();
        std::fs::create_dir_all(repo_a.join(".torcho")).unwrap();
        std::fs::create_dir_all(repo_b.join(".torcho")).unwrap();

        std::fs::write(cfg_a.join("coordinator.token"), "secret-a\n").unwrap();
        std::fs::write(cfg_b.join("coordinator.token"), "secret-b\n").unwrap();
        std::fs::write(cfg_a.join("config.toml"), "peers = [\"peer-1\"]\n").unwrap();
        std::fs::write(cfg_b.join("config.toml"), "peers = [\"peer-2\"]\n").unwrap();

        std::fs::create_dir_all(a.join("torcho-core/templates")).unwrap();
        std::fs::create_dir_all(b.join("torcho-core/templates")).unwrap();
        std::fs::write(
            a.join("torcho-core/templates/roles.json"),
            r#"[{"name":"B","permissions":{"rules":{"repo:read":"allow"}}},{"name":"A","permissions":{"extends":["Verifier","Executor"],"rules":{"test:run":"allow"}}}]"#,
        )
        .unwrap();
        std::fs::write(
            b.join("torcho-core/templates/roles.json"),
            "[\n  {\"name\":\"A\",\"permissions\":{\"extends\":[\"Executor\",\"Verifier\"],\"rules\":{\"test:run\":\"allow\"}}},\n  {\"name\":\"B\",\"permissions\":{\"rules\":{\"repo:read\":\"allow\"}}}\n]\n",
        )
        .unwrap();
        std::fs::write(repo_a.join(".torcho/provisioning.toml"), "version = 1\n[checkout]\nmode = \"full\"\n")
            .unwrap();
        std::fs::write(
            repo_b.join(".torcho/provisioning.toml"),
            "# peer comment\nversion = 1\n\n[checkout]\nmode = \"full\"\n",
        )
        .unwrap();

        let bundle_a = collect_policy_bundle(Some(&cfg_a), Some(&repo_a)).unwrap();
        let bundle_b = collect_policy_bundle(Some(&cfg_b), Some(&repo_b)).unwrap();
        assert_eq!(bundle_a.digest, bundle_b.digest);
        assert_eq!(bundle_a.slot_digests, bundle_b.slot_digests);
        assert!(check_peer_digest_match(&bundle_a.summary(), &bundle_b.summary(), "rohan").is_ok());

        std::fs::write(repo_b.join(".torcho/provisioning.toml"), "version = 1\n[checkout]\nmode = \"sparse\"\n")
            .unwrap();
        let drifted = collect_policy_bundle(Some(&cfg_b), Some(&repo_b)).unwrap();
        let err = check_peer_digest_match(&bundle_a.summary(), &drifted.summary(), "rohan").unwrap_err();
        assert_eq!(err.kind, KIND_CONFIG_DRIFT);
        assert!(err.message.contains(SLOT_REPO_PROVISIONING_TOML));
        assert!(err.hint.contains("torcho config sync"));

        let _ = std::fs::remove_dir_all(a);
        let _ = std::fs::remove_dir_all(b);
    }

    #[test]
    fn bundle_validate_rejects_coordinator_token_and_tampered_digest() {
        let dir = temp_dir("bundle");
        let bundle = collect_policy_bundle(Some(&dir), None).unwrap();
        let mut with_token = bundle.clone();
        with_token.slots.insert("coordinator.token".into(), "secret".into());
        assert!(with_token.validate(true).is_err());

        let mut tampered = bundle;
        tampered.digest = "deadbeef".into();
        assert!(tampered.validate(true).is_err());
        let _ = std::fs::remove_dir_all(dir);
    }

    #[test]
    fn policy_yaml_loads_valid_rules_and_fails_closed_on_invalid_input() {
        let dir = temp_dir("policy-valid");
        let cfg = dir.join("cfg");
        let repo = dir.join("repo");
        std::fs::create_dir_all(&cfg).unwrap();
        std::fs::create_dir_all(repo.join(".torcho/config")).unwrap();

        let absent = load_policy_rules(Some(&cfg), Some(&repo)).unwrap();
        assert!(absent.global.is_empty());
        assert!(absent.project.is_empty());

        std::fs::write(
            user_policy_path(&cfg),
            r#"# global policy
rules:
  - name: pr-owner
    when:
      command_prefix: ["gh pr create", "gh pr merge"] # inline comment
    effect: ask_human
    reason: "confirm PR action"
"#,
        )
        .unwrap();
        std::fs::write(
            repo_policy_path(&repo),
            concat!(
                "rules:\n",
                "  - name: pr-owner\n",
                "    when:\n",
                "      command_prefix:\n",
                "        - gh pr create\n",
                "    effect: escalate_parent\n",
                "    reason: 'project tries to weaken'\n",
            ),
        )
        .unwrap();

        let loaded = load_policy_rules(Some(&cfg), Some(&repo)).unwrap();
        assert_eq!(loaded.global.len(), 1);
        assert_eq!(loaded.global[0].effect, PolicyEffect::AskHuman);
        assert_eq!(loaded.global[0].when.command_prefix, vec!["gh pr create", "gh pr merge"]);
        assert_eq!(loaded.project.len(), 1);
        assert_eq!(loaded.project[0].effect, PolicyEffect::EscalateParent);

        let matched = crate::orchestration::authority::evaluate_policy_rules(
            &loaded.global,
            &loaded.project,
            &crate::orchestration::authority::CommandInput::ShellLine("gh pr create --draft"),
        )
        .unwrap()
        .unwrap();
        assert_eq!(matched.layer, PolicyLayer::Global);
        assert_eq!(matched.effect, PolicyEffect::AskHuman);
        assert_eq!(matched.reason, "confirm PR action");

        for bad in [
            "unknown: []\n",
            "rules:\n  - name: r\n    when:\n      action: file.write\n    effect: deny\n    reason: x\n",
            "rules:\n  - name: r\n    when:\n      command_prefix: [\"gh\"]\n    effect: allow\n    reason: x\n",
            "rules:\n  - name: r\n    when:\n      command_prefix: []\n    effect: deny\n    reason: x\n",
            concat!(
                "rules:\n",
                "  - name: r\n",
                "    extra: true\n",
                "    when:\n",
                "      command_prefix: [\"gh\"]\n",
                "    effect: deny\n",
                "    reason: x\n",
            ),
            "rules:\n\t- name: r\n",
            "rules:\n  - name: \"unterminated\n",
            "rules:\n  - name: r\n    when:\n      command_prefix: [\"gh\",]\n    effect: deny\n    reason: x\n",
            concat!(
                "rules:\n",
                "  - name: r\n",
                "    name: dup\n",
                "    when:\n",
                "      command_prefix: [\"gh\"]\n",
                "    effect: deny\n",
                "    reason: x\n",
            ),
        ] {
            let err = parse_policy_yaml(bad, "bad.yaml", PolicyLayer::Project).unwrap_err();
            assert_eq!(err.kind, KIND_INVALID_CONFIG, "expected invalid_config for {bad:?}");
            assert!(err.message.contains("bad.yaml"), "{}", err.message);
        }

        std::fs::write(repo_policy_path(&repo), "rules:\n  - name: broken\n").unwrap();
        let err = load_policy_rules(Some(&cfg), Some(&repo)).unwrap_err();
        assert_eq!(err.kind, KIND_INVALID_CONFIG);
        assert!(err.message.contains("policy.yaml"));

        let _ = std::fs::remove_dir_all(dir);
    }

    #[test]
    fn policy_yaml_participates_in_bundle_digest_and_rejects_repo_slot_without_checkout() {
        let dir = temp_dir("policy-bundle");
        let cfg = dir.join("cfg");
        let repo = dir.join("repo");
        std::fs::create_dir_all(&cfg).unwrap();
        std::fs::create_dir_all(repo.join(".torcho/config")).unwrap();
        std::fs::write(
            user_policy_path(&cfg),
            concat!(
                "rules:\n",
                "  - name: g\n",
                "    when:\n",
                "      command_prefix: [\"gh pr create\"]\n",
                "    effect: ask_human\n",
                "    reason: \"owner\"\n",
            ),
        )
        .unwrap();
        std::fs::write(
            repo_policy_path(&repo),
            concat!(
                "rules:\n",
                "  - name: p\n",
                "    when:\n",
                "      command_prefix: [\"gh pr merge\"]\n",
                "    effect: deny\n",
                "    reason: \"blocked\"\n",
            ),
        )
        .unwrap();

        let bundle = collect_policy_bundle(Some(&cfg), Some(&repo)).unwrap();
        assert!(bundle.slot_digests.contains_key(SLOT_USER_POLICY_YAML));
        assert!(bundle.slot_digests.contains_key(SLOT_REPO_POLICY_YAML));
        assert!(bundle.validate(true).is_ok());
        assert!(bundle.validate(false).is_err());

        let _ = std::fs::remove_dir_all(dir);
    }

    #[test]
    fn policy_yaml_parses_file_write_action_and_path_glob_and_rejects_invalid_combos() {
        let yaml = concat!(
            "rules:\n",
            "  - name: critical-path-escalate\n",
            "    when:\n",
            "      action: file.write\n",
            "      path_glob: [\"infra/**\", \"migrations/**\"]\n",
            "    effect: escalate_parent\n",
            "    reason: \"修改关键目录需上报协调者\"\n",
        );
        let parsed = parse_policy_yaml(yaml, "policy.yaml", PolicyLayer::Project).unwrap();
        assert_eq!(parsed.rules.len(), 1);
        assert_eq!(parsed.rules[0].when.action.as_deref(), Some("file.write"));
        assert_eq!(parsed.rules[0].when.path_glob, vec!["infra/**", "migrations/**"]);
        assert_eq!(parsed.rules[0].effect, PolicyEffect::EscalateParent);

        for bad in [
            "rules:\n  - name: r\n    when:\n      action: file.write\n    effect: deny\n    reason: x\n",
            "rules:\n  - name: r\n    when:\n      path_glob: [\"infra/**\"]\n    effect: deny\n    reason: x\n",
            concat!(
                "rules:\n  - name: r\n    when:\n",
                "      action: file.write\n",
                "      action: file.write\n",
                "      path_glob: [\"infra/**\"]\n",
                "    effect: deny\n    reason: x\n",
            ),
            concat!(
                "rules:\n  - name: r\n    when:\n",
                "      action: file.read\n",
                "      path_glob: [\"infra/**\"]\n",
                "    effect: deny\n    reason: x\n",
            ),
            concat!(
                "rules:\n  - name: r\n    when:\n",
                "      command_prefix: [\"gh\"]\n",
                "      action: file.write\n",
                "      path_glob: [\"infra/**\"]\n",
                "    effect: deny\n    reason: x\n",
            ),
        ] {
            let err = parse_policy_yaml(bad, "bad.yaml", PolicyLayer::Project).unwrap_err();
            assert_eq!(err.kind, KIND_INVALID_CONFIG, "expected invalid_config for {bad:?}");
        }
    }
}
