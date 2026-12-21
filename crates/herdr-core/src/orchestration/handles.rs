use crate::rpc::RpcError;
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

pub const NODE_CATEGORY: &str = "node";

pub fn agent_category(role_token: &str) -> String {
    format!("agent:{role_token}")
}

#[derive(Serialize, Deserialize, JsonSchema, Clone, Debug, Default, PartialEq, Eq)]
#[serde(transparent)]
pub struct HandleSeq(BTreeMap<String, u64>);

impl HandleSeq {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn next(&mut self, category: &str) -> u64 {
        let entry = self.0.entry(category.to_string()).or_insert(0);
        *entry = entry.saturating_add(1);
        *entry
    }

    pub fn current(&self, category: &str) -> u64 {
        self.0.get(category).copied().unwrap_or(0)
    }

    pub fn as_map(&self) -> &BTreeMap<String, u64> {
        &self.0
    }
}

fn is_random_hex_id(raw: &str) -> bool {
    raw.len() == 32 && raw.bytes().all(|b| b.is_ascii_digit() || matches!(b, b'a'..=b'f'))
}

fn is_hyphenated_uuid(raw: &str) -> bool {
    let bytes = raw.as_bytes();
    if bytes.len() != 36 {
        return false;
    }
    bytes.iter().enumerate().all(|(idx, b)| match idx {
        8 | 13 | 18 | 23 => *b == b'-',
        _ => b.is_ascii_hexdigit(),
    })
}

pub fn is_canonical_id(raw: &str) -> bool {
    is_hyphenated_uuid(raw) || is_random_hex_id(raw)
}

fn is_handle_slug(slug: &str) -> bool {
    slug.len() >= 2
        && !slug.contains('-')
        && !slug.starts_with('_')
        && !slug.ends_with('_')
        && slug.bytes().all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'_')
}

pub fn role_token(role: &str) -> Result<String, RpcError> {
    let trimmed = role.trim();
    if !is_handle_slug(trimmed) {
        return Err(RpcError::invalid_params(format!(
            "role {role:?} cannot form a semantic handle (must match [a-z0-9_], length >= 2, no hyphens or edge underscores)"
        )));
    }
    if is_random_hex_id(trimmed) {
        return Err(RpcError::invalid_params(format!(
            "role {role:?} cannot form a semantic handle because it looks like a canonical hex id"
        )));
    }
    Ok(trimmed.to_string())
}

pub fn agent_handle(role_token: &str, seq: u64) -> String {
    format!("{role_token}-{seq}")
}

pub fn node_handle(seq: u64) -> String {
    format!("node-{seq}")
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum HandleRef {
    Agent(String),
    Node(String),
}

#[cfg(test)]
mod tests;
