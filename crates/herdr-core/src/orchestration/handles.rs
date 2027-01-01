use crate::rpc::RpcError;
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;

pub const NODE_CATEGORY: &str = "node";
pub const NEEDS_YOU_CATEGORY: &str = "needs_you";
pub const NEEDS_YOU_PREFIX: &str = "needs-you-";
pub const DECISION_CATEGORY_PREFIX: &str = "decision:";
pub const DECISION_PREFIX: &str = "dec-";

const ADJECTIVES: [&str; 64] = [
    "amber", "artic", "austen", "autumn", "birch", "bitter", "black", "blank", "blond", "blue", "bold", "brass",
    "brave", "brazil", "brick", "bright", "bronze", "brown", "calm", "cedar", "chest", "chill", "civic", "clara",
    "clean", "clear", "cobalt", "coral", "cosmo", "cotton", "crane", "cyan", "dawn", "delta", "dry", "dune", "early",
    "east", "ember", "fable", "fair", "fern", "fine", "firm", "fleet", "flint", "fox", "frost", "garnet", "gentle",
    "gold", "gray", "green", "harbor", "happy", "hero", "honey", "indigo", "ivory", "jade", "keen", "lapis", "late",
    "silver",
];
const NOUNS: [&str; 64] = [
    "ant", "apple", "arch", "atlas", "badger", "bay", "bear", "bee", "bird", "bloom", "bolt", "book", "box", "bridge",
    "brook", "buck", "cabin", "cactus", "cake", "camel", "cat", "cedar", "chef", "cherry", "cloud", "coast", "crab",
    "crane", "crow", "cub", "deer", "delta", "dock", "dove", "duck", "eagle", "elm", "falcon", "fern", "finch",
    "fire", "fish", "flag", "fox", "frog", "gate", "gull", "hare", "hawk", "heron", "hill", "horn", "iris", "jay",
    "key", "kite", "lake", "lamp", "leaf", "lion", "map", "mint", "moon", "otter",
];

pub fn agent_category(role_token: &str) -> String {
    format!("agent:{role_token}")
}

pub fn decision_category(owner_key: &str) -> String {
    format!("{DECISION_CATEGORY_PREFIX}{owner_key}")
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
    matches!(raw.len(), 24 | 32) && raw.bytes().all(|b| b.is_ascii_digit() || matches!(b, b'a'..=b'f'))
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

pub fn semantic_word_pair(uuid: &str, collision_offset: u64) -> String {
    let digest = Sha256::digest(format!("{uuid}\0{collision_offset}"));
    let adjective = ADJECTIVES[usize::from(u16::from_be_bytes([digest[0], digest[1]])) % ADJECTIVES.len()];
    let noun = NOUNS[usize::from(u16::from_be_bytes([digest[2], digest[3]])) % NOUNS.len()];
    format!("{adjective}-{noun}")
}

pub fn is_semantic_word_pair(raw: &str) -> bool {
    let Some((adjective, noun)) = raw.split_once('-') else { return false };
    ADJECTIVES.contains(&adjective) && NOUNS.contains(&noun)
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

fn parse_prefixed_seq(raw: &str, prefix: &str, label: &str) -> Result<u64, RpcError> {
    let invalid = || {
        RpcError::invalid_params(format!(
            "{label} {raw:?} must match {prefix}<seq> with positive integer seq and no leading zeros"
        ))
    };
    let rest = raw.strip_prefix(prefix).ok_or_else(invalid)?;
    if rest.is_empty() || rest.starts_with('0') || !rest.bytes().all(|b| b.is_ascii_digit()) {
        return Err(invalid());
    }
    rest.parse::<u64>().map_err(|_| invalid())
}

pub fn needs_you_id(seq: u64) -> String {
    assert!(seq >= 1, "needs_you_id sequence must be >= 1");
    format!("{NEEDS_YOU_PREFIX}{seq}")
}

pub fn parse_needs_you_id(raw: &str) -> Result<u64, RpcError> {
    parse_prefixed_seq(raw, NEEDS_YOU_PREFIX, "needs_you_id")
}

pub fn is_needs_you_id(raw: &str) -> bool {
    parse_needs_you_id(raw).is_ok()
}

pub fn decision_handle(seq: u64) -> String {
    assert!(seq >= 1, "decision handle sequence must be >= 1");
    format!("{DECISION_PREFIX}{seq}")
}

pub fn parse_decision_handle(raw: &str) -> Result<u64, RpcError> {
    parse_prefixed_seq(raw, DECISION_PREFIX, "decision_handle")
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum HandleRef {
    Agent(String),
    Node(String),
    NeedsYou(String),
}

#[cfg(test)]
mod tests;
