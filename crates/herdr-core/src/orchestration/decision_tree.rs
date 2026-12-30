//! Pure decision-tree judgement: static validation of a `DecisionTree`,
//! cursor advancement, timeout resolution, and the one-line pending hint.
//! No IO, clocks, or process spawning; callers pass `now_ms: u64`.

use crate::rpc::RpcError;
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, VecDeque};

pub const MAX_DEPTH_HARD_CAP: u8 = 3;
pub const DEFAULT_MAX_DEPTH: u8 = 3;
pub const MIN_OPTION_SLUG_LEN: usize = 2;

pub const KIND_DECISION_TREE_CYCLE: &str = "decision_tree_cycle";
pub const KIND_DECISION_TREE_DEPTH_EXCEEDED: &str = "decision_tree_depth_exceeded";
pub const KIND_DECISION_TREE_DANGLING_REF: &str = "decision_tree_dangling_ref";
pub const KIND_DECISION_TREE_INVALID_DEFINITION: &str = "decision_tree_invalid_definition";
pub const KIND_DECISION_TREE_INVALID_ACTION: &str = "decision_tree_invalid_action";
pub const KIND_DECISION_CURSOR_EXPIRED: &str = "decision_cursor_expired";
pub const KIND_UNKNOWN_DECISION_OPTION: &str = "unknown_decision_option";
pub const KIND_DECISION_CLAIM_CONFLICT: &str = "decision_claim_conflict";

pub const OPTION_UNKNOWN: &str = "unknown";
pub const OPTION_FORWARD_PARENT: &str = "forward_parent";
pub const OPTION_POST_GROUP: &str = "post_group";
pub const OPTION_NEEDS_AUTHORITY: &str = "needs_authority";

fn is_reserved_option(slug: &str) -> bool {
    slug == OPTION_UNKNOWN
        || slug == OPTION_FORWARD_PARENT
        || slug == OPTION_POST_GROUP
        || slug == OPTION_NEEDS_AUTHORITY
}

fn question_option_slugs(question: &QuestionNode) -> Vec<&str> {
    let mut options: Vec<&str> = question.options.keys().map(String::as_str).collect();
    options.push(OPTION_UNKNOWN);
    options.sort_unstable();
    options
}

#[derive(Serialize, Deserialize, JsonSchema, Clone, Copy, Debug, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum LeafAction {
    Continue,
    Replan,
    Cancel,
    Escalate,
}

impl Default for LeafAction {
    fn default() -> Self {
        LeafAction::Escalate
    }
}

impl LeafAction {
    pub const ALL: [LeafAction; 4] = [
        LeafAction::Continue,
        LeafAction::Replan,
        LeafAction::Cancel,
        LeafAction::Escalate,
    ];
}

#[derive(Serialize, Deserialize, JsonSchema, Clone, Debug, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct DecisionTree {
    pub tree_id: String,
    pub root_id: String,
    #[serde(default = "default_max_depth")]
    pub max_depth: u8,
    #[serde(default)]
    pub timeout_action: LeafAction,
    pub questions: BTreeMap<String, QuestionNode>,
}

#[derive(Serialize, Deserialize, JsonSchema, Clone, Debug, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct QuestionNode {
    pub id: String,
    pub prompt: String,
    pub options: BTreeMap<String, NextTarget>,
}

#[derive(Serialize, Deserialize, JsonSchema, Clone, Debug, PartialEq, Eq)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum NextTarget {
    Question { id: String },
    Leaf { action: LeafAction },
}

#[derive(Serialize, Deserialize, JsonSchema, Clone, Debug, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct DecisionCursor {
    pub tree_id: String,
    pub current_question_id: String,
    pub chosen_path: Vec<String>,
    /// Unix epoch milliseconds, supplied by the caller on start.
    pub expires_at: u64,
}

impl DecisionCursor {
    pub fn in_routing_stage(&self) -> bool {
        self.chosen_path.last().map(String::as_str) == Some(OPTION_UNKNOWN)
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum AdvanceOutcome {
    Question,
    Leaf(LeafAction),
    Routing,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct RoutingAvailability {
    pub has_parent: bool,
    pub has_group: bool,
}

impl RoutingAvailability {
    pub fn options(self) -> Vec<&'static str> {
        let mut options = Vec::with_capacity(3);
        if self.has_parent {
            options.push(OPTION_FORWARD_PARENT);
        }
        if self.has_group {
            options.push(OPTION_POST_GROUP);
        }
        options.push(OPTION_NEEDS_AUTHORITY);
        options
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RoutingChoice {
    ForwardParent,
    PostGroup,
    NeedsAuthority,
}

/// Result of validating an explicit `question_id=option_slug,...` path from
/// the root. A complete path ends on a leaf; anything missing, malformed,
/// out of order, or ending before a leaf stops at the first unresolved node.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum DecisionPathOutcome {
    Pending { cursor: DecisionCursor },
    Leaf { cursor: DecisionCursor, action: LeafAction },
}

fn default_max_depth() -> u8 {
    DEFAULT_MAX_DEPTH
}

fn definition_error(kind: &str, message: impl Into<String>) -> RpcError {
    RpcError::new(kind, message, "fix the decision tree definition and re-register it with `decision.tree_put`")
}

/// Option slugs are semantic names: lowercase letters, digits, underscores and
/// hyphens (snake_case or kebab-case), at least two characters, not a UUID,
/// with a semantic word. External tspec slugs such as `keep-shape` pass as-is.
pub fn validate_option_slug(slug: &str) -> Result<(), RpcError> {
    if slug.len() < MIN_OPTION_SLUG_LEN {
        return Err(definition_error(
            KIND_DECISION_TREE_INVALID_DEFINITION,
            format!("decision option slug {slug:?} must be at least {MIN_OPTION_SLUG_LEN} characters; bare letter labels are not allowed"),
        ));
    }
    if slug.len() == 32 && slug.bytes().all(|b| b.is_ascii_hexdigit()) {
        return Err(definition_error(
            KIND_DECISION_TREE_INVALID_DEFINITION,
            format!("decision option slug {slug:?} must be a semantic name, not a UUID"),
        ));
    }
    if !slug.bytes().all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'_' || b == b'-') {
        return Err(definition_error(
            KIND_DECISION_TREE_INVALID_DEFINITION,
            format!("decision option slug {slug:?} must use lowercase letters, digits, underscores, and hyphens only"),
        ));
    }
    if !slug.as_bytes().windows(2).any(|w| w[0].is_ascii_lowercase() && w[1].is_ascii_lowercase()) {
        return Err(definition_error(
            KIND_DECISION_TREE_INVALID_DEFINITION,
            format!("decision option slug {slug:?} must contain a semantic word (at least two consecutive lowercase letters)"),
        ));
    }
    Ok(())
}


impl DecisionTree {
    pub fn validate(&self) -> Result<(), RpcError> {
        if self.tree_id.trim().is_empty() {
            return Err(definition_error(KIND_DECISION_TREE_INVALID_DEFINITION, "decision tree tree_id must not be empty"));
        }
        if !(1..=MAX_DEPTH_HARD_CAP).contains(&self.max_depth) {
            return Err(definition_error(
                KIND_DECISION_TREE_DEPTH_EXCEEDED,
                format!(
                    "decision tree {:?} max_depth {} must be within 1..={MAX_DEPTH_HARD_CAP}",
                    self.tree_id, self.max_depth
                ),
            ));
        }
        if !LeafAction::ALL.contains(&self.timeout_action) {
            return Err(definition_error(
                KIND_DECISION_TREE_INVALID_ACTION,
                format!("decision tree {:?} timeout_action is not whitelisted", self.tree_id),
            ));
        }
        if !self.questions.contains_key(&self.root_id) {
            return Err(definition_error(
                KIND_DECISION_TREE_DANGLING_REF,
                format!("decision tree {:?} root_id {:?} is not a question", self.tree_id, self.root_id),
            ));
        }
        for (key, node) in &self.questions {
            if &node.id != key {
                return Err(definition_error(
                    KIND_DECISION_TREE_INVALID_DEFINITION,
                    format!("decision question key {key:?} must equal node id {:?}", node.id),
                ));
            }
            if node.prompt.trim().is_empty() {
                return Err(definition_error(
                    KIND_DECISION_TREE_INVALID_DEFINITION,
                    format!("decision question {key:?} prompt must not be empty"),
                ));
            }
            if node.options.is_empty() {
                return Err(definition_error(
                    KIND_DECISION_TREE_INVALID_DEFINITION,
                    format!("decision question {key:?} must declare at least one option"),
                ));
            }
            for (slug, target) in &node.options {
                validate_option_slug(slug)?;
                if is_reserved_option(slug) {
                    return Err(definition_error(
                        KIND_DECISION_TREE_INVALID_DEFINITION,
                        format!("decision question {key:?} option {slug:?} is reserved for agent-selector routing"),
                    ));
                }
                match target {
                    NextTarget::Question { id } => {
                        if !self.questions.contains_key(id) {
                            return Err(definition_error(
                                KIND_DECISION_TREE_DANGLING_REF,
                                format!("decision question {key:?} option {slug:?} targets missing question {id:?}"),
                            ));
                        }
                    }
                    NextTarget::Leaf { action } => {
                        if !LeafAction::ALL.contains(action) {
                            return Err(definition_error(
                                KIND_DECISION_TREE_INVALID_ACTION,
                                format!("decision question {key:?} option {slug:?} action is not whitelisted"),
                            ));
                        }
                    }
                }
            }
        }
        self.validate_acyclic()?;
        for (id, depth) in self.question_depths() {
            if depth > self.max_depth {
                return Err(definition_error(
                    KIND_DECISION_TREE_DEPTH_EXCEEDED,
                    format!(
                        "decision tree {:?} question {id:?} sits at depth {depth}, above max_depth {}",
                        self.tree_id, self.max_depth
                    ),
                ));
            }
        }
        Ok(())
    }

    fn validate_acyclic(&self) -> Result<(), RpcError> {
        let mut color: BTreeMap<&str, u8> = BTreeMap::new();
        let mut stack: Vec<(&str, bool)> = vec![(self.root_id.as_str(), false)];
        while let Some((id, exiting)) = stack.pop() {
            if exiting {
                color.insert(id, 2);
                continue;
            }
            match color.get(id).copied().unwrap_or(0) {
                1 => return Err(self.cycle_error(id)),
                2 => continue,
                _ => {}
            }
            color.insert(id, 1);
            stack.push((id, true));
            let Some(node) = self.questions.get(id) else { continue };
            for target in node.options.values() {
                if let NextTarget::Question { id: next } = target {
                    if color.get(next.as_str()).copied() == Some(1) {
                        return Err(self.cycle_error(next));
                    }
                    stack.push((next.as_str(), false));
                }
            }
        }
        Ok(())
    }

    fn cycle_error(&self, id: &str) -> RpcError {
        definition_error(
            KIND_DECISION_TREE_CYCLE,
            format!("decision tree {:?} revisits question {id:?}; the question graph must be acyclic", self.tree_id),
        )
    }

    fn question_depths(&self) -> BTreeMap<&str, u8> {
        let mut depths: BTreeMap<&str, u8> = BTreeMap::new();
        let mut queue: VecDeque<(&str, u8)> = VecDeque::from([(self.root_id.as_str(), 1)]);
        while let Some((id, depth)) = queue.pop_front() {
            if depths.contains_key(id) {
                continue;
            }
            depths.insert(id, depth);
            let Some(node) = self.questions.get(id) else { continue };
            for target in node.options.values() {
                if let NextTarget::Question { id: next } = target {
                    queue.push_back((next.as_str(), depth + 1));
                }
            }
        }
        depths
    }

    pub fn start_cursor(&self, now_ms: u64, ttl_ms: u64) -> DecisionCursor {
        DecisionCursor {
            tree_id: self.tree_id.clone(),
            current_question_id: self.root_id.clone(),
            chosen_path: Vec::new(),
            expires_at: now_ms.saturating_add(ttl_ms),
        }
    }

    pub fn follow_decision_path(&self, now_ms: u64, ttl_ms: u64, path: Option<&str>) -> DecisionPathOutcome {
        let mut cursor = self.start_cursor(now_ms, ttl_ms);
        let Some(path) = path.filter(|path| !path.is_empty()) else {
            return DecisionPathOutcome::Pending { cursor };
        };
        let segments: Vec<&str> = path.split(',').collect();
        for (index, segment) in segments.iter().enumerate() {
            let Some((question_id, slug)) = segment.split_once('=') else {
                return DecisionPathOutcome::Pending { cursor };
            };
            if question_id.is_empty()
                || slug.is_empty()
                || slug.contains('=')
                || question_id != cursor.current_question_id
                || validate_option_slug(slug).is_err()
            {
                return DecisionPathOutcome::Pending { cursor };
            }
            let Some(target) = self
                .questions
                .get(&cursor.current_question_id)
                .and_then(|question| question.options.get(slug))
            else {
                return DecisionPathOutcome::Pending { cursor };
            };
            match target {
                NextTarget::Question { id } if self.questions.contains_key(id) => {
                    cursor.chosen_path.push(slug.to_string());
                    cursor.current_question_id = id.clone();
                }
                NextTarget::Question { .. } => return DecisionPathOutcome::Pending { cursor },
                NextTarget::Leaf { action } => {
                    if index + 1 != segments.len() {
                        return DecisionPathOutcome::Pending { cursor };
                    }
                    cursor.chosen_path.push(slug.to_string());
                    return DecisionPathOutcome::Leaf { cursor, action: *action };
                }
            }
        }
        DecisionPathOutcome::Pending { cursor }
    }

    fn cursor_question(&self, cursor: &DecisionCursor, now_ms: u64) -> Result<&QuestionNode, RpcError> {
        if cursor.tree_id != self.tree_id {
            return Err(definition_error(
                KIND_DECISION_TREE_DANGLING_REF,
                format!("decision cursor tree_id {:?} does not match tree {:?}", cursor.tree_id, self.tree_id),
            ));
        }
        if now_ms >= cursor.expires_at {
            return Err(RpcError::new(
                KIND_DECISION_CURSOR_EXPIRED,
                format!(
                    "decision cursor {}/{} expired at {} (now {now_ms})",
                    cursor.tree_id, cursor.current_question_id, cursor.expires_at
                ),
                "run `decision.tick` to converge the expired cursor",
            ));
        }
        let question = self.questions.get(&cursor.current_question_id).ok_or_else(|| {
            definition_error(
                KIND_DECISION_TREE_DANGLING_REF,
                format!(
                    "decision cursor question {:?} does not exist in tree {:?}",
                    cursor.current_question_id, self.tree_id
                ),
            )
        })?;
        Ok(question)
    }

    /// Advances the cursor by one selected slug. Rejections leave the cursor
    /// untouched; a leaf outcome appends the slug and leaves clearing the
    /// cursor to the caller. Selecting the built-in `unknown` exit appends the
    /// slug and enters the second-stage routing decision.
    pub fn advance(&self, cursor: &mut DecisionCursor, slug: &str, now_ms: u64) -> Result<AdvanceOutcome, RpcError> {
        let question = self.cursor_question(cursor, now_ms)?;
        if slug == OPTION_UNKNOWN {
            cursor.chosen_path.push(slug.to_string());
            return Ok(AdvanceOutcome::Routing);
        }
        let target = question.options.get(slug).ok_or_else(|| {
            RpcError::new(
                KIND_UNKNOWN_DECISION_OPTION,
                format!(
                    "unknown decision option {slug:?} for question {:?}; allowed: {}",
                    question.id,
                    question_option_slugs(question).join(", ")
                ),
                "answer with one of the slugs declared by the current question or the built-in `unknown` exit",
            )
        })?;
        cursor.chosen_path.push(slug.to_string());
        match target {
            NextTarget::Question { id } => {
                cursor.current_question_id = id.clone();
                Ok(AdvanceOutcome::Question)
            }
            NextTarget::Leaf { action } => Ok(AdvanceOutcome::Leaf(*action)),
        }
    }

    pub fn choose_routing(
        &self,
        cursor: &mut DecisionCursor,
        availability: RoutingAvailability,
        slug: &str,
        now_ms: u64,
    ) -> Result<RoutingChoice, RpcError> {
        self.cursor_question(cursor, now_ms)?;
        let choice = match slug {
            OPTION_FORWARD_PARENT if availability.has_parent => RoutingChoice::ForwardParent,
            OPTION_POST_GROUP if availability.has_group => RoutingChoice::PostGroup,
            OPTION_NEEDS_AUTHORITY => RoutingChoice::NeedsAuthority,
            other => {
                return Err(RpcError::new(
                    KIND_UNKNOWN_DECISION_OPTION,
                    format!("unknown routing option {other:?}; allowed: {}", availability.options().join(", ")),
                    "answer with one of the routing exits offered after `unknown`",
                ));
            }
        };
        cursor.chosen_path.push(slug.to_string());
        Ok(choice)
    }

    pub fn timeout_action_at(&self, cursor: &DecisionCursor, now_ms: u64) -> Option<LeafAction> {
        (now_ms >= cursor.expires_at).then_some(self.timeout_action)
    }

    pub fn pending_hint(&self, cursor: &DecisionCursor) -> String {
        let question = self
            .questions
            .get(&cursor.current_question_id)
            .expect("pending_hint requires a cursor question that exists in the validated tree");
        let depth = self
            .question_depths()
            .get(cursor.current_question_id.as_str())
            .copied()
            .expect("pending_hint requires a cursor question reachable from the validated tree root");
        format!(
            "decision pending: {}/{} ({}/{}) | {} | options: {} | expires_at={}",
            self.tree_id,
            cursor.current_question_id,
            depth,
            self.max_depth,
            question.prompt.split_whitespace().collect::<Vec<_>>().join(" "),
            question_option_slugs(question).join(", "),
            cursor.expires_at,
        )
    }

    pub fn routing_hint(&self, cursor: &DecisionCursor, availability: RoutingAvailability) -> String {
        let question = self
            .questions
            .get(&cursor.current_question_id)
            .expect("routing_hint requires a cursor question that exists in the validated tree");
        let depth = self
            .question_depths()
            .get(cursor.current_question_id.as_str())
            .copied()
            .expect("routing_hint requires a cursor question reachable from the validated tree root");
        format!(
            "decision routing: {}/{} ({}/{}) | {} | options: {} | expires_at={}",
            self.tree_id,
            cursor.current_question_id,
            depth,
            self.max_depth,
            question.prompt.split_whitespace().collect::<Vec<_>>().join(" "),
            availability.options().join(", "),
            cursor.expires_at,
        )
    }
}

#[cfg(test)]
mod tests;
