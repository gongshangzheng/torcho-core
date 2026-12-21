//! Pure external CLI boundary for `tspec` change-level pending decisions.
//! `tspec` retains zero dependency on `torcho`; every read and write crosses
//! the `tspec` CLI boundary and this module only builds arguments, parses
//! output, and validates the pending decision payload.

use crate::orchestration::core_store::KIND_REASON_REQUIRED;
use crate::orchestration::decision_tree::{
    DecisionCursor, DecisionTree, LeafAction, NextTarget, QuestionNode,
};
use crate::orchestration::graph::{KIND_UNAVAILABLE, KIND_UNREADABLE, Run};
use crate::rpc::RpcError;
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};

const MIN_SLUG_LEN: usize = 3;
const READ_HINT: &str =
    "a change whose pending decision state cannot be read is refused; inspect tspec output before retrying";
const DECIDE_HINT: &str = "fix the validation error or inspect tspec decide stderr before retrying";

#[derive(Serialize, Deserialize, JsonSchema, Clone, Debug, PartialEq, Eq)]
pub struct TspecDecisionOption {
    pub slug: String,
    pub summary: String,
}

#[derive(Serialize, Deserialize, JsonSchema, Clone, Debug, PartialEq, Eq)]
pub struct TspecPendingDecision {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub id: Option<String>,
    pub question: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub resume_state: Option<String>,
    #[serde(default)]
    pub options: Vec<TspecDecisionOption>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub created_at: Option<String>,
}

#[derive(Serialize, Deserialize, JsonSchema, Clone, Debug, PartialEq, Eq)]
pub struct TspecDecisionSnapshot {
    pub change: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pending: Option<TspecPendingDecision>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub next: Option<String>,
}

#[derive(Serialize, Deserialize, JsonSchema, Clone, Debug, PartialEq, Eq)]
pub struct TspecDecideResult {
    pub change: String,
    pub selected_slug: String,
    pub reason: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub resume_state: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub next: Option<String>,
}

#[derive(Deserialize)]
struct StatusDiagnostic {
    #[serde(default)]
    severity: String,
    #[serde(default)]
    code: String,
    #[serde(default)]
    message: String,
}

#[derive(Deserialize)]
struct StatusDocument {
    #[serde(default, rename = "changeName", alias = "change")]
    change_name: Option<String>,
    #[serde(default)]
    next: Option<String>,
    // `tspec status --json` emits `pendingDecision`; `decisions.yaml` / `decide --pending` emits `pending`.
    #[serde(default, rename = "pendingDecision", alias = "pending")]
    pending: Option<TspecPendingDecision>,
    #[serde(default)]
    status: Vec<StatusDiagnostic>,
}

#[derive(Deserialize)]
struct DecideDocument {
    #[serde(default, alias = "resumeState")]
    resume_state: Option<String>,
    #[serde(default)]
    next: Option<String>,
    #[serde(default)]
    status: Vec<StatusDiagnostic>,
}

/// Matches `tspec`'s `change-decisions.ts` slug contract (lowercase kebab-case
/// or snake_case, >= 3 chars, semantic word, no bare A/B/C or UUIDs).
pub fn validate_tspec_slug(slug: &str) -> Result<String, RpcError> {
    if slug.len() < MIN_SLUG_LEN {
        return Err(RpcError::invalid_params(format!(
            "decision slug {slug:?} must be at least {MIN_SLUG_LEN} characters; bare letter labels such as A/B/C are not allowed"
        )));
    }
    if is_uuid_like(slug) {
        return Err(RpcError::invalid_params(format!(
            "decision slug {slug:?} must be a semantic name, not a UUID"
        )));
    }
    if !is_delimited_slug(slug, '-') && !is_delimited_slug(slug, '_') {
        return Err(RpcError::invalid_params(format!(
            "decision slug {slug:?} must be lowercase kebab-case or snake_case"
        )));
    }
    if !slug.as_bytes().windows(2).any(|w| w[0].is_ascii_lowercase() && w[1].is_ascii_lowercase()) {
        return Err(RpcError::invalid_params(format!(
            "decision slug {slug:?} must contain a semantic word (at least two consecutive lowercase letters)"
        )));
    }
    Ok(slug.to_string())
}

fn is_uuid_like(s: &str) -> bool {
    if s.len() == 32 && s.bytes().all(|b| b.is_ascii_hexdigit()) {
        return true;
    }
    if s.len() == 36 {
        let bytes = s.as_bytes();
        let dashes = [8, 13, 18, 23];
        return dashes.iter().all(|&i| bytes[i] == b'-')
            && bytes.iter().enumerate().filter(|(i, _)| !dashes.contains(i)).all(|(_, b)| b.is_ascii_hexdigit());
    }
    false
}

fn is_delimited_slug(s: &str, sep: char) -> bool {
    !s.is_empty()
        && s.split(sep).all(|part| {
            !part.is_empty() && part.bytes().all(|b| b.is_ascii_lowercase() || b.is_ascii_digit())
        })
}

fn require_non_empty(value: &str, label: &str) -> Result<String, RpcError> {
    let trimmed = value.trim();
    if trimmed.is_empty() {
        return Err(RpcError::invalid_params(format!("{label} must not be empty")));
    }
    Ok(trimmed.to_string())
}

fn require_reason(reason: &str) -> Result<String, RpcError> {
    let trimmed = reason.trim();
    if trimmed.is_empty() {
        return Err(RpcError::new(
            KIND_REASON_REQUIRED,
            "decision reason (--reason) must not be empty",
            "provide a non-empty audit reason with --reason",
        ));
    }
    Ok(trimmed.to_string())
}

fn validate_pending(pending: &TspecPendingDecision, command: &str) -> Result<(), RpcError> {
    if pending.question.trim().is_empty() {
        return Err(RpcError::new(
            KIND_UNREADABLE,
            format!("`{command}` returned a pending decision with an empty question"),
            READ_HINT,
        ));
    }
    if pending.options.is_empty() {
        return Err(RpcError::new(
            KIND_UNREADABLE,
            format!("`{command}` returned a pending decision with no options"),
            READ_HINT,
        ));
    }
    let mut seen = BTreeSet::new();
    for option in &pending.options {
        validate_tspec_slug(&option.slug).map_err(|e| {
            RpcError::new(
                KIND_UNREADABLE,
                format!("`{command}` returned invalid option slug: {}", e.message),
                READ_HINT,
            )
        })?;
        if option.summary.trim().is_empty() {
            return Err(RpcError::new(
                KIND_UNREADABLE,
                format!("`{command}` returned option {:?} with an empty summary", option.slug),
                READ_HINT,
            ));
        }
        if !seen.insert(option.slug.as_str()) {
            return Err(RpcError::new(
                KIND_UNREADABLE,
                format!("`{command}` returned duplicate option slug {:?}", option.slug),
                READ_HINT,
            ));
        }
    }
    Ok(())
}

fn fail_if_non_zero(run: &Run, hint: &str) -> Result<(), RpcError> {
    if run.status != Some(0) {
        let said = if !run.stderr.trim().is_empty() { run.stderr.trim() } else { run.stdout.trim() };
        return Err(RpcError::new(
            KIND_UNAVAILABLE,
            format!(
                "`{}` failed with {}: {said}",
                run.command,
                run.status.map_or_else(|| "no exit status".into(), |s| format!("exit status {s}"))
            ),
            hint,
        ));
    }
    Ok(())
}

fn fail_if_error_diagnostic(run: &Run, status: &[StatusDiagnostic], hint: &str) -> Result<(), RpcError> {
    if let Some(entry) = status.iter().find(|entry| entry.severity == "error") {
        return Err(RpcError::new(
            KIND_UNREADABLE,
            format!("`{}` reported {}: {}", run.command, entry.code, entry.message),
            hint,
        ));
    }
    Ok(())
}

pub fn build_status_args(change: &str, store_id: Option<&str>) -> Result<Vec<String>, RpcError> {
    let change = require_non_empty(change, "change name")?;
    let mut args = vec!["status".to_string(), "--change".to_string(), change, "--json".to_string()];
    if let Some(store) = store_id {
        args.push("--store".to_string());
        args.push(require_non_empty(store, "store id")?);
    }
    Ok(args)
}

pub fn build_decide_args(
    change: &str,
    slug: &str,
    reason: &str,
    store_id: Option<&str>,
    allowed_slugs: Option<&[String]>,
) -> Result<Vec<String>, RpcError> {
    let change = require_non_empty(change, "change name")?;
    let slug = validate_tspec_slug(slug)?;
    if let Some(allowed) = allowed_slugs
        && !allowed.iter().any(|candidate| candidate == &slug)
    {
        return Err(RpcError::invalid_params(format!(
            "unknown decision slug {slug:?}; allowed: {}",
            allowed.join(", ")
        )));
    }
    let reason = require_reason(reason)?;
    let mut args = vec![
        "decide".to_string(),
        slug,
        "--change".to_string(),
        change,
        "--reason".to_string(),
        reason,
    ];
    if let Some(store) = store_id {
        args.push("--store".to_string());
        args.push(require_non_empty(store, "store id")?);
    }
    Ok(args)
}

pub fn parse_status_output(fallback_change: &str, run: &Run) -> Result<TspecDecisionSnapshot, RpcError> {
    fail_if_non_zero(run, READ_HINT)?;
    let document: StatusDocument = serde_json::from_str(&run.stdout).map_err(|e| {
        RpcError::new(
            KIND_UNREADABLE,
            format!("`{}` answered a document that cannot be read: {e}", run.command),
            READ_HINT,
        )
    })?;
    fail_if_error_diagnostic(run, &document.status, READ_HINT)?;
    if let Some(pending) = &document.pending {
        validate_pending(pending, &run.command)?;
    }
    let change = document
        .change_name
        .filter(|name| !name.trim().is_empty())
        .unwrap_or_else(|| fallback_change.to_string());
    Ok(TspecDecisionSnapshot { change, pending: document.pending, next: document.next })
}

pub fn synthesize_decision_tree(snapshot: &TspecDecisionSnapshot) -> Result<DecisionTree, RpcError> {
    let pending = snapshot.pending.as_ref().ok_or_else(|| {
        RpcError::new(
            KIND_UNREADABLE,
            format!("`tspec status` for {:?} returned no pending decision to compile", snapshot.change),
            READ_HINT,
        )
    })?;
    let change = require_non_empty(&snapshot.change, "change name")?;
    validate_pending(pending, "tspec status")?;
    let options = pending
        .options
        .iter()
        .map(|option| (option.slug.clone(), NextTarget::Leaf { action: LeafAction::Continue }))
        .collect();
    let root_id = "tspec_pending".to_string();
    Ok(DecisionTree {
        tree_id: format!("tspec:{change}"),
        root_id: root_id.clone(),
        max_depth: 1,
        timeout_action: LeafAction::Escalate,
        questions: BTreeMap::from([(
            root_id.clone(),
            QuestionNode { id: root_id, prompt: pending.question.trim().to_string(), options },
        )]),
    })
}

pub fn build_decide_args_for_cursor(
    change: &str,
    cursor: &DecisionCursor,
    reason: &str,
    store_id: Option<&str>,
) -> Result<Vec<String>, RpcError> {
    let slug = cursor.chosen_path.last().ok_or_else(|| {
        RpcError::invalid_params("decision cursor has no chosen option to write back through tspec decide")
    })?;
    build_decide_args(change, slug, reason, store_id, None)
}

pub fn parse_decide_output(
    change: &str,
    selected_slug: &str,
    reason: &str,
    run: &Run,
) -> Result<TspecDecideResult, RpcError> {
    fail_if_non_zero(run, DECIDE_HINT)?;
    let (resume_state, next) = match serde_json::from_str::<DecideDocument>(&run.stdout) {
        Ok(document) => {
            fail_if_error_diagnostic(run, &document.status, DECIDE_HINT)?;
            (document.resume_state, document.next)
        }
        Err(_) => (None, None),
    };
    Ok(TspecDecideResult {
        change: change.to_string(),
        selected_slug: selected_slug.to_string(),
        reason: reason.to_string(),
        resume_state,
        next,
    })
}

#[cfg(test)]
mod tests;
