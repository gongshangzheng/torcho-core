//! Pure IO-free FSM for upstream write-scope extension requests, normalized
//! write-domain intersection math, exclusive vs shared Worktree placement, and
//! explicit `--force` conflict-pair evaluation with notification generation.

use crate::rpc::RpcError;
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use std::collections::BTreeSet;

pub const KIND_INVALID_TRANSITION: &str = "invalid_transition";
pub const KIND_WRITE_CONFLICT: &str = "write_domain_held";
pub const KIND_FORCE_UNAUTHORIZED: &str = "permission_denied";
pub const KIND_INVALID_SCOPE: &str = "invalid_params";

#[derive(Serialize, Deserialize, JsonSchema, Clone, Copy, Debug, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum WriteScopeRequestState {
    Pending,
    Applying,
    Applied,
    Recovering,
    Closed,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum WriteScopeRequestEvent {
    Approve,
    Refuse,
    Confirm,
    Interrupt,
    Reconcile,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct WriteScopeRequestContext {
    pub valid: bool,
    pub disjoint: bool,
    pub forced_with_all_pairs_authorized: bool,
    pub rejected_or_revoked_or_expired_or_stale: bool,
    pub sandbox_confirmed_and_current: bool,
    pub unconfirmed_or_invalidated: bool,
    pub old_policy_restored_or_writer_stopped: bool,
}

/// Closed transition table matching `fsms/write-scope-request.mmd`.
/// A plain conflict while `Pending` keeps the request `Pending` (no auto-retry).
pub fn transition_write_scope_request(
    state: WriteScopeRequestState,
    event: WriteScopeRequestEvent,
    ctx: WriteScopeRequestContext,
) -> Result<WriteScopeRequestState, RpcError> {
    let denied = |kind: &str, reason: &str| {
        Err(RpcError::new(
            kind,
            format!("write-scope request transition {:?} -> {:?} refused: {reason}", state, event),
            "resolve the pending request guard and retry explicitly",
        ))
    };
    match (state, event) {
        (WriteScopeRequestState::Pending, WriteScopeRequestEvent::Approve) => {
            if !ctx.valid {
                return denied(KIND_INVALID_TRANSITION, "request is not valid for approval");
            }
            if ctx.disjoint || ctx.forced_with_all_pairs_authorized {
                Ok(WriteScopeRequestState::Applying)
            } else {
                denied(KIND_WRITE_CONFLICT, "conflict remains; request stays pending")
            }
        }
        (WriteScopeRequestState::Pending, WriteScopeRequestEvent::Refuse) => {
            if ctx.rejected_or_revoked_or_expired_or_stale {
                Ok(WriteScopeRequestState::Closed)
            } else {
                denied(KIND_INVALID_TRANSITION, "refusal requires reject, revoke, expiry, or staleness")
            }
        }
        (WriteScopeRequestState::Applying, WriteScopeRequestEvent::Confirm) => {
            if ctx.sandbox_confirmed_and_current {
                Ok(WriteScopeRequestState::Applied)
            } else {
                denied(KIND_INVALID_TRANSITION, "sandbox confirmation or current reservation missing")
            }
        }
        (WriteScopeRequestState::Applying, WriteScopeRequestEvent::Interrupt) => {
            if ctx.unconfirmed_or_invalidated {
                Ok(WriteScopeRequestState::Recovering)
            } else {
                denied(KIND_INVALID_TRANSITION, "interrupt guard not satisfied")
            }
        }
        (WriteScopeRequestState::Recovering, WriteScopeRequestEvent::Reconcile) => {
            if ctx.old_policy_restored_or_writer_stopped {
                Ok(WriteScopeRequestState::Closed)
            } else {
                denied(KIND_INVALID_TRANSITION, "old policy must be restored or writer confirmed stopped")
            }
        }
        (WriteScopeRequestState::Applied | WriteScopeRequestState::Closed, _) => {
            denied(KIND_INVALID_TRANSITION, "request is terminal")
        }
        _ => denied(KIND_INVALID_TRANSITION, "event is not valid in current request state"),
    }
}

/// Normalizes a relative repository path by segment. Rejects empty paths,
/// leading slashes, backslashes, null bytes, and `..` traversal.
pub fn normalize_scope_path(raw: &str) -> Result<String, RpcError> {
    if raw.is_empty() || raw.contains(['\\', '\0']) || raw.starts_with('/') {
        return Err(RpcError::new(
            KIND_INVALID_SCOPE,
            format!("invalid relative write-scope path {raw:?}"),
            "use a normalized relative path without leading slash, backslash, or traversal",
        ));
    }
    let mut parts = Vec::new();
    for seg in raw.split('/') {
        if seg.is_empty() || seg == "." {
            continue;
        }
        if seg == ".." {
            return Err(RpcError::new(
                KIND_INVALID_SCOPE,
                format!("write-scope path {raw:?} cannot traverse parent directories"),
                "remove `..` segments from the write scope",
            ));
        }
        parts.push(seg);
    }
    if parts.is_empty() {
        return Err(RpcError::new(
            KIND_INVALID_SCOPE,
            format!("write-scope path {raw:?} resolves to empty"),
            "specify a concrete relative file or directory path",
        ));
    }
    Ok(parts.join("/"))
}

#[derive(Serialize, Deserialize, JsonSchema, Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
#[serde(tag = "kind", content = "value", rename_all = "snake_case")]
pub enum ScopeEntry {
    File(String),
    Dir(String),
    Pattern(String),
    WholeTree,
}

impl ScopeEntry {
    pub fn from_raw(raw: &str, is_dir: bool) -> Result<Self, RpcError> {
        let trimmed = raw.trim();
        if trimmed == "*" || trimmed == "**" {
            return Ok(Self::WholeTree);
        }
        if trimmed.contains(['*', '?', '[']) {
            return Ok(Self::Pattern(normalize_scope_path(trimmed)?));
        }
        let norm = normalize_scope_path(trimmed)?;
        if is_dir || trimmed.ends_with('/') {
            Ok(Self::Dir(norm))
        } else {
            Ok(Self::File(norm))
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum ScopeIntersection {
    None,
    Exact(String),
    WholeTree,
    Uncertain(String),
}

fn is_path_prefix(dir: &str, candidate: &str) -> bool {
    dir == candidate
        || candidate
            .strip_prefix(dir)
            .is_some_and(|rest| rest.starts_with('/'))
}

/// Computes segment-aware intersection between two scope entries.
/// `src/a` and `src/ab` do not intersect; directory + descendant file yields the
/// file; directory + directory yields the narrower directory; globs return
/// `Uncertain` so admission fails closed instead of guessing.
pub fn scope_intersection(a: &ScopeEntry, b: &ScopeEntry) -> ScopeIntersection {
    match (a, b) {
        (ScopeEntry::WholeTree, ScopeEntry::WholeTree) => ScopeIntersection::WholeTree,
        (ScopeEntry::WholeTree, other) | (other, ScopeEntry::WholeTree) => match other {
            ScopeEntry::File(p) | ScopeEntry::Dir(p) => ScopeIntersection::Exact(p.clone()),
            ScopeEntry::Pattern(p) => ScopeIntersection::Uncertain(format!("whole_tree vs pattern {p}")),
            ScopeEntry::WholeTree => ScopeIntersection::WholeTree,
        },
        (ScopeEntry::Pattern(pa), other) | (other, ScopeEntry::Pattern(pa)) => {
            let desc = match other {
                ScopeEntry::File(p) | ScopeEntry::Dir(p) | ScopeEntry::Pattern(p) => p.as_str(),
                ScopeEntry::WholeTree => "whole_tree",
            };
            ScopeIntersection::Uncertain(format!("pattern {pa} vs {desc}"))
        }
        (ScopeEntry::File(fa), ScopeEntry::File(fb)) => {
            if fa == fb {
                ScopeIntersection::Exact(fa.clone())
            } else {
                ScopeIntersection::None
            }
        }
        (ScopeEntry::Dir(dir), ScopeEntry::File(file)) | (ScopeEntry::File(file), ScopeEntry::Dir(dir)) => {
            if is_path_prefix(dir, file) {
                ScopeIntersection::Exact(file.clone())
            } else {
                ScopeIntersection::None
            }
        }
        (ScopeEntry::Dir(da), ScopeEntry::Dir(db)) => {
            if is_path_prefix(da, db) {
                ScopeIntersection::Exact(db.clone())
            } else if is_path_prefix(db, da) {
                ScopeIntersection::Exact(da.clone())
            } else {
                ScopeIntersection::None
            }
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PlacementRequest {
    pub is_execution: bool,
    pub has_declared_write_scope: bool,
    pub is_fork: bool,
    pub target_agent: Option<String>,
    pub explicit_worktree_uuid: Option<String>,
    pub parent_worktree_uuid: String,
    pub target_agent_worktree_uuid: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum PlacementDecision {
    ShareParentCheckout { worktree_uuid: String },
    ReadOnlySharedCheckout { worktree_uuid: String },
    ExclusiveNewWorktree,
    ExclusiveExplicitWorktree { worktree_uuid: String },
    ReuseAgentCheckout { agent_handle: String, worktree_uuid: String },
}

/// Decides Worktree placement per `session-worktree-execution-root`:
/// - execution with declared write scope defaults to parent checkout;
/// - read-only prompt without write scope keeps parent checkout read-only;
/// - execution missing write scope requires an exclusive new or explicit tree;
/// - `fork` copies session context only (never copies checkout binding);
/// - `to` validates the target agent's existing binding and never migrates it.
pub fn decide_worktree_placement(req: &PlacementRequest) -> Result<PlacementDecision, RpcError> {
    if let Some(target_agent) = &req.target_agent {
        let Some(bound_wt) = &req.target_agent_worktree_uuid else {
            return Err(RpcError::new(
                KIND_INVALID_SCOPE,
                format!("target agent {target_agent} has no bound worktree"),
                "verify the target agent binding before retrying with --to",
            ));
        };
        if let Some(explicit) = &req.explicit_worktree_uuid
            && explicit != bound_wt
        {
            return Err(RpcError::new(
                "workspace_mismatch",
                format!("target agent {target_agent} is bound to {bound_wt}, refusing to migrate to {explicit}"),
                "omit --worktree or choose an agent already bound to the requested worktree",
            ));
        }
        return Ok(PlacementDecision::ReuseAgentCheckout {
            agent_handle: target_agent.clone(),
            worktree_uuid: bound_wt.clone(),
        });
    }
    if req.is_execution && !req.has_declared_write_scope {
        return match &req.explicit_worktree_uuid {
            Some(wt) => Ok(PlacementDecision::ExclusiveExplicitWorktree { worktree_uuid: wt.clone() }),
            None => Ok(PlacementDecision::ExclusiveNewWorktree),
        };
    }
    if req.is_execution {
        let wt = req.explicit_worktree_uuid.as_ref().unwrap_or(&req.parent_worktree_uuid);
        Ok(PlacementDecision::ShareParentCheckout { worktree_uuid: wt.clone() })
    } else {
        Ok(PlacementDecision::ReadOnlySharedCheckout { worktree_uuid: req.parent_worktree_uuid.clone() })
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ClaimParticipant {
    pub task_id: String,
    pub visible_handle: String,
    pub worktree_uuid: String,
    pub generation: u64,
    pub scopes: Vec<ScopeEntry>,
    pub existing: bool,
    pub force: bool,
    pub upstream_can_manage: bool,
    pub scope_state_unknown: bool,
}

#[derive(Serialize, Deserialize, JsonSchema, Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct ConflictPair {
    pub left_task: String,
    pub left_handle: String,
    pub right_task: String,
    pub right_handle: String,
    pub worktree_uuid: String,
    pub generation: u64,
    pub intersection: String,
    pub uncertain: bool,
}

#[derive(Serialize, Deserialize, JsonSchema, Clone, Copy, Debug, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum NotificationChannel {
    FirstTaskMessage,
    Steer,
}

#[derive(Serialize, Deserialize, JsonSchema, Clone, Debug, PartialEq, Eq)]
pub struct OverlapNotification {
    pub recipient_task: String,
    pub channel: NotificationChannel,
    pub body: String,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ConflictVerdict {
    Admitted { approved_overlaps: Vec<ConflictPair>, notifications: Vec<OverlapNotification> },
    Rejected { conflicts: Vec<ConflictPair>, reason: String },
}

/// Evaluates all `(existing, incoming)` and `(incoming, incoming)` write-domain
/// pairs on matching `(worktree_uuid, generation)` and emits deduplicated
/// conflict pairs plus once-only overlap notifications for admitted `--force` pairs.
pub fn evaluate_write_conflicts(existing: &[ClaimParticipant], incoming: &[ClaimParticipant]) -> ConflictVerdict {
    let mut conflicts_set: BTreeSet<ConflictPair> = BTreeSet::new();
    let mut approved_overlaps: Vec<ConflictPair> = Vec::new();
    let mut rejection_reason: Option<String> = None;

    let mut check_pair = |a: &ClaimParticipant, b: &ClaimParticipant, both_incoming: bool| {
        if a.worktree_uuid != b.worktree_uuid || a.generation != b.generation {
            return;
        }
        if a.scope_state_unknown || b.scope_state_unknown {
            conflicts_set.insert(make_pair(a, b, "unknown_holder_state".into(), true));
            rejection_reason.get_or_insert_with(|| "existing holder state is unknown".into());
            return;
        }
        for sa in &a.scopes {
            for sb in &b.scopes {
                let (intersection, uncertain) = match scope_intersection(sa, sb) {
                    ScopeIntersection::None => continue,
                    ScopeIntersection::Exact(path) => (path, false),
                    ScopeIntersection::WholeTree => ("*".into(), false),
                    ScopeIntersection::Uncertain(desc) => (desc, true),
                };
                let pair = make_pair(a, b, intersection, uncertain);
                conflicts_set.insert(pair.clone());
                if uncertain {
                    rejection_reason.get_or_insert_with(|| "write-scope intersection is uncertain".into());
                    continue;
                }
                let force_ok = if both_incoming { b.force && a.force } else { b.force };
                if !force_ok {
                    rejection_reason.get_or_insert_with(|| "write-domain conflict without --force".into());
                    continue;
                }
                if !(a.upstream_can_manage && b.upstream_can_manage) {
                    rejection_reason
                        .get_or_insert_with(|| "upstream lacks write-domain management authority over both tasks".into());
                    continue;
                }
                approved_overlaps.push(pair);
            }
        }
    };

    for inc in incoming {
        for ex in existing {
            check_pair(ex, inc, false);
        }
    }
    for i in 0..incoming.len() {
        for j in (i + 1)..incoming.len() {
            check_pair(&incoming[i], &incoming[j], true);
        }
    }

    let conflicts: Vec<ConflictPair> = conflicts_set.into_iter().collect();
    if let Some(reason) = rejection_reason {
        return ConflictVerdict::Rejected { conflicts, reason };
    }
    approved_overlaps.sort();
    approved_overlaps.dedup();
    let notifications = build_overlap_notifications(&approved_overlaps, existing);
    ConflictVerdict::Admitted { approved_overlaps, notifications }
}

fn make_pair(a: &ClaimParticipant, b: &ClaimParticipant, intersection: String, uncertain: bool) -> ConflictPair {
    if (a.task_id.as_str(), a.visible_handle.as_str()) <= (b.task_id.as_str(), b.visible_handle.as_str()) {
        ConflictPair {
            left_task: a.task_id.clone(),
            left_handle: a.visible_handle.clone(),
            right_task: b.task_id.clone(),
            right_handle: b.visible_handle.clone(),
            worktree_uuid: a.worktree_uuid.clone(),
            generation: a.generation,
            intersection,
            uncertain,
        }
    } else {
        ConflictPair {
            left_task: b.task_id.clone(),
            left_handle: b.visible_handle.clone(),
            right_task: a.task_id.clone(),
            right_handle: a.visible_handle.clone(),
            worktree_uuid: a.worktree_uuid.clone(),
            generation: a.generation,
            intersection,
            uncertain,
        }
    }
}

fn build_overlap_notifications(
    approved: &[ConflictPair],
    existing: &[ClaimParticipant],
) -> Vec<OverlapNotification> {
    let existing_ids: BTreeSet<&str> = existing.iter().map(|p| p.task_id.as_str()).collect();
    let mut out = Vec::new();
    for pair in approved {
        let left_channel = if existing_ids.contains(pair.left_task.as_str()) {
            NotificationChannel::Steer
        } else {
            NotificationChannel::FirstTaskMessage
        };
        let right_channel = if existing_ids.contains(pair.right_task.as_str()) {
            NotificationChannel::Steer
        } else {
            NotificationChannel::FirstTaskMessage
        };
        out.push(OverlapNotification {
            recipient_task: pair.left_task.clone(),
            channel: left_channel,
            body: format!(
                "write-domain overlap: you and {} may both write {} in worktree {}; coordinate edits",
                pair.right_handle, pair.intersection, pair.worktree_uuid
            ),
        });
        out.push(OverlapNotification {
            recipient_task: pair.right_task.clone(),
            channel: right_channel,
            body: format!(
                "write-domain overlap: you and {} may both write {} in worktree {}; coordinate edits",
                pair.left_handle, pair.intersection, pair.worktree_uuid
            ),
        });
    }
    out
}

pub fn build_release_notification(
    remaining_task: &str,
    released_handle: &str,
    worktree_uuid: &str,
    path: &str,
) -> OverlapNotification {
    OverlapNotification {
        recipient_task: remaining_task.into(),
        channel: NotificationChannel::Steer,
        body: format!("write-domain overlap released: {released_handle} released {path} in worktree {worktree_uuid}"),
    }
}

/// Validates strict downward subset semantics: child permissions must never
/// equal or exceed parent delegable permissions.
pub fn ensure_strict_subset(parent: &BTreeSet<String>, child: &BTreeSet<String>) -> Result<(), RpcError> {
    if !child.is_subset(parent) || child == parent {
        return Err(RpcError::new(
            KIND_FORCE_UNAUTHORIZED,
            "child effective permissions must be a strict subset of parent permissions",
            "narrow child permissions below the parent's effective set",
        ));
    }
    Ok(())
}

/// Refuses launching managed children when a trusted sandbox policy is missing,
/// unparseable, or unsupported on the target platform (zero downgrade).
pub fn require_sandbox_policy(
    parent_sandboxed: bool,
    child_policy: Option<&str>,
    parse_ok: bool,
    platform_supported: bool,
) -> Result<(), RpcError> {
    if !parent_sandboxed {
        return Ok(());
    }
    if child_policy.is_none_or(|p| p.trim().is_empty()) || !parse_ok || !platform_supported {
        return Err(RpcError::new(
            KIND_FORCE_UNAUTHORIZED,
            "child sandbox policy is missing, invalid, or unsupported; refusing unsandboxed launch",
            "provide a valid supported sandbox policy inheriting from the parent",
        ));
    }
    Ok(())
}

#[cfg(test)]
mod tests;
