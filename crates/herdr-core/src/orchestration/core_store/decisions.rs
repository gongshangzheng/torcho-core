//! Agent selector decisions with per-owner `(owner_agent_uuid, seq)` keys
//! (`dec-<N>` locally, `<agent_short>/dec-<N>` across agents), lowercase
//! semantic slug `option_id`s, two-stage `unknown` progressive disclosure,
//! mandatory audit `--reason`, directed `forward`, single-winner Group CAS
//! claim, and automatic `Waiting(needs_authority)` suspension on invalid choices.

use super::{CoreStore, not_found, revision_conflict};
use crate::orchestration::core_sm::{
    GroupState, KIND_INVALID_TRANSITION, KIND_SELF_VERIFICATION_DENIED, NodeEvent, NodeState, NodeTransitionContext,
    NodeWaitInfo, apply_node_event,
};
use crate::rpc::RpcError;
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use std::collections::BTreeSet;

pub const OPTION_UNKNOWN: &str = "unknown";
pub const OPTION_FORWARD_PARENT: &str = "forward_parent";
pub const OPTION_POST_GROUP: &str = "post_group";
pub const OPTION_NEEDS_AUTHORITY: &str = "needs_authority";

pub const KIND_REASON_REQUIRED: &str = "reason_required";
pub const KIND_DECISION_CLAIM_CONFLICT: &str = "decision_claim_conflict";

#[derive(Serialize, Deserialize, JsonSchema, Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct DecisionKey {
    pub owner_agent_uuid: String,
    pub seq: u64,
}

impl DecisionKey {
    pub fn storage_key(&self) -> String {
        format!("{}:{}", self.owner_agent_uuid, self.seq)
    }

    pub fn short_id(&self) -> String {
        format!("dec-{}", self.seq)
    }

    pub fn qualified_id(&self, agent_short: &str) -> String {
        format!("{agent_short}/dec-{}", self.seq)
    }
}

/// Validates a short lowercase semantic slug (`[a-z0-9_]+`, length >= 2, non-UUID).
pub fn validate_option_slug(slug: &str) -> Result<(), RpcError> {
    let trimmed = slug.trim();
    if trimmed.len() < 2
        || trimmed.contains('-')
        || !trimmed.chars().all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '_')
        || trimmed.starts_with('_')
        || trimmed.ends_with('_')
    {
        return Err(RpcError::invalid_params(format!(
            "option_id {slug:?} must be a short lowercase semantic slug (no UUID, no single-letter A/B/C)"
        )));
    }
    Ok(())
}

#[derive(Serialize, Deserialize, JsonSchema, Clone, Debug, PartialEq, Eq)]
pub struct DecisionOption {
    pub option_id: String,
    pub meaning: String,
}

#[derive(Serialize, Deserialize, JsonSchema, Clone, Copy, Debug, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum DecisionStage {
    Initial,
    Routing,
}

#[derive(Serialize, Deserialize, JsonSchema, Clone, Debug, PartialEq, Eq)]
#[serde(tag = "state", rename_all = "snake_case")]
pub enum DecisionClaimState {
    Owned,
    Unclaimed,
    Claimed { winner_agent_uuid: String },
}

#[derive(Serialize, Deserialize, JsonSchema, Clone, Debug, PartialEq, Eq)]
#[serde(tag = "state", rename_all = "snake_case")]
pub enum DecisionState {
    Open,
    Decided { choice: String, reason: String, decided_by: String },
    SuspendedNeedsAuthority { reason: String, invalid_choice: Option<String> },
    Forwarded { to_agent_uuid: String, new_key: String, reason: String },
    RoutedToGroup { group_uuid: String, reason: String },
}

#[derive(Serialize, Deserialize, JsonSchema, Clone, Debug, PartialEq, Eq)]
pub struct DecisionRecord {
    pub key: DecisionKey,
    pub node_uuid: String,
    pub stage: DecisionStage,
    pub decision_owner: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub group_uuid: Option<String>,
    pub claim_state: DecisionClaimState,
    pub options: Vec<DecisionOption>,
    pub state: DecisionState,
    pub revision: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub parent_decision_key: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum DecisionOutcome {
    Committed { key: DecisionKey, choice: String, reason: String },
    RoutingRequired { parent_key: DecisionKey, routing_decision: DecisionRecord },
    SuspendedNeedsAuthority { key: DecisionKey, node_state: NodeState, invalid_choice: Option<String>, reason: String },
}

fn require_reason(reason: &str) -> Result<String, RpcError> {
    let trimmed = reason.trim();
    if trimmed.is_empty() {
        return Err(RpcError::new(
            KIND_REASON_REQUIRED,
            "every decision submission or forward requires a non-empty --reason",
            "provide a brief audit reason with --reason",
        ));
    }
    Ok(trimmed.to_string())
}

impl CoreStore {
    fn next_decision_key(&mut self, owner_agent_uuid: &str) -> DecisionKey {
        let entry = self.state.decision_seq.entry(owner_agent_uuid.to_string()).or_insert(0);
        *entry = entry.saturating_add(1);
        DecisionKey { owner_agent_uuid: owner_agent_uuid.to_string(), seq: *entry }
    }

    fn active_group_contains(&self, group_uuid: Option<&str>, agent_uuid: &str) -> Option<String> {
        let gid = group_uuid?;
        let group = self.state.groups.get(gid)?;
        (group.state == GroupState::Active && group.member_agent_uuids.contains(agent_uuid)).then(|| gid.to_string())
    }

    /// Opens an initial Decision with business options plus the single built-in
    /// `unknown` escape option (no pre-printed forward/Group footer hints).
    pub fn open_decision(
        &mut self,
        owner_agent_uuid: &str,
        node_uuid: &str,
        group_uuid: Option<String>,
        business_options: Vec<DecisionOption>,
    ) -> Result<DecisionRecord, RpcError> {
        if !self.state.agents.contains_key(owner_agent_uuid) {
            return Err(not_found("agent", owner_agent_uuid));
        }
        if !self.state.nodes.contains_key(node_uuid) {
            return Err(not_found("node", node_uuid));
        }
        let mut seen = BTreeSet::new();
        let mut options = Vec::with_capacity(business_options.len() + 1);
        for opt in business_options {
            validate_option_slug(&opt.option_id)?;
            if matches!(
                opt.option_id.as_str(),
                OPTION_UNKNOWN | OPTION_FORWARD_PARENT | OPTION_POST_GROUP | OPTION_NEEDS_AUTHORITY
            ) {
                return Err(RpcError::invalid_params(format!(
                    "option_id {:?} is reserved for progressive routing",
                    opt.option_id
                )));
            }
            if !seen.insert(opt.option_id.clone()) {
                return Err(RpcError::invalid_params(format!("duplicate option_id {:?}", opt.option_id)));
            }
            options.push(opt);
        }
        options.push(DecisionOption {
            option_id: OPTION_UNKNOWN.to_string(),
            meaning: "cannot decide; reveal currently available routing exits".to_string(),
        });
        let key = self.next_decision_key(owner_agent_uuid);
        let record = DecisionRecord {
            key: key.clone(),
            node_uuid: node_uuid.to_string(),
            stage: DecisionStage::Initial,
            decision_owner: owner_agent_uuid.to_string(),
            group_uuid,
            claim_state: DecisionClaimState::Owned,
            options,
            state: DecisionState::Open,
            revision: 0,
            parent_decision_key: None,
        };
        self.state.decisions.insert(key.storage_key(), record.clone());
        Ok(record)
    }

    pub fn submit_decision(
        &mut self,
        storage_key: &str,
        actor_agent_uuid: &str,
        choice: &str,
        reason: &str,
    ) -> Result<DecisionOutcome, RpcError> {
        let reason = require_reason(reason)?;
        let mut rec = self.state.decisions.get(storage_key).ok_or_else(|| not_found("decision", storage_key))?.clone();
        if rec.state != DecisionState::Open {
            return Err(RpcError::new(
                KIND_INVALID_TRANSITION,
                format!("decision {} is no longer Open", rec.key.short_id()),
                "inspect the decision record before submitting",
            ));
        }
        if matches!(rec.claim_state, DecisionClaimState::Unclaimed) {
            return Err(RpcError::new(
                KIND_DECISION_CLAIM_CONFLICT,
                format!("group decision {} must be claimed before answering", rec.key.short_id()),
                "claim the decision via single-winner CAS first",
            ));
        }
        if rec.decision_owner != actor_agent_uuid {
            return Err(RpcError::new(
                KIND_INVALID_TRANSITION,
                format!(
                    "agent {actor_agent_uuid} does not own decision {} (owner is {})",
                    rec.key.short_id(),
                    rec.decision_owner
                ),
                "submit from decision_owner or forward/claim explicitly",
            ));
        }

        let is_legal = rec.options.iter().any(|o| o.option_id == choice);
        if !is_legal {
            let invalid = Some(choice.to_string());
            let node_state = self.suspend_node_needs_authority(&rec.node_uuid, &rec.decision_owner, &reason)?;
            rec.state =
                DecisionState::SuspendedNeedsAuthority { reason: reason.clone(), invalid_choice: invalid.clone() };
            rec.revision = rec.revision.saturating_add(1);
            self.state.decisions.insert(storage_key.to_string(), rec.clone());
            return Ok(DecisionOutcome::SuspendedNeedsAuthority {
                key: rec.key,
                node_state,
                invalid_choice: invalid,
                reason,
            });
        }

        if rec.stage == DecisionStage::Initial && choice == OPTION_UNKNOWN {
            rec.state = DecisionState::Decided {
                choice: OPTION_UNKNOWN.to_string(),
                reason,
                decided_by: actor_agent_uuid.to_string(),
            };
            rec.revision = rec.revision.saturating_add(1);
            let parent_key = rec.key.clone();
            let routing_options = self.build_routing_options(&rec);
            let routing_key = self.next_decision_key(&rec.decision_owner);
            let routing_decision = DecisionRecord {
                key: routing_key.clone(),
                node_uuid: rec.node_uuid.clone(),
                stage: DecisionStage::Routing,
                decision_owner: rec.decision_owner.clone(),
                group_uuid: rec.group_uuid.clone(),
                claim_state: DecisionClaimState::Owned,
                options: routing_options,
                state: DecisionState::Open,
                revision: 0,
                parent_decision_key: Some(parent_key.storage_key()),
            };
            self.state.decisions.insert(storage_key.to_string(), rec);
            self.state.decisions.insert(routing_key.storage_key(), routing_decision.clone());
            return Ok(DecisionOutcome::RoutingRequired { parent_key, routing_decision });
        }

        if rec.stage == DecisionStage::Routing && choice == OPTION_NEEDS_AUTHORITY {
            let node_state = self.suspend_node_needs_authority(&rec.node_uuid, &rec.decision_owner, &reason)?;
            rec.state = DecisionState::SuspendedNeedsAuthority { reason: reason.clone(), invalid_choice: None };
            rec.revision = rec.revision.saturating_add(1);
            self.state.decisions.insert(storage_key.to_string(), rec.clone());
            return Ok(DecisionOutcome::SuspendedNeedsAuthority {
                key: rec.key,
                node_state,
                invalid_choice: None,
                reason,
            });
        }

        rec.state = DecisionState::Decided {
            choice: choice.to_string(),
            reason: reason.clone(),
            decided_by: actor_agent_uuid.to_string(),
        };
        rec.revision = rec.revision.saturating_add(1);
        let key = rec.key.clone();
        self.state.decisions.insert(storage_key.to_string(), rec);
        Ok(DecisionOutcome::Committed { key, choice: choice.to_string(), reason })
    }

    fn build_routing_options(&self, rec: &DecisionRecord) -> Vec<DecisionOption> {
        let mut options = Vec::new();
        if self.state.agents.get(&rec.decision_owner).and_then(|a| a.parent_agent_uuid.as_deref()).is_some() {
            options.push(DecisionOption {
                option_id: OPTION_FORWARD_PARENT.to_string(),
                meaning: "transfer decision ownership to parent_agent_uuid".to_string(),
            });
        }
        if self.active_group_contains(rec.group_uuid.as_deref(), &rec.decision_owner).is_some() {
            options.push(DecisionOption {
                option_id: OPTION_POST_GROUP.to_string(),
                meaning: "post decision into Active Group for single-winner CAS claim".to_string(),
            });
        }
        options.push(DecisionOption {
            option_id: OPTION_NEEDS_AUTHORITY.to_string(),
            meaning: "suspend node as Waiting(needs_authority) for authorized principal".to_string(),
        });
        options
    }

    fn suspend_node_needs_authority(
        &mut self,
        node_uuid: &str,
        owner_agent_uuid: &str,
        reason: &str,
    ) -> Result<NodeState, RpcError> {
        let node = self.state.nodes.get_mut(node_uuid).ok_or_else(|| not_found("node", node_uuid))?;
        if node.state == NodeState::Active {
            let wait_owner = self
                .state
                .agents
                .get(owner_agent_uuid)
                .and_then(|a| a.parent_agent_uuid.clone())
                .unwrap_or_else(|| owner_agent_uuid.to_string());
            let _ = apply_node_event(
                node,
                NodeEvent::Block,
                &NodeTransitionContext {
                    wait_info: Some(NodeWaitInfo {
                        wait_reason: format!("needs_authority: {reason}"),
                        wait_owner,
                        release_event: "signal_ready".to_string(),
                        return_point: "decide".to_string(),
                    }),
                    ..Default::default()
                },
            )?;
        }
        Ok(node.state)
    }

    /// Atomically transfers ownership to `parent_agent_uuid`, a designated
    /// authorized member of the same Active Group, or `Group.owner_agent_uuid`.
    pub fn forward_decision(
        &mut self,
        storage_key: &str,
        actor_agent_uuid: &str,
        target_agent_uuid: &str,
        reason: &str,
    ) -> Result<DecisionRecord, RpcError> {
        let reason = require_reason(reason)?;
        let mut rec = self.state.decisions.get(storage_key).ok_or_else(|| not_found("decision", storage_key))?.clone();
        if rec.state != DecisionState::Open || rec.decision_owner != actor_agent_uuid {
            return Err(RpcError::new(
                KIND_INVALID_TRANSITION,
                format!("only the current owner of open decision {} may forward it", rec.key.short_id()),
                "reload decision state and retry from decision_owner",
            ));
        }
        let actor_parent = self.state.agents.get(actor_agent_uuid).and_then(|a| a.parent_agent_uuid.as_deref());
        let in_same_group = rec.group_uuid.as_deref().and_then(|gid| self.state.groups.get(gid)).is_some_and(|g| {
            g.state == GroupState::Active
                && (g.member_agent_uuids.contains(target_agent_uuid) || g.owner_agent_uuid == target_agent_uuid)
        });
        if actor_parent != Some(target_agent_uuid) && !in_same_group {
            return Err(RpcError::new(
                KIND_INVALID_TRANSITION,
                format!("cannot forward decision {} to unrelated agent {target_agent_uuid}", rec.key.short_id()),
                "forward only to parent_agent_uuid, a same-Group member, or Group.owner_agent_uuid",
            ));
        }
        if !self.state.agents.contains_key(target_agent_uuid) {
            return Err(not_found("agent", target_agent_uuid));
        }
        if let Some(node) = self.state.nodes.get(&rec.node_uuid)
            && node.state == NodeState::Verifying
            && node.code_writers.contains(target_agent_uuid)
        {
            return Err(RpcError::new(
                KIND_SELF_VERIFICATION_DENIED,
                format!("cannot forward Verifying decision {} to code writer {target_agent_uuid}", rec.key.short_id()),
                "forward verification decisions only to an independent principal",
            ));
        }
        let new_key = self.next_decision_key(target_agent_uuid);
        let forwarded = DecisionRecord {
            key: new_key.clone(),
            node_uuid: rec.node_uuid.clone(),
            stage: rec.stage,
            decision_owner: target_agent_uuid.to_string(),
            group_uuid: rec.group_uuid.clone(),
            claim_state: DecisionClaimState::Owned,
            options: rec.options.clone(),
            state: DecisionState::Open,
            revision: 0,
            parent_decision_key: Some(rec.key.storage_key()),
        };
        rec.state = DecisionState::Forwarded {
            to_agent_uuid: target_agent_uuid.to_string(),
            new_key: new_key.storage_key(),
            reason,
        };
        rec.revision = rec.revision.saturating_add(1);
        self.state.decisions.insert(storage_key.to_string(), rec);
        self.state.decisions.insert(new_key.storage_key(), forwarded.clone());
        Ok(forwarded)
    }

    /// Places an open decision into an Active Group as `Unclaimed` for single-winner CAS claim.
    pub fn post_decision_to_group(
        &mut self,
        storage_key: &str,
        actor_agent_uuid: &str,
        group_uuid: &str,
        reason: &str,
    ) -> Result<DecisionRecord, RpcError> {
        let reason = require_reason(reason)?;
        let mut rec = self.state.decisions.get(storage_key).ok_or_else(|| not_found("decision", storage_key))?.clone();
        if rec.state != DecisionState::Open || rec.decision_owner != actor_agent_uuid {
            return Err(RpcError::new(
                KIND_INVALID_TRANSITION,
                format!("only the owner of open decision {} may post it to a Group", rec.key.short_id()),
                "submit from decision_owner",
            ));
        }
        if self.active_group_contains(Some(group_uuid), actor_agent_uuid).is_none() {
            return Err(RpcError::new(
                KIND_INVALID_TRANSITION,
                format!("agent {actor_agent_uuid} is not in Active group {group_uuid}"),
                "post only to an Active Group containing the caller",
            ));
        }
        let posted_key = self.next_decision_key(group_uuid);
        let posted = DecisionRecord {
            key: posted_key.clone(),
            node_uuid: rec.node_uuid.clone(),
            stage: DecisionStage::Initial,
            decision_owner: group_uuid.to_string(),
            group_uuid: Some(group_uuid.to_string()),
            claim_state: DecisionClaimState::Unclaimed,
            options: rec.options.clone(),
            state: DecisionState::Open,
            revision: 0,
            parent_decision_key: Some(rec.key.storage_key()),
        };
        rec.state = DecisionState::RoutedToGroup { group_uuid: group_uuid.to_string(), reason };
        rec.revision = rec.revision.saturating_add(1);
        self.state.decisions.insert(storage_key.to_string(), rec);
        self.state.decisions.insert(posted_key.storage_key(), posted.clone());
        Ok(posted)
    }

    /// Atomic single-winner CAS claim (`Unclaimed -> Claimed(winner)`).
    pub fn claim_group_decision(
        &mut self,
        storage_key: &str,
        claimant_agent_uuid: &str,
        expected_revision: u64,
    ) -> Result<DecisionRecord, RpcError> {
        let mut rec = self.state.decisions.get(storage_key).ok_or_else(|| not_found("decision", storage_key))?.clone();
        if rec.revision != expected_revision {
            return Err(revision_conflict("decision", storage_key, expected_revision, rec.revision));
        }
        if rec.state != DecisionState::Open || !matches!(rec.claim_state, DecisionClaimState::Unclaimed) {
            return Err(RpcError::new(
                KIND_DECISION_CLAIM_CONFLICT,
                format!("decision {} is already claimed or closed", rec.key.short_id()),
                "do not re-claim or answer a locked Group decision",
            ));
        }
        if self.active_group_contains(rec.group_uuid.as_deref(), claimant_agent_uuid).is_none() {
            return Err(RpcError::new(
                KIND_INVALID_TRANSITION,
                format!("agent {claimant_agent_uuid} is not a member of the decision's Active Group"),
                "only authorized Group members may claim Group decisions",
            ));
        }
        if let Some(node) = self.state.nodes.get(&rec.node_uuid)
            && node.state == NodeState::Verifying
            && node.code_writers.contains(claimant_agent_uuid)
        {
            return Err(RpcError::new(
                KIND_SELF_VERIFICATION_DENIED,
                format!("code writer {claimant_agent_uuid} cannot claim Verifying decision {}", rec.key.short_id()),
                "leave verification decisions to an independent member",
            ));
        }
        rec.claim_state = DecisionClaimState::Claimed { winner_agent_uuid: claimant_agent_uuid.to_string() };
        rec.decision_owner = claimant_agent_uuid.to_string();
        rec.revision = rec.revision.saturating_add(1);
        self.state.decisions.insert(storage_key.to_string(), rec.clone());
        Ok(rec)
    }
}
