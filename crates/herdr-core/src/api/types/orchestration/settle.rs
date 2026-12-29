use super::{RunView, one_attempt};
use crate::orchestration::core_sm::{AgentRow, NodeRow};
use crate::orchestration::run::{AttemptAcceptance, SettlementRecord};
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

#[derive(clap::Args, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct RunAcceptParams {
    #[serde(alias = "run_id")]
    pub run_uuid: String,
    #[arg(long, default_value_t = 1)]
    #[serde(default = "one_attempt")]
    pub attempt: u32,
    #[arg(long)]
    pub run_revision: u64,
    #[arg(long)]
    pub node_revision: u64,
    #[arg(long)]
    pub agent_revision: u64,
    #[arg(skip)]
    pub coordinator_token: Option<String>,
    #[arg(skip)]
    pub run_capability: Option<String>,
    #[arg(skip)]
    pub run_generation: Option<u64>,
}

#[derive(clap::Args, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct RunSettleParams {
    #[serde(alias = "run_id")]
    pub run_uuid: String,
    #[arg(long, default_value_t = 1)]
    #[serde(default = "one_attempt")]
    pub attempt: u32,
    #[arg(long)]
    pub run_revision: u64,
    #[arg(long)]
    pub node_revision: u64,
    #[arg(long)]
    pub agent_revision: u64,
    #[arg(long)]
    pub acceptance_id: String,
    #[arg(skip)]
    #[serde(default)]
    pub coordinator_token: Option<String>,
}

#[derive(Serialize, JsonSchema, Debug)]
pub struct RunAcceptResult {
    pub run: RunView,
    pub run_revision: u64,
    pub node: NodeRow,
    pub agent: AgentRow,
    pub acceptance: Option<AttemptAcceptance>,
    pub settlement: Option<SettlementRecord>,
    pub audit_event_id: String,
}

#[derive(Serialize, JsonSchema, Debug)]
pub struct RunSettleResult {
    pub run: RunView,
    pub run_revision: u64,
    pub node: NodeRow,
    pub agent: AgentRow,
    pub acceptance: Option<AttemptAcceptance>,
    pub settlement: Option<SettlementRecord>,
    pub audit_event_id: String,
}
