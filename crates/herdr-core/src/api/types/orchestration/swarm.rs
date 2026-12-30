use super::*;

fn swarm_default_driver() -> String {
    crate::orchestration::swarm::DEFAULT_DRIVER.to_string()
}

#[derive(clap::Args, Serialize, Deserialize, JsonSchema)]
pub struct SwarmJoinParams {
    /// Board id: a plain name [A-Za-z0-9][A-Za-z0-9._-]*.
    pub board_id: String,
    /// Short responsibility name (1-24 lowercase ASCII, excluding `all`).
    #[arg(long)]
    pub name: String,
    /// Member driver; torcho core uses its own terminal transport.
    #[arg(long, default_value = "torcho")]
    #[serde(default = "swarm_default_driver")]
    pub driver: String,
    /// working, waiting, or stopped; killed cannot be joined.
    #[arg(long)]
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub state: Option<String>,
    /// Optional role word recorded on the member.
    #[arg(long)]
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub role: Option<String>,
    /// Terminal address that receives directed wakeups.
    #[arg(long)]
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub terminal: Option<String>,
    /// Optional worktree context recorded on the member.
    #[arg(long)]
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub worktree: Option<String>,
    /// Refused on join: group.create is the only Board creation entry point.
    #[arg(long = "owner-agent-uuid")]
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub owner_agent_uuid: Option<String>,
    /// Refused on join: group.create is the only Board creation entry point.
    #[arg(long)]
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub title: Option<String>,
    /// Refused on join: group.create is the only Board creation entry point.
    #[arg(long)]
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
    #[arg(skip)]
    pub coordinator_token: Option<String>,
    #[arg(skip)]
    pub caller: Option<String>,
    #[arg(skip)]
    pub run_capability: Option<String>,
    #[arg(skip)]
    pub run_generation: Option<u64>,
}

#[derive(Serialize, JsonSchema)]
pub struct SwarmMemberResult {
    pub board_id: String,
    pub member: crate::orchestration::swarm::Member,
}

#[derive(clap::Args, Serialize, Deserialize, JsonSchema)]
pub struct SwarmRosterParams {
    /// Board id to read.
    pub board_id: String,
    /// Also observe each member's terminal liveness; never rewrites the roster.
    #[arg(long)]
    #[serde(default)]
    pub probe: bool,
    #[arg(skip)]
    pub coordinator_token: Option<String>,
    #[arg(skip)]
    pub caller: Option<String>,
    #[arg(skip)]
    pub run_capability: Option<String>,
    #[arg(skip)]
    pub run_generation: Option<u64>,
}

#[derive(Serialize, JsonSchema)]
pub struct SwarmProbeView {
    pub member: String,
    pub terminal: String,
    pub status: crate::orchestration::swarm::ObservedStatus,
    pub declared_state: crate::orchestration::swarm::MemberState,
}

#[derive(Serialize, JsonSchema)]
pub struct SwarmRosterResult {
    pub board_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub updated_ms: Option<u64>,
    pub members: Vec<crate::orchestration::swarm::Member>,
    pub probed: Vec<SwarmProbeView>,
}

#[derive(clap::Args, Serialize, Deserialize, JsonSchema)]
pub struct SwarmStateParams {
    /// Board id.
    pub board_id: String,
    /// Member name.
    pub name: String,
    /// working, waiting, stopped, or killed; killed is terminal.
    pub state: String,
    #[arg(skip)]
    pub coordinator_token: Option<String>,
    #[arg(skip)]
    pub caller: Option<String>,
    #[arg(skip)]
    pub run_capability: Option<String>,
    #[arg(skip)]
    pub run_generation: Option<u64>,
}

#[derive(clap::Args, Serialize, Deserialize, JsonSchema)]
pub struct SwarmPostParams {
    /// Board id.
    pub board_id: String,
    /// Message body; its @name and @all tokens direct wakeups.
    #[arg(long, conflicts_with = "file")]
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub body: Option<String>,
    /// Read the message body from a file instead of --body.
    #[arg(long, value_name = "PATH", conflicts_with = "body")]
    #[serde(skip)]
    #[schemars(skip)]
    pub file: Option<String>,
    /// Authoring member name.
    #[arg(long)]
    pub author: String,
    /// claim, report, steer, drift, or note (default note).
    #[arg(long)]
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub kind: Option<String>,
    /// Worktree recorded on the message.
    #[arg(long)]
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub worktree: Option<String>,
    /// Persist the message without waking its mention targets.
    #[arg(long)]
    #[serde(default)]
    pub no_wake: bool,
    #[arg(skip)]
    pub coordinator_token: Option<String>,
    #[arg(skip)]
    pub caller: Option<String>,
    #[arg(skip)]
    pub run_capability: Option<String>,
    #[arg(skip)]
    pub run_generation: Option<u64>,
}

#[derive(Serialize, Deserialize, Clone, Copy, Debug, PartialEq, Eq, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum SwarmDeliveryStatus {
    Delivered,
    Undelivered,
}

#[derive(Serialize, Deserialize, Clone, Copy, Debug, PartialEq, Eq, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum SwarmDeliveryReason {
    Delivered,
    MemberNotFound,
    MemberStopped,
    MemberKilled,
    NoTerminal,
    TerminalNotFound,
    TerminalStopped,
    SendUnacknowledged,
    SendFailed,
}

#[derive(Serialize, Deserialize, Clone, Debug, PartialEq, JsonSchema)]
pub struct SwarmDelivery {
    pub member: String,
    pub status: SwarmDeliveryStatus,
    pub reason: SwarmDeliveryReason,
    pub explicit: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub terminal: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub notice: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub detail: Option<String>,
}

#[derive(Serialize, JsonSchema)]
pub struct SwarmWakeResult {
    pub board_id: String,
    pub persisted: bool,
    pub appended: bool,
    pub broadcast: bool,
    pub message: crate::orchestration::swarm::Message,
    pub targets: Vec<String>,
    pub deliveries: Vec<SwarmDelivery>,
    pub needs_authority: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub authority_domain: Option<crate::orchestration::run::authority::AuthorityDomain>,
    pub warnings: Vec<String>,
}

#[derive(clap::Args, Serialize, Deserialize, JsonSchema)]
pub struct SwarmWaitParams {
    /// Board id.
    pub board_id: String,
    /// Registered member name to wait as.
    #[arg(long)]
    pub member: String,
    /// Return messages with seq greater than this cursor.
    #[arg(long, default_value_t = 0)]
    #[serde(default)]
    pub since: u64,
    /// Only messages naming @member or @all (the default).
    #[arg(long, conflicts_with = "all_messages")]
    #[serde(skip)]
    #[schemars(skip)]
    pub mentions_only: bool,
    /// Wake on every non-self message after --since, not only mentions.
    #[arg(long)]
    #[serde(default)]
    pub all_messages: bool,
    /// Seconds before the wait checks in; omitted waits until a match.
    #[arg(long, value_parser = cli_seconds)]
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub timeout: Option<f64>,
    /// Explicit audited grant allowing reads at or before the member's `joined_seq`.
    #[arg(skip)]
    #[serde(default)]
    pub historical_read_grant: bool,
    #[arg(skip)]
    pub coordinator_token: Option<String>,
    #[arg(skip)]
    pub caller: Option<String>,
    #[arg(skip)]
    pub run_capability: Option<String>,
    #[arg(skip)]
    pub run_generation: Option<u64>,
}

#[derive(Serialize, JsonSchema)]
pub struct SwarmWaitResult {
    pub board_id: String,
    pub member: String,
    pub since: u64,
    pub mentions_only: bool,
    pub timed_out: bool,
    pub aborted: bool,
    pub matched_seqs: Vec<u64>,
    pub last_seq: u64,
    pub member_state: crate::orchestration::swarm::MemberState,
    pub messages: Vec<crate::orchestration::swarm::Message>,
}

#[derive(clap::Args, Serialize, Deserialize, JsonSchema)]
pub struct SwarmMonitorParams {
    /// Board id.
    pub board_id: String,
    /// Idle threshold in seconds (default 300).
    #[arg(long, value_parser = cli_seconds)]
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub idle_seconds: Option<f64>,
    /// Correct declared liveness with the core's terminal registry (read-only).
    #[arg(long)]
    #[serde(default)]
    pub probe: bool,
    /// Opt in to one reminder appended for at most one suggested target.
    #[arg(long)]
    #[serde(default)]
    pub wake: bool,
    /// Worktree recorded on the reminder when --wake appends one.
    #[arg(long)]
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub worktree: Option<String>,
    /// Opt in to coordinator-gated pending-post revive for stopped workers.
    #[arg(long)]
    #[serde(default)]
    pub revive: bool,
    /// Opt in to coordinator-gated turn-end nudges.
    #[arg(long)]
    #[serde(default)]
    pub nudge: bool,
    /// Opt in to persistent stall-monitor cadence updates.
    #[arg(long)]
    #[serde(default)]
    pub cadence: bool,
    /// Quiet interval in milliseconds for cadence alerts (default 180000).
    #[arg(long)]
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub quiet_ms: Option<u64>,
    /// Repeat interval in milliseconds for cadence alerts (default 600000).
    #[arg(long)]
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub repeat_ms: Option<u64>,
    /// Maximum cadence alerts before suppression (default 3).
    #[arg(long)]
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_alerts: Option<u32>,
    #[arg(skip)]
    pub coordinator_token: Option<String>,
    #[arg(skip)]
    pub caller: Option<String>,
    #[arg(skip)]
    pub run_capability: Option<String>,
    #[arg(skip)]
    pub run_generation: Option<u64>,
}

#[derive(Serialize, JsonSchema)]
pub struct SwarmMonitorNudge {
    pub message: crate::orchestration::swarm::Message,
    pub target: String,
    pub anchor_seq: u64,
    pub persisted: bool,
    pub needs_authority: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub authority_domain: Option<crate::orchestration::run::authority::AuthorityDomain>,
    pub deliveries: Vec<SwarmDelivery>,
}

#[derive(Serialize, JsonSchema)]
pub struct SwarmMonitorResult {
    #[serde(flatten)]
    pub report: crate::orchestration::swarm::MonitorFacts,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub nudge: Option<SwarmMonitorNudge>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub revives: Vec<SwarmMonitorRevive>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub turn_nudges: Vec<SwarmMonitorTurnNudge>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cadence: Option<crate::orchestration::swarm::MonitorCadence>,
}

#[derive(Serialize, JsonSchema)]
pub struct SwarmMonitorRevive {
    pub member: String,
    pub unread_seqs: Vec<u64>,
    pub wake_seq: u64,
    pub state_after: crate::orchestration::swarm::MemberState,
    pub deliveries: Vec<SwarmDelivery>,
}

#[derive(Serialize, JsonSchema)]
pub struct SwarmMonitorTurnNudge {
    pub member: String,
    pub wake_seq: u64,
    pub deliveries: Vec<SwarmDelivery>,
}
