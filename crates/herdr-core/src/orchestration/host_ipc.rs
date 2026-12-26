use schemars::JsonSchema;
use serde::{Deserialize, Deserializer, Serialize};
use std::collections::BTreeMap;

fn nonblank<'de, D: Deserializer<'de>>(deserializer: D) -> Result<String, D::Error> {
    let value = String::deserialize(deserializer)?;
    if value.trim().is_empty() {
        return Err(serde::de::Error::custom("value must not be blank"));
    }
    Ok(value)
}

fn version_one<'de, D: Deserializer<'de>>(deserializer: D) -> Result<u32, D::Error> {
    match u32::deserialize(deserializer)? {
        1 => Ok(1),
        _ => Err(serde::de::Error::custom("unsupported host endpoint version")),
    }
}

#[derive(Serialize, Deserialize, JsonSchema, Clone, Debug, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct TerminalTarget {
    #[serde(deserialize_with = "nonblank")]
    #[schemars(regex(pattern = r"\S"))]
    pub terminal: String,
}

#[derive(Serialize, Deserialize, JsonSchema, Clone, Debug, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct AgentTarget {
    #[serde(deserialize_with = "nonblank")]
    #[schemars(regex(pattern = r"\S"))]
    pub agent: String,
}

#[derive(Serialize, Deserialize, JsonSchema, Clone, Debug, PartialEq, Eq)]
#[serde(untagged)]
pub enum Target {
    Terminal(TerminalTarget),
    Agent(AgentTarget),
}

#[derive(Serialize, Deserialize, JsonSchema, Clone, Debug, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct RoleSwitchRequest {
    pub target: Target,
    #[serde(deserialize_with = "nonblank")]
    #[schemars(regex(pattern = r"\S"))]
    pub role_name: String,
}

#[derive(Serialize, Deserialize, JsonSchema, Clone, Debug, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct RoleSwitchReceipt {
    #[serde(deserialize_with = "nonblank")]
    #[schemars(regex(pattern = r"\S"))]
    pub role_name: String,
    #[serde(deserialize_with = "nonblank")]
    #[schemars(regex(pattern = r"\S"))]
    pub work_role: String,
    #[serde(deserialize_with = "nonblank")]
    #[schemars(regex(pattern = r"\S"))]
    pub new_grant_id: String,
    pub notification_delivered: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub notification_error: Option<String>,
    pub labels: BTreeMap<String, String>,
}

#[derive(Serialize, Deserialize, JsonSchema, Clone, Debug, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct HostError {
    #[serde(deserialize_with = "nonblank")]
    #[schemars(regex(pattern = r"\S"))]
    pub kind: String,
    pub message: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub hint: Option<String>,
}

impl HostError {
    pub(crate) fn new(kind: &str, message: &str) -> Self {
        Self { kind: kind.into(), message: message.into(), hint: None }
    }

    pub(crate) fn identity_unconfigured() -> Self {
        Self::new("host_identity_unconfigured", "This core has no configured Torcho.app signing identity")
    }
}

#[derive(Serialize, Deserialize, JsonSchema, Clone, Debug, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum Transport {
    UnixSocket,
    WindowsNamedPipe,
}

#[derive(Serialize, Deserialize, JsonSchema, Clone, Debug, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct HostEndpoint {
    #[serde(deserialize_with = "version_one")]
    #[schemars(range(min = 1, max = 1))]
    pub version: u32,
    pub transport: Transport,
    #[serde(deserialize_with = "nonblank")]
    #[schemars(regex(pattern = r"\S"))]
    pub address: String,
}

#[derive(Serialize, Deserialize, JsonSchema, Clone, Debug, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct HostContract {
    pub endpoint: HostEndpoint,
    pub role_switch_request: RoleSwitchRequest,
    pub role_switch_receipt: RoleSwitchReceipt,
    pub error: HostError,
}
