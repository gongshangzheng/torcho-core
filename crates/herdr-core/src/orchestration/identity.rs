use crate::rpc::RpcError;

pub const COORDINATOR_TOKEN: &str = "HC_ORCH_COORDINATOR_TOKEN";

pub fn digest(token: &str) -> Result<String, RpcError> {
    if token.len() != 64 || !token.bytes().all(|b| b.is_ascii_hexdigit()) {
        return Err(RpcError::new(
            "invalid_capability_digest",
            "a capability token requires 64 hexadecimal characters",
            "use the capability supplied at admission or configured at daemon startup",
        ));
    }
    let bytes: Vec<u8> =
        (0..64).step_by(2).map(|i| u8::from_str_radix(&token[i..i + 2], 16).expect("validated hex")).collect();
    Ok(crate::orchestration::leases::hex_digest(&bytes))
}

pub fn coordinator(core: &crate::runtime::Core, token: Option<&str>) -> bool {
    token
        .and_then(|value| digest(value).ok())
        .as_ref()
        .is_some_and(|value| Some(value) == core.coordinator_digest.as_ref())
}

pub fn owns(
    leases: &crate::orchestration::leases::Table,
    run: &crate::orchestration::run::Run,
    token: Option<&str>,
    generation: Option<u64>,
) -> bool {
    let Some(lease) = run.lease_id.as_ref().and_then(|id| leases.leases.get(id)) else { return false };
    generation == Some(lease.generation)
        && run.workspace_id.as_deref() == Some(lease.workspace_id.as_str())
        && run.terminal.as_deref() == Some(lease.terminal.as_str())
        && token.and_then(|value| digest(value).ok()).as_deref() == Some(lease.capability_digest.as_str())
}
