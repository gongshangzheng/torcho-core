//! Windows phase-1 sandbox backend stub.
//! Explicitly fails closed with `sandbox_unsupported_platform` when requested.

use super::WrappedCommand;
use crate::orchestration::sandbox::{SandboxPlan, sandbox_unsupported_platform};
use crate::rpc::RpcError;
use std::path::Path;

pub fn wrap(_plan: &SandboxPlan, _argv: &[String], _sandbox_bin: Option<&Path>) -> Result<WrappedCommand, RpcError> {
    Err(sandbox_unsupported_platform(
        "Windows OS process sandbox is unsupported in phase 1; use WSL2 or a remote Linux machine",
    ))
}
