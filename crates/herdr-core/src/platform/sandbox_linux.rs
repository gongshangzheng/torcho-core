//! Linux phase-2 sandbox backend stub (`bwrap + seccomp` / optional `landlock`).
//! Explicitly fails closed with `sandbox_unsupported_platform` in phase 1.

use super::WrappedCommand;
use crate::orchestration::sandbox::{SandboxPlan, sandbox_unsupported_platform};
use crate::rpc::RpcError;
use std::path::Path;

pub fn wrap(_plan: &SandboxPlan, _argv: &[String], _sandbox_bin: Option<&Path>) -> Result<WrappedCommand, RpcError> {
    Err(sandbox_unsupported_platform(
        "Linux OS process sandbox backend (bwrap + seccomp) is planned for phase 2 and unavailable in phase 1",
    ))
}
