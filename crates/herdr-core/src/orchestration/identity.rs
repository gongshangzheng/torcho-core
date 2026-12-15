use crate::rpc::RpcError;
use std::io;
use std::path::Path;

pub const COORDINATOR_TOKEN: &str = "TORCHO_COORDINATOR_TOKEN";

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

pub fn digest_eq(a: &str, b: &str) -> bool {
    let (a, b) = (a.as_bytes(), b.as_bytes());
    if a.len() != b.len() {
        return false;
    }
    let diff = a.iter().zip(b.iter()).fold(0u8, |acc, (&x, &y)| acc | (x ^ y));
    std::hint::black_box(diff) == 0
}

pub fn coordinator_digest_from_env_and_file(path: &Path) -> Result<Option<String>, RpcError> {
    if let Ok(value) = std::env::var(COORDINATOR_TOKEN) {
        return digest(value.trim()).map(Some);
    }
    coordinator_token_from_file(path).map(|token| digest(&token)).transpose()
}

pub fn coordinator_token_from_file(path: &Path) -> Option<String> {
    let rejected = |reason: &str| {
        crate::platform::coordinator_token_rejected(path, reason);
        None
    };
    let meta = match std::fs::symlink_metadata(path) {
        Ok(meta) => meta,
        Err(e) if e.kind() == io::ErrorKind::NotFound => return None,
        Err(_) => return rejected("read"),
    };
    if meta.len() > 128 {
        return rejected("size");
    }
    if !crate::platform::coordinator_token_file_approved(path) {
        return rejected("permission");
    }
    let bytes = match std::fs::read(path) {
        Ok(bytes) => bytes,
        Err(_) => return rejected("read"),
    };
    if bytes.len() > 128 {
        return rejected("size");
    }
    let body = bytes.strip_suffix(b"\r\n").or_else(|| bytes.strip_suffix(b"\n")).unwrap_or(&bytes);
    if body.len() != 64 || !body.iter().all(|b| b.is_ascii_hexdigit()) {
        return rejected("format");
    }
    String::from_utf8(body.to_vec()).ok()
}

pub fn coordinator(core: &crate::runtime::Core, token: Option<&str>) -> bool {
    let Some(expected) = core.coordinator_digest.as_deref() else { return false };
    token.and_then(|value| digest(value).ok()).is_some_and(|value| digest_eq(&value, expected))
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
        && token.and_then(|value| digest(value).ok()).is_some_and(|value| digest_eq(&value, &lease.capability_digest))
}

#[cfg(test)]
mod tests {
    use super::digest_eq;

    #[test]
    fn digest_eq_matches_only_equal_byte_sequences() {
        let a = "0123456789abcdef".repeat(4);
        assert!(digest_eq(&a, &a.clone()));
        let mut first_diff = a.clone();
        first_diff.replace_range(0..1, "f");
        assert!(!digest_eq(&a, &first_diff));
        let mut mid_diff = a.clone();
        mid_diff.replace_range(31..32, "0");
        assert!(!digest_eq(&a, &mid_diff));
        let mut last_diff = a.clone();
        last_diff.replace_range(63..64, "e");
        assert!(!digest_eq(&a, &last_diff));
        assert!(!digest_eq(&a, &a[..63]));
        assert!(digest_eq("", ""));
        assert!(!digest_eq("", "0"));
    }
}
