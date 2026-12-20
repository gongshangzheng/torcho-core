use crate::rpc::RpcError;
use sha2::{Digest, Sha256};
use std::path::Path;

pub const COORDINATOR_TOKEN: &str = "TORCHO_COORDINATOR_TOKEN";
pub const TOKEN_BYTES: usize = 32;

pub fn mint_capability() -> (Vec<u8>, String) {
    let mut bytes = [0u8; TOKEN_BYTES];
    crate::platform::random_bytes(&mut bytes);
    let digest = hex_digest(&bytes);
    (bytes.to_vec(), digest)
}

pub fn hex_digest(bytes: &[u8]) -> String {
    let mut hasher = Sha256::new();
    hasher.update(bytes);
    hasher.finalize().iter().map(|b| format!("{b:02x}")).collect()
}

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
    Ok(hex_digest(&bytes))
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
    use crate::platform::CoordinatorTokenFile;
    let rejected = |reason: &str| {
        crate::platform::coordinator_token_rejected(path, reason);
        None
    };
    let bytes = match crate::platform::read_coordinator_token_file(path) {
        CoordinatorTokenFile::Missing => return None,
        CoordinatorTokenFile::Rejected(reason) => return rejected(reason),
        CoordinatorTokenFile::Contents(bytes) => bytes,
    };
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

pub fn owns(run: &crate::orchestration::run::Run, token: Option<&str>, generation: Option<u64>) -> bool {
    let Some(expected) = run.capability_digest.as_deref() else { return false };
    generation == run.capability_generation
        && run.workspace_id.is_some()
        && run.terminal.is_some()
        && token.and_then(|value| digest(value).ok()).is_some_and(|value| digest_eq(&value, expected))
}

#[cfg(test)]
mod tests {
    use super::{coordinator_token_from_file, digest, digest_eq};

    #[test]
    fn digest_requires_exactly_64_hex_characters() {
        assert!(digest(&"01ab".repeat(16)).is_ok());
        assert!(digest(&("ABCDEF".repeat(10) + "0123")).is_ok(), "uppercase hex is accepted");
        for bad in [String::new(), "a".repeat(63), "a".repeat(65), format!("{}g", "a".repeat(63)), " ".repeat(64)] {
            let err = digest(&bad).expect_err("malformed capability token refused");
            assert_eq!(err.kind, "invalid_capability_digest", "{bad:?}");
        }
    }

    #[cfg(unix)]
    #[test]
    fn coordinator_token_file_accepts_only_private_exact_format_and_rejects_links_and_oversize() {
        use std::os::unix::fs::PermissionsExt;
        let root = std::env::temp_dir().join(format!("hc-coordinator-token-{}", crate::platform::random_hex()));
        std::fs::create_dir_all(&root).expect("scratch");
        let path = root.join("coordinator.token");
        let valid = "ab".repeat(32);
        std::fs::write(&path, format!("{valid}\r\n")).expect("write");
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o600)).expect("0600");
        assert_eq!(coordinator_token_from_file(&path).as_deref(), Some(valid.as_str()));
        assert!(coordinator_token_from_file(&root.join("missing")).is_none(), "missing file means no token");

        std::fs::write(&path, "ab".repeat(31)).expect("write");
        assert!(coordinator_token_from_file(&path).is_none(), "short token rejected");
        std::fs::write(&path, "a".repeat(129)).expect("write");
        assert!(coordinator_token_from_file(&path).is_none(), "oversized token rejected");

        std::fs::write(&path, format!("{valid}\n")).expect("write");
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o644)).expect("0644");
        assert!(coordinator_token_from_file(&path).is_none(), "group/other readable token rejected");
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o600)).expect("0600");
        let link = root.join("link");
        std::os::unix::fs::symlink(&path, &link).expect("symlink");
        assert!(coordinator_token_from_file(&link).is_none(), "symlink token rejected");
        std::fs::remove_dir_all(root).expect("clean up");
    }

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
