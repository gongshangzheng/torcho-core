//! `hc design-principles`: the document this binary embeds, read offline and read-only.

use super::Out;
use crate::rpc::RpcError;
use serde_json::json;
use sha2::Digest;

include!(concat!(env!("OUT_DIR"), "/design_principles.rs"));

const CONTENT: &str = include_str!(concat!(env!("OUT_DIR"), "/design_principles.org"));

/// The contract version this core can report; a binary carrying another one answers nothing.
const SUPPORTED_SCHEMA_VERSION: u32 = 1;

fn sha256_hex(bytes: &[u8]) -> String {
    sha2::Sha256::digest(bytes).iter().map(|byte| format!("{byte:02x}")).collect()
}

fn checked(version: u32, content: &str, recorded: &str) -> Result<(), RpcError> {
    if version != SUPPORTED_SCHEMA_VERSION {
        return Err(RpcError::new(
            "unavailable",
            format!("this core embeds design principles contract version {version}, which it does not support"),
            format!("use a core that answers for contract version {SUPPORTED_SCHEMA_VERSION}"),
        ));
    }
    let actual = sha256_hex(content.as_bytes());
    if actual != recorded {
        return Err(RpcError::new(
            "unavailable",
            format!("the embedded design principles hash to {actual}, not the recorded {recorded}"),
            "rebuild or reinstall this core",
        ));
    }
    Ok(())
}

pub fn out() -> Result<Out, RpcError> {
    checked(SCHEMA_VERSION, CONTENT, CONTENT_SHA256)?;
    let value = json!({
        "schemaVersion": SCHEMA_VERSION,
        "content": CONTENT,
        "coreVersion": env!("CARGO_PKG_VERSION"),
        "contentSha256": CONTENT_SHA256,
    });
    Ok(Out { human: CONTENT.to_owned(), json: value })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_output_carries_the_document_with_its_digest_and_version() {
        let value = out().unwrap().json;
        assert_eq!(value["schemaVersion"], json!(1));
        assert_eq!(value["content"], json!(CONTENT));
        assert_eq!(value["coreVersion"], json!(env!("CARGO_PKG_VERSION")));
        let sha = value["contentSha256"].as_str().unwrap();
        assert_eq!(sha, sha256_hex(CONTENT.as_bytes()));
        assert_eq!(sha.len(), 64);
        assert!(sha.bytes().all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b)));
    }

    #[test]
    fn a_changed_document_or_an_unsupported_version_reports_unavailable() {
        assert_eq!(checked(SCHEMA_VERSION, "changed", CONTENT_SHA256).unwrap_err().kind, "unavailable");
        assert_eq!(checked(SUPPORTED_SCHEMA_VERSION + 1, CONTENT, CONTENT_SHA256).unwrap_err().kind, "unavailable");
    }
}
