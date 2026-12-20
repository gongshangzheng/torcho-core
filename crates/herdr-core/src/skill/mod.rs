//! Embedded skill manuals and the boundary reference. Sources live beside this
//! file and are included at compile time; nothing is assembled at runtime.
use serde::Serialize;
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;

pub const TERMINAL: &str = include_str!("terminal.md");
pub const SUPERVISION: &str = include_str!("supervision.md");
pub const BOUNDARIES: &str = include_str!("boundaries.org");
pub const SIDEBAR: &str = include_str!("sidebar.md");
pub const WORKED_EXAMPLES: &str = include_str!("worked-examples.md");
pub const ROLES_AND_PROFILES: &str = include_str!("roles-and-profiles.md");
pub const CAPABILITIES_AND_TOKENS: &str = include_str!("capabilities-and-tokens.md");
pub const LIFECYCLE_AND_ROUNDS: &str = include_str!("lifecycle-and-rounds.md");
pub const ADMISSION_AND_GRAPH: &str = include_str!("admission-and-graph.md");
pub const SWARM: &str = include_str!("swarm.md");
pub const WORKTREE_PROVISIONING: &str = include_str!("worktree-provisioning.md");

pub const COMMAND: &str = "torcho skill install";
pub const SKILL_PATH: &str = "SKILL.md";
pub const BOUNDARIES_PATH: &str = "references/agent-skill-boundaries.org";
pub const SIDEBAR_PATH: &str = "references/herdr-sidebar.md";
pub const WORKED_EXAMPLES_PATH: &str = "references/worked-examples.md";
pub const ROLES_AND_PROFILES_PATH: &str = "references/roles-and-profiles.md";
pub const CAPABILITIES_AND_TOKENS_PATH: &str = "references/capabilities-and-tokens.md";
pub const LIFECYCLE_AND_ROUNDS_PATH: &str = "references/lifecycle-and-rounds.md";
pub const ADMISSION_AND_GRAPH_PATH: &str = "references/admission-and-graph.md";
pub const SWARM_PATH: &str = "references/swarm.md";
pub const WORKTREE_PROVISIONING_PATH: &str = "references/worktree-provisioning.md";
pub const MANIFEST_PATH: &str = ".verbatim-manifest.json";
pub const MANIFEST_VERSION: u32 = 1;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ManagedFile {
    pub path: &'static str,
    pub bytes: Vec<u8>,
}

#[derive(Serialize)]
struct Manifest<'a> {
    command: &'a str,
    version: u32,
    files: BTreeMap<&'a str, String>,
}

fn sha256_hex(bytes: &[u8]) -> String {
    Sha256::digest(bytes).iter().map(|byte| format!("{byte:02x}")).collect()
}

fn managed_skill_bytes() -> Vec<u8> {
    let source = SUPERVISION;
    let (frontmatter, rest) = source
        .strip_prefix("---\n")
        .and_then(|body| body.split_once("\n---\n"))
        .expect("supervision manual starts with YAML frontmatter");
    let header = format!("<!-- managed-by: {}; sha256:{} -->", COMMAND, sha256_hex(source.as_bytes()));
    format!("---\n{frontmatter}\n---\n{header}\n{rest}").into_bytes()
}

fn payload_files() -> Vec<ManagedFile> {
    vec![
        ManagedFile { path: SKILL_PATH, bytes: managed_skill_bytes() },
        ManagedFile { path: BOUNDARIES_PATH, bytes: BOUNDARIES.as_bytes().to_vec() },
        ManagedFile { path: SIDEBAR_PATH, bytes: SIDEBAR.as_bytes().to_vec() },
        ManagedFile { path: WORKED_EXAMPLES_PATH, bytes: WORKED_EXAMPLES.as_bytes().to_vec() },
        ManagedFile { path: ROLES_AND_PROFILES_PATH, bytes: ROLES_AND_PROFILES.as_bytes().to_vec() },
        ManagedFile { path: CAPABILITIES_AND_TOKENS_PATH, bytes: CAPABILITIES_AND_TOKENS.as_bytes().to_vec() },
        ManagedFile { path: LIFECYCLE_AND_ROUNDS_PATH, bytes: LIFECYCLE_AND_ROUNDS.as_bytes().to_vec() },
        ManagedFile { path: ADMISSION_AND_GRAPH_PATH, bytes: ADMISSION_AND_GRAPH.as_bytes().to_vec() },
        ManagedFile { path: SWARM_PATH, bytes: SWARM.as_bytes().to_vec() },
        ManagedFile { path: WORKTREE_PROVISIONING_PATH, bytes: WORKTREE_PROVISIONING.as_bytes().to_vec() },
    ]
}

fn manifest_bytes(payloads: &[ManagedFile]) -> Vec<u8> {
    let files = payloads.iter().map(|file| (file.path, sha256_hex(&file.bytes))).collect();
    let mut bytes = serde_json::to_vec_pretty(&Manifest { command: COMMAND, version: MANIFEST_VERSION, files })
        .expect("manifest serializes");
    bytes.push(b'\n');
    bytes
}

pub fn managed_files() -> Vec<ManagedFile> {
    let mut files = payload_files();
    let manifest = ManagedFile { path: MANIFEST_PATH, bytes: manifest_bytes(&files) };
    files.push(manifest);
    files
}
