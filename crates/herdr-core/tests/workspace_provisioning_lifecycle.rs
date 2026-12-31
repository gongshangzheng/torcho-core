use herdr_core::config::HostProvisioningRoots;
use herdr_core::orchestration::core_store::CoreStore;
use herdr_core::orchestration::git;
use herdr_core::orchestration::occupancy::AuthoritativeFacts;
use herdr_core::orchestration::provisioning::{
    ENV_NPM_CACHE, ENV_NPM_PREFER_OFFLINE, ENV_NPM_STORE_DIR, ENV_PNPM_HOME, KIND_LOCKFILE_DRIFT,
    KIND_PER_TASK_CONFLICT, REPO_CONFIG_REL_PATH, WARNING_SHARED_LINK_NOT_OS_READONLY,
};
use herdr_core::orchestration::types::{
    CheckoutMode, ManagedLinkMode, PerTaskOutputRecord, WaitReason, WorktreeHolderKey,
};
use herdr_core::orchestration::workspace::{
    ArtifactRef, CreateWithProvisioningRequest, DiscardAuthorization, EvidenceRef, KIND_AUTHORIZATION_EXPIRED,
    KIND_AUTHORIZATION_INVALID, KIND_AUTHORIZATION_MISMATCH, KIND_AUTHORIZATION_MISSING, KIND_AUTHORIZATION_REVOKED,
    KIND_CLEANUP_CAS_CONFLICT, KIND_CLEANUP_TARGET_INVALID, KIND_INVALID_TRANSITION, KIND_OUTPUT_ACTIVELY_HELD,
    KIND_OUTPUT_REFERENCED, KIND_RETENTION_POLICY_DENIED, OUTPUT_CLEANUP_AUDIT_FILE, OutputCleanupAuditEvent,
    OutputReferenceState, RECEIPTS_FILE, RetentionPolicy, Table as WorkspaceTable, cleanup_per_task_output,
    cleanup_per_task_output_in_table, create_workspace_provisioned, preflight_with_facts, remove_workspace_with_facts,
    sign_discard_authorization,
};
use herdr_core::platform::fs_link;
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::atomic::{AtomicU64, Ordering};

struct Scratch(PathBuf);

impl Drop for Scratch {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn scratch(label: &str) -> Scratch {
    static NEXT: AtomicU64 = AtomicU64::new(0);
    let id = NEXT.fetch_add(1, Ordering::Relaxed);
    let base =
        std::env::var_os("HC_TEST_TMPDIR").map(PathBuf::from).filter(|p| p.is_dir()).unwrap_or_else(std::env::temp_dir);
    let dir = base.join(format!("hc-ws-prov-life-{label}-{}-{id}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).expect("create scratch dir");
    Scratch(dir)
}

fn git_cmd(cwd: &Path, args: &[&str]) {
    let out = Command::new("git").arg("-C").arg(cwd).args(args).output().expect("run git");
    assert!(out.status.success(), "git {args:?} failed: {}", String::from_utf8_lossy(&out.stderr));
}

fn seed_repo_with_config(base: &Path, config_toml: &str) -> (PathBuf, PathBuf, PathBuf, PathBuf) {
    let main = base.join("main");
    let wt_root = base.join("worktrees");
    let shared = base.join("shared");
    let state_dir = base.join("state/orchestration");
    std::fs::create_dir_all(main.join("vendor/large-assets")).expect("vendor dir");
    std::fs::create_dir_all(main.join(".torcho")).expect(".torcho dir");
    std::fs::create_dir_all(shared.join("datasets/imagenet")).expect("datasets dir");
    std::fs::create_dir_all(shared.join("checkpoints/pretrained")).expect("pretrained dir");
    std::fs::create_dir_all(&state_dir).expect("state dir");

    std::fs::write(shared.join("datasets/imagenet/sample.bin"), b"dataset-intact").expect("seed dataset");
    std::fs::write(shared.join("checkpoints/pretrained/base.pt"), b"weights-intact").expect("seed weights");
    std::fs::write(main.join(".env.local"), "API_MODE=local\n").expect("seed .env.local");

    git_cmd(&main, &["init", "-b", "main"]);
    git_cmd(&main, &["config", "user.email", "test@example.invalid"]);
    git_cmd(&main, &["config", "user.name", "Test"]);
    std::fs::write(main.join(".gitignore"), "checkpoints/\nresults\n.env.local\n.torcho-deps/\nnode_modules\n")
        .expect("gitignore");
    std::fs::write(main.join("Cargo.toml"), "[package]\nname = \"demo\"\n").expect("Cargo.toml");
    std::fs::write(main.join("package.json"), "{\"name\":\"demo\"}\n").expect("package.json");
    std::fs::write(main.join("pnpm-lock.yaml"), "lockfileVersion: '9.0'\n").expect("pnpm-lock.yaml");
    std::fs::write(main.join("vendor/large-assets/blob.bin"), "blob\n").expect("blob");
    std::fs::write(main.join(REPO_CONFIG_REL_PATH), config_toml).expect("provisioning.toml");
    git_cmd(&main, &["add", "."]);
    git_cmd(&main, &["commit", "-m", "initial"]);

    (main, wt_root, shared, state_dir)
}

fn workspace_table(state_dir: &Path) -> WorkspaceTable {
    WorkspaceTable::from_core_store(&CoreStore::empty(), state_dir.join(RECEIPTS_FILE))
}

fn host_roots(shared: &Path) -> HostProvisioningRoots {
    HostProvisioningRoots { shared_root: Some(shared.to_path_buf()), overrides: BTreeMap::new() }
}

fn standard_config_toml() -> &'static str {
    r#"
version = 1

[checkout]
mode = "full"
exclude = ["vendor/large-assets"]

[[env]]
name = "TORCHO_DATASET_DIR"
root = "shared"
source = "datasets/imagenet"

[[paths]]
path = "checkpoints/pretrained"
mode = "shared"
root = "shared"
source = "checkpoints/pretrained"

[[paths]]
path = "results"
mode = "per-task"
root = "shared"
base = "results"

[[paths]]
path = ".env.local"
mode = "copy"
root = "main_checkout"
source = ".env.local"

[deps.node]
strategy = "isolated"
lockfiles = ["package.json", "pnpm-lock.yaml"]
forbid_main_store_link_writeback = true
"#
}

fn signed_auth(
    target: &PerTaskOutputRecord,
    policy_version: u32,
    cas_version: u64,
    now_ms: u64,
    signing_key: &[u8],
) -> DiscardAuthorization {
    let mut auth = DiscardAuthorization {
        authorization_id: "auth-discard-01".into(),
        output_path: target.output_path.clone(),
        base_path: target.base_path.clone(),
        partition_key: target.partition_key.clone(),
        worktree_uuid: target.worktree_uuid.clone(),
        generation: target.generation,
        policy_version,
        cas_version,
        issued_by: "authority-admin".into(),
        issued_ms: now_ms,
        expires_ms: now_ms + 60_000,
        revoked: false,
        signature_hex: String::new(),
    };
    sign_discard_authorization(&mut auth, signing_key);
    auth
}

#[tokio::test]
async fn create_provisions_worktree_persists_backend_receipt_and_leaves_zero_root_metadata() {
    let s = scratch("create-and-persist");
    let (main, wt_root, shared, state_dir) = seed_repo_with_config(&s.0, standard_config_toml());
    let exclude_path = main.join(".git/info/exclude");
    let exclude_before = std::fs::read(&exclude_path).expect("read info/exclude");

    let mut table = workspace_table(&state_dir);
    let mut core = CoreStore::empty();
    table.register_repository(&mut core, &main, 1000).await.expect("register repo");

    let roots = host_roots(&shared);
    let outcome = create_workspace_provisioned(
        &mut table,
        &mut core,
        CreateWithProvisioningRequest {
            root: &wt_root,
            checkout: &main,
            name: "alpha",
            branch: "topic/alpha",
            base: "main",
            now_ms: 2000,
            host_roots: &roots,
            partition_key: Some("run-alpha"),
            checkout_mode_override: None,
            write_domains: &[],
            exclusive_holder_agent_uuid: Some("agent-a"),
        },
    )
    .await
    .expect("provisioned create");
    assert!(!outcome.reused);

    let ws = Path::new(&outcome.record.path);
    assert!(ws.join("Cargo.toml").exists());
    assert!(!ws.join("vendor/large-assets/blob.bin").exists(), "checkout.exclude omitted large dir");
    assert_eq!(std::fs::read_to_string(ws.join(".env.local")).expect("copied env"), "API_MODE=local\n");
    assert!(!ws.join(".worktree.json").exists(), "must never write .worktree.json in worktree root");
    assert_eq!(std::fs::read(&exclude_path).expect("read exclude after"), exclude_before);

    // Backend receipt is persisted independently of core-state.json.
    let receipts_file = state_dir.join(RECEIPTS_FILE);
    assert!(receipts_file.exists(), "backend receipts file persisted");
    let receipt = table.receipt_for(&outcome.record.workspace_id).expect("receipt in memory");
    assert_eq!(receipt.worktree_uuid, outcome.record.workspace_id);
    assert_eq!(receipt.generation, 1);
    assert_eq!(receipt.checkout_mode, CheckoutMode::Full);
    assert_eq!(receipt.sparse_rules, vec!["/*", "!/vendor/large-assets/"]);
    assert_eq!(
        receipt.env.get("TORCHO_DATASET_DIR").map(String::as_str),
        Some(shared.join("datasets/imagenet").canonicalize().expect("canon").to_string_lossy().as_ref())
    );
    for key in [ENV_PNPM_HOME, ENV_NPM_STORE_DIR, ENV_NPM_CACHE, ENV_NPM_PREFER_OFFLINE] {
        assert!(receipt.env.contains_key(key), "missing guard env {key}");
    }
    assert!(
        receipt.warnings.iter().any(|w| w.contains(WARNING_SHARED_LINK_NOT_OS_READONLY)),
        "expected non-readonly shared link warning: {:?}",
        receipt.warnings
    );
    assert_eq!(receipt.managed_links.len(), 2);
    assert!(
        receipt
            .managed_links
            .iter()
            .any(|l| l.worktree_rel_path == "checkpoints/pretrained" && l.mode == ManagedLinkMode::Shared)
    );
    assert!(
        receipt.managed_links.iter().any(|l| l.worktree_rel_path == "results" && l.mode == ManagedLinkMode::PerTask)
    );
    assert_eq!(receipt.per_task_outputs.len(), 1);
    assert_eq!(receipt.per_task_outputs[0].partition_key, "run-alpha");
    assert!(Path::new(&receipt.per_task_outputs[0].output_path).is_dir());

    // Reloading from the backend receipt file restores receipts without old state.
    let reloaded = workspace_table(&state_dir);
    assert_eq!(reloaded.receipt_for(&outcome.record.workspace_id), Some(receipt));
}

#[tokio::test]
async fn failed_provisioning_rolls_back_worktree_and_records_backend_failure_evidence() {
    let s = scratch("failed-rollback");
    let config_toml = r#"
version = 1

[[paths]]
path = "checkpoints/pretrained"
mode = "shared"
root = "shared"
source = "checkpoints/pretrained"

[deps.node]
strategy = "shared"
lockfiles = ["package.json", "pnpm-lock.yaml"]
"#;
    let (main, wt_root, shared, state_dir) = seed_repo_with_config(&s.0, config_toml);
    std::fs::create_dir_all(main.join("node_modules")).expect("node_modules dir");

    let mut table = workspace_table(&state_dir);
    let mut core = CoreStore::empty();
    table.register_repository(&mut core, &main, 1000).await.expect("register repo");

    // First create succeeds on a fresh repo with matching lockfiles.
    // Now introduce uncommitted lockfile drift in main checkout before creating worktree.
    std::fs::write(main.join("pnpm-lock.yaml"), "lockfileVersion: '9.1'\n").expect("drift lockfile");

    let roots = host_roots(&shared);
    let err = create_workspace_provisioned(
        &mut table,
        &mut core,
        CreateWithProvisioningRequest {
            root: &wt_root,
            checkout: &main,
            name: "broken",
            branch: "topic/broken",
            base: "main",
            now_ms: 2500,
            host_roots: &roots,
            partition_key: Some("run-broken"),
            checkout_mode_override: None,
            write_domains: &[],
            exclusive_holder_agent_uuid: Some("agent-fail"),
        },
    )
    .await
    .expect_err("lockfile drift must refuse provisioning");
    assert_eq!(err.kind, KIND_LOCKFILE_DRIFT);

    // Worktree never entered Ready and both worktree dir and new branch were rolled back.
    assert!(table.workspaces.is_empty());
    assert!(table.receipts.is_empty());
    assert!(!wt_root.join("main/main/broken").exists(), "worktree rolled back");
    assert!(!git::branch_exists(&main, "topic/broken").await, "new branch rolled back");
    assert_eq!(table.failure_evidence.len(), 1);
    let ev = table.failure_evidence.values().next().expect("failure evidence");
    assert_eq!(ev.error_kind, KIND_LOCKFILE_DRIFT);
    assert!(ev.rolled_back);
    assert_eq!(ev.branch, "topic/broken");

    // Reloading confirms failure evidence is persisted in backend store.
    let reloaded = workspace_table(&state_dir);
    assert_eq!(reloaded.failure_evidence.len(), 1);
    assert_eq!(reloaded.failure_evidence.values().next().expect("ev").error_kind, KIND_LOCKFILE_DRIFT);
    assert!(std::fs::read(shared.join("checkpoints/pretrained/base.pt")).expect("shared intact") == b"weights-intact");
}

#[tokio::test]
async fn leased_worktree_enforces_bidirectional_one_to_one_exclusivity() {
    let s = scratch("exclusivity");
    let (main, wt_root, shared, state_dir) = seed_repo_with_config(&s.0, standard_config_toml());
    let mut table = workspace_table(&state_dir);
    let mut core = CoreStore::empty();
    table.register_repository(&mut core, &main, 1000).await.expect("register repo");

    let roots = host_roots(&shared);
    let record = create_workspace_provisioned(
        &mut table,
        &mut core,
        CreateWithProvisioningRequest {
            root: &wt_root,
            checkout: &main,
            name: "alpha",
            branch: "topic/alpha",
            base: "main",
            now_ms: 2000,
            host_roots: &roots,
            partition_key: Some("run-alpha"),
            checkout_mode_override: None,
            write_domains: &[],
            exclusive_holder_agent_uuid: Some("agent-1"),
        },
    )
    .await
    .expect("create")
    .record;

    let holder_1 = WorktreeHolderKey {
        agent_uuid: "agent-1".into(),
        worktree_uuid: record.workspace_id.clone(),
        generation: record.generation,
    };
    let holder_2 = WorktreeHolderKey {
        agent_uuid: "agent-2".into(),
        worktree_uuid: record.workspace_id.clone(),
        generation: record.generation,
    };

    // Second concurrent agent binding is refused with invalid_transition naming sole holder.
    let err = table.bind_exclusive_agent(holder_2.clone()).expect_err("second agent refused");
    assert_eq!(err.kind, KIND_INVALID_TRANSITION);
    assert!(err.message.contains("agent-1"), "{}", err.message);
    assert!(err.message.contains(&record.workspace_id), "{}", err.message);
    assert!(err.message.contains("generation=1"), "{}", err.message);

    // Active binding blocks removal cross-platform via preflight.
    let barrier = state_dir.join(".recovery-barrier.json");
    let remove_err = remove_workspace_with_facts(
        &mut table,
        &mut core,
        &AuthoritativeFacts::default(),
        &barrier,
        &record.workspace_id,
        "main",
        &[std::process::id()],
    )
    .await
    .expect_err("bound worktree must refuse removal");
    assert_eq!(remove_err.kind, "workspace_occupied");
    assert!(remove_err.message.contains("agent-1"), "{}", remove_err.message);

    // Releasing wrong holder is refused.
    let wrong_release = table.release_exclusive_agent(&holder_2).expect_err("wrong holder cannot release");
    assert_eq!(wrong_release.kind, KIND_INVALID_TRANSITION);

    // Releasing sole holder allows clean handover to agent-2.
    table.release_exclusive_agent(&holder_1).expect("release agent-1");
    table.bind_exclusive_agent(holder_2.clone()).expect("bind agent-2");
    assert_eq!(table.receipt_for(&record.workspace_id).and_then(|r| r.exclusive_holder.as_ref()), Some(&holder_2));
}

#[tokio::test]
async fn remove_worktree_preserves_shared_and_per_task_outputs_and_blocks_reclaim() {
    let s = scratch("remove-preserve");
    let (main, wt_root, shared, state_dir) = seed_repo_with_config(&s.0, standard_config_toml());
    let mut table = workspace_table(&state_dir);
    let mut core = CoreStore::empty();
    table.register_repository(&mut core, &main, 1000).await.expect("register repo");

    let roots = host_roots(&shared);
    let record = create_workspace_provisioned(
        &mut table,
        &mut core,
        CreateWithProvisioningRequest {
            root: &wt_root,
            checkout: &main,
            name: "alpha",
            branch: "topic/alpha",
            base: "main",
            now_ms: 2000,
            host_roots: &roots,
            partition_key: Some("run-preserve"),
            checkout_mode_override: None,
            write_domains: &[],
            exclusive_holder_agent_uuid: Some("agent-a"),
        },
    )
    .await
    .expect("create")
    .record;

    let output_record = table.receipt_for(&record.workspace_id).expect("receipt").per_task_outputs[0].clone();
    let output_dir = PathBuf::from(&output_record.output_path);
    std::fs::write(output_dir.join("metrics.json"), b"{\"acc\":0.98}").expect("write run output");

    // Release exclusive binding before removing.
    table
        .release_exclusive_agent(&WorktreeHolderKey {
            agent_uuid: "agent-a".into(),
            worktree_uuid: record.workspace_id.clone(),
            generation: record.generation,
        })
        .expect("release");

    // Preflight passes and lists both external links in preserved.
    let barrier = state_dir.join(".recovery-barrier.json");
    let report = preflight_with_facts(
        &table,
        &AuthoritativeFacts::default(),
        &barrier,
        &record.workspace_id,
        "main",
        &[std::process::id()],
    )
    .await
    .expect("preflight");
    assert!(report.passed(), "expected pass, got {:?}", report.first_blocked());
    assert_eq!(report.preserved.len(), 2);

    // Removing the worktree deletes worktree dir & links while keeping shared root & per-task output intact.
    let removed = remove_workspace_with_facts(
        &mut table,
        &mut core,
        &AuthoritativeFacts::default(),
        &barrier,
        &record.workspace_id,
        "main",
        &[std::process::id()],
    )
    .await
    .expect("remove workspace");
    assert_eq!(removed.workspace_id, record.workspace_id);
    assert!(!Path::new(&record.path).exists(), "worktree removed");
    assert!(table.workspaces.is_empty());
    assert!(table.receipts.is_empty());
    assert_eq!(std::fs::read(shared.join("datasets/imagenet/sample.bin")).expect("dataset intact"), b"dataset-intact");
    assert_eq!(
        std::fs::read(shared.join("checkpoints/pretrained/base.pt")).expect("weights intact"),
        b"weights-intact"
    );
    assert_eq!(std::fs::read(output_dir.join("metrics.json")).expect("per-task output intact"), b"{\"acc\":0.98}");

    // Archived retained_outputs prevents a new workspace from claiming the same run-id directory.
    let canonical_output = output_dir.canonicalize().expect("canon").to_string_lossy().into_owned();
    assert!(table.retained_outputs.contains_key(&canonical_output));
    let conflict_err = create_workspace_provisioned(
        &mut table,
        &mut core,
        CreateWithProvisioningRequest {
            root: &wt_root,
            checkout: &main,
            name: "beta",
            branch: "topic/beta",
            base: "main",
            now_ms: 3000,
            host_roots: &roots,
            partition_key: Some("run-preserve"),
            checkout_mode_override: None,
            write_domains: &[],
            exclusive_holder_agent_uuid: None,
        },
    )
    .await
    .expect_err("reclaiming archived run-id dir must be refused");
    assert_eq!(conflict_err.kind, KIND_PER_TASK_CONFLICT);
    assert!(!wt_root.join("main/main/beta").exists());
    assert_eq!(std::fs::read(output_dir.join("metrics.json")).expect("still intact"), b"{\"acc\":0.98}");
}

#[tokio::test]
async fn cleanup_per_task_output_enforces_cas_refs_policy_signature_and_audits_success() {
    let s = scratch("cleanup-auth");
    let (main, wt_root, shared, state_dir) = seed_repo_with_config(&s.0, standard_config_toml());
    let mut table = workspace_table(&state_dir);
    let mut core = CoreStore::empty();
    table.register_repository(&mut core, &main, 1000).await.expect("register repo");

    let roots = host_roots(&shared);
    let record_a = create_workspace_provisioned(
        &mut table,
        &mut core,
        CreateWithProvisioningRequest {
            root: &wt_root,
            checkout: &main,
            name: "alpha",
            branch: "topic/alpha",
            base: "main",
            now_ms: 2000,
            host_roots: &roots,
            partition_key: Some("run-a"),
            checkout_mode_override: None,
            write_domains: &[],
            exclusive_holder_agent_uuid: Some("agent-a"),
        },
    )
    .await
    .expect("create alpha")
    .record;

    let record_b = create_workspace_provisioned(
        &mut table,
        &mut core,
        CreateWithProvisioningRequest {
            root: &wt_root,
            checkout: &main,
            name: "beta",
            branch: "topic/beta",
            base: "main",
            now_ms: 2100,
            host_roots: &roots,
            partition_key: Some("run-b"),
            checkout_mode_override: None,
            write_domains: &[],
            exclusive_holder_agent_uuid: None,
        },
    )
    .await
    .expect("create beta")
    .record;

    let output_a = table.receipt_for(&record_a.workspace_id).expect("receipt a").per_task_outputs[0].clone();
    let output_b = table.receipt_for(&record_b.workspace_id).expect("receipt b").per_task_outputs[0].clone();
    let dir_a = PathBuf::from(&output_a.output_path);
    let dir_b = PathBuf::from(&output_b.output_path);
    std::fs::create_dir_all(dir_a.join("nested")).expect("nested dir a");
    std::fs::write(dir_a.join("nested/artifact.bin"), b"run-a-bytes").expect("artifact a");
    std::fs::write(dir_b.join("sibling.bin"), b"run-b-bytes").expect("artifact b");

    // Place a link inside run-a pointing at shared dataset; cleanup must unlink only and never delete target bytes.
    let inner_link = dir_a.join("dataset-link");
    fs_link::create_dir_link(&shared.join("datasets/imagenet"), &inner_link).expect("inner link");

    let signing_key = b"torcho-authority-test-key-32byte".to_vec();
    let policy = RetentionPolicy { version: 2, allow_explicit_discard: true, label: "ephemeral-run".into() };
    let now_ms = 5000;
    let valid_auth = signed_auth(&output_a, policy.version, 7, now_ms, &signing_key);

    let base_req = || herdr_core::orchestration::workspace::CleanupOutputRequest {
        target: output_a.clone(),
        expected_cas_version: 7,
        reference_state: OutputReferenceState { cas_version: 7, evidence_refs: vec![], artifact_refs: vec![] },
        retention_policy: Some(policy.clone()),
        authorization: Some(valid_auth.clone()),
        signing_key: signing_key.clone(),
        now_ms,
        audit_dir: Some(state_dir.clone()),
        shared_roots_to_protect: vec![shared.join("datasets"), shared.join("checkpoints/pretrained")],
    };

    // 1. Active exclusive holder blocks cleanup_per_task_output_in_table with needs_authority.
    let err = cleanup_per_task_output_in_table(&mut table, &base_req()).expect_err("active holder blocks");
    assert_eq!(err.kind, KIND_OUTPUT_ACTIVELY_HELD);
    assert_eq!(err.wait_reason, Some(WaitReason::NeedsAuthority));
    assert!(dir_a.join("nested/artifact.bin").exists());

    // Release binding and remove worktree A so output A moves into retained_outputs.
    table
        .release_exclusive_agent(&WorktreeHolderKey {
            agent_uuid: "agent-a".into(),
            worktree_uuid: record_a.workspace_id.clone(),
            generation: record_a.generation,
        })
        .expect("release a");
    remove_workspace_with_facts(
        &mut table,
        &mut core,
        &AuthoritativeFacts::default(),
        &state_dir.join(".recovery-barrier.json"),
        &record_a.workspace_id,
        "main",
        &[std::process::id()],
    )
    .await
    .expect("remove alpha");

    // 2. CAS conflict refuses without deletion.
    let mut cas_req = base_req();
    cas_req.reference_state.cas_version = 8;
    let err = cleanup_per_task_output(&cas_req).expect_err("CAS mismatch refused");
    assert_eq!(err.kind, KIND_CLEANUP_CAS_CONFLICT);
    assert!(dir_a.join("nested/artifact.bin").exists());

    // 3. EvidenceRecord reference refuses with needs_authority.
    let mut ev_req = base_req();
    ev_req.reference_state.evidence_refs.push(EvidenceRef {
        id: "ev-1".into(),
        output_path: dir_a.join("nested/artifact.bin").to_string_lossy().into_owned(),
    });
    let err = cleanup_per_task_output(&ev_req).expect_err("evidence ref refused");
    assert_eq!(err.kind, KIND_OUTPUT_REFERENCED);
    assert_eq!(err.wait_reason, Some(WaitReason::NeedsAuthority));
    assert!(err.into_rpc_error().message.contains("needs_authority"));

    // 4. ArtifactRef reference refuses with needs_authority.
    let mut art_req = base_req();
    art_req
        .reference_state
        .artifact_refs
        .push(ArtifactRef { id: "art-1".into(), output_path: output_a.output_path.clone() });
    let err = cleanup_per_task_output(&art_req).expect_err("artifact ref refused");
    assert_eq!(err.kind, KIND_OUTPUT_REFERENCED);
    assert_eq!(err.wait_reason, Some(WaitReason::NeedsAuthority));

    // 5. Missing or disallowed retention policy refuses with needs_authority.
    let mut no_policy_req = base_req();
    no_policy_req.retention_policy = None;
    let err = cleanup_per_task_output(&no_policy_req).expect_err("missing policy refused");
    assert_eq!(err.kind, KIND_RETENTION_POLICY_DENIED);
    assert_eq!(err.wait_reason, Some(WaitReason::NeedsAuthority));

    let mut deny_policy_req = base_req();
    deny_policy_req.retention_policy =
        Some(RetentionPolicy { version: 2, allow_explicit_discard: false, label: "archive-forever".into() });
    let err = cleanup_per_task_output(&deny_policy_req).expect_err("disallowed policy refused");
    assert_eq!(err.kind, KIND_RETENTION_POLICY_DENIED);
    assert_eq!(err.wait_reason, Some(WaitReason::NeedsAuthority));

    // 6. Missing, revoked, expired, mismatched, and invalid-signature authorizations refuse with needs_authority.
    let mut no_auth_req = base_req();
    no_auth_req.authorization = None;
    let err = cleanup_per_task_output(&no_auth_req).expect_err("missing auth refused");
    assert_eq!(err.kind, KIND_AUTHORIZATION_MISSING);
    assert_eq!(err.wait_reason, Some(WaitReason::NeedsAuthority));

    let mut revoked_req = base_req();
    let mut revoked_auth = valid_auth.clone();
    revoked_auth.revoked = true;
    sign_discard_authorization(&mut revoked_auth, &signing_key);
    revoked_req.authorization = Some(revoked_auth);
    let err = cleanup_per_task_output(&revoked_req).expect_err("revoked auth refused");
    assert_eq!(err.kind, KIND_AUTHORIZATION_REVOKED);
    assert_eq!(err.wait_reason, Some(WaitReason::NeedsAuthority));

    let mut expired_req = base_req();
    expired_req.now_ms = valid_auth.expires_ms;
    let err = cleanup_per_task_output(&expired_req).expect_err("expired auth refused");
    assert_eq!(err.kind, KIND_AUTHORIZATION_EXPIRED);
    assert_eq!(err.wait_reason, Some(WaitReason::NeedsAuthority));

    let mut mismatch_req = base_req();
    let mut mismatch_auth = valid_auth.clone();
    mismatch_auth.policy_version = 99;
    sign_discard_authorization(&mut mismatch_auth, &signing_key);
    mismatch_req.authorization = Some(mismatch_auth);
    let err = cleanup_per_task_output(&mismatch_req).expect_err("mismatched auth refused");
    assert_eq!(err.kind, KIND_AUTHORIZATION_MISMATCH);
    assert_eq!(err.wait_reason, Some(WaitReason::NeedsAuthority));

    let mut bad_sig_req = base_req();
    bad_sig_req.signing_key = b"wrong-signing-key-32bytes-000000".to_vec();
    let err = cleanup_per_task_output(&bad_sig_req).expect_err("bad signature refused");
    assert_eq!(err.kind, KIND_AUTHORIZATION_INVALID);
    assert_eq!(err.wait_reason, Some(WaitReason::NeedsAuthority));

    // 7. Protected shared root overlap refuses.
    let mut protected_req = base_req();
    protected_req.shared_roots_to_protect.push(dir_a.clone());
    let err = cleanup_per_task_output(&protected_req).expect_err("protected shared root refused");
    assert_eq!(err.kind, KIND_CLEANUP_TARGET_INVALID);
    assert_eq!(err.wait_reason, Some(WaitReason::NeedsAuthority));

    // Nothing was deleted across all refused attempts.
    assert!(dir_a.join("nested/artifact.bin").exists());
    assert!(dir_b.join("sibling.bin").exists());

    // 8. Valid authorized cleanup removes ONLY run-a, preserves sibling run-b and shared dataset, and audits.
    let receipt = cleanup_per_task_output_in_table(&mut table, &base_req()).expect("authorized cleanup succeeds");
    assert_eq!(receipt.authorization_id, "auth-discard-01");
    assert_eq!(receipt.partition_key, "run-a");
    assert_eq!(receipt.policy_version, 2);
    assert_eq!(receipt.cas_version, 7);
    assert!(!dir_a.exists(), "run-a directory removed");
    assert_eq!(std::fs::read(dir_b.join("sibling.bin")).expect("sibling run-b untouched"), b"run-b-bytes");
    assert_eq!(std::fs::read(shared.join("datasets/imagenet/sample.bin")).expect("shared intact"), b"dataset-intact");
    assert!(!table.retained_outputs.contains_key(&receipt.output_path));

    let audit_text = std::fs::read_to_string(state_dir.join(OUTPUT_CLEANUP_AUDIT_FILE)).expect("read audit log");
    let events: Vec<OutputCleanupAuditEvent> =
        audit_text.lines().map(|l| serde_json::from_str(l).expect("parse audit line")).collect();
    assert_eq!(events.len(), 2);
    assert!(
        matches!(&events[0], OutputCleanupAuditEvent::Attempt { authorization_id, .. } if authorization_id == "auth-discard-01")
    );
    assert!(matches!(&events[1], OutputCleanupAuditEvent::Result { ok: true, .. }));
}
