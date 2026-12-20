use herdr_core::orchestration::types::{
    CheckoutMode, ManagedLinkKind, ManagedLinkMode, ManagedLinkRecord, PerTaskOutputRecord, PreservedLink,
    ProvisioningReceipt, RepoRecord, WaitReason, WorkspaceFile, WorkspaceRecord, WorktreeHolderKey,
};
use serde_json::{Value, json};
use std::collections::BTreeMap;

fn collect_keys(value: &Value, into: &mut Vec<String>) {
    match value {
        Value::Object(map) => {
            for (k, v) in map {
                into.push(k.clone());
                collect_keys(v, into);
            }
        }
        Value::Array(items) => {
            for item in items {
                collect_keys(item, into);
            }
        }
        _ => {}
    }
}

fn sample_receipt() -> ProvisioningReceipt {
    ProvisioningReceipt {
        worktree_uuid: "wt-0123456789abcdef01234567".into(),
        generation: 2,
        provisioned_ms: 1_735_000_000_000,
        checkout_mode: CheckoutMode::Sparse,
        sparse_rules: vec!["crates/herdr-core/src/orchestration".into(), "Cargo.toml".into(), "Cargo.lock".into()],
        env: BTreeMap::from([
            ("PNPM_HOME".into(), "/worktrees/repo/mussel/.torcho-deps/pnpm".into()),
            ("TORCHO_DATASET_DIR".into(), "/shared/datasets/imagenet".into()),
            ("npm_config_prefer_offline".into(), "true".into()),
        ]),
        managed_links: vec![
            ManagedLinkRecord {
                worktree_rel_path: "checkpoints/pretrained".into(),
                target_path: "/shared/checkpoints/pretrained".into(),
                link_kind: ManagedLinkKind::Symlink,
                mode: ManagedLinkMode::Shared,
            },
            ManagedLinkRecord {
                worktree_rel_path: "results".into(),
                target_path: "/shared/results/task-alpha".into(),
                link_kind: ManagedLinkKind::Junction,
                mode: ManagedLinkMode::PerTask,
            },
        ],
        per_task_outputs: vec![PerTaskOutputRecord {
            worktree_rel_path: "results".into(),
            logical_root: "shared".into(),
            base_path: "/shared/results".into(),
            partition_key: "task-alpha".into(),
            output_path: "/shared/results/task-alpha".into(),
            worktree_uuid: "wt-0123456789abcdef01234567".into(),
            generation: 2,
        }],
        copied_files: vec![".env.local".into()],
        warnings: vec!["shared_link_not_os_readonly: checkpoints/pretrained".into()],
        exclusive_holder: Some(WorktreeHolderKey {
            agent_uuid: "agent-aaaa1111".into(),
            worktree_uuid: "wt-0123456789abcdef01234567".into(),
            generation: 2,
        }),
    }
}

#[test]
fn provisioning_receipt_round_trips_full_and_minimal() {
    let receipt = sample_receipt();
    let encoded = serde_json::to_vec(&receipt).expect("serialize full receipt");
    let decoded: ProvisioningReceipt = serde_json::from_slice(&encoded).expect("deserialize full receipt");
    assert_eq!(decoded, receipt);

    let holder = receipt.exclusive_holder.as_ref().expect("exclusive holder");
    assert!(receipt.is_exclusively_held_by(holder));
    assert!(!receipt.is_exclusively_held_by(&WorktreeHolderKey {
        agent_uuid: "agent-bbbb2222".into(),
        worktree_uuid: receipt.worktree_uuid.clone(),
        generation: receipt.generation,
    }));
    assert!(!receipt.is_exclusively_held_by(&WorktreeHolderKey {
        agent_uuid: holder.agent_uuid.clone(),
        worktree_uuid: receipt.worktree_uuid.clone(),
        generation: receipt.generation + 1,
    }));
    assert!(!receipt.is_exclusively_held_by(&WorktreeHolderKey {
        agent_uuid: holder.agent_uuid.clone(),
        worktree_uuid: "wt-other".into(),
        generation: receipt.generation,
    }));

    assert_eq!(CheckoutMode::default(), CheckoutMode::Full);
    let minimal = ProvisioningReceipt {
        worktree_uuid: "wt-minimal".into(),
        generation: 1,
        provisioned_ms: 42,
        checkout_mode: CheckoutMode::default(),
        sparse_rules: Vec::new(),
        env: BTreeMap::new(),
        managed_links: Vec::new(),
        per_task_outputs: Vec::new(),
        copied_files: Vec::new(),
        warnings: Vec::new(),
        exclusive_holder: None,
    };
    let minimal_val = serde_json::to_value(&minimal).expect("serialize minimal");
    let obj = minimal_val.as_object().expect("json object");
    assert_eq!(obj.get("checkout_mode"), Some(&json!("full")));
    for omitted in
        ["sparse_rules", "env", "managed_links", "per_task_outputs", "copied_files", "warnings", "exclusive_holder"]
    {
        assert!(!obj.contains_key(omitted), "empty optional field {omitted} should be omitted");
    }
    let minimal_decoded: ProvisioningReceipt = serde_json::from_value(minimal_val).expect("deserialize minimal");
    assert_eq!(minimal_decoded, minimal);
}

#[test]
fn preserved_link_and_subrecords_round_trip() {
    assert_eq!(serde_json::to_value(CheckoutMode::Full).unwrap(), json!("full"));
    assert_eq!(serde_json::to_value(CheckoutMode::Sparse).unwrap(), json!("sparse"));
    assert_eq!(serde_json::to_value(ManagedLinkKind::Symlink).unwrap(), json!("symlink"));
    assert_eq!(serde_json::to_value(ManagedLinkKind::Junction).unwrap(), json!("junction"));
    assert_eq!(serde_json::to_value(ManagedLinkMode::Shared).unwrap(), json!("shared"));
    assert_eq!(serde_json::to_value(ManagedLinkMode::PerTask).unwrap(), json!("per_task"));

    let link = ManagedLinkRecord {
        worktree_rel_path: "datasets".into(),
        target_path: "/shared/datasets".into(),
        link_kind: ManagedLinkKind::Symlink,
        mode: ManagedLinkMode::Shared,
    };
    assert_eq!(serde_json::from_value::<ManagedLinkRecord>(serde_json::to_value(&link).unwrap()).unwrap(), link);

    let per_task = PerTaskOutputRecord {
        worktree_rel_path: "checkpoints/runs".into(),
        logical_root: "shared".into(),
        base_path: "/shared/checkpoints/runs".into(),
        partition_key: "run-a".into(),
        output_path: "/shared/checkpoints/runs/run-a".into(),
        worktree_uuid: "wt-1".into(),
        generation: 3,
    };
    assert_eq!(
        serde_json::from_value::<PerTaskOutputRecord>(serde_json::to_value(&per_task).unwrap()).unwrap(),
        per_task
    );

    let preserved = PreservedLink {
        worktree_rel_path: "datasets".into(),
        target_path: "/shared/datasets".into(),
        link_kind: ManagedLinkKind::Junction,
        mode: ManagedLinkMode::Shared,
    };
    assert_eq!(serde_json::from_value::<PreservedLink>(serde_json::to_value(&preserved).unwrap()).unwrap(), preserved);

    let holder = WorktreeHolderKey { agent_uuid: "agent-1".into(), worktree_uuid: "wt-1".into(), generation: 3 };
    assert!(holder.matches_worktree("wt-1", 3));
    assert!(!holder.matches_worktree("wt-1", 4));
    assert!(!holder.matches_worktree("wt-2", 3));
    assert_eq!(serde_json::from_value::<WorktreeHolderKey>(serde_json::to_value(&holder).unwrap()).unwrap(), holder);
}

#[test]
fn wait_reason_serializes_as_needs_authority_and_rejects_needs_human() {
    assert_eq!(WaitReason::NeedsAuthority.as_str(), "needs_authority");
    let encoded = serde_json::to_string(&WaitReason::NeedsAuthority).expect("serialize WaitReason");
    assert_eq!(encoded, "\"needs_authority\"");
    assert!(!encoded.contains("needs_human"));

    let decoded: WaitReason = serde_json::from_str(&encoded).expect("deserialize needs_authority");
    assert_eq!(decoded, WaitReason::NeedsAuthority);

    for rejected in ["\"needs_human\"", "\"waiting\"", "\"approval\"", "\"\""] {
        assert!(serde_json::from_str::<WaitReason>(rejected).is_err(), "WaitReason must reject {rejected}");
    }
}

#[test]
fn all_provisioning_types_reject_unknown_and_legacy_fields() {
    let legacy_fields = [
        ("syncedConfigDigest", json!("sha256:deadbeef")),
        ("modelPools", json!([])),
        ("equipment", json!({})),
        ("worktree_json", json!(".worktree.json")),
        ("remote_helper", json!("remote-resources.py")),
        ("unknown_extra", json!(true)),
    ];

    for (field, value) in &legacy_fields {
        let mut receipt_val = serde_json::to_value(sample_receipt()).unwrap();
        receipt_val.as_object_mut().unwrap().insert((*field).into(), value.clone());
        assert!(
            serde_json::from_value::<ProvisioningReceipt>(receipt_val).is_err(),
            "ProvisioningReceipt must reject unknown/legacy field {field}"
        );

        let mut link_val = json!({
            "worktree_rel_path": "datasets",
            "target_path": "/shared/datasets",
            "link_kind": "symlink",
            "mode": "shared"
        });
        link_val.as_object_mut().unwrap().insert((*field).into(), value.clone());
        assert!(
            serde_json::from_value::<ManagedLinkRecord>(link_val).is_err(),
            "ManagedLinkRecord must reject unknown/legacy field {field}"
        );

        let mut per_task_val = json!({
            "worktree_rel_path": "results",
            "logical_root": "shared",
            "base_path": "/shared/results",
            "partition_key": "task-1",
            "output_path": "/shared/results/task-1",
            "worktree_uuid": "wt-1",
            "generation": 1
        });
        per_task_val.as_object_mut().unwrap().insert((*field).into(), value.clone());
        assert!(
            serde_json::from_value::<PerTaskOutputRecord>(per_task_val).is_err(),
            "PerTaskOutputRecord must reject unknown/legacy field {field}"
        );

        let mut preserved_val = json!({
            "worktree_rel_path": "datasets",
            "target_path": "/shared/datasets",
            "link_kind": "symlink",
            "mode": "shared"
        });
        preserved_val.as_object_mut().unwrap().insert((*field).into(), value.clone());
        assert!(
            serde_json::from_value::<PreservedLink>(preserved_val).is_err(),
            "PreservedLink must reject unknown/legacy field {field}"
        );

        let mut holder_val = json!({
            "agent_uuid": "agent-1",
            "worktree_uuid": "wt-1",
            "generation": 1
        });
        holder_val.as_object_mut().unwrap().insert((*field).into(), value.clone());
        assert!(
            serde_json::from_value::<WorktreeHolderKey>(holder_val).is_err(),
            "WorktreeHolderKey must reject unknown/legacy field {field}"
        );
    }

    assert!(serde_json::from_value::<CheckoutMode>(json!("partial")).is_err());
    assert!(serde_json::from_value::<ManagedLinkKind>(json!("hardlink")).is_err());
    assert!(serde_json::from_value::<ManagedLinkMode>(json!("copy")).is_err());
}

#[test]
fn workspace_record_carries_no_run_context_or_dual_write_digest_and_rejects_them() {
    let repo = RepoRecord {
        repo_id: "0123456789abcdef01234569".into(),
        name: "torcho-core".into(),
        common_dir: "/r/.git".into(),
        registered_ms: 1,
    };
    let workspace = WorkspaceRecord {
        workspace_id: "0123456789abcdef01234568".into(),
        generation: 1,
        repo_id: repo.repo_id.clone(),
        path: "/worktrees/torcho-core/torcho-core/anemone".into(),
        branch: "gongshangzheng/prov-state-types".into(),
        created_ms: 2,
        common_dir: repo.common_dir.clone(),
        name: "anemone".into(),
    };
    let file = WorkspaceFile {
        repos: BTreeMap::from([(repo.repo_id.clone(), repo)]),
        workspaces: BTreeMap::from([(workspace.workspace_id.clone(), workspace.clone())]),
    };

    for (label, val) in [
        ("WorkspaceRecord", serde_json::to_value(&workspace).unwrap()),
        ("WorkspaceFile", serde_json::to_value(&file).unwrap()),
    ] {
        let mut keys = Vec::new();
        collect_keys(&val, &mut keys);
        for key in keys {
            let lower = key.to_ascii_lowercase();
            assert!(!lower.contains("run"), "{label} must not carry run context field {key:?}");
            assert!(!lower.contains("digest"), "{label} must not carry dual-write digest field {key:?}");
            assert!(!lower.contains("worktree_json"), "{label} must not carry legacy metadata field {key:?}");
        }
    }

    for forbidden in ["run_id", "syncedConfigDigest", "synced_config_digest", "worktree_json", "modelPools"] {
        let mut ws_val = serde_json::to_value(&workspace).unwrap();
        ws_val.as_object_mut().unwrap().insert(forbidden.into(), json!("forbidden"));
        assert!(
            serde_json::from_value::<WorkspaceRecord>(ws_val).is_err(),
            "WorkspaceRecord must reject forbidden field {forbidden}"
        );

        let mut file_val = serde_json::to_value(&file).unwrap();
        file_val.as_object_mut().unwrap().insert(forbidden.into(), json!("forbidden"));
        assert!(
            serde_json::from_value::<WorkspaceFile>(file_val).is_err(),
            "WorkspaceFile must reject forbidden field {forbidden}"
        );
    }
}
