use super::*;

#[test]
fn handle_seq_allocates_independently_and_monotonically() {
    let mut seq = HandleSeq::new();
    let worker_cat = agent_category("worker");
    let reviewer_cat = agent_category("reviewer");

    assert_eq!(seq.current(&worker_cat), 0);
    assert_eq!(seq.next(&worker_cat), 1);
    assert_eq!(seq.next(NODE_CATEGORY), 1);
    assert_eq!(seq.next(NODE_CATEGORY), 2);
    assert_eq!(seq.next(&reviewer_cat), 1);
    assert_eq!(seq.next(&worker_cat), 2);
    assert_eq!(seq.next(NODE_CATEGORY), 3);

    assert_eq!(seq.current(&worker_cat), 2);
    assert_eq!(seq.current(&reviewer_cat), 1);
    assert_eq!(seq.current(NODE_CATEGORY), 3);

    let json = serde_json::to_value(&seq).expect("serialize HandleSeq");
    assert_eq!(
        json,
        serde_json::json!({
            "agent:reviewer": 1,
            "agent:worker": 2,
            "node": 3,
        })
    );
    let roundtrip: HandleSeq = serde_json::from_value(json).expect("deserialize HandleSeq");
    assert_eq!(roundtrip, seq);
    assert_eq!(roundtrip.as_map().len(), 3);
}

#[test]
fn role_token_validates_and_names_rejected_role() {
    assert_eq!(role_token("worker").unwrap(), "worker");
    assert_eq!(role_token(" worker ").unwrap(), "worker");
    assert_eq!(role_token("role_2").unwrap(), "role_2");

    for bad in [
        "A",
        "foo-bar",
        "_worker",
        "worker_",
        "550e8400-e29b-41d4-a716-446655440000",
        "0123456789abcdef0123456789abcdef",
    ] {
        let err = role_token(bad).expect_err(&format!("expected rejection for {bad}"));
        assert_eq!(err.kind, "invalid_params", "{bad}: {err:?}");
        assert!(err.message.contains(bad), "error message must name role {bad:?}: {}", err.message);
    }
}

#[test]
fn formatting_and_handle_ref_match_contract() {
    assert_eq!(agent_handle("worker", 1), "worker-1");
    assert_eq!(agent_handle("reviewer", 12), "reviewer-12");
    assert_eq!(node_handle(3), "node-3");
    assert_eq!(needs_you_id(1), "needs-you-1");
    assert_eq!(needs_you_id(42), "needs-you-42");

    assert_eq!(HandleRef::Agent("abc".into()), HandleRef::Agent("abc".into()));
    assert_ne!(HandleRef::Agent("abc".into()), HandleRef::Node("abc".into()));
    assert_ne!(HandleRef::Node("abc".into()), HandleRef::NeedsYou("abc".into()));
    assert_ne!(HandleRef::Agent("abc".into()), HandleRef::NeedsYou("abc".into()));
}

#[test]
fn needs_you_id_validates_strictly_and_stays_disjoint_from_other_namespaces() {
    let mut seq = HandleSeq::new();
    assert_eq!(seq.next(NEEDS_YOU_CATEGORY), 1);
    assert_eq!(seq.next(NODE_CATEGORY), 1);
    assert_eq!(seq.next(NEEDS_YOU_CATEGORY), 2);
    assert_eq!(seq.current(NEEDS_YOU_CATEGORY), 2);
    assert_eq!(seq.current(NODE_CATEGORY), 1);

    assert_eq!(parse_needs_you_id("needs-you-1").unwrap(), 1);
    assert_eq!(parse_needs_you_id("needs-you-999").unwrap(), 999);
    assert!(is_needs_you_id("needs-you-1"));
    assert!(!is_canonical_id("needs-you-1"));
    assert!(role_token("needs-you").is_err());

    for invalid in [
        "",
        "needs-you-",
        "needs-you-0",
        "needs-you-01",
        "needs-you-abc",
        "needs-you-1 ",
        " needs-you-1",
        "NEEDS-YOU-1",
        "needs_you-1",
        "ny-1",
        "node-1",
        "worker-1",
        "needs-you-99999999999999999999999999999",
        "550e8400-e29b-41d4-a716-446655440000",
        "0123456789abcdef0123456789abcdef",
    ] {
        assert!(!is_needs_you_id(invalid), "expected invalid for {invalid:?}");
        assert_eq!(parse_needs_you_id(invalid).unwrap_err().kind, "invalid_params", "{invalid:?}");
    }
}

#[test]
fn decision_handle_validates_strictly_and_stays_disjoint_from_other_namespaces() {
    let mut seq = HandleSeq::new();
    let owner_a = decision_category("agent:a");
    let owner_b = decision_category("agent:b");
    assert_eq!(owner_a, "decision:agent:a");
    assert_eq!(seq.next(&owner_a), 1);
    assert_eq!(seq.next(&owner_a), 2);
    assert_eq!(seq.next(&owner_b), 1);
    assert_eq!(seq.next(NEEDS_YOU_CATEGORY), 1);
    assert_eq!(decision_handle(1), "dec-1");
    assert_eq!(decision_handle(12), "dec-12");
    assert_eq!(parse_decision_handle("dec-1").unwrap(), 1);
    assert_eq!(parse_decision_handle("dec-42").unwrap(), 42);
    for invalid in ["", "dec-", "dec-0", "dec-01", "dec-a", "needs-you-1", "DEC-1"] {
        assert_eq!(parse_decision_handle(invalid).unwrap_err().kind, "invalid_params", "{invalid:?}");
    }
}

#[test]
fn is_canonical_id_distinguishes_uuids_random_hex_and_handles() {
    assert!(is_canonical_id("550e8400-e29b-41d4-a716-446655440000"));
    assert!(is_canonical_id("550E8400-E29B-41D4-A716-446655440000"));
    assert!(is_canonical_id("0123456789abcdef01234567"));
    assert!(is_canonical_id("0123456789abcdef0123456789abcdef"));

    for non_canonical in [
        "worker-1",
        "node-3",
        "worker-99",
        "0123456789abcdef0123456",
        "0123456789abcdef012345678",
        "0123456789abcdef0123456789abcde",
        "0123456789abcdef0123456789abcdef0",
        "0123456789ABCDEF0123456789ABCDEF",
        "550e8400-e29b-41d4-a716-44665544000",
        "550e8400e29b-41d4-a716-446655440000",
        "550e8400-e29b-41d4-a716-44665544000g",
        "",
    ] {
        assert!(!is_canonical_id(non_canonical), "expected false for {non_canonical:?}");
    }
}

#[test]
fn semantic_word_pairs_are_uuid_derived_and_validated() {
    let first = semantic_word_pair("550e8400-e29b-41d4-a716-446655440000", 0);
    let second = semantic_word_pair("550e8400-e29b-41d4-a716-446655440000", 1);

    assert_eq!(first, semantic_word_pair("550e8400-e29b-41d4-a716-446655440000", 0));
    assert_ne!(first, second);
    assert!(is_semantic_word_pair(&first));
    assert!(is_semantic_word_pair("amber-fox"));
    assert!(is_semantic_word_pair("silver-otter"));
    for invalid in ["", "amber", "amber-fox-trot", "Amber-fox", "amber--fox", "amber_fox", "unknown-fox"] {
        assert!(!is_semantic_word_pair(invalid), "{invalid:?}");
    }
}
