use super::*;
use crate::orchestration::graph::Leaf;

fn leaf(id: &str, position: &str) -> Leaf {
    Leaf {
        id: id.into(),
        position: position.into(),
        title: format!("leaf {position}"),
        state: "TODO".into(),
        ..Default::default()
    }
}

#[test]
fn leaf_selectors_resolve_full_id_position_and_unique_prefix() {
    let leaves = vec![leaf("aaaa1111", "1"), leaf("aaaabbbb", "2"), leaf("cccc2222", "3")];
    for one in &leaves {
        assert_eq!(resolve_leaf(&leaves, &one.id, "demo").expect("full id"), *one);
        assert_eq!(resolve_leaf(&leaves, &one.position, "demo").expect("position"), *one);
    }
    assert_eq!(resolve_leaf(&leaves, "cccc", "demo").expect("unique prefix"), leaves[2]);
    let ambiguous = resolve_leaf(&leaves, "aaaa", "demo").expect_err("two leaves share aaaa");
    assert_eq!(ambiguous.kind, "invalid_params");
    assert!(ambiguous.message.contains("ambiguous"), "{}", ambiguous.message);
    let short = resolve_leaf(&leaves, "cc", "demo").expect_err("short prefix is not consulted");
    assert_eq!(short.kind, "not_found");
    let missing = resolve_leaf(&leaves, "dddd", "demo").expect_err("unknown id");
    assert_eq!(missing.kind, "not_found");
    let dupe = vec![leaf("same", "1"), leaf("same", "2")];
    let err = resolve_leaf(&dupe, "same", "demo").expect_err("duplicate id");
    assert!(err.message.contains("duplicate id"), "{}", err.message);
}

#[test]
fn full_id_wins_over_another_leaves_position() {
    let leaves = vec![leaf("1234", "10"), leaf("abcd9999", "1234")];
    assert_eq!(resolve_leaf(&leaves, "1234", "demo").expect("id first"), leaves[0]);
}

#[test]
fn prefix_resolution_agrees_with_the_matching_set_for_generated_ids() {
    let mut state = 0x2545F4914F6CDD1Du64;
    let mut next = || {
        state ^= state >> 12;
        state ^= state << 25;
        state ^= state >> 27;
        state.wrapping_mul(0x2545F4914F6CDD1D)
    };
    let mut ids = std::collections::BTreeSet::new();
    while ids.len() < 24 {
        let hex = format!("{:012x}", next() & 0xffff_ffff_ffff);
        ids.insert(hex);
    }
    let leaves: Vec<Leaf> = ids.iter().enumerate().map(|(i, id)| leaf(id, &format!("{}", i + 1))).collect();
    for one in &leaves {
        assert_eq!(resolve_leaf(&leaves, &one.id, "demo").expect("id"), *one);
        let position: Vec<&Leaf> = leaves.iter().filter(|l| l.position == one.position).collect();
        assert_eq!(position.len(), 1);
        assert_eq!(resolve_leaf(&leaves, &one.position, "demo").expect("position"), *one);
        for len in 4..=one.id.len() {
            let selector = &one.id[..len];
            let matches = leaves.iter().filter(|l| l.id.starts_with(selector)).count();
            let result = resolve_leaf(&leaves, selector, "demo");
            if matches == 1 {
                assert_eq!(result.expect("unique prefix"), *one, "selector {selector}");
            } else {
                let err = result.expect_err("ambiguous prefix");
                assert_eq!(err.kind, "invalid_params", "selector {selector} matches {matches}");
            }
        }
        for short in 1..4usize {
            let selector = &one.id[..short];
            let named = leaves.iter().find(|l| l.position == selector || l.id == selector).cloned();
            match named {
                Some(other) => {
                    assert_eq!(
                        resolve_leaf(&leaves, selector, "demo").expect("exact id or position"),
                        other,
                        "{selector}"
                    )
                }
                None => assert_eq!(
                    resolve_leaf(&leaves, selector, "demo").expect_err("short").kind,
                    "not_found",
                    "a selector shorter than 4 is not a prefix: {selector}"
                ),
            }
        }
    }
}
