use super::*;

fn proven_claim(patterns: &[&str]) -> ClaimSnapshot {
    ClaimSnapshot {
        scope: ClaimScope::Proven,
        files: patterns.iter().map(|s| s.to_string()).collect(),
        resources: Vec::new(),
        position: None,
    }
}

fn whole_repo_claim() -> ClaimSnapshot {
    ClaimSnapshot::whole_repository(Vec::new(), Vec::new())
}

#[test]
fn parses_openspec_single_task_and_change_scopes() {
    let task = parse(DispatchScopeRequest {
        change: Some("torcho-dispatch-scope".into()),
        leaf_id: Some("leaf-1".into()),
        ..DispatchScopeRequest::default()
    })
    .expect("openspec task should parse");
    assert_eq!(
        task,
        DispatchScope::Task(ResolvedMember {
            key: TaskKey::OpenSpec("torcho-dispatch-scope".into(), "leaf-1".into()),
            title: None,
            claim: None,
            topology: DispatchTopology::SerialSameAgent,
        })
    );
    assert!(!task.requires_distinct_worktrees());
    assert_eq!(task.member_keys(), vec![TaskKey::OpenSpec("torcho-dispatch-scope".into(), "leaf-1".into())]);

    let change = parse(DispatchScopeRequest {
        change: Some("torcho-dispatch-scope".into()),
        topology: Some(DispatchTopology::ParallelDisjointWorktrees),
        ..DispatchScopeRequest::default()
    })
    .expect("change scope should parse");
    assert_eq!(
        change,
        DispatchScope::Change {
            change: "torcho-dispatch-scope".into(),
            topology: DispatchTopology::ParallelDisjointWorktrees,
        }
    );
    assert!(change.requires_distinct_worktrees());
    assert!(change.member_keys().is_empty());
}

#[test]
fn parses_direct_single_task_and_rejects_dependencies_or_unscoped() {
    let ok = parse(DispatchScopeRequest {
        direct: true,
        task_id: Some("check-readme".into()),
        title: Some("Check README".into()),
        claim: Some(proven_claim(&["README.md"])),
        ..DispatchScopeRequest::default()
    })
    .expect("direct task should parse");
    assert_eq!(ok.member_keys(), vec![TaskKey::Direct("check-readme".into())]);

    let dep_err = parse(DispatchScopeRequest {
        direct: true,
        task_id: Some("check-readme".into()),
        claim: Some(proven_claim(&["README.md"])),
        dependencies: vec!["prev-task".into()],
        ..DispatchScopeRequest::default()
    })
    .expect_err("direct single-task mode must refuse dependency flags");
    assert_eq!(dep_err.kind, "invalid_params");

    let unscoped_err = parse(DispatchScopeRequest {
        direct: true,
        task_id: Some("check-readme".into()),
        claim: Some(ClaimSnapshot {
            scope: ClaimScope::Unscoped,
            files: Vec::new(),
            resources: Vec::new(),
            position: None,
        }),
        ..DispatchScopeRequest::default()
    })
    .expect_err("direct task must reject unscoped claim");
    assert_eq!(unscoped_err.kind, "invalid_params");

    let unflagged_err = parse(DispatchScopeRequest {
        task_id: Some("check-readme".into()),
        claim: Some(proven_claim(&["README.md"])),
        ..DispatchScopeRequest::default()
    })
    .expect_err("direct fields without direct=true must fail");
    assert_eq!(unflagged_err.kind, "invalid_params");

    let bad_id_err = parse(DispatchScopeRequest {
        direct: true,
        task_id: Some("-bad".into()),
        claim: Some(whole_repo_claim()),
        ..DispatchScopeRequest::default()
    })
    .expect_err("invalid direct task_id must fail");
    assert_eq!(bad_id_err.kind, "invalid_params");
}

#[test]
fn task_set_keeps_disjoint_namespaces_and_orders_edges() {
    let key_direct = TaskKey::Direct("same-name".into());
    let key_spec = TaskKey::OpenSpec("c1".into(), "same-name".into());
    let parsed = parse(DispatchScopeRequest {
        topology: Some(DispatchTopology::ParallelDisjointWorktrees),
        task_set: Some(vec![
            MemberSpec::Direct {
                task_id: "same-name".into(),
                title: Some("Direct one".into()),
                claim: proven_claim(&["docs/a.md"]),
            },
            MemberSpec::OpenSpec {
                change: "c1".into(),
                leaf_id: "same-name".into(),
                claim: Some(proven_claim(&["docs/b.md"])),
            },
        ]),
        edges: vec![ScopeEdge { from: key_spec.clone(), to: key_direct.clone() }],
        ..DispatchScopeRequest::default()
    })
    .expect("disjoint namespaces with equal text should coexist inside task_set");

    assert!(parsed.requires_distinct_worktrees());
    assert_eq!(parsed.member_keys(), vec![key_spec.clone(), key_direct.clone()]);
    if let DispatchScope::TaskSet { members, edges, .. } = parsed {
        assert_eq!(members[0].claim, Some(proven_claim(&["docs/b.md"])));
        assert_eq!(members[1].title.as_deref(), Some("Direct one"));
        assert_eq!(members[1].claim, Some(proven_claim(&["docs/a.md"])));
        assert_eq!(edges, vec![ScopeEdge { from: key_spec, to: key_direct }]);
    } else {
        panic!("expected TaskSet");
    }
}

#[test]
fn rejects_empty_duplicate_mixed_mode_and_invalid_edge_inputs() {
    let empty_req = parse(DispatchScopeRequest::default()).expect_err("empty request must fail");
    assert_eq!(empty_req.kind, "invalid_params");

    let leaf_only = parse(DispatchScopeRequest { leaf_id: Some("l1".into()), ..DispatchScopeRequest::default() })
        .expect_err("leaf_id without change must fail");
    assert_eq!(leaf_only.kind, "invalid_params");

    let blank_change = parse(DispatchScopeRequest { change: Some("   ".into()), ..DispatchScopeRequest::default() })
        .expect_err("blank change must fail");
    assert_eq!(blank_change.kind, "invalid_params");

    let empty_set = parse(DispatchScopeRequest { task_set: Some(Vec::new()), ..DispatchScopeRequest::default() })
        .expect_err("empty task_set must fail");
    assert_eq!(empty_set.kind, "invalid_params");

    let mixed_set = parse(DispatchScopeRequest {
        change: Some("c1".into()),
        task_set: Some(vec![MemberSpec::Direct { task_id: "t1".into(), title: None, claim: proven_claim(&["a.rs"]) }]),
        ..DispatchScopeRequest::default()
    })
    .expect_err("task_set mixed with change must fail");
    assert_eq!(mixed_set.kind, "invalid_params");

    let mixed_direct = parse(DispatchScopeRequest {
        direct: true,
        change: Some("c1".into()),
        task_id: Some("t1".into()),
        claim: Some(proven_claim(&["a.rs"])),
        ..DispatchScopeRequest::default()
    })
    .expect_err("direct mixed with change must fail");
    assert_eq!(mixed_direct.kind, "invalid_params");

    let dup_member = parse(DispatchScopeRequest {
        task_set: Some(vec![
            MemberSpec::Direct { task_id: "dup".into(), title: None, claim: proven_claim(&["a.rs"]) },
            MemberSpec::Direct { task_id: "dup".into(), title: None, claim: proven_claim(&["b.rs"]) },
        ]),
        ..DispatchScopeRequest::default()
    })
    .expect_err("duplicate task_set member must fail");
    assert_eq!(dup_member.kind, "invalid_params");

    let k1 = TaskKey::Direct("t1".into());
    let k2 = TaskKey::Direct("t2".into());
    let unknown = TaskKey::Direct("missing".into());

    let self_edge = parse(DispatchScopeRequest {
        task_set: Some(vec![MemberSpec::Direct { task_id: "t1".into(), title: None, claim: proven_claim(&["a.rs"]) }]),
        edges: vec![ScopeEdge { from: k1.clone(), to: k1.clone() }],
        ..DispatchScopeRequest::default()
    })
    .expect_err("self edge must fail");
    assert_eq!(self_edge.kind, "invalid_params");

    let missing_edge = parse(DispatchScopeRequest {
        task_set: Some(vec![MemberSpec::Direct { task_id: "t1".into(), title: None, claim: proven_claim(&["a.rs"]) }]),
        edges: vec![ScopeEdge { from: k1.clone(), to: unknown }],
        ..DispatchScopeRequest::default()
    })
    .expect_err("edge referencing unknown member must fail");
    assert_eq!(missing_edge.kind, "invalid_params");

    let dup_edge = parse(DispatchScopeRequest {
        task_set: Some(vec![
            MemberSpec::Direct { task_id: "t1".into(), title: None, claim: proven_claim(&["a.rs"]) },
            MemberSpec::Direct { task_id: "t2".into(), title: None, claim: proven_claim(&["b.rs"]) },
        ]),
        edges: vec![ScopeEdge { from: k1.clone(), to: k2.clone() }, ScopeEdge { from: k1.clone(), to: k2.clone() }],
        ..DispatchScopeRequest::default()
    })
    .expect_err("duplicate edge must fail");
    assert_eq!(dup_edge.kind, "invalid_params");

    let cycle_edge = parse(DispatchScopeRequest {
        task_set: Some(vec![
            MemberSpec::Direct { task_id: "t1".into(), title: None, claim: proven_claim(&["a.rs"]) },
            MemberSpec::Direct { task_id: "t2".into(), title: None, claim: proven_claim(&["b.rs"]) },
        ]),
        edges: vec![ScopeEdge { from: k1.clone(), to: k2.clone() }, ScopeEdge { from: k2, to: k1 }],
        ..DispatchScopeRequest::default()
    })
    .expect_err("cyclic edges must fail");
    assert_eq!(cycle_edge.kind, "invalid_params");
}

#[test]
fn rejects_invalid_write_scope_patterns_and_blank_resources() {
    let bad_pattern = parse(DispatchScopeRequest {
        direct: true,
        task_id: Some("t1".into()),
        claim: Some(proven_claim(&["../escape.rs"])),
        ..DispatchScopeRequest::default()
    })
    .expect_err("escaping pattern must fail");
    assert_eq!(bad_pattern.kind, "invalid_params");

    let blank_resource = parse(DispatchScopeRequest {
        task_set: Some(vec![MemberSpec::Direct {
            task_id: "t1".into(),
            title: None,
            claim: ClaimSnapshot {
                scope: ClaimScope::WholeRepository,
                files: Vec::new(),
                resources: vec!["   ".into()],
                position: None,
            },
        }]),
        ..DispatchScopeRequest::default()
    })
    .expect_err("blank resource token must fail");
    assert_eq!(blank_resource.kind, "invalid_params");

    let stray_edges = parse(DispatchScopeRequest {
        change: Some("c1".into()),
        edges: vec![ScopeEdge { from: TaskKey::Direct("a".into()), to: TaskKey::Direct("b".into()) }],
        ..DispatchScopeRequest::default()
    })
    .expect_err("edges without task_set must fail");
    assert_eq!(stray_edges.kind, "invalid_params");
}

fn unscoped_claim() -> ClaimSnapshot {
    ClaimSnapshot { scope: ClaimScope::Unscoped, files: Vec::new(), resources: Vec::new(), position: None }
}

fn patterns(scopes: &[&str]) -> WriteScope {
    WriteScope::Patterns(scopes.iter().map(|scope| scope.to_string()).collect())
}

#[test]
fn write_scope_covers_handles_unscoped_whole_repository_proven_and_empty() {
    let unscoped = unscoped_claim();
    assert_eq!(write_scope_covers(&patterns(&["crates/**"]), &unscoped), Err(WriteScopeViolation::UnscopedTask));
    assert_eq!(write_scope_covers(&WriteScope::Empty, &unscoped), Err(WriteScopeViolation::UnscopedTask));
    assert_eq!(write_scope_covers(&WriteScope::WholeRepository, &unscoped), Ok(()));

    let whole = whole_repo_claim();
    assert_eq!(write_scope_covers(&WriteScope::WholeRepository, &whole), Ok(()));
    assert_eq!(write_scope_covers(&patterns(&["**"]), &whole), Err(WriteScopeViolation::WholeRepositoryRequired));
    assert_eq!(write_scope_covers(&WriteScope::Empty, &whole), Err(WriteScopeViolation::NoWriteGrant));

    let proven = proven_claim(&["crates/herdr-core/src/lib.rs", "docs/a.md"]);
    assert_eq!(
        write_scope_covers(&patterns(&["crates/**"]), &proven),
        Err(WriteScopeViolation::OutOfScope { pattern: "docs/a.md".into() })
    );
    assert_eq!(write_scope_covers(&patterns(&["crates/**", "docs"]), &proven), Ok(()));
    assert_eq!(write_scope_covers(&WriteScope::WholeRepository, &proven), Ok(()));
    assert_eq!(write_scope_covers(&WriteScope::Empty, &proven), Err(WriteScopeViolation::NoWriteGrant));

    let docs_glob = proven_claim(&["docs/**"]);
    assert_eq!(
        write_scope_covers(&patterns(&["crates/**"]), &docs_glob),
        Err(WriteScopeViolation::OutOfScope { pattern: "docs/**".into() })
    );
    assert_eq!(write_scope_covers(&patterns(&["docs/**"]), &docs_glob), Ok(()));
}

#[test]
fn parse_with_write_scope_refuses_out_of_scope_claims_naming_the_path() {
    let narrow = patterns(&["crates/**"]);
    let direct = DispatchScopeRequest {
        direct: true,
        task_id: Some("docs-task".into()),
        claim: Some(proven_claim(&["crates/a.rs", "docs/b.md"])),
        ..DispatchScopeRequest::default()
    };
    let refused = parse_with_write_scope(direct.clone(), &narrow).expect_err("direct claim outside scope must fail");
    assert_eq!(refused.kind, "write_scope_out_of_scope");
    assert!(refused.message.contains("docs/b.md"), "{}", refused.message);
    parse_with_write_scope(direct.clone(), &patterns(&["crates/**", "docs"])).expect("covering scope parses");
    parse(direct).expect("parse without a narrower agent scope keeps working");

    let task_set = DispatchScopeRequest {
        task_set: Some(vec![
            MemberSpec::Direct { task_id: "t1".into(), title: None, claim: proven_claim(&["crates/a.rs"]) },
            MemberSpec::OpenSpec { change: "c1".into(), leaf_id: "l1".into(), claim: Some(proven_claim(&["docs/**"])) },
        ]),
        ..DispatchScopeRequest::default()
    };
    let refused_set =
        parse_with_write_scope(task_set.clone(), &narrow).expect_err("task_set member outside scope must fail");
    assert_eq!(refused_set.kind, "write_scope_out_of_scope");
    assert!(refused_set.message.contains("docs/**"), "{}", refused_set.message);
    parse_with_write_scope(task_set, &WriteScope::WholeRepository).expect("whole_repository scope covers every member");

    let whole = DispatchScopeRequest {
        direct: true,
        task_id: Some("whole".into()),
        claim: Some(whole_repo_claim()),
        ..DispatchScopeRequest::default()
    };
    let refused_whole = parse_with_write_scope(whole, &narrow).expect_err("whole repo needs whole repo grant");
    assert_eq!(refused_whole.kind, "write_scope_out_of_scope");
}
