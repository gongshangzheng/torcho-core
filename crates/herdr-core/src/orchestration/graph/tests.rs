use super::*;

fn leaf(position: &str, files: &[&str], resources: &[&str]) -> Leaf {
    Leaf {
        id: format!("id-{position}"),
        position: position.into(),
        title: format!("leaf {position}"),
        state: "TODO".into(),
        files: files.iter().map(|f| f.to_string()).collect(),
        resources: resources.iter().map(|r| r.to_string()).collect(),
        entry: Entry { ready: true, blocked_by: Vec::new() },
        ..Default::default()
    }
}

fn claim(one: &Leaf) -> Claim {
    Claim::of(one)
}

const SHA: &str = "509cdc987f23286acb27696605ab8e40e57f2369fdcf3de7446fda60627f25e9";

fn document(change: &str, nodes: &str) -> String {
    format!(
        r#"{{"change":"{change}","graph":{{"taskModel":"workflow-v1","sourcePath":"tasks.org","sourceSha256":"{SHA}","nodes":[{nodes}],"diagnostics":[]}},"root":{{"path":"/tmp","source":"nearest"}}}}"#
    )
}

fn ok(stdout: &str) -> Run {
    Run {
        command: command(Path::new("/tmp"), &Invocation::Graph { change: "c".into() }),
        status: Some(0),
        stdout: stdout.to_string(),
        stderr: String::new(),
    }
}

fn validation(valid: bool, issue: &str) -> String {
    if valid {
        r#"{"items":[{"id":"c","type":"change","valid":true,"issues":[]}]}"#.to_string()
    } else {
        format!(
            r#"{{"items":[{{"id":"c","type":"change","valid":false,"issues":[{{"level":"ERROR","message":"{issue}"}}]}}]}}"#
        )
    }
}

#[test]
fn reads_the_cli_document() {
    let nodes = r#"{"id":"p","position":"1","title":"parent","role":"parent","state":"TODO",
         "dependencies":[],"entry":{"ready":true,"blockedBy":[]}},
        {"id":"a","position":"1.1","title":"A","role":"leaf","state":"TODO","files":["crates/a/**"],
         "resources":["worktree/neomacs"],"taskRole":"reviewer","driver":"cargo test",
         "dependencies":[],"entry":{"ready":true,"blockedBy":[]},
         "delivery":{"delivered":false,"closed":false,"cancelled":false}}"#;
    let document = document("c", nodes);
    let captured = std::cell::RefCell::new(Vec::new());
    let reader: &Runner<'_> = &|checkout: &Path, invocation: &Invocation| {
        let Invocation::Graph { change } = invocation else { panic!("expected graph invocation: {invocation:?}") };
        captured.borrow_mut().push((checkout.display().to_string(), format!("internal-graph change={change}")));
        ok(&document)
    };
    let target = Target { checkout: Path::new("/tmp"), change: "c" };
    let snapshot = read_snapshot(&target, reader).expect("the CLI answered");
    let leaves = &snapshot.leaves;
    let plain = read(&target, reader).expect("read keeps the leaves");
    let call = ("/tmp".to_string(), "internal-graph change=c".to_string());
    assert_eq!(
        captured.into_inner(),
        vec![call.clone(), call],
        "every read uses the internal graph interface for the change"
    );
    assert_eq!(snapshot.source_sha256, SHA, "the document's sourceSha256 is exposed on the snapshot");
    assert_eq!(leaves.len(), 1, "a parent node is not a leaf");
    let one = &leaves[0];
    assert_eq!((one.position.as_str(), one.state.as_str()), ("1.1", "TODO"));
    assert_eq!(one.files, vec!["crates/a/**".to_string()]);
    assert_eq!(one.resources, vec!["worktree/neomacs".to_string()]);
    assert_eq!(one.task_role.as_deref(), Some("reviewer"), "the leaf's own :ROLE: is taskRole");
    assert_eq!(one.driver.as_deref(), Some("cargo test"));
    assert!(startable(one));
    assert_eq!(plain, *leaves, "read is read_snapshot without the sha");
}

#[test]
fn a_node_without_admission_fields_is_a_typed_refusal() {
    // The minimal payload (no `--full`) omits entry, properties, files and resources.
    let minimal =
        document("c", r#"{"id":"a","position":"1.1","title":"A","role":"leaf","state":"TODO","dependencies":[]}"#);
    let reader = |_: &Path, _: &Invocation| ok(&minimal);
    let err = read(&Target { checkout: Path::new("/tmp"), change: "c" }, &reader)
        .expect_err("a leaf without the admission fields cannot be read as claiming nothing");
    assert_eq!(err.kind, KIND_UNREADABLE, "{}", err.message);
    assert!(err.message.contains("`entry`"), "names the missing entry field: {}", err.message);
    assert!(err.message.contains("--full"), "names the cause: {}", err.message);
    assert!(err.message.contains("1.1"), "names the node: {}", err.message);

    // Omitting `files` or `resources` without `properties` refuses.
    for (field, node) in [
        ("files", r#"{"id":"a","role":"leaf","resources":[],"entry":{"ready":true,"blockedBy":[]}}"#),
        ("resources", r#"{"id":"a","role":"leaf","files":[],"entry":{"ready":true,"blockedBy":[]}}"#),
        ("entry", r#"{"id":"a","role":"leaf","files":[],"resources":[]}"#),
        (
            "files",
            r#"{"id":"a","role":"leaf","resources":[],"entry":{"ready":true,"blockedBy":[]},"properties":{"ID":"a","FILES":"src/a.rs"}}"#,
        ),
        (
            "resources",
            r#"{"id":"a","role":"leaf","files":[],"entry":{"ready":true,"blockedBy":[]},"properties":{"ID":"a","RESOURCES":"gpu"}}"#,
        ),
        (
            "files",
            r#"{"id":"a","role":"leaf","files":null,"resources":[],"entry":{"ready":true,"blockedBy":[]},"properties":{"ID":"a"}}"#,
        ),
        (
            "resources",
            r#"{"id":"a","role":"leaf","files":[],"resources":null,"entry":{"ready":true,"blockedBy":[]},"properties":{"ID":"a"}}"#,
        ),
        ("entry", r#"{"id":"a","role":"leaf","files":[],"resources":[],"entry":null,"properties":{"ID":"a"}}"#),
        (
            "properties",
            r#"{"id":"a","role":"leaf","files":[],"resources":[],"entry":{"ready":true,"blockedBy":[]},"properties":null}"#,
        ),
    ] {
        let err = read(&Target { checkout: Path::new("/tmp"), change: "c" }, &|_: &Path, _: &Invocation| {
            ok(&document("c", node))
        })
        .expect_err("a missing or null admission field refuses");
        assert_eq!(err.kind, KIND_UNREADABLE, "{field}: {}", err.message);
        assert!(err.message.contains(&format!("`{field}`")), "{field}: {}", err.message);
    }
    // A partial `entry` object is a document that cannot be read, never a leaf with an open gate.
    let half_entry = document("c", r#"{"id":"a","role":"leaf","files":[],"resources":[],"entry":{"blockedBy":[]}}"#);
    let err = read(&Target { checkout: Path::new("/tmp"), change: "c" }, &|_: &Path, _: &Invocation| ok(&half_entry))
        .expect_err("an entry without `ready` refuses");
    assert_eq!(err.kind, KIND_UNREADABLE, "{}", err.message);
    assert!(err.message.contains("ready"), "{}", err.message);

    // Real tspec 0.1.0 `--full` omits `files` and `resources` when those properties are unset,
    // while always emitting `entry` and `properties`.
    let real_bare_and_partial = document(
        "c",
        r#"{"id":"l0","position":"1.1","role":"leaf","state":"TODO","entry":{"ready":true,"blockedBy":[]},"properties":{"ID":"l0"}},
           {"id":"l1","position":"1.2","role":"leaf","state":"TODO","files":["src/a.rs"],"entry":{"ready":true,"blockedBy":[]},"properties":{"ID":"l1","FILES":"src/a.rs"}}"#,
    );
    let leaves = read(&Target { checkout: Path::new("/tmp"), change: "c" }, &|_: &Path, _: &Invocation| {
        ok(&real_bare_and_partial)
    })
    .expect("omitted unset files/resources are accepted when properties proves them absent");
    assert_eq!(leaves.len(), 2);
    assert!(leaves[0].files.is_empty() && leaves[0].resources.is_empty());
    assert_eq!(leaves[1].files, vec!["src/a.rs".to_string()]);
    assert!(leaves[1].resources.is_empty());

    // A parent is not a leaf: its missing admission fields are not an error.
    let parent_only = document("c", r#"{"id":"p","role":"parent"}"#);
    assert_eq!(
        read(&Target { checkout: Path::new("/tmp"), change: "c" }, &|_: &Path, _: &Invocation| ok(&parent_only))
            .expect("no leaf, no admission field needed"),
        Vec::<Leaf>::new()
    );
}

#[test]
fn a_document_without_source_sha_is_unreadable() {
    for doc in [
        r#"{"change":"c","graph":{"nodes":[],"diagnostics":[]}}"#,
        r#"{"change":"c","graph":{"sourceSha256":"","nodes":[],"diagnostics":[]}}"#,
        r#"{"change":"c","graph":{"sourceSha256":"   ","nodes":[],"diagnostics":[]}}"#,
    ] {
        let err = read(&Target { checkout: Path::new("/tmp"), change: "c" }, &|_: &Path, _: &Invocation| ok(doc))
            .expect_err("a document with no sourceSha256 names no snapshot");
        assert_eq!(err.kind, KIND_UNREADABLE, "{doc}");
        assert!(err.message.contains("sourceSha256"), "{doc}: {}", err.message);
    }
}

#[test]
fn one_checkout_reads_many_changes_without_writing_into_the_repository() {
    let root = std::env::temp_dir().join(format!("hc-graph-many-{}", crate::platform::random_hex()));
    let change_a = root.join(".torcho/tspec/changes/alpha");
    let change_b = root.join(".torcho/tspec/changes/beta");
    std::fs::create_dir_all(&change_a).unwrap();
    std::fs::create_dir_all(&change_b).unwrap();
    std::fs::write(change_a.join("tasks.org"), "* TODO a\n").unwrap();
    std::fs::write(change_b.join("tasks.org"), "* TODO b\n").unwrap();
    let before = walk(&root, "");

    let captured = std::cell::RefCell::new(Vec::new());
    let reader: &Runner<'_> = &|checkout: &Path, invocation: &Invocation| {
        let Invocation::Graph { change } = invocation else { panic!("expected graph invocation: {invocation:?}") };
        let change = change.clone();
        captured.borrow_mut().push((checkout.display().to_string(), format!("internal-graph change={change}")));
        let node = format!(
            r#"{{"id":"leaf-{change}","position":"1","title":"{change}","role":"leaf","state":"TODO","files":[],"resources":[],"entry":{{"ready":true,"blockedBy":[]}}}}"#
        );
        let doc = document(&change, &node).replace(
            SHA,
            if change == "beta" { "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb" } else { SHA },
        );
        ok(&doc)
    };
    let snapshots = read_many(&root, &["alpha", "beta"], reader);
    assert_eq!(
        captured.into_inner(),
        vec![
            (root.display().to_string(), "internal-graph change=alpha".to_string()),
            (root.display().to_string(), "internal-graph change=beta".to_string()),
        ],
        "one internal graph read per change, all against the same checkout"
    );
    let alpha = snapshots["alpha"].as_ref().expect("alpha read");
    assert_eq!(alpha.source_sha256, SHA);
    assert_eq!(alpha.leaves[0].id, "leaf-alpha");
    assert_eq!(
        snapshots["beta"].as_ref().expect("beta read").source_sha256,
        "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"
    );

    assert_eq!(before, walk(&root, ""), "reading writes nothing into the checkout, no task-graph.json or graph.json");
    std::fs::remove_dir_all(&root).unwrap();
}

/// Every file under `root`, or only those named `name` when it is not empty.
fn walk(root: &Path, name: &str) -> Vec<PathBuf> {
    let mut found = Vec::new();
    let mut stack = vec![root.to_path_buf()];
    while let Some(dir) = stack.pop() {
        for entry in std::fs::read_dir(&dir).into_iter().flatten().flatten() {
            let path = entry.path();
            if path.is_dir() {
                stack.push(path);
            } else if name.is_empty() || path.file_name().is_some_and(|f| f == name) {
                found.push(path);
            }
        }
    }
    found.sort();
    found
}

#[test]
fn one_unreadable_change_refuses_only_its_own_entry() {
    let reader = |_: &Path, invocation: &Invocation| {
        let Invocation::Graph { change } = invocation else { panic!("expected graph invocation: {invocation:?}") };
        if change == "broken" {
            Run { status: Some(1), stderr: "Change 'broken' not found".into(), ..ok("") }
        } else {
            ok(&document(
                change,
                r#"{"id":"a","role":"leaf","files":[],"resources":[],"entry":{"ready":true,"blockedBy":[]}}"#,
            ))
        }
    };
    let snapshots = read_many(Path::new("/tmp"), &["fine", "broken"], &reader);
    assert_eq!(snapshots["fine"].as_ref().expect("fine read").leaves.len(), 1);
    assert_eq!(snapshots["broken"].as_ref().expect_err("broken refuses").kind, KIND_UNAVAILABLE);
}

#[test]
fn startable_needs_todo_and_the_entry_gate() {
    let mut one = leaf("1.1", &["a.rs"], &[]);
    assert!(startable(&one), "a TODO leaf with an open gate is startable");
    one.state = "DOING".into();
    assert!(!startable(&one), "a DOING leaf holds the program that exists; entry.ready is true for it");
    one.state = "ABORTED".into();
    assert!(!startable(&one), "an ABORTED leaf is not startable though its own gate is open");
    one.state = "TODO".into();
    one.entry.ready = false;
    assert!(!startable(&one), "a closed entry gate blocks the leaf");
    one.entry.ready = true;
    one.delivery.closed = true;
    assert!(!startable(&one), "a closed leaf is not startable");
}

#[test]
fn error_envelope_is_a_refusal() {
    let envelope =
        r#"{"status":[{"severity":"error","code":"task_error","message":"WAITING is only allowed on parent tasks"}]}"#;
    let reader = |_: &Path, _: &Invocation| Run {
        command: command(Path::new("/tmp"), &Invocation::Graph { change: "c".into() }),
        status: Some(0),
        stdout: envelope.to_string(),
        stderr: String::new(),
    };
    let err =
        read(&Target { checkout: Path::new("/tmp"), change: "c" }, &reader).expect_err("an envelope is not a graph");
    assert_eq!(err.kind, KIND_UNREADABLE);
    assert_eq!(err.kind, "tspec_unreadable");
    assert!(err.message.contains("task_error"), "names the code: {}", err.message);
    assert!(err.message.contains("WAITING is only allowed"), "names the CLI's message: {}", err.message);
    assert!(err.message.contains("internal graph bridge"), "names the command: {}", err.message);
}

#[test]
fn unparsable_document_is_a_refusal() {
    let reader = |_: &Path, _: &Invocation| Run {
        command: command(Path::new("/tmp"), &Invocation::Graph { change: "c".into() }),
        status: Some(0),
        stdout: "not a document".to_string(),
        stderr: String::new(),
    };
    let err = read(&Target { checkout: Path::new("/tmp"), change: "c" }, &reader).expect_err("garbage is not a graph");
    assert_eq!(err.kind, KIND_UNREADABLE);
    assert_eq!(err.kind, "tspec_unreadable");
    assert!(err.message.contains("cannot be read"), "{}", err.message);
}

#[test]
fn missing_binary_is_a_refusal() {
    let reader = |_: &Path, _: &Invocation| Run {
        command: command(Path::new("/tmp"), &Invocation::Graph { change: "c".into() }),
        status: None,
        stdout: String::new(),
        stderr: "No such file or directory (os error 2)".to_string(),
    };
    let err = read(&Target { checkout: Path::new("/tmp"), change: "c" }, &reader).expect_err("no tool is no answer");
    assert_eq!(err.kind, KIND_UNAVAILABLE);
    assert_eq!(err.kind, "tspec_unavailable");
    assert!(err.message.contains("no exit status"), "{}", err.message);
    assert!(err.message.contains("No such file"), "names the stderr: {}", err.message);
}

#[test]
fn a_failing_command_reports_its_exit_status() {
    let reader = |_: &Path, _: &Invocation| Run {
        command: command(Path::new("/tmp"), &Invocation::Graph { change: "c".into() }),
        status: Some(1),
        stdout: String::new(),
        stderr: "Change 'c' not found".to_string(),
    };
    let err = read(&Target { checkout: Path::new("/tmp"), change: "c" }, &reader).expect_err("exit 1 is a refusal");
    assert_eq!(err.kind, KIND_UNAVAILABLE);
    assert_eq!(err.kind, "tspec_unavailable");
    assert!(err.message.contains("exit status 1"), "{}", err.message);
    assert!(err.message.contains("Change 'c' not found"), "{}", err.message);
}

#[test]
fn accepted_reads_the_validation_report() {
    let captured = std::cell::RefCell::new(Vec::new());
    let report = validation(true, "");
    let reader: &Runner<'_> = &|_: &Path, invocation: &Invocation| {
        let Invocation::Tspec(args) = invocation else { panic!("expected validate invocation: {invocation:?}") };
        captured.borrow_mut().push(args.join(" "));
        ok(&report)
    };
    accepted(&Target { checkout: Path::new("/tmp"), change: "c" }, reader).expect("an accepted change");
    assert_eq!(captured.into_inner(), vec!["change validate c --strict --json".to_string()]);

    let reader = |_: &Path, _: &Invocation| ok(&validation(false, "Change must have at least one delta"));
    let err = accepted(&Target { checkout: Path::new("/tmp"), change: "c" }, &reader)
        .expect_err("an unacceptable change is refused");
    assert_eq!(err.kind, KIND_UNACCEPTED);
    assert!(err.message.contains("at least one delta"), "names the issue: {}", err.message);
    assert!(err.message.contains("change c is not accepted"), "names the change: {}", err.message);
}

#[test]
fn a_validation_that_cannot_run_is_unavailable() {
    let reader = |_: &Path, _: &Invocation| Run {
        command: "tspec change validate c --strict --json -C /tmp".into(),
        status: Some(1),
        stdout: String::new(),
        stderr: "Error: no such command".to_string(),
    };
    let err = accepted(&Target { checkout: Path::new("/tmp"), change: "c" }, &reader).expect_err("exit 1 refuses");
    assert_eq!(err.kind, KIND_UNAVAILABLE);
    assert_eq!(err.kind, "tspec_unavailable");
    assert!(err.message.contains("tspec change validate c --strict --json"), "names the command: {}", err.message);
    assert!(err.message.contains("exit status 1"), "names the status: {}", err.message);
    assert!(err.message.contains("no such command"), "names the stderr: {}", err.message);
}

#[test]
fn dependencies_block_as_the_cli_says() {
    let one = Leaf {
        id: "b".into(),
        position: "1.2".into(),
        state: "TODO".into(),
        entry: Entry { ready: false, blocked_by: vec![Blocker { dependency: "a".into(), reason: "cancelled".into() }] },
        ..Default::default()
    };
    assert!(!startable(&one));
    assert_eq!(one.entry.blocked_by[0].dependency, "a");
    assert_eq!(one.entry.blocked_by[0].reason, "cancelled");
    let done_without_evidence = Leaf { state: "DONE".into(), delivery: Delivery::default(), ..one };
    assert!(!startable(&done_without_evidence), "state DONE alone is not startable");
    assert!(!delivered(&done_without_evidence), "DONE without evidence is not delivered");
}

#[test]
fn globs_stay_disjoint() {
    let left = claim(&leaf("1.1", &["crates/herdr-core/src/orchestration/graph.rs"], &[]));
    let right = claim(&leaf("1.2", &["crates/herdr-core/src/orchestration/admission.rs"], &[]));
    assert_eq!(left.scope, Scope::Proven);
    assert!(conflict(&left, &right, HeldBy::Leaf { leaf: "x".into(), position: "1.2".into() }).is_none());
    let rider = Claim { scope: Scope::WholeRepository, patterns: Vec::new(), ..right };
    let err = conflict(&left, &rider, HeldBy::Leaf { leaf: "y".into(), position: "1.3".into() })
        .expect("a whole-repository scope conflicts with a proven one");
    assert_eq!(err.crash, Crash::WholeAgainst { pattern: "crates/herdr-core/src/orchestration/graph.rs".into() });
}

#[test]
fn missing_scope_claims_nothing() {
    let empty = claim(&leaf("1.1", &[], &[]));
    assert_eq!(empty.scope, Scope::Unscoped);
    let anything = claim(&leaf("1.2", &["src/lib.rs"], &[]));
    let held = HeldBy::Leaf { leaf: empty.leaf.clone(), position: "1.1".into() };
    assert!(
        conflict(&anything, &empty, held.clone()).is_none(),
        "a leaf without :FILES: conflicts with no proven write scope"
    );
    let other = claim(&leaf("1.3", &[], &[]));
    assert!(conflict(&empty, &other, held.clone()).is_none(), "two unscoped leaves do not conflict");
    let whole = Claim { scope: Scope::WholeRepository, patterns: Vec::new(), ..other };
    assert!(conflict(&empty, &whole, held).is_none(), "an unscoped leaf conflicts with a whole-repository scope too");
    assert_eq!(
        crate::orchestration::run::ClaimSnapshot::from_graph(&empty).scope,
        crate::orchestration::run::ClaimScope::Unscoped,
        "the frozen snapshot keeps the unscoped reading"
    );
}

#[test]
fn missing_scope_still_shares_resource_exclusions() {
    let one = claim(&leaf("1.1", &[], &["gpu"]));
    let two = claim(&leaf("1.2", &[], &["gpu"]));
    let err = conflict(&two, &one, HeldBy::Leaf { leaf: one.leaf.clone(), position: "1.1".into() })
        .expect("a shared token serializes unscoped leaves");
    assert_eq!(err.crash, Crash::Resource { token: "gpu".into() });
}

#[test]
fn unprovable_scope_is_whole_repository() {
    for declared in ["/etc/passwd", "../escape.rs", "a//b.rs", "C:/windows.rs", "!crates/**", "a\0b.rs"] {
        let one = claim(&leaf("1.1", &[declared], &[]));
        assert_eq!(one.scope, Scope::WholeRepository, "{declared} is not provable");
    }
    let blocked = claim(&leaf("1.1", &["/etc/passwd"], &[]));
    let anything = claim(&leaf("1.2", &["src/lib.rs"], &[]));
    let err = conflict(&anything, &blocked, HeldBy::Leaf { leaf: blocked.leaf.clone(), position: "1.1".into() })
        .expect("an unprovable scope conflicts with a proven one");
    assert_eq!(err.crash, Crash::WholeAgainst { pattern: "src/lib.rs".into() });
    let other = claim(&leaf("1.3", &["!crates/**"], &[]));
    let both = conflict(&blocked, &other, HeldBy::Leaf { leaf: other.leaf.clone(), position: "1.3".into() })
        .expect("two unprovable scopes conflict");
    assert_eq!(both.crash, Crash::WholeRepository);
}

#[test]
fn a_shared_resource_conflicts() {
    let one = claim(&leaf("1.1", &["a.rs"], &["gpu"]));
    let two = claim(&leaf("1.2", &["b.rs"], &["gpu"]));
    let err = conflict(&two, &one, HeldBy::Leaf { leaf: one.leaf.clone(), position: "1.1".into() })
        .expect("a shared token serializes");
    assert_eq!(err.crash, Crash::Resource { token: "gpu".into() });
    assert!(err.detail().contains("gpu"), "{}", err.detail());
    let three = claim(&leaf("1.3", &["c.rs"], &["db"]));
    assert!(conflict(&three, &one, HeldBy::Leaf { leaf: one.leaf.clone(), position: "1.1".into() }).is_none());
}

#[test]
fn checkout_token_names_the_workspace() {
    let one = leaf("1.1", &["a.rs"], &["worktree/neomacs"]);
    assert_eq!(checkout(&one), Ok(Some("neomacs".into())));
    let plain = leaf("1.2", &["b.rs"], &["gpu"]);
    assert_eq!(checkout(&plain), Ok(None));
    let shared = claim(&leaf("1.3", &["c.rs"], &["worktree/neomacs"]));
    let first = claim(&one);
    let err = conflict(&shared, &first, HeldBy::Leaf { leaf: first.leaf.clone(), position: "1.1".into() })
        .expect("one checkout is one writer at a time");
    assert_eq!(err.crash, Crash::Resource { token: "worktree/neomacs".into() });
}

#[test]
fn an_ambiguous_checkout_token_is_reported() {
    let two = leaf("1.1", &["a.rs"], &["worktree/one", "worktree/two"]);
    let error = checkout(&two).expect_err("two checkouts cannot both be the workspace");
    assert!(error.contains("2 different checkouts"), "{error}");
    assert!(error.contains("worktree/one") && error.contains("worktree/two"), "{error}");
    let empty = leaf("1.2", &["b.rs"], &["worktree/"]);
    assert!(checkout(&empty).is_err(), "an empty name names no checkout");
}

#[test]
fn a_conflict_names_the_holder_and_the_commands() {
    let candidate = claim(&leaf("3.2", &["crates/herdr-core/src/orchestration/admission.rs"], &[]));
    let holder = claim(&leaf("3.4", &["crates/herdr-core/src/orchestration/*.rs"], &[]));
    let conflict = conflict(
        &candidate,
        &holder,
        HeldBy::Run {
            run_id: "0123456789abcdef01234567".into(),
            attempt: 1,
            state: "Executing".into(),
            leaf: holder.leaf.clone(),
            position: "3.4".into(),
        },
    )
    .expect("a path and a glob over it intersect");
    assert_eq!(conflict.wait.as_deref(), Some("torcho wait 0123456789abcdef01234567"));
    assert_eq!(conflict.cancel.as_deref(), Some("torcho run cancel 0123456789abcdef01234567"));
    let detail = conflict.detail();
    assert!(detail.contains("0123456789abcdef01234567"), "{detail}");
    assert!(detail.contains("3.2"), "{detail}");
    assert!(detail.contains("admission.rs"), "{detail}");
    assert!(detail.contains("orchestration/*.rs"), "{detail}");
}

fn held_plan() -> crate::orchestration::admission::TargetResult {
    use crate::orchestration::admission::{Admission, Capacity, Held, HeldReason, TargetResult};
    TargetResult {
        repo_id: "repo1".into(),
        change: "c".into(),
        capacity: Some(Capacity { window: 2, slots_in_use: 0, ..Capacity::default() }),
        ready: vec![Admission {
            key: crate::orchestration::run::TaskKey::OpenSpec("c".into(), "id-1.1".into()),
            repo_id: "repo1".into(),
            claim: crate::orchestration::run::ClaimSnapshot {
                scope: crate::orchestration::run::ClaimScope::Proven,
                files: vec!["a.rs".into()],
                resources: Vec::new(),
                position: Some("1.1".into()),
            },
            change: "c".into(),
            leaf: "id-1.1".into(),
            position: "1.1".into(),
            workspace_name: "1.1".into(),
            role: "worker".into(),
            driver: Some("cargo test".into()),
            patterns: vec!["a.rs".into()],
            resources: Vec::new(),
            slot: 0,
            reused_agent_uuid: None,
            reuse_refused: None,
        }],
        not_admitted: vec![Held {
            key: crate::orchestration::run::TaskKey::OpenSpec("c".into(), "id-1.3".into()),
            leaf: "id-1.3".into(),
            position: "1.3".into(),
            reason: HeldReason::WindowFull,
            detail: "the window of 2 is full".into(),
            conflict: None,
        }],
        refusal: None,
        agent_scopes: BTreeMap::new(),
    }
}

#[test]
fn report_explains_a_held_leaf() {
    let mut one = leaf("1.1", &["a.rs"], &[]);
    one.task_role = Some("reviewer".into());
    one.driver = Some("cargo test".into());
    let blocked = Leaf {
        id: "id-1.2".into(),
        position: "1.2".into(),
        title: "blocked".into(),
        state: "TODO".into(),
        entry: Entry {
            ready: false,
            blocked_by: vec![Blocker { dependency: "id-1.1".into(), reason: "not_delivered".into() }],
        },
        ..Default::default()
    };
    let mut waiting = leaf("1.3", &["c.rs"], &["worktree/neomacs"]);
    waiting.id = "id-1.3".into();
    let source = Ok(GraphFacts { leaves: vec![one, blocked, waiting], accepted: Ok(()) });
    let report = report("c", "repo1", &source, &held_plan(), &[], 1_000);
    assert_eq!(report.counts.leaves, 3);
    assert_eq!(report.counts.admitted, 1);
    assert_eq!(report.counts.held, 1);
    assert_eq!(report.counts.blocked, 1);
    assert_eq!(report.evaluated_ms, 1_000);
    let admitted = &report.leaves[0];
    assert_eq!((admitted.admission.as_str(), admitted.readiness.as_str()), ("admitted", "ready"));
    assert_eq!(admitted.slot, Some(0));
    assert_eq!(admitted.role.as_deref(), Some("reviewer"));
    assert_eq!(admitted.driver.as_deref(), Some("cargo test"));
    let blocked = &report.leaves[1];
    assert_eq!((blocked.admission.as_str(), blocked.readiness.as_str()), ("not_startable", "blocked"));
    assert_eq!(blocked.blocked_by[0].reason, "not_delivered", "the blocker names the CLI's reason");
    assert_eq!(blocked.blocked_by[0].dependency, "id-1.1");
    let waiting = &report.leaves[2];
    assert_eq!((waiting.admission.as_str(), waiting.readiness.as_str()), ("held", "ready"));
    assert_eq!(waiting.reason.as_deref(), Some("window_full"));
    assert_eq!(waiting.checkout.as_deref(), Some("neomacs"), "the checkout token is the workspace name");
    assert_eq!(waiting.detail, "the window of 2 is full");
}

#[test]
fn report_is_read_only() {
    let one = leaf("1.1", &["a.rs"], &[]);
    let source = Ok(GraphFacts { leaves: vec![one], accepted: Ok(()) });
    let first = report("c", "repo1", &source, &held_plan(), &[], 1_000);
    let second = report("c", "repo1", &source, &held_plan(), &[], 1_000);
    assert_eq!(first, second, "the report is a function of its inputs");
    let encoded = serde_json::to_vec(&first).expect("serializes");
    assert_eq!(encoded, serde_json::to_vec(&second).expect("serializes"), "byte for byte, including the order");
    let json: serde_json::Value = serde_json::from_slice(&encoded).expect("json");
    assert!(json.get("capacity").is_some() && json.get("refusal").is_none() && json.get("sample_failure").is_none());
    let leaf_json = &json["leaves"][0];
    assert_eq!(leaf_json["id"], "id-1.1");
    assert!(leaf_json.get("leaf").is_none() && leaf_json.get("position").is_none());
    assert!(leaf_json.get("blocked_by").is_none() && leaf_json.get("run").is_none());
}

#[test]
fn report_marks_a_direct_holder_without_a_direct_row() {
    use crate::orchestration::admission::{Held, HeldReason, LiveRun, TargetResult};
    use crate::orchestration::core_sm::NodeState;
    use crate::orchestration::run::TaskKey;

    let one = leaf("1.1", &["crates/x/a.rs"], &[]);
    let source = Ok(GraphFacts { leaves: vec![one], accepted: Ok(()) });
    let conflict = Conflict {
        candidate: "id-1.1".into(),
        candidate_position: "1.1".into(),
        holder: HeldBy::Run {
            run_id: "directrun1".into(),
            attempt: 1,
            state: "Executing".into(),
            leaf: "check-x".into(),
            position: "check-x".into(),
        },
        crash: Crash::WholeAgainst { pattern: "crates/x/a.rs".into() },
        wait: Some("torcho wait directrun1".into()),
        cancel: Some("torcho run cancel directrun1".into()),
    };
    let result = TargetResult {
        repo_id: "repo1".into(),
        change: "c".into(),
        capacity: None,
        ready: Vec::new(),
        not_admitted: vec![Held {
            key: TaskKey::OpenSpec("c".into(), "id-1.1".into()),
            leaf: "id-1.1".into(),
            position: "1.1".into(),
            reason: HeldReason::WriteDomainConflict,
            detail: conflict.detail(),
            conflict: Some(conflict),
        }],
        refusal: None,
        agent_scopes: BTreeMap::new(),
    };
    let direct_run = LiveRun {
        run_id: "directrun1".into(),
        attempt: 1,
        state: NodeState::Active,
        change: String::new(),
        leaf: "check-x".into(),
        key: TaskKey::Direct("check-x".into()),
        repo_id: Some("repo1".into()),
        terminal: Some("t9".into()),
    };
    // Same leaf text as the graph leaf, but a direct key: not the leaf's run.
    let same_text_direct = LiveRun {
        run_id: "directrun2".into(),
        attempt: 1,
        state: NodeState::Active,
        change: String::new(),
        leaf: "id-1.1".into(),
        key: TaskKey::Direct("id-1.1".into()),
        repo_id: Some("repo1".into()),
        terminal: Some("t10".into()),
    };
    let report = report("c", "repo1", &source, &result, &[direct_run, same_text_direct], 1_000);
    assert_eq!(report.leaves.len(), 1, "no direct candidate gets a graph row");
    let row = &report.leaves[0];
    assert_eq!(row.run, None, "a direct run never occupies the leaf's run field");
    assert_eq!(row.conflicts.len(), 1);
    match &row.conflicts[0].holder {
        HeldBy::Run { run_id, .. } => assert_eq!(run_id, "directrun1", "the direct holder is named in the conflict"),
        other => panic!("holder is the direct run, got {other:?}"),
    }
    assert!(row.detail.contains("directrun1"), "{}", row.detail);
}

#[tokio::test]
async fn zero_timeout_returns_unavailable_error() {
    let dir = std::env::temp_dir();
    let run = run_async_with_timeout(&dir, &["--version"], std::time::Duration::ZERO).await;
    assert_eq!(run.status, None);
    assert!(run.stderr.contains("timed out"), "{}", run.stderr);
    let err = parse_read_output(&run).expect_err("timed out run must fail");
    assert_eq!(err.kind, KIND_UNAVAILABLE);
}

static TEST_CACHE: LazyLock<ContentCache<u32>> = LazyLock::new(ContentCache::new);

#[test]
fn content_key_tracks_change_and_spec_bytes_and_arguments() {
    let root = std::env::temp_dir().join(format!("hc-graph-cache-{}", crate::platform::random_hex()));
    let change = root.join(".torcho/tspec/changes/demo");
    std::fs::create_dir_all(&change).unwrap();
    std::fs::create_dir_all(root.join(".torcho/tspec/specs/demo")).unwrap();
    std::fs::write(change.join("tasks.org"), "* TODO a\n").unwrap();
    std::fs::write(root.join(".torcho/tspec/specs/demo/spec.org"), "spec one\n").unwrap();
    let target = Target { checkout: &root, change: "demo" };
    let args = graph_args("demo");
    let first = content_key_with_override(&target, &args, None).expect("key");
    assert_eq!(Some(first.clone()), content_key_with_override(&target, &args, None), "same bytes and args, same key");
    assert_ne!(
        Some(first.clone()),
        content_key_with_override(&target, &validate_args("demo"), None),
        "args are part of the key"
    );
    assert_ne!(
        Some(first.clone()),
        content_key_with_override(&Target { checkout: &root, change: "other" }, &args, None)
    );

    std::fs::write(change.join("tasks.org"), "* TODO a\n** TODO b\n").unwrap();
    let edited_change = content_key_with_override(&target, &args, None).expect("key");
    assert_ne!(first, edited_change, "a change edit invalidates the key");
    std::fs::write(root.join(".torcho/tspec/specs/demo/spec.org"), "spec two\n").unwrap();
    assert_ne!(
        edited_change,
        content_key_with_override(&target, &args, None).expect("key"),
        "a spec edit invalidates the key"
    );

    let custom = root.join("custom/tspec/changes/demo");
    std::fs::create_dir_all(&custom).unwrap();
    std::fs::write(custom.join("tasks.org"), "* TODO a\n** TODO b\n").unwrap();
    let custom_key =
        content_key_with_override(&target, &args, Some(std::ffi::OsStr::new("custom/tspec"))).expect("override key");
    assert_ne!(edited_change, custom_key, "planning root override is part of the key");
    assert_eq!(
        content_key_with_override(&target, &args, Some(std::ffi::OsStr::new("../escape"))),
        None,
        "escaping TSPEC_DIR disables cache"
    );
    std::fs::remove_dir_all(&root).unwrap();
}

#[test]
fn planning_dir_prefers_override_then_torcho_tspec_then_tspec() {
    let root = std::env::temp_dir().join(format!("hc-graph-root-{}", crate::platform::random_hex()));
    std::fs::create_dir_all(&root).unwrap();
    assert_eq!(resolve_planning_dir_with_override(&root, None), None);
    assert_eq!(apply_planning_dir_env(&root, None), None);

    std::fs::create_dir_all(root.join("tspec")).unwrap();
    assert_eq!(resolve_planning_dir_with_override(&root, None), Some(PathBuf::from("tspec")));
    assert_eq!(apply_planning_dir_env(&root, None), None);

    std::fs::create_dir_all(root.join(".torcho/tspec")).unwrap();
    assert_eq!(resolve_planning_dir_with_override(&root, None), Some(PathBuf::from(".torcho/tspec")));
    assert_eq!(apply_planning_dir_env(&root, None), Some(".torcho/tspec"));

    assert_eq!(
        resolve_planning_dir_with_override(&root, Some(std::ffi::OsStr::new("custom/planning"))),
        Some(PathBuf::from("custom/planning"))
    );
    assert_eq!(apply_planning_dir_env(&root, Some(std::ffi::OsStr::new("custom/planning"))), None);
    assert_eq!(resolve_planning_dir_with_override(&root, Some(std::ffi::OsStr::new("/abs"))), None);
    assert_eq!(resolve_planning_dir_with_override(&root, Some(std::ffi::OsStr::new("../up"))), None);
    assert_eq!(resolve_planning_dir_with_override(&root, Some(std::ffi::OsStr::new(""))), None);
    std::fs::remove_dir_all(&root).unwrap();
}

#[test]
fn startable_task_hint_counts_only_target_change_formats_one_line_and_rejects_bad_output() {
    let run_ok = |stdout: &str| Run {
        command: "tspec task next --change fix-audio-sync --json".into(),
        status: Some(0),
        stdout: stdout.into(),
        stderr: String::new(),
    };
    let mixed = r#"{"groups":[{"change":"other","tasks":[{"task":"t-other"}]},{"change":"fix-audio-sync","tasks":[{"task":"t-1"},{"task":"t-2"}]}],"root":{"path":"/repo","source":"nearest"}}"#;
    assert_eq!(parse_change_startable_task_count(&run_ok(mixed), "fix-audio-sync").unwrap(), 2);
    assert_eq!(parse_change_startable_task_count(&run_ok(r#"{"groups":[]}"#), "fix-audio-sync").unwrap(), 0);

    let failed = Run {
        command: "tspec task next --change fix-audio-sync --json".into(),
        status: Some(1),
        stdout: String::new(),
        stderr: "boom".into(),
    };
    assert_eq!(parse_change_startable_task_count(&failed, "fix-audio-sync").unwrap_err().kind, KIND_UNAVAILABLE);
    assert_eq!(parse_change_startable_task_count(&run_ok("{}"), "fix-audio-sync").unwrap_err().kind, KIND_UNREADABLE);
    assert_eq!(
        parse_change_startable_task_count(&run_ok(r#"{"groups":[{"change":"fix-audio-sync","tasks":[{"task":" "}]}]}"#), "fix-audio-sync")
            .unwrap_err()
            .kind,
        KIND_UNREADABLE
    );

    assert_eq!(format_unlocked_task_hint("fix-audio-sync", 0), None);
    assert_eq!(format_unlocked_task_hint("  ", 3), None);
    assert_eq!(
        format_unlocked_task_hint("fix-audio-sync", 1).as_deref(),
        Some("fix-audio-sync: 1 startable task — run: tspec task next --change fix-audio-sync")
    );
    assert_eq!(
        format_unlocked_task_hint("fix-audio-sync", 3).as_deref(),
        Some("fix-audio-sync: 3 startable tasks — run: tspec task next --change fix-audio-sync")
    );
    assert_eq!(append_unlocked_task_hint("body".into(), None), "body");
    assert_eq!(
        append_unlocked_task_hint("</hc>".into(), Some("fix-audio-sync: 1 startable task — run: tspec task next --change fix-audio-sync")),
        "</hc>\nfix-audio-sync: 1 startable task — run: tspec task next --change fix-audio-sync"
    );

    let temp = std::env::temp_dir().join(format!("hc-hint-nontspec-{}", crate::platform::random_hex()));
    std::fs::create_dir_all(&temp).unwrap();
    assert!(!has_tspec_project(&temp));
    std::fs::create_dir_all(temp.join(".torcho/tspec")).unwrap();
    assert!(has_tspec_project(&temp));
    std::fs::remove_dir_all(&temp).unwrap();
}

#[tokio::test]
async fn memoized_caches_successes_but_never_failures() {
    let key = format!("cache-test-{}", crate::platform::random_hex());
    let calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let run = |key: String, calls: Arc<std::sync::atomic::AtomicUsize>, fail: bool| async move {
        memoized(&TEST_CACHE, Some(key), async move {
            calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            if fail { Err(RpcError::new("x", "first failed", "hint")) } else { Ok(9u32) }
        })
        .await
    };
    let (a, b) = tokio::join!(
        memoized(&TEST_CACHE, Some(key.clone()), async {
            calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
            Ok::<u32, RpcError>(9)
        }),
        memoized(&TEST_CACHE, Some(key.clone()), async {
            calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
            Ok::<u32, RpcError>(9)
        })
    );
    assert_eq!((a.expect("a"), b.expect("b")), (9, 9));
    assert_eq!(calls.load(std::sync::atomic::Ordering::SeqCst), 1, "two concurrent misses share one flight");

    let cached_calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    assert_eq!(run(key.clone(), cached_calls.clone(), false).await.expect("hit"), 9);
    assert_eq!(cached_calls.load(std::sync::atomic::Ordering::SeqCst), 0, "a cached answer runs no producer");

    let failing_key = format!("cache-fail-{}", crate::platform::random_hex());
    let fail_calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    for _ in 0..2 {
        let calls = fail_calls.clone();
        let result: Result<u32, RpcError> = memoized(&TEST_CACHE, Some(failing_key.clone()), async move {
            calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            Err(RpcError::new("x", "first failed", "hint"))
        })
        .await;
        assert!(result.is_err());
    }
    assert_eq!(fail_calls.load(std::sync::atomic::Ordering::SeqCst), 2, "failures are never cached");
}

#[test]
fn report_names_claimable_agents_and_counts_out_of_scope_separately() {
    let leaves = vec![
        leaf("1.1", &["crates/a.rs"], &[]),
        leaf("1.2", &["docs/a.md"], &[]),
        leaf("1.3", &["docs/b.md"], &[]),
    ];
    let source = Ok(GraphFacts { leaves, accepted: Ok(()) });
    let result = crate::orchestration::admission::TargetResult {
        repo_id: "repo1".into(),
        change: "c".into(),
        agent_scopes: BTreeMap::from([(
            "agent-1".to_string(),
            crate::orchestration::authority::WriteScope::Patterns(vec!["crates/**".into()]),
        )]),
        ..Default::default()
    };
    let scoped = report("c", "repo1", &source, &result, &[], 1_000);
    assert_eq!(scoped.leaves.len(), 3);
    assert_eq!(scoped.leaves[0].readiness, "ready");
    assert_eq!(scoped.leaves[0].claimable_by, vec!["agent-1".to_string()]);
    assert_eq!(scoped.leaves[0].out_of_scope, None);
    for (index, path) in [(1usize, "docs/a.md"), (2, "docs/b.md")] {
        let row = &scoped.leaves[index];
        assert_eq!(row.readiness, "out_of_scope", "{}", row.id);
        assert!(row.claimable_by.is_empty(), "{}", row.id);
        let reason = row.out_of_scope.as_deref().unwrap_or_default();
        assert!(reason.contains(path), "{reason}");
    }
    assert_eq!(scoped.counts.ready, 1);
    assert_eq!(scoped.counts.out_of_scope, 2);
    assert_eq!(scoped.counts.leaves, 3);

    let unrestricted = report("c", "repo1", &source, &Default::default(), &[], 1_000);
    assert_eq!(unrestricted.counts.ready, 3, "no agent scopes leaves readiness untouched");
    assert_eq!(unrestricted.counts.out_of_scope, 0);
    assert!(unrestricted.leaves.iter().all(|row| row.out_of_scope.is_none() && row.claimable_by.is_empty()));
}

#[test]
fn verify_state_is_accepted_not_startable_and_reported_as_verifying() {
    let verify_node = r#"{"id":"v1","position":"1.1","title":"Awaiting verify","role":"leaf","state":"VERIFY","driver":"agent:driver-1","files":["crates/a.rs"],"resources":[],"dependencies":[],"entry":{"ready":true,"blockedBy":[]},"delivery":{"delivered":false,"closed":false,"cancelled":false}}"#;
    let snapshot = read_snapshot(&Target { checkout: Path::new("/tmp"), change: "c" }, &|_, _| {
        ok(&document("c", verify_node))
    })
    .expect("VERIFY is a valid Org task state");
    assert_eq!(snapshot.leaves.len(), 1);
    let verify_leaf = &snapshot.leaves[0];
    assert_eq!(verify_leaf.state, "VERIFY");
    assert!(!startable(verify_leaf), "VERIFY leaves must never enter startable dispatch candidates");
    assert!(!delivered(verify_leaf), "VERIFY leaves are not delivered");

    let source = Ok(GraphFacts { leaves: vec![verify_leaf.clone()], accepted: Ok(()) });
    let projected = report("c", "repo1", &source, &Default::default(), &[], 1_000);
    assert_eq!(projected.leaves[0].readiness, "verifying");
    assert!(!projected.leaves[0].startable);

    let unknown_node = r#"{"id":"u1","position":"1.2","title":"Unknown","role":"leaf","state":"BOGUS","files":[],"resources":[],"dependencies":[],"entry":{"ready":true,"blockedBy":[]}}"#;
    let err = read_snapshot(&Target { checkout: Path::new("/tmp"), change: "c" }, &|_, _| {
        ok(&document("c", unknown_node))
    })
    .expect_err("unknown non-empty task state must fail explicitly");
    assert_eq!(err.kind, KIND_UNREADABLE);
    assert!(err.message.contains("BOGUS"), "{}", err.message);

    validate_task_state("VERIFY").expect("VERIFY is in TASK_STATES");
    let legacy_closed = ["TODO", "DOING", "WAITING", "DONE", "CANCELLED", "ABORTED"];
    let err = validate_closed_task_whitelist("VERIFY", &legacy_closed)
        .expect_err("legacy closed whitelist omitting VERIFY must fail explicitly");
    assert_eq!(err.kind, KIND_UNREADABLE);
    assert!(err.message.contains("VERIFY"), "{}", err.message);
}
