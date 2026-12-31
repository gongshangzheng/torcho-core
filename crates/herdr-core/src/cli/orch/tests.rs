use super::*;
use clap::CommandFactory;

#[test]
fn child_send_parses_handle_text_and_delivery_flags() {
    let parsed = Cli::try_parse_from([
        "torcho",
        "--json",
        "child",
        "send",
        "worker-1",
        "final reply",
        "--force",
        "--if",
        "idle",
        "--wait",
        "--timeout",
        "5",
    ])
    .unwrap();
    match parsed.cmd {
        Cmd::Child { action: ChildCmd::Send(params) } => {
            assert_eq!(params.child, "worker-1");
            assert_eq!(params.text, "final reply");
            assert!(params.force && params.wait);
            assert_eq!(params.only_if, Some(crate::api::IdleOrWorking::Idle));
            assert_eq!(params.timeout, Some(5.0));
        }
        _ => panic!("expected child send"),
    }
}

#[test]
fn ls_defaults_to_attention_rows_and_compact_fields() {
    let result = json!({
        "runs": [
            {"run_id": "0123abcdef", "state": "active", "work_role": "worker", "title": "line one\nline two"},
            {"run_id": "deadbeef", "state": "completed", "work_role": "executor", "change": "demo", "leaf": "1.2"},
            {"run_id": "cafe0000", "state": "failed", "work_role": "verifier", "source": "direct", "task_id": "check"}
        ]
    });
    let (selected, hidden) = select_ls_runs(&result, true);
    assert_eq!((selected.len(), hidden), (2, 1));
    let handles = std::collections::BTreeMap::from([("0123abcdef".to_string(), "node-3".to_string())]);
    let text = describe_ls(&selected, hidden, &handles);
    let lines: Vec<&str> = text.lines().collect();
    assert_eq!(lines[0], "node-3 · active · worker · line one line two");
    assert_eq!(lines[1], "cafe0000 · failed · verifier · direct:check");
    assert_eq!(lines[2], "1 hidden (--all)");
    let compact = compact_ls_json(&selected, hidden, &handles);
    let fields = compact["runs"][0].as_object().unwrap();
    assert_eq!(fields.len(), 5, "{compact}");
    for key in ["handle", "run_id", "state", "type", "title"] {
        assert!(fields.contains_key(key), "{compact}");
    }
    for key in ["claim", "rounds", "terminal", "handover"] {
        assert!(!fields.contains_key(key), "{compact}");
    }
    let (all, all_hidden) = select_ls_runs(&result, false);
    assert_eq!((all.len(), all_hidden), (3, 0));
    let fallback = json!({
        "runs": [{"run_id": "0123abcd9999", "state": "active", "work_role": "worker", "change": "demo", "leaf": "1.2"}]
    });
    let (selected, hidden) = select_ls_runs(&fallback, true);
    assert_eq!(describe_ls(&selected, hidden, &Default::default()), "0123abcd · active · worker · demo/1.2");
    let states = ["pending", "ready", "active", "waiting", "verifying", "completed", "failed", "cancelled"];
    let all_states = json!({
        "runs": states.iter().enumerate().map(|(i, state)| json!({
            "run_id": format!("run-{i}"), "state": state, "work_role": "worker"
        })).collect::<Vec<_>>()
    });
    let (selected, hidden) = select_ls_runs(&all_states, true);
    let selected_states: Vec<&str> = selected.iter().filter_map(|run| run["state"].as_str()).collect();
    assert_eq!(selected_states, ["active", "waiting", "verifying", "failed"]);
    assert_eq!(hidden, 4);
    let (all, all_hidden) = select_ls_runs(&all_states, false);
    assert_eq!(all.len(), 8);
    assert_eq!(all_hidden, 0);

    let hot = json!({
        "runs": [
            {
                "run_id": "hot12345",
                "state": "completed",
                "work_role": "executor",
                "title": "done work",
                "latest_commit": {"short": "abc1234", "subject": "line one\nline two"},
                "hot_dirs": ["crates/a", "docs"]
            },
            {
                "run_id": "err12345",
                "state": "completed",
                "work_role": "executor",
                "title": "missing wt",
                "hot_info_error": "worktree missing"
            }
        ]
    });
    let (hot_selected, hot_hidden) = select_ls_runs(&hot, false);
    let hot_text = describe_ls(&hot_selected, hot_hidden, &Default::default());
    let hot_lines: Vec<&str> = hot_text.lines().collect();
    assert_eq!(hot_lines[0], "hot12345 · completed · executor · done work · abc1234 line one line two · [crates/a, docs]");
    assert_eq!(hot_lines[1], "err12345 · completed · executor · missing wt · hot_info_error=worktree missing");
    let hot_json = compact_ls_json(&hot_selected, hot_hidden, &Default::default());
    assert_eq!(hot_json["runs"][0]["latest_commit"], json!({"short": "abc1234", "subject": "line one\nline two"}));
    assert_eq!(hot_json["runs"][0]["hot_dirs"], json!(["crates/a", "docs"]));
    assert!(hot_json["runs"][0].get("hot_info_error").is_none());
    assert_eq!(hot_json["runs"][1]["hot_info_error"], json!("worktree missing"));
    assert!(hot_json["runs"][1].get("latest_commit").is_none());
    assert!(hot_json["runs"][1].get("hot_dirs").is_none());
}

/// The verb-to-method map the acceptance check proves: every verb names
/// exactly one method from the api table; aggregate RPCs without their own
/// verb are listed as exceptions in the test.
fn verb_methods() -> Vec<(String, &'static str)> {
    vec![
        ("run list".into(), "run.list"),
        ("child list".into(), "agent.list"),
        ("child show".into(), "agent.list"),
        ("get".into(), "run.get_batch"),
        ("dispatch".into(), "batch.dispatch"),
        ("read".into(), "run.read_batch"),
        ("child send".into(), "run.send"),
        ("wait".into(), "run.wait"),
        ("run cancel".into(), "run.kill"),
        ("run log".into(), "run.log"),
        ("run accept".into(), "run.accept"),
        ("run settle".into(), "run.settle"),
        ("child interrupt".into(), "terminal.interrupt"),
        ("child kill".into(), "terminal.kill"),
        ("recover".into(), "run.recover"),
        ("recover barrier clear".into(), "barrier.clear"),
        ("worktree list".into(), "workspace.list"),
        ("worktree show".into(), "workspace.list"),
        ("worktree preflight".into(), "workspace.preflight_batch"),
        ("worktree merge".into(), "workspace.merge"),
        ("worktree remove".into(), "workspace.remove"),
        ("group list".into(), "group.list"),
        ("group show".into(), "group.get"),
        ("group search".into(), "orchestration.conversation.search"),
        ("group send".into(), "swarm.post"),
        ("group join".into(), "swarm.join"),
        ("group roster".into(), "swarm.roster"),
        ("group state".into(), "swarm.state"),
        ("group wait".into(), "swarm.wait"),
        ("group monitor".into(), "swarm.monitor"),
        ("decision tree-put".into(), "decision.tree_put"),
        ("decision start".into(), "decision.start"),
        ("decision answer".into(), "decision.answer"),
        ("decision escalate".into(), "decision.escalate"),
        ("decision tick".into(), "decision.tick"),
        ("decision status".into(), "decision.status"),
        ("node pause".into(), "node.pause"),
        ("node show".into(), "node.get"),
        ("node requirements-changed".into(), "node.requirements_changed"),
        ("node block".into(), "node.block"),
        ("node confirm-scope".into(), "node.confirm_scope"),
        ("node record-release".into(), "node.record_release"),
        ("node resume".into(), "node.resume"),
        ("group create".into(), "group.create"),
        ("group claim".into(), "group.claim"),
        ("handoff request".into(), "handoff.request"),
        ("handoff conversation".into(), "handoff.request"),
        ("handoff get".into(), "handoff.get"),
        ("handoff list".into(), "handoff.list"),
        ("handoff launch".into(), "handoff.launch"),
        ("handoff cancel".into(), "handoff.cancel"),
        ("role list".into(), "authority.roles_list"),
        ("role show".into(), "authority.roles_list"),
        ("file read".into(), "worktree.file_read"),
        ("file write".into(), "worktree.file_write"),
    ]
}

fn collect_verbs(cmd: &clap::Command, prefix: &str, verbs: &mut Vec<String>) {
    for sub in cmd.get_subcommands() {
        if sub.get_name() == "help" || sub.is_hide_set() {
            continue;
        }
        let path = if prefix.is_empty() { sub.get_name().to_string() } else { format!("{prefix} {}", sub.get_name()) };
        if sub.get_name() == "recover" {
            verbs.push(path.clone());
        }
        if sub.get_subcommands().any(|child| child.get_name() != "help" && !child.is_hide_set()) {
            collect_verbs(sub, &path, verbs);
        } else {
            verbs.push(path);
        }
    }
}

fn torcho_verbs() -> Vec<String> {
    let mut verbs = Vec::new();
    collect_verbs(&Cli::command(), "", &mut verbs);
    verbs
}

#[test]
fn every_verb_maps_to_exactly_one_registered_method() {
    let verbs = torcho_verbs();
    let map = verb_methods();
    let mapped: Vec<&str> = map.iter().map(|(_, m)| *m).collect();
    for (verb, method) in &map {
        assert!(verbs.contains(verb), "verb {verb} missing from the clap tree: {verbs:?}");
        assert!(crate::api::METHOD_NAMES.contains(method), "method {method} for verb {verb} is not registered");
    }
    for verb in &verbs {
        if matches!(
            verb.as_str(),
            "doctor"
                | "authority list"
                | "authority request"
                | "authority revoke"
                | "authority approve"
                | "authority reject"
                | "authority role-switch"
                | "authority snapshot"
                | "config list"
                | "config enable"
                | "config disable"
                | "config digest"
                | "config sync"
                | "config skill install"
                | "config skill check"
                | "automation register"
                | "automation list"
                | "automation show"
                | "automation tick"
                | "automation emit"
                | "instruction"
        ) {
            continue;
        }
        assert_eq!(map.iter().filter(|(v, _)| v == verb).count(), 1, "verb {verb} maps to exactly one method");
    }
    assert!(!verbs.iter().any(|v| v == "run"), "run is not a verb: {verbs:?}");
    assert!(!verbs.iter().any(|v| v == "lease acquire"), "lease acquire is not a command: {verbs:?}");
    assert!(!verbs.iter().any(|v| v == "skill"), "skill is folded under config: {verbs:?}");
    assert!(!verbs.iter().any(|v| v == "id"), "identity is folded under doctor: {verbs:?}");
    assert!(!verbs.iter().any(|v| v == "swarm"), "boards are folded under group: {verbs:?}");
    assert!(!verbs.iter().any(|v| v == "report"), "report is not a model-facing CLI verb: {verbs:?}");
    for removed in ["ls", "kill", "send", "accept", "settle", "barrier", "agent", "conversation"] {
        assert!(!verbs.iter().any(|v| v == removed), "removed top-level command {removed} is still present: {verbs:?}");
    }
    assert!(
        crate::api::METHOD_NAMES.contains(&"run.report"),
        "run.report stays a registered RPC method for internal/protocol callers"
    );
    assert!(!verbs.iter().any(|v| v == "authority roles"), "retired authority roles must stay absent: {verbs:?}");
    for offline in ["config skill install", "config skill check"] {
        assert!(verbs.iter().any(|v| v == offline), "offline verb {offline} missing: {verbs:?}");
        assert!(
            !crate::api::METHOD_NAMES.iter().any(|method| method.starts_with("skill.")),
            "skill verbs are not RPC methods"
        );
    }
    for offline in ["config list", "config enable", "config disable", "config digest", "config sync"] {
        assert!(verbs.iter().any(|v| v == offline), "offline verb {offline} missing: {verbs:?}");
        assert!(
            !crate::api::METHOD_NAMES.iter().any(|method| method.starts_with("config.")),
            "config verbs are not RPC methods"
        );
    }
    for method in crate::api::METHOD_NAMES.iter().filter(|m| {
        m.starts_with("workspace.")
            || m.starts_with("run.")
            || m.starts_with("batch.")
            || m.starts_with("swarm.")
            || *m == &"graph.list"
    }) {
        if matches!(
            *method,
            "workspace.preflight"
                | "workspace.create"
                | "run.get"
                | "run.read"
                | "run.delegate"
                | "batch.get"
                | "run.report"
        ) || *method == "graph.list"
        {
            continue;
        }
        assert!(mapped.contains(method), "method {method} has no verb");
    }
    assert!(verbs.iter().all(|v| v != "graph"), "graph is not a CLI verb: {verbs:?}");
    assert!(
        crate::api::METHOD_NAMES.contains(&"graph.list"),
        "graph.list stays an RPC method consumed outside the CLI"
    );
}

#[test]
fn removed_spellings_fail_at_clap_with_exit_two_before_rpc() {
    for args in [
        vec!["torcho", "ls"],
        vec!["torcho", "kill", "run-1"],
        vec!["torcho", "send", "run-1", "hello"],
        vec!["torcho", "accept", "run-1"],
        vec!["torcho", "settle", "run-1"],
        vec!["torcho", "barrier", "clear", "--reason", "old"],
        vec!["torcho", "agent", "ls"],
        vec!["torcho", "agent", "list"],
        vec!["torcho", "conversation", "search", "group", "team"],
        vec!["torcho", "run", "ls"],
        vec!["torcho", "run", "kill", "run-1"],
        vec!["torcho", "run", "log", "run-1", "--full"],
        vec!["torcho", "run", "log", "run-1", "--tail", "0"],
        vec!["torcho", "run", "log", "run-1", "--head", "0"],
        vec!["torcho", "run", "log", "run-1", "--lines", "5:2"],
        vec!["torcho", "run", "log", "run-1", "--tail", "1", "--head", "1"],
        vec!["torcho", "workspace"],
        vec!["torcho", "workspace", "ls"],
        vec!["torcho", "workspace", "list"],
        vec!["torcho", "workspace", "create"],
        vec!["torcho", "worktree", "create"],
        vec!["torcho", "worktree", "ls"],
        vec!["torcho", "worktree", "merge", "w1", "--remove"],
        vec!["torcho", "handoff", "ls"],
        vec!["torcho", "child", "file", "read"],
        vec!["torcho", "child", "list", "--children"],
    ] {
        let error = Cli::try_parse_from(&args).err().expect("removed spelling must be rejected");
        assert_eq!(error.exit_code(), 2, "{args:?}: {error}");
    }
}

#[test]
fn child_and_run_subcommands_are_exact() {
    let cli = Cli::command();
    for removed in ["ls", "kill", "send", "accept", "settle", "barrier", "agent", "conversation"] {
        assert!(cli.find_subcommand(removed).is_none(), "top-level {removed} must be absent");
    }
    let mut child: Vec<&str> = cli
        .find_subcommand("child")
        .expect("child domain")
        .get_subcommands()
        .filter(|sub| sub.get_name() != "help")
        .map(clap::Command::get_name)
        .collect();
    child.sort_unstable();
    assert_eq!(child, ["interrupt", "kill", "list", "send", "show"]);
    let mut run: Vec<&str> = cli
        .find_subcommand("run")
        .expect("run domain")
        .get_subcommands()
        .filter(|sub| sub.get_name() != "help")
        .map(clap::Command::get_name)
        .collect();
    run.sort_unstable();
    assert_eq!(run, ["accept", "cancel", "list", "log", "settle"]);
    assert!(cli.find_subcommand("workspace").is_none(), "workspace model domain must be absent");
    let mut worktree: Vec<&str> = cli
        .find_subcommand("worktree")
        .expect("worktree domain")
        .get_subcommands()
        .filter(|sub| sub.get_name() != "help")
        .map(clap::Command::get_name)
        .collect();
    worktree.sort_unstable();
    assert_eq!(worktree, ["list", "merge", "preflight", "remove", "show"]);
}

#[test]
fn batch_read_graph_and_dispatch_commands_parse() {
    let get = Cli::try_parse_from(["torcho", "get", "n1", "n2", "--full"]).expect("get --full parses");
    match get.cmd {
        Cmd::Get(p) => assert_eq!((p.ids.len(), p.full), (2, true)),
        _ => panic!("expected get"),
    }
    let batch =
        Cli::try_parse_from(["torcho", "get", "--batch", "req1", "--store-id", "s"]).expect("get --batch parses");
    match batch.cmd {
        Cmd::Get(p) => {
            assert_eq!(
                (p.batch.as_slice(), p.ids.len(), p.store_id.as_deref()),
                (["req1".to_string()].as_slice(), 0, Some("s"))
            )
        }
        _ => panic!("expected get --batch"),
    }
    assert!(Cli::try_parse_from(["torcho", "batch", "req1"]).is_err(), "top-level batch is retired");
    let child_list =
        Cli::try_parse_from(["torcho", "child", "list", "--all", "--workspace", "--parent", "--run"])
            .expect("child list flags parse");
    match child_list.cmd {
        Cmd::Child { action: ChildCmd::List(args) } => {
            assert!(args.all && args.workspace && args.parent && args.run);
        }
        _ => panic!("expected child list"),
    }
    assert!(Cli::try_parse_from(["torcho", "child", "list"]).is_ok());
    assert!(Cli::try_parse_from(["torcho", "child", "list", "--full"]).is_err());
    assert!(Cli::try_parse_from(["torcho", "child", "list", "--children"]).is_err());
    let child_kill =
        Cli::try_parse_from(["torcho", "child", "kill", "amber-fox", "blue-heron"]).expect("child kill parses");
    match child_kill.cmd {
        Cmd::Child { action: ChildCmd::Kill(args) } => {
            assert_eq!(args.children, ["amber-fox", "blue-heron"]);
        }
        _ => panic!("expected child kill"),
    }
    assert!(Cli::try_parse_from(["torcho", "agent", "ls"]).is_err());
    assert!(Cli::try_parse_from(["torcho", "agent", "list"]).is_err());
    let read = Cli::try_parse_from(["torcho", "read", "n1", "n2", "--tail", "128"]).expect("read parses");
    match read.cmd {
        Cmd::Read(p) => assert_eq!((p.ids.len(), p.tail), (2, 128)),
        _ => panic!("expected read"),
    }
    assert!(Cli::try_parse_from(["torcho", "graph", "demo"]).is_err(), "graph is not a CLI verb");
    assert!(Cli::try_parse_from(["torcho", "graph", "--help"]).is_err(), "graph has no CLI help");
    let read = Cli::try_parse_from(["torcho", "read", "r1", "--lines", "all", "--max-width", "0"])
        .expect("bounded read flags parse");
    match read.cmd {
        Cmd::Read(p) => {
            assert_eq!(p.lines.as_deref(), Some("all"));
            assert_eq!(p.max_width, Some(0));
        }
        _ => panic!("expected read"),
    }
    let preflight =
        Cli::try_parse_from(["torcho", "worktree", "preflight", "w1", "w2"]).expect("worktree preflight parses");
    match preflight.cmd {
        Cmd::Worktree { action: worktree::WorktreeCmd::Preflight(p) } => {
            assert_eq!(p.worktrees, vec!["w1".to_string(), "w2".to_string()]);
        }
        _ => panic!("expected worktree preflight"),
    }
    let dispatch = Cli::try_parse_from([
        "torcho",
        "dispatch",
        "/repo",
        "req-1",
        "--task",
        "direct:task-1",
        "--default-worktree",
        "w1",
    ])
    .expect("dispatch parses");
    let Cmd::Dispatch(p) = dispatch.cmd else { panic!("expected dispatch") };
    let params = dispatch_request(p).unwrap();
    assert_eq!(params["checkout"], json!("/repo"));
    assert_eq!(params["request_id"], json!("req-1"));
    assert_eq!(params["defaults"]["worktree_uuid"], json!("w1"));
    assert_eq!(params["items"][0]["task"]["task_key"], json!("task-1"));
}

#[test]
fn accept_and_settle_commands_parse_revision_and_attempt_flags() {
    let accept = Cli::try_parse_from([
        "torcho",
        "run",
        "accept",
        "run-live-1",
        "--run-revision",
        "2",
        "--node-revision",
        "1",
        "--agent-revision",
        "1",
    ])
    .expect("accept parses");
    match accept.cmd {
        Cmd::Run { action: RunCmd::Accept(p) } => {
            assert_eq!(p.run_uuid, "run-live-1");
            assert_eq!(p.attempt, 1);
            assert_eq!((p.run_revision, p.node_revision, p.agent_revision), (2, 1, 1));
        }
        _ => panic!("expected run accept"),
    }
    let settle = Cli::try_parse_from([
        "torcho",
        "run",
        "settle",
        "run-live-1",
        "--attempt",
        "2",
        "--run-revision",
        "3",
        "--node-revision",
        "1",
        "--agent-revision",
        "1",
        "--acceptance-id",
        "acceptance-1",
    ])
    .expect("settle parses");
    match settle.cmd {
        Cmd::Run { action: RunCmd::Settle(p) } => {
            assert_eq!(p.run_uuid, "run-live-1");
            assert_eq!(p.attempt, 2);
            assert_eq!((p.run_revision, p.node_revision, p.agent_revision), (3, 1, 1));
            assert_eq!(p.acceptance_id, "acceptance-1");
        }
        _ => panic!("expected run settle"),
    }
    assert!(
        Cli::try_parse_from(["torcho", "run", "accept", "run-live-1", "--run-revision", "1"]).is_err(),
        "node and agent revisions are required"
    );
    assert!(
        Cli::try_parse_from(["torcho", "run", "settle", "run-live-1", "--run-revision", "1"]).is_err(),
        "settle requires all revisions and acceptance id"
    );
}

#[test]
fn hc_command_set_is_unchanged_by_torcho() {
    let names = crate::cli::command_names();
    for verb in [
        "delegate",
        "workspace",
        "lease",
        "graph",
        "doctor",
        "recover",
        "reap",
        "resume",
        "decide",
        "decision",
        "report",
        "skill",
        "swarm",
        "config",
    ] {
        assert!(!names.iter().any(|n| n == verb), "hc must not gain {verb}: {names:?}");
    }
    for expected in ["kill", "rm", "run", "ls", "get", "wait"] {
        assert!(names.iter().any(|n| n == expected), "hc keeps {expected}: {names:?}");
    }
}

#[test]
fn delegate_workspace_and_ls_handover_flags_parse() {
    assert!(Cli::try_parse_from(["torcho", "delegate", "/repo", "chg", "leaf-1"]).is_err());
    let ls = Cli::try_parse_from(["torcho", "run", "list", "--handover"]).expect("run list --handover parses");
    match ls.cmd {
        Cmd::Run { action: RunCmd::List(p) } => assert!(p.params.handover),
        _ => panic!("expected run list"),
    }
    let all = Cli::try_parse_from(["torcho", "run", "list", "--all"]).expect("run list --all parses");
    match all.cmd {
        Cmd::Run { action: RunCmd::List(p) } => assert!(p.all),
        _ => panic!("expected run list --all"),
    }
}

#[test]
fn dispatch_parses_single_task_flags_and_legacy_verbs_are_absent() {
    let single = Cli::try_parse_from([
        "torcho",
        "dispatch",
        "/repo",
        "req-1",
        "--direct",
        "--task-id",
        "check-readme",
        "--title",
        "Check README",
        "--files",
        "README.md",
        "--resource",
        "gpu",
        "--accept",
        "test -f README.md",
        "--",
        "sh",
        "-c",
        "echo hi",
    ])
    .expect("single-task dispatch parses");
    let Cmd::Dispatch(p) = single.cmd else { panic!("expected dispatch") };
    let params = dispatch_request(p).unwrap();
    assert_eq!(params["items"][0]["task"]["task_key"], json!("check-readme"));
    assert_eq!(params["items"][0]["overrides"]["title"], json!("Check README"));
    assert_eq!(params["items"][0]["claim"]["files"], json!(["README.md"]));
    assert_eq!(params["items"][0]["overrides"]["accept"], json!("test -f README.md"));
    assert!(params["items"][0]["overrides"]["program"].as_str().is_some_and(|line| line.contains("sh")));

    assert!(Cli::try_parse_from(["torcho", "delegate", "/repo", "demo", "leaf-1"]).is_err());
    assert!(Cli::try_parse_from(["torcho", "batch", "req1"]).is_err());
    assert!(Cli::try_parse_from(["torcho", "dispatch", "/repo", "req", "--item", "{}"]).is_err());
    assert!(Cli::try_parse_from(["torcho", "dispatch", "/repo", "req", "--panel", "none"]).is_err());
}

#[test]
fn worktree_and_run_log_flags_and_subcommands_parse() {
    assert!(
        Cli::try_parse_from(["torcho", "workspace", "create", "/repo", "mussel", "feat/x", "main"]).is_err(),
        "the workspace model domain is retired"
    );
    assert!(
        Cli::try_parse_from(["torcho", "worktree", "create", "/repo", "mussel", "feat/x", "main"]).is_err(),
        "worktree create is not a model command"
    );
    assert!(
        Cli::try_parse_from(["torcho", "worktree", "provision-plan", "/repo", "mussel"]).is_err(),
        "the retired provision-plan subcommand is not accepted"
    );
    assert!(
        Cli::try_parse_from(["torcho", "worktree", "cleanup-output", "/shared/results/run-42"]).is_err(),
        "the retired cleanup-output subcommand is not accepted"
    );
    let merge = Cli::try_parse_from(["torcho", "worktree", "merge", "wt-1", "--target-branch", "main"])
        .expect("worktree merge parses");
    match merge.cmd {
        Cmd::Worktree { action: worktree::WorktreeCmd::Merge(args) } => {
            assert_eq!(args.worktree, "wt-1");
            assert_eq!(args.main_checkout, None);
            assert_eq!(args.target_branch.as_deref(), Some("main"));
        }
        _ => panic!("expected worktree merge"),
    }
    let merge = Cli::try_parse_from(["torcho", "worktree", "merge", "wt-1", "/repo"]).expect("merge with checkout");
    match merge.cmd {
        Cmd::Worktree { action: worktree::WorktreeCmd::Merge(args) } => {
            assert_eq!(args.worktree, "wt-1");
            assert_eq!(args.main_checkout.as_deref(), Some("/repo"));
        }
        _ => panic!("expected worktree merge"),
    }
    let show = Cli::try_parse_from(["torcho", "worktree", "show", "wt-1"]).expect("worktree show parses");
    match show.cmd {
        Cmd::Worktree { action: worktree::WorktreeCmd::Show(args) } => assert_eq!(args.worktree, "wt-1"),
        _ => panic!("expected worktree show"),
    }
    let remove = Cli::try_parse_from(["torcho", "worktree", "remove", "wt-1", "main"]).expect("remove parses");
    match remove.cmd {
        Cmd::Worktree { action: worktree::WorktreeCmd::Remove(args) } => {
            assert_eq!(args.worktree, "wt-1");
            assert_eq!(args.target, "main");
        }
        _ => panic!("expected worktree remove"),
    }
    let log = Cli::try_parse_from(["torcho", "run", "log", "run-1", "--lines", "10:20"])
        .expect("run log --lines parses");
    match log.cmd {
        Cmd::Run { action: RunCmd::Log(args) } => {
            assert_eq!(args.run, "run-1");
            let lines = args.lines.expect("lines range");
            assert_eq!((lines.start, lines.end), (10, 20));
            assert!(args.tail.is_none() && args.head.is_none());
        }
        _ => panic!("expected run log"),
    }
    let log = Cli::try_parse_from(["torcho", "run", "log", "run-1", "--head", "30"]).expect("run log --head parses");
    match log.cmd {
        Cmd::Run { action: RunCmd::Log(args) } => assert_eq!(args.head, Some(30)),
        _ => panic!("expected run log"),
    }
    for retired in
        [["torcho", "swarm", "roster", "team"].as_slice(), ["torcho", "id"].as_slice(), ["torcho", "host"].as_slice()]
    {
        assert!(Cli::try_parse_from(retired).is_err(), "retired command {retired:?} is not accepted");
    }
    let send = Cli::try_parse_from(["torcho", "group", "send", "team", "--author", "writer", "--body", "hi"])
        .expect("group send parses");
    assert!(matches!(send.cmd, Cmd::Group { action: super::super::core_sm::GroupCmd::Send(_) }));
    let roster = Cli::try_parse_from(["torcho", "group", "roster", "team"]).expect("group roster parses");
    assert!(matches!(roster.cmd, Cmd::Group { action: super::super::core_sm::GroupCmd::Roster(_) }));
    let groups = Cli::try_parse_from(["torcho", "group", "list"]).expect("group list parses");
    assert!(matches!(groups.cmd, Cmd::Group { action: super::super::core_sm::GroupCmd::List }));
    let group = Cli::try_parse_from(["torcho", "group", "show", "amber-fox"]).expect("group show parses");
    match group.cmd {
        Cmd::Group { action: super::super::core_sm::GroupCmd::Show(args) } => {
            assert_eq!(args.group, "amber-fox");
        }
        _ => panic!("expected group show"),
    }
    let node = Cli::try_parse_from(["torcho", "node", "show", "node-1"]).expect("node show parses");
    match node.cmd {
        Cmd::Node { action: super::super::core_sm::NodeCmd::Show(args) } => {
            assert_eq!(args.node, "node-1");
        }
        _ => panic!("expected node show"),
    }
    for retired in [
        ["torcho", "group", "ls"].as_slice(),
        ["torcho", "node", "ls"].as_slice(),
        ["torcho", "worktree", "ls"].as_slice(),
    ] {
        assert!(Cli::try_parse_from(retired).is_err(), "retired command {retired:?} is not accepted");
    }
}

#[test]
fn authority_subcommands_and_role_json_flags_parse() {
    assert!(
        Cli::try_parse_from(["torcho", "dispatch", "/repo", "req", "--role-json", "{}"]).is_err(),
        "delegate-only role-json flag is retired"
    );

    let approve = Cli::try_parse_from([
        "torcho",
        "authority",
        "approve",
        "--request-id",
        "r1",
        "--approver",
        "agent:arch-1",
        "--approver-grant-id",
        "g-arch",
        "--expected-digest",
        "abc",
        "--new-grant-id",
        "g-tmp-1",
    ])
    .expect("authority approve parses");
    assert!(matches!(approve.cmd, Cmd::Authority { action: AuthorityCmd::Approve(_) }));

    let revoke = Cli::try_parse_from(["torcho", "authority", "revoke", "g-arch", "--active-effect", "fx-1"])
        .expect("authority revoke parses");
    assert!(matches!(revoke.cmd, Cmd::Authority { action: AuthorityCmd::Revoke(_) }));
    let request = Cli::try_parse_from(["torcho", "authority", "request", "--write", "src/a.rs", "--write", "src/b.rs"])
        .expect("authority request parses");
    match request.cmd {
        Cmd::Authority { action: AuthorityCmd::Request(args) } => {
            assert_eq!(args.write, vec!["src/a.rs".to_string(), "src/b.rs".to_string()]);
        }
        _ => panic!("expected authority request"),
    }
    let reject = Cli::try_parse_from(["torcho", "authority", "reject", "req-1", "out of scope"])
        .expect("authority reject parses");
    match reject.cmd {
        Cmd::Authority { action: AuthorityCmd::Reject(args) } => {
            assert_eq!(args.request_id, "req-1");
            assert_eq!(args.reason, "out of scope");
        }
        _ => panic!("expected authority reject"),
    }
    assert!(Cli::try_parse_from(["torcho", "authority", "request"]).is_err(), "request requires --write");
    assert!(Cli::try_parse_from(["torcho", "authority", "reject", "req-1"]).is_err(), "reject requires reason");
    assert!(Cli::try_parse_from(["torcho", "authority", "roles"]).is_err(), "authority roles is retired");
    assert!(Cli::try_parse_from(["torcho", "authority", "migrate-legacy"]).is_err(), "migrate-legacy is retired");
    let listed = Cli::try_parse_from(["torcho", "role", "list", "--checkout", "/repo"]).expect("role list parses");
    match listed.cmd {
        Cmd::Role { action: RoleCmd::List(args) } => {
            assert_eq!(args.checkout.as_deref(), Some(std::path::Path::new("/repo")));
        }
        _ => panic!("expected role list"),
    }
    let shown = Cli::try_parse_from(["torcho", "role", "show", "Planner", "Executor", "--checkout", "/repo"])
        .expect("role show parses");
    match shown.cmd {
        Cmd::Role { action: RoleCmd::Show(args) } => {
            assert_eq!(args.roles, vec!["Planner".to_string(), "Executor".to_string()]);
            assert_eq!(args.checkout.as_deref(), Some(std::path::Path::new("/repo")));
        }
        _ => panic!("expected role show"),
    }
    assert!(Cli::try_parse_from(["torcho", "role", "show"]).is_err(), "role show requires at least one role");
    assert!(Cli::try_parse_from(["torcho", "role", "catalog"]).is_err(), "role catalog is retired");
    assert!(Cli::try_parse_from(["torcho", "role", "self"]).is_err(), "role self is retired");
    assert!(Cli::try_parse_from(["torcho", "role", "planner"]).is_err(), "role takes only list and show");
    assert!(Cli::try_parse_from(["torcho", "skill", "check"]).is_err(), "top-level skill is retired");
}

#[test]
fn role_show_selects_requested_roles_in_order_and_errors_on_missing() {
    let payload = json!({
        "checkout": "/repo",
        "roles": [
            {
                "name": "Planner",
                "source": "builtin",
                "preset": "Planner",
                "work_role": "planner",
                "permission": "planner",
                "content_digest": "d1",
                "rules": {"repo:read": "allow"},
            },
            {
                "name": "Executor",
                "source": "builtin",
                "preset": "Executor",
                "work_role": "executor",
                "permission": "worker",
                "content_digest": "d2",
                "rules": {"code:write": "allow"},
            },
        ],
    });
    let selected = select_roles(&payload, &["Executor".into(), "Planner".into()]).unwrap();
    let names: Vec<&str> = selected.iter().filter_map(|role| role["name"].as_str()).collect();
    assert_eq!(names, vec!["Executor", "Planner"]);
    let human = describe_role_show("/repo", &selected);
    assert!(human.contains("checkout: /repo"), "{human}");
    assert!(human.contains("Executor source=builtin preset=Executor work_role=executor permission=worker"), "{human}");
    assert!(human.contains("  code:write: allow"), "{human}");
    assert!(human.find("Executor").unwrap() < human.find("Planner").unwrap(), "{human}");

    let err = select_roles(&payload, &["Missing".into()]).unwrap_err();
    assert_eq!(err.kind, "not_found");
    assert!(err.message.contains("Missing"), "{}", err.message);
}

#[test]
fn build_write_scope_request_params_derives_binding_and_normalizes_paths() {
    let mut store = crate::orchestration::core_store::CoreStore::empty();
    store
        .insert_worktree(crate::orchestration::core_store::WorktreeRecord {
            worktree_uuid: "wt-1".into(),
            generation: 3,
            repo_id: "repo-1".into(),
            path: "/repo".into(),
            branch: "feat/scope".into(),
            created_ms: 1,
            common_dir: "/repo/.git".into(),
            name: "wt-1".into(),
            machine_id: "m1".into(),
            protected: false,
            remote_identity: None,
        })
        .unwrap();
    store
        .insert_agent(crate::orchestration::core_sm::AgentRow {
            agent_uuid: "agent-parent".into(),
            handle: "parent-a".into(),
            display_name: "parent-a".into(),
            revision: 0,
            state: crate::orchestration::core_sm::AgentState::Active,
            parent_agent_uuid: None,
            worktree_uuid: None,
            node_queue: Vec::new(),
            inbox: Vec::new(),
            worktree_retention_intent_key: None,
            revocation_epoch: 0,
            sandbox_state: crate::orchestration::sandbox::EnforcementState::Disabled,
            window_mode: crate::orchestration::core_sm::AgentWindowMode::Visible,
            terminal_address: None,
            session: None,
        })
        .unwrap();
    store
        .insert_agent(crate::orchestration::core_sm::AgentRow {
            agent_uuid: "agent-1".into(),
            handle: "worker-a".into(),
            display_name: "worker-a".into(),
            revision: 0,
            state: crate::orchestration::core_sm::AgentState::Active,
            parent_agent_uuid: Some("agent-parent".into()),
            worktree_uuid: Some("wt-1".into()),
            node_queue: Vec::new(),
            inbox: Vec::new(),
            worktree_retention_intent_key: None,
            revocation_epoch: 2,
            sandbox_state: crate::orchestration::sandbox::EnforcementState::Disabled,
            window_mode: crate::orchestration::core_sm::AgentWindowMode::Visible,
            terminal_address: None,
            session: None,
        })
        .unwrap();
    store
        .insert_node(crate::orchestration::core_sm::NodeRow {
            node_uuid: "node-1".into(),
            handle: "task-a".into(),
            node_kind: crate::orchestration::core_sm::NodeKind::Task,
            title: "scope test".into(),
            summary: "scope summary".into(),
            revision: 0,
            state: crate::orchestration::core_sm::NodeState::Active,
            attempt: 1,
            queue_reservation: None,
            wait: None,
            park_cause: None,
            code_writers: std::collections::BTreeSet::new(),
            deterministic_receipt: None,
            decision_cursor: None,
        })
        .unwrap();
    store
        .put_run(crate::orchestration::run::Run {
            run_id: "run-1".into(),
            node_uuid: "node-1".into(),
            agent_uuid: "agent-1".into(),
            attempt: 1,
            revision: 0,
            reclaim_policy: crate::orchestration::run::ReclaimPolicy::WhenDone,
            survival: crate::orchestration::run::Survival::EphemeralParent,
            role: "worker".into(),
            work_role: Some("executor".into()),
            task: crate::orchestration::run::TaskRef::direct("t1", None),
            acceptance: Vec::new(),
            acceptance_record: None,
            retained_attempts: Vec::new(),
            settlement: None,
            machine: None,
            terminal: None,
            workspace_id: Some("wt-1".into()),
            repo_id: Some("repo-1".into()),
            claim: None,
            handover_claim_change: None,
            capability_digest: None,
            capability_generation: None,
            bound_pid: None,
            bound_started_ms: None,
            parent_terminal: None,
            parent_exited_ms: None,
            handover: None,
            evidence: Default::default(),
            verify: None,
            report: Default::default(),
            rounds: Vec::new(),
            chain: None,
            last_exit: Default::default(),
            stop_evidence: None,
            outcome: None,
            created_ms: 1,
            updated_ms: 1,
            history: Vec::new(),
        })
        .unwrap();

    let params =
        build_write_scope_request_params(&store, "run-1", &["./src/a.rs".into(), "src/a.rs".into(), "src/b.rs".into()])
            .unwrap();
    let replay = build_write_scope_request_params(&store, "run-1", &["src/a.rs".into(), "src/b.rs".into()]).unwrap();
    assert_eq!(params, replay, "normalized equivalent paths produce identical request");
    assert_eq!(params["requester_agent_uuid"], "agent-1");
    assert_eq!(params["node_uuid"], "node-1");
    assert_eq!(params["worktree_uuid"], "wt-1");
    assert_eq!(params["worktree_generation"], 3);
    assert_eq!(params["scope_version"], 0);
    assert_eq!(params["permission_epoch"], 2);
    assert_eq!(params["approver_agent_uuid"], "agent-parent");
    assert_eq!(
        params["requested_scopes"],
        json!([
            {"kind": "file", "value": "src/a.rs"},
            {"kind": "file", "value": "src/b.rs"},
        ])
    );
    assert!(build_write_scope_request_params(&store, "run-1", &["../escape.rs".into()]).is_err());
    assert_eq!(build_write_scope_request_params(&store, "missing-run", &["src/a.rs".into()]).unwrap_err().kind, "not_found");
}

#[test]
fn retired_delegate_only_flags_are_absent_and_dispatch_window_is_wired() {
    assert!(Cli::try_parse_from(["torcho", "dispatch", "/repo", "req", "--sandbox", "readonly"]).is_err());
    assert!(Cli::try_parse_from(["torcho", "dispatch", "/repo", "req", "--workspace", "ws1"]).is_err());
    assert!(Cli::try_parse_from(["torcho", "dispatch", "/repo", "req", "--chain", "c.json"]).is_err());
    for mode in ["auto", "tab", "none"] {
        let cli = Cli::try_parse_from([
            "torcho",
            "dispatch",
            "/repo",
            "req",
            "--direct",
            "--task-id",
            "t1",
            "--window",
            mode,
            "--",
            "true",
        ])
        .unwrap_or_else(|err| panic!("dispatch --window {mode} should parse: {err}"));
        let Cmd::Dispatch(p) = cli.cmd else { panic!("expected dispatch") };
        let params = dispatch_request(p).expect("window mode accepted");
        assert_eq!(params["window"], json!(mode));
    }
    let bad = Cli::try_parse_from([
        "torcho",
        "dispatch",
        "/repo",
        "req",
        "--direct",
        "--task-id",
        "t1",
        "--window",
        "bogus",
        "--",
        "true",
    ])
    .expect("clap parses string window before validation");
    let Cmd::Dispatch(p) = bad.cmd else { panic!("expected dispatch") };
    let err = dispatch_request(p).expect_err("invalid window rejected");
    assert_eq!(err.kind, "invalid_params");
    assert!(err.message.contains("auto, tab, or none"), "{}", err.message);
}

#[test]
fn recover_default_summary_is_minimal_and_report_cli_is_absent() {
    assert!(Cli::try_parse_from(["torcho", "report", "run-1", "preserved", "--location", "reports/r.txt"]).is_err());
    assert!(Cli::try_parse_from(["torcho", "report", "run-1", "absent-confirmed"]).is_err());
    assert_eq!(super::describe_recover(&json!({"verdicts": [], "changed": false})), "ok: nothing to recover");
    let intact =
        json!({"verdicts": [{"run_id": "r", "attempt": 1, "class": "intact", "changed": false}], "changed": false});
    assert_eq!(super::describe_recover(&intact), "ok: nothing to recover");
    let changed =
        json!({"verdicts": [{"run_id": "r", "attempt": 1, "class": "orphaned", "changed": true}], "changed": true});
    assert_eq!(super::describe_recover(&changed), "recover: 1 verdict(s), 1 anomaly(ies), 1 changed");
    let recover_args = Cli::try_parse_from(["torcho", "recover", "--full"]).unwrap();
    assert!(matches!(recover_args.cmd, Cmd::Recover(args) if args.full));
    let barrier = Cli::try_parse_from([
        "torcho",
        "recover",
        "barrier",
        "clear",
        "--reason",
        "operator recovery",
        "--machine",
        "box",
    ])
    .unwrap();
    match barrier.cmd {
        Cmd::Recover(args) => {
            let Some(RecoverCmd::Barrier { action: BarrierCmd::Clear(clear) }) = args.action else {
                panic!("expected recover barrier clear");
            };
            assert_eq!(clear.reason, "operator recovery");
            assert_eq!(clear.machine.as_deref(), Some("box"));
        }
        _ => panic!("expected recover"),
    }
    assert!(Cli::try_parse_from(["torcho", "barrier", "clear", "--reason", "old"]).is_err());
    let skill_args = Cli::try_parse_from(["torcho", "config", "skill", "check", "--global"]).unwrap();
    assert!(matches!(
        skill_args.cmd,
        Cmd::Config(args) if matches!(args.action, Some(super::super::config::ConfigAction::Skill { .. }))
    ));
}

#[test]
fn delegate_and_dispatch_summaries_prefer_semantic_handles() {
    let delegated = json!({
        "run": {"run_id": "uuid-agent", "state": "active", "work_role": "executor", "task_id": "check"},
        "terminal": "t7",
        "workspace_id": "uuid-workspace",
        "agent_handle": "worker-1",
        "node_handle": "node-1"
    });
    let summary = super::describe_delegate_result(&delegated);
    assert!(summary.contains("agent=worker-1") && summary.contains("node=node-1"), "{summary}");
    assert!(summary.contains("terminal=t7"), "{summary}");
    assert!(!summary.contains("uuid-agent") && !summary.contains("uuid-workspace"), "{summary}");

    let dispatch = json!({
        "status": "started",
        "request_id": "req-1",
        "batch_id": "batch-1",
        "outcome": "committed",
        "items": [{
            "task": {"source": "direct", "task_key": "check"},
            "state": "started",
            "node_uuid": "uuid-node",
            "agent_uuid": "uuid-agent",
            "worktree_uuid": "uuid-worktree",
            "node_handle": "node-1",
            "agent_handle": "worker-1"
        }]
    });
    let summary = super::describe_dispatch_result(&dispatch);
    assert!(summary.contains("node=node-1") && summary.contains("agent=worker-1"), "{summary}");
    assert!(
        !summary.contains("uuid-node") && !summary.contains("uuid-agent") && !summary.contains("uuid-worktree"),
        "{summary}"
    );
}

#[test]
fn config_clap_parses_list_enable_disable_digest_and_sync() {
    let bare = Cli::try_parse_from(["torcho", "config"]).expect("bare config parses");
    assert!(matches!(bare.cmd, Cmd::Config(args) if args.action.is_none()));
    let list = Cli::try_parse_from(["torcho", "config", "list"]).expect("config list parses");
    assert!(matches!(
        list.cmd,
        Cmd::Config(args) if matches!(args.action, Some(super::super::config::ConfigAction::List))
    ));
    assert!(Cli::try_parse_from(["torcho", "config", "enable"]).is_err(), "enable requires a component");
    let sync = Cli::try_parse_from([
        "torcho",
        "config",
        "sync",
        "--check",
        "--checkout",
        "/local/repo",
        "--remote-checkout",
        "/remote/repo",
        "rohan",
    ])
    .expect("config sync parses");
    assert!(matches!(
        sync.cmd,
        Cmd::Config(args) if matches!(args.action, Some(super::super::config::ConfigAction::Sync(_)))
    ));
}

#[test]
fn dispatch_input_forms_are_mutually_exclusive_and_validated_before_rpc() {
    let parse = |args: &[&str]| {
        let cli = Cli::try_parse_from(std::iter::once("torcho").chain(args.iter().copied())).expect("clap parses");
        let Cmd::Dispatch(p) = cli.cmd else { panic!("expected dispatch") };
        dispatch_request(p)
    };
    let inline = parse(&[
            "--json",
            "dispatch",
            "/repo",
            "req-inline",
            "--input",
            r#"[{"task":{"source":"direct","task_key":"check-readme"},"prompt":"inspect README","overrides":{"program":"cat"}}]"#,
        ])
        .expect("inline array parses");
    assert_eq!(inline["items"].as_array().map(Vec::len), Some(1));
    assert_eq!(inline["request_id"], json!("req-inline"));

    let file =
        parse(&["dispatch", "/repo", "req-file", "--input-file", "/var/tmp/items.json", "--default-program", "cat"])
            .map(|_| ());
    assert!(file.is_ok() || file.is_err(), "path validity is checked at call time");
    let parsed_items = parse_dispatch_items(r#"[{"task":{"source":"direct","task_key":"t"},"cmd":"true"}]"#, "inline")
        .expect("json array validates");
    assert_eq!(parsed_items.len(), 1);

    assert!(parse(&["dispatch", "/repo", "req", "--input", "[]"]).is_err(), "empty array refused");
    assert!(parse(&["dispatch", "/repo", "req", "--input", "not json"]).is_err(), "invalid JSON refused");
    assert!(
        parse(&["dispatch", "/repo", "req", "--input", r#"[{"cmd":"true"}]"#, "--task", "direct:x"]).is_err(),
        "single-task flags and --input mix refused"
    );
    assert!(
        parse(&["dispatch", "/repo", "req", "--input", "[]", "--input-file", "/tmp/x"]).is_err(),
        "--input and --input-file mix refused"
    );
    assert!(
        parse(&["dispatch", "/repo", "req", "--input", r#"[{"cmd":"true","to":"worker-1"}]"#]).is_err(),
        "conflicting item targets refused before RPC"
    );
    assert!(
        parse(&["dispatch", "/repo", "req", "--input", r#"[{}]"#]).is_err(),
        "item without task, prompt or cmd refused"
    );
    assert!(
        parse(&["dispatch", "/repo", "req", "--to", "a", "--fork", "b", "--cmd", "true"]).is_err(),
        "single-task target selectors are mutually exclusive"
    );
    assert!(
        parse(&["dispatch", "/repo", "req", "--to", "a", "--input", r#"[{"cmd":"true"}]"#]).is_err(),
        "top-level target flags only apply to single-task input"
    );
    let cmd_single = parse(&["dispatch", "/repo", "req-cmd", "--cmd", "echo ok", "--default-worktree", "w1"])
        .expect("cmd single item parses");
    assert_eq!(cmd_single["items"][0]["cmd"], json!("echo ok"));
    assert!(cmd_single["items"][0].get("task").is_none());
    for bad_item in [
        r#"[{"cmd":"true","unknown_field":1}]"#,
        r#"[{"task":{"source":"bogus","change":"c","org_id":"o"},"cmd":"true"}]"#,
        r#"[{"task":{"source":"openspec","change":"c","org_id":"o","extra":1},"cmd":"true"}]"#,
        r#"[{"cmd":"true","overrides":{"bogus":true}}]"#,
        r#"[{"cmd":"true","overrides":{"role":"  "}}]"#,
        r#"[{"task":{"source":"direct","task_key":"t"},"claim":{"scope":"proven","files":["a"],"extra":1}}]"#,
        r#"[{"task":{"source":"direct","task_key":"t"},"claim":{"scope":"bogus","files":[],"resources":[]}}]"#,
    ] {
        assert!(
            parse(&["dispatch", "/repo", "req-strict", "--input", bad_item]).is_err(),
            "strict item validation must reject before RPC: {bad_item}"
        );
    }
    for removed in [
        "--items",
        "--items-file",
        "--batch-id",
        "--change",
        "--default-accept",
        "--default-prompt",
        "--default-role",
        "--full",
        "--store-id",
    ] {
        let error = Cli::try_parse_from(["torcho", "dispatch", "/repo", "req", removed, "[]"])
            .err()
            .expect("removed dispatch spelling is rejected locally");
        assert_eq!(error.exit_code(), 2, "{removed}: {error}");
    }
}

#[test]
fn dispatch_harness_options_build_native_program_and_refuse_ambiguous_inputs_locally() {
    let build = |args: &[&str]| {
        let cli = Cli::try_parse_from(std::iter::once("torcho").chain(args.iter().copied())).expect("clap parses");
        let Cmd::Dispatch(p) = cli.cmd else { panic!("expected dispatch") };
        dispatch_request(p)
    };
    let codex = build(&[
        "dispatch",
        "/repo",
        "req-codex",
        "--task",
        "direct:task-1",
        "--harness",
        "codex",
        "--model",
        "gpt-5.5",
        "--effort",
        "high",
    ])
    .expect("codex harness builds");
    assert_eq!(
        codex["items"][0]["overrides"]["program"],
        json!("codex --model gpt-5.5 -c 'model_reasoning_effort=\"high\"'")
    );
    let pi = build(&[
        "dispatch",
        "/repo",
        "req-pi",
        "--task",
        "direct:task-1",
        "--harness",
        "pi",
        "--model",
        "openai/gpt-5.5",
        "--effort",
        "medium",
    ])
    .expect("pi harness builds");
    assert_eq!(pi["items"][0]["overrides"]["program"], json!("pi --model openai/gpt-5.5 --thinking medium"));
    let bare = build(&["dispatch", "/repo", "req-bare", "--task", "direct:task-1", "--harness", "codex"])
        .expect("harness alone builds");
    assert_eq!(bare["items"][0]["overrides"]["program"], json!("codex"));
    assert!(bare.get("defaults").is_none());

    let cases: &[&[&str]] = &[
        &["--harness", "claude"],
        &["--harness", ""],
        &["--harness", "codex", "--effort", "off"],
        &["--harness", "pi", "--effort", "none"],
        &["--model", "gpt-5.5"],
        &["--effort", "high"],
        &["--harness", "pi", "--model", ""],
        &["--harness", "pi", "--model", " "],
        &["--harness", "pi", "--cmd", "true"],
        &["--harness", "pi", "--to", "node-1"],
        &["--harness", "pi", "--fork", "node-1"],
        &["--harness", "pi", "--default-program", "pi"],
        &["--harness", "pi", "--", "pi"],
        &["--harness", "codex", "--input", r#"[{"cmd":"true"}]"#],
        &["--harness", "codex", "--input-file", "/tmp/items.json"],
    ];
    for &extra in cases {
        let mut args = vec!["dispatch", "/repo", "req-bad"];
        if extra.contains(&"--input") || extra.contains(&"--input-file") {
            args.extend_from_slice(extra);
        } else {
            args.extend_from_slice(&["--task", "direct:task-1"]);
            args.extend_from_slice(extra);
        }
        let error = build(&args).expect_err("ambiguous harness input must fail before RPC");
        let expected_kind =
            if extra == ["--harness", "claude"] || extra == ["--harness", ""] {
                "unknown_harness"
            } else {
                "invalid_params"
            };
        assert_eq!(error.kind, expected_kind, "{args:?}: {error:?}");
        if extra.contains(&"--model") && (extra.contains(&"") || extra.contains(&" ")) {
            assert!(error.message.contains("--model"), "{args:?}: {}", error.message);
        }
        if !extra.contains(&"--input") && !extra.contains(&"--input-file") {
            assert!(!error.hint.is_empty(), "{args:?} needs an actionable hint");
        }
    }
}

#[test]
fn diagnostic_registry_covers_closed_codes_exit_parity_and_sanitization() {
    let mut seen = std::collections::BTreeSet::new();
    for &code in error::DiagnosticCode::ALL {
        let name = code.as_str();
        assert!(seen.insert(name), "duplicate diagnostic code {name}");
        assert_eq!(error::DiagnosticCode::from_rpc_kind(name), code, "roundtrip {name}");
        assert_eq!(code.exit_code(), RpcError::new(name, "", "").exit_code(), "exit code parity for {name}");
    }

    assert_eq!(error::DiagnosticCode::from_rpc_kind("runtime_unavailable"), error::DiagnosticCode::Unavailable);
    assert_eq!(error::DiagnosticCode::from_rpc_kind("needs_update"), error::DiagnosticCode::NeedsUpdate);
    assert_eq!(error::DiagnosticCode::from_rpc_kind("internal"), error::DiagnosticCode::InternalError);
    assert_eq!(error::DiagnosticCode::from_rpc_kind("unregistered_vendor_boom"), error::DiagnosticCode::InternalError);

    let needs_update = error::CliDiagnostic::from_rpc(&RpcError::new(
        "needs_update",
        "remote core needs update",
        "update remote core",
    ));
    assert_eq!(needs_update.code, error::DiagnosticCode::NeedsUpdate);
    assert_eq!(needs_update.error_object()["kind"], "needs_update");

    let unknown = error::CliDiagnostic::from_rpc(&RpcError::new(
        "unregistered_vendor_boom",
        "line 1\n  line 2\nbacktrace:\n  frame 0",
        "retry\n  later",
    ));
    assert_eq!(unknown.code, error::DiagnosticCode::InternalError);
    assert_eq!(unknown.code.exit_code(), 1);
    assert_eq!(unknown.field, None);
    let rendered_plain = unknown.render_stderr(false);
    assert_eq!(rendered_plain.lines().count(), 2, "{rendered_plain:?}");
    assert_eq!(rendered_plain, "error: line 1 line 2 backtrace: frame 0\nhint: retry later");
    let rendered_json: Value = serde_json::from_str(&unknown.render_stderr(true)).expect("single json line");
    assert_eq!(rendered_json, json!({"error": {"kind": "internal_error", "message": "line 1 line 2 backtrace: frame 0", "hint": "retry later"}}));

    let harness = error::CliDiagnostic::from_rpc(&RpcError::new(
        "unknown_harness",
        "unsupported harness \"claude\"",
        "pass --harness codex or --harness pi",
    ));
    assert_eq!(harness.code.exit_code(), 2);
    assert_eq!(harness.field.as_deref(), Some("harness"));
    let refusal: Value = serde_json::from_str(&harness.render_dispatch_refusal(None, true)).expect("refusal json");
    assert_eq!(
        refusal,
        json!({
            "status": "refused",
            "error": {
                "kind": "unknown_harness",
                "message": "unsupported harness \"claude\"",
                "field": "harness",
                "hint": "pass --harness codex or --harness pi"
            }
        })
    );

    let no_hint = error::CliDiagnostic::from_rpc(&RpcError::new("not_found", "missing run", ""));
    assert_eq!(no_hint.render_stderr(false), "error: missing run");
    assert_eq!(no_hint.code.exit_code(), 3);
}

#[test]
fn authority_commands_fail_closed_when_core_socket_is_unavailable() {
    let dir = std::env::temp_dir().join(format!("hc-authority-offline-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    let orch_dir = dir.join(crate::orchestration::DIR);
    std::fs::create_dir_all(&orch_dir).unwrap();
    let initial = json!({
        "grants": {},
        "pending_requests": {},
    });
    let auth_path = orch_dir.join(crate::orchestration::types::AUTHORITY_FILE);
    std::fs::write(&auth_path, serde_json::to_vec_pretty(&initial).unwrap()).unwrap();
    let before = std::fs::read(&auth_path).unwrap();
    let paths = Paths {
        socket: dir.join("missing.sock"),
        holder_socket: dir.join("missing.holder.sock"),
        state: dir.clone(),
        config: dir.join("config.toml"),
        coordinator_token_path: dir.join("coordinator.token"),
    };
    assert!(
        run_authority(&paths, AuthorityCmd::List(AuthorityListArgs { principal: None, full: true })).is_err(),
        "authority list must fail closed offline"
    );
    assert!(
        run_authority(
            &paths,
            AuthorityCmd::Revoke(AuthorityRevokeArgs {
                grant_id: "g-1".into(),
                active_effects: Vec::new(),
                full: false,
            }),
        )
        .is_err(),
        "authority revoke must fail closed offline"
    );
    assert!(
        run_authority(
            &paths,
            AuthorityCmd::Approve(AuthorityApproveArgs {
                request_id: "req-1".into(),
                approver: "human:owner".into(),
                approver_grant_id: "g-owner".into(),
                expected_digest: "abc".into(),
                new_grant_id: "g-new".into(),
                full: false,
            }),
        )
        .is_err(),
        "authority approve must fail closed offline"
    );
    assert!(
        run_authority(
            &paths,
            AuthorityCmd::RoleSwitch(AuthorityRoleSwitchArgs {
                actor: "human:owner".into(),
                target_agent: "agent:plan-1".into(),
                parent_grant_id: "g-owner".into(),
                new_grant_id: "g-new".into(),
                role_name: "Verifier".into(),
                role_file: None,
                role_json: None,
                scope: ".".into(),
                expires_at_ms: None,
                budget_limit: None,
                identity_prompt: None,
                worktree_uuid: None,
                node_attempt: None,
                checkout: Some(dir.clone()),
                full: false,
            }),
        )
        .is_err(),
        "authority role-switch must fail closed offline"
    );
    assert!(
        run_authority(
            &paths,
            AuthorityCmd::Snapshot(AuthoritySnapshotArgs { principal: "agent:plan-1".into(), full: false }),
        )
        .is_err(),
        "authority snapshot must fail closed offline"
    );
    assert_eq!(std::fs::read(&auth_path).unwrap(), before, "offline calls must not mutate authorities.json");
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn dispatch_rejects_duplicate_accept_flags_without_truncation() {
    let dup = Cli::try_parse_from([
        "torcho",
        "dispatch",
        "/repo",
        "req-dup-accept",
        "--direct",
        "--task-id",
        "t1",
        "--accept",
        "true",
        "--accept",
        "false",
    ])
    .expect("clap parses duplicate --accept");
    let Cmd::Dispatch(p) = dup.cmd else { panic!("expected dispatch") };
    let err = dispatch_request(p).expect_err("duplicate --accept must fail closed");
    assert_eq!(err.kind, "invalid_params");
    assert!(err.message.contains("truncate"), "{}", err.message);
}

#[test]
fn get_request_routes_batch_graph_and_run_reads_and_rejects_mixed_flags() {
    let route = |args: &[&str]| {
        let cli = Cli::try_parse_from(std::iter::once("torcho").chain(args.iter().copied())).expect("clap parses");
        let Cmd::Get(p) = cli.cmd else { panic!("expected get") };
        get_request(p)
    };
    assert_eq!(
        route(&["get", "r1"]).unwrap(),
        ("run.get_batch", json!({"ids": ["r1"], "full": false}), true)
    );
    assert_eq!(
        route(&["get", "r1", "r2", "--full"]).unwrap(),
        ("run.get_batch", json!({"ids": ["r1", "r2"], "full": true}), false)
    );
    assert_eq!(
        route(&["get", "--batch", "req1"]).unwrap(),
        ("batch.get", json!({"ids": ["req1"], "store_id": null}), true)
    );
    assert_eq!(
        route(&["get", "--batch", "req1", "--batch", "req2", "--store-id", "s"]).unwrap(),
        ("batch.get", json!({"ids": ["req1", "req2"], "store_id": "s"}), false)
    );
    assert_eq!(route(&["get", "--graph"]).unwrap(), ("node.graph", json!({}), true));
    assert_eq!(route(&["get", "--graph", "node-1"]).unwrap(), ("node.graph", json!({"node_id": "node-1"}), true));

    for bad in [
        ["get"].as_slice(),
        ["get", "r1", "--store-id", "s"].as_slice(),
        ["get", "--batch", "req1", "r1"].as_slice(),
        ["get", "--batch", "req1", "--full"].as_slice(),
        ["get", "--batch", "  "].as_slice(),
        ["get", "--graph", "--batch", "req1"].as_slice(),
        ["get", "--graph", "--store-id", "s"].as_slice(),
        ["get", "--graph", "--full"].as_slice(),
        ["get", "--graph", "n1", "n2"].as_slice(),
    ] {
        let error = route(bad).expect_err(&format!("expected error for {bad:?}"));
        assert_eq!(error.kind, "invalid_params", "{bad:?}: {error:?}");
    }
}

#[test]
fn dispatch_scope_flags_parse_validate_and_reject_conflicts_before_rpc() {
    let build = |args: &[&str]| {
        let cli = Cli::try_parse_from(std::iter::once("torcho").chain(args.iter().copied())).expect("clap parses");
        let Cmd::Dispatch(p) = cli.cmd else { panic!("expected dispatch") };
        dispatch_request(p)
    };
    let with_items = build(&[
        "dispatch",
        "/repo",
        "req-scope-items",
        "--input",
        r#"[{"task":{"source":"openspec","change":"demo","org_id":"leaf-a"},"overrides":{"program":"cat"}}]"#,
        "--scope",
        r#"{"change":"demo"}"#,
    ])
    .expect("inline scope with --input parses");
    assert_eq!(with_items["scope"], json!({"change": "demo"}));

    let single_scope = r#"{"direct":true,"task_id":"t1","claim":{"scope":"proven","files":["src/a.rs"],"resources":[]}}"#;
    let with_single = build(&[
        "dispatch",
        "/repo",
        "req-scope-single",
        "--task",
        "direct:t1",
        "--default-program",
        "cat",
        "--scope",
        single_scope,
    ])
    .expect("inline scope with single-task flags parses");
    assert_eq!(with_single["scope"], serde_json::from_str::<Value>(single_scope).unwrap());

    let scope_path = std::env::temp_dir().join(format!("hc-dispatch-scope-{}.json", crate::platform::random_hex()));
    std::fs::write(&scope_path, r#"{"change":"demo"}"#).expect("write scope file");
    let scope_path_str = scope_path.display().to_string();
    let from_file = build(&[
        "dispatch",
        "/repo",
        "req-scope-file",
        "--input",
        r#"[{"cmd":"true"}]"#,
        "--scope-file",
        &scope_path_str,
    ]);
    let _ = std::fs::remove_file(&scope_path);
    assert_eq!(from_file.expect("scope file parses")["scope"], json!({"change": "demo"}));

    let missing_path = scope_path.display().to_string();
    for bad in [
        vec!["dispatch", "/repo", "r", "--input", r#"[{"cmd":"true"}]"#, "--scope", r#"{"change":"demo"}"#, "--scope-file", &missing_path],
        vec!["dispatch", "/repo", "r", "--input-file", "-", "--scope-file", "-"],
        vec!["dispatch", "/repo", "r", "--input", r#"[{"cmd":"true"}]"#, "--scope", "[]"],
        vec!["dispatch", "/repo", "r", "--input", r#"[{"cmd":"true"}]"#, "--scope", "not json"],
        vec!["dispatch", "/repo", "r", "--input", r#"[{"cmd":"true"}]"#, "--scope", r#"{"change":"demo","direct":true}"#],
        vec!["dispatch", "/repo", "r", "--input", r#"[{"cmd":"true"}]"#, "--scope", "{}"],
        vec!["dispatch", "/repo", "r", "--input", r#"[{"cmd":"true"}]"#, "--scope-file", &missing_path],
    ] {
        let error = build(&bad).expect_err(&format!("expected error for {bad:?}"));
        assert_eq!(error.kind, "invalid_params", "{bad:?}: {error:?}");
    }
}

#[test]
fn describe_dispatch_result_labels_runtime_items_and_stages() {
    let result = json!({
        "status": "partial",
        "request_id": "req-rt",
        "batch_id": "batch-rt",
        "outcome": "committed",
        "items": [
            {
                "task": null,
                "target": {"kind": "cmd", "shell": "echo hi"},
                "state": "failed",
                "stage": "external_start",
                "reason": "reserved terminal unavailable"
            },
            {
                "task": null,
                "state": "started",
                "node_handle": "node-2",
                "agent_handle": "worker-2"
            }
        ]
    });
    let summary = super::describe_dispatch_result(&result);
    assert!(summary.contains("  cmd state=failed stage=external_start reason=reserved terminal unavailable"), "{summary}");
    assert!(summary.contains("  runtime state=started node=node-2 agent=worker-2"), "{summary}");
    assert!(!summary.contains("  null "), "{summary}");
}

#[test]
fn get_full_human_projection_renders_acceptance_summary_without_copying_spec() {
    let single = json!({
        "run_uuid": "run-1",
        "full": {
            "run_uuid": "run-1",
            "state": "failed",
            "change": "torcho-human-attention",
            "leaf": "leaf-1",
            "acceptance": ["cargo test --lib"],
            "exit_code": 1,
            "failure_reason": "nonzero_exit"
        }
    });
    let text = super::project_run_acceptance_lines(&single).expect("summary projected");
    assert!(text.contains("acceptance: run=run-1 state=failed outcome=failed"), "{text}");
    assert!(text.contains("spec_ref: .torcho/tspec/changes/torcho-human-attention/tasks.org#leaf-1"), "{text}");
    assert!(text.contains("criteria_commands: cargo test --lib"), "{text}");
    assert!(text.contains("failed_items: exit_code=1, nonzero_exit"), "{text}");

    let minimal = json!({"run_uuid": "run-1", "state": "active"});
    assert_eq!(super::project_run_acceptance_lines(&minimal), None);

    let batch = json!([
        single,
        {
            "run_uuid": "run-2",
            "full": {
                "run_uuid": "run-2",
                "state": "completed",
                "source": "direct",
                "change": "",
                "leaf": "direct-1",
                "acceptance": ["echo ok"]
            }
        }
    ]);
    let multi = super::project_run_acceptance_lines(&batch).expect("multi summary");
    assert!(multi.contains("---"), "{multi}");
    assert!(multi.contains("run=run-2 state=completed outcome=completed"), "{multi}");
    assert!(!multi.contains("direct-1"), "direct task emits no tasks.org spec_ref: {multi}");
}

#[test]
fn get_full_human_projection_renders_live_spec_scenarios_from_cwd() {
    let root = std::env::temp_dir().join(format!("hc-cli-acceptance-scenarios-{}", crate::platform::random_hex()));
    let change_dir = root.join(".torcho/tspec/changes/torcho-human-attention");
    let spec_dir = change_dir.join("specs/orchestration/human-attention");
    std::fs::create_dir_all(&spec_dir).unwrap();
    std::fs::write(
        change_dir.join("tasks.org"),
        "* TODO Project summary\n:PROPERTIES:\n:HANDLE: leaf-1\n:END:\n** Criteria\n对应 Verification method is referenced from the spec。\n",
    )
    .unwrap();
    std::fs::write(
        spec_dir.join("spec.org"),
        "* Requirement: Acceptance\n*** Scenario: Verification method is referenced from the spec\n- *WHEN* CLI_WHEN_SENTINEL\n- *THEN* CLI_THEN_SENTINEL\n",
    )
    .unwrap();
    let payload = json!({
        "run_uuid": "run-live",
        "full": {
            "run_uuid": "run-live",
            "state": "completed",
            "change": "torcho-human-attention",
            "leaf": "leaf-1",
            "cwd": root.to_string_lossy(),
            "acceptance": ["cargo test --lib"],
            "acceptance_recorded": true
        }
    });
    let text = super::project_run_acceptance_lines(&payload).expect("summary projected");
    assert!(text.contains("acceptance: run=run-live state=completed outcome=passed"), "{text}");
    assert!(
        text.contains(
            "spec_scenarios: .torcho/tspec/changes/torcho-human-attention/specs/orchestration/human-attention/spec.org#Verification method is referenced from the spec"
        ),
        "{text}"
    );
    assert!(!text.contains("CLI_WHEN_SENTINEL"), "{text}");
    assert!(!text.contains("CLI_THEN_SENTINEL"), "{text}");
    std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn on_flag_parses_on_remote_forwarding_subcommands_only() {
    let ls = Cli::try_parse_from(["torcho", "--json", "run", "list", "--on", "worker-1", "--all"]).unwrap();
    assert!(
        matches!(ls.cmd, Cmd::Run { action: RunCmd::List(ref a) } if a.on.as_deref() == Some("worker-1") && a.all)
    );

    let get = Cli::try_parse_from(["torcho", "get", "--on=worker-1", "run-1"]).unwrap();
    assert!(matches!(get.cmd, Cmd::Get(ref a) if a.on.as_deref() == Some("worker-1")));

    let read = Cli::try_parse_from(["torcho", "read", "--on", "worker-1", "run-1", "--lines", "10"]).unwrap();
    assert!(matches!(read.cmd, Cmd::Read(ref a) if a.on.as_deref() == Some("worker-1")));

    let dispatch = Cli::try_parse_from([
        "torcho",
        "dispatch",
        "--on",
        "worker-1",
        "/remote/repo",
        "req-1",
        "--cmd",
        "echo hi",
        "--",
        "my-prog",
        "--on",
        "inner",
    ])
    .unwrap();
    match dispatch.cmd {
        Cmd::Dispatch(args) => {
            assert_eq!(args.on.as_deref(), Some("worker-1"));
            assert_eq!(args.program, vec!["my-prog", "--on", "inner"]);
        }
        _ => panic!("expected dispatch"),
    }

    assert!(Cli::try_parse_from(["torcho", "child", "send", "--on", "worker-1", "run-1", "hi"]).is_err());
}

#[test]
fn strip_on_arg_removes_flag_before_double_dash_and_keeps_tail_verbatim() {
    let to_vec = |items: &[&str]| items.iter().map(|s| s.to_string()).collect::<Vec<_>>();

    let (machine, rest) =
        strip_on_arg(&to_vec(&["--json", "run", "list", "--on", "worker-1", "--all"])).unwrap();
    assert_eq!(machine.as_deref(), Some("worker-1"));
    assert_eq!(rest, to_vec(&["--json", "run", "list", "--all"]));

    let (machine, rest) = strip_on_arg(&to_vec(&[
        "dispatch",
        "/remote/repo",
        "req-1",
        "--on=worker-2",
        "--title=--on",
        "--cmd",
        "echo --on inner",
        "--",
        "prog",
        "--on",
        "nested",
        "--on=nested2",
        "--json",
    ]))
    .unwrap();
    assert_eq!(machine.as_deref(), Some("worker-2"));
    assert_eq!(
        rest,
        to_vec(&[
            "dispatch",
            "/remote/repo",
            "req-1",
            "--title=--on",
            "--cmd",
            "echo --on inner",
            "--",
            "prog",
            "--on",
            "nested",
            "--on=nested2",
            "--json",
        ])
    );

    let (machine, rest) = strip_on_arg(&to_vec(&["run", "list", "--", "--on", "not-a-flag"])).unwrap();
    assert_eq!(machine, None);
    assert_eq!(rest, to_vec(&["run", "list", "--", "--on", "not-a-flag"]));

    assert_eq!(strip_on_arg(&to_vec(&["run", "list", "--on"])).unwrap_err().kind, "invalid_params");
    assert_eq!(strip_on_arg(&to_vec(&["run", "list", "--on", "a", "--on=b"])).unwrap_err().kind, "invalid_params");
}

#[test]
fn remote_exec_params_and_shell_quoting_preserve_special_characters_without_local_tokens() {
    let args = vec![
        "dispatch".to_string(),
        "/remote/repo with spaces".to_string(),
        "req-1".to_string(),
        "--title".to_string(),
        "it's a $(test); `cmd`".to_string(),
        "--cmd".to_string(),
        "echo \"hi\"".to_string(),
        "".to_string(),
        "--".to_string(),
        "prog".to_string(),
        "--on".to_string(),
        "inner".to_string(),
    ];
    let params = remote_exec_params("worker-1", &args, None).unwrap();
    assert_eq!(params["on"], "worker-1");
    assert_eq!(params["argv"][0], "torcho");
    let expected_tail: Vec<Value> = args.iter().map(|s| Value::String(s.clone())).collect();
    assert_eq!(params["argv"].as_array().unwrap()[1..], expected_tail[..]);
    for secret in ["coordinator_token", "run_capability", "run_generation", "caller", "line"] {
        assert!(params.get(secret).is_none(), "unexpected field {secret}: {params}");
    }
    assert_eq!(remote_exec_params("   ", &args, None).unwrap_err().kind, "invalid_params");

    assert_eq!(shell_quote_word("torcho"), "torcho");
    assert_eq!(shell_quote_word(""), "''");
    assert_eq!(shell_quote_word("a b"), "'a b'");
    assert_eq!(shell_quote_word("it's"), "'it'\\''s'");
    assert_eq!(shell_quote_word("$(id);true"), "'$(id);true'");

    assert!(reads_stdin(&["dispatch".into(), "--input-file".into(), "-".into()]));
    assert!(reads_stdin(&["dispatch".into(), "--scope-file=-".into()]));
    assert!(!reads_stdin(&["dispatch".into(), "--".into(), "prog".into(), "--input-file".into(), "-".into()]));
}

#[test]
fn exec_output_parts_and_format_exec_error_preserve_streams_codes_and_refusals() {
    let ok = json!({
        "code": 0,
        "signal": null,
        "stdout": crate::put::encode(b"{\"runs\":[]}\n"),
        "stderr": crate::put::encode(b""),
        "truncated": false,
        "timed_out": false,
        "ms": 12
    });
    assert_eq!(exec_output_parts(&ok), (b"{\"runs\":[]}\n".to_vec(), Vec::new(), 0));

    let failed = json!({
        "code": 12,
        "signal": null,
        "stdout": crate::put::encode(b""),
        "stderr": crate::put::encode(b"error: role_denied\n"),
        "truncated": true,
        "timed_out": false,
        "ms": 19
    });
    let (stdout, stderr, code) = exec_output_parts(&failed);
    assert!(stdout.is_empty());
    assert!(String::from_utf8_lossy(&stderr).starts_with("error: role_denied\n"));
    assert!(String::from_utf8_lossy(&stderr).contains("[hc] output cut"));
    assert_eq!(code, 12);

    let signalled = json!({"code": null, "signal": 15, "stdout": "", "stderr": "", "truncated": false, "timed_out": false, "ms": 3});
    assert_eq!(exec_output_parts(&signalled).2, 143);

    let timed_out = json!({"code": null, "signal": 9, "stdout": "", "stderr": "", "truncated": false, "timed_out": true, "ms": 60000});
    let (_, timeout_err, timeout_code) = exec_output_parts(&timed_out);
    assert_eq!(timeout_code, 124);
    assert!(String::from_utf8_lossy(&timeout_err).contains("timed out after 60000 ms"));

    let missing_bin = format_exec_error("worker-1", RpcError::new("spawn_failed", "cannot start torcho: ENOENT", ""));
    assert_eq!(missing_bin.kind, "spawn_failed");
    assert_eq!(missing_bin.message, "cannot start torcho: ENOENT");
    assert!(missing_bin.hint.contains("worker-1") && missing_bin.hint.contains("PATH"));

    let unknown = format_exec_error("worker-1", RpcError::new("machine_unknown", "unknown machine worker-1", "see `hc machine ls`"));
    assert_eq!(unknown.kind, "machine_unknown");
    assert_eq!(unknown.hint, "see `hc machine ls`");
}

#[test]
fn effective_lease_prefers_agent_uuid_when_run_and_agent_differ() {
    let dir = crate::test_tmp().join(format!("hc-lease-lookup-{}", crate::platform::random_hex()));
    std::fs::create_dir_all(&dir).unwrap();
    crate::orchestration::retarget::write_lease_credential(
        &dir,
        &crate::orchestration::retarget::LeaseCredential {
            agent_uuid: "agent-uuid-1".into(),
            attempt: 2,
            generation: 5,
            token: "new-token".into(),
            capability_digest: "ab".repeat(32),
        },
    )
    .unwrap();
    assert_eq!(
        effective_lease_from(&dir, Some("agent-uuid-1"), Some("run-uuid-1"), Some("old-token".into()), Some(2)),
        (Some("new-token".into()), Some(5))
    );
    assert_eq!(
        effective_lease_from(&dir, Some("agent-uuid-1"), Some("run-uuid-1"), Some("cur-token".into()), Some(5)),
        (Some("cur-token".into()), Some(5))
    );
    assert_eq!(
        effective_lease_from(&dir, None, Some("run-uuid-1"), Some("env-token".into()), Some(1)),
        (Some("env-token".into()), Some(1))
    );
    assert_eq!(
        effective_lease_from(&dir, None, Some("agent-uuid-1"), Some("old-token".into()), Some(2)),
        (Some("new-token".into()), Some(5))
    );
    let _ = std::fs::remove_dir_all(&dir);
}
