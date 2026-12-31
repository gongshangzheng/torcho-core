use super::*;

/// I28: the kill and rm guard reads orchestration state and writes none of
/// it. The three calls — refused without force, forced, and an unbound
/// terminal — leave every orchestration table byte-identical.
#[test]
fn kill_guard_reads_and_never_writes() {
    let root = crate::test_tmp().join(format!("hc-kill-guard-{}", crate::platform::random_hex()));
    let paths = crate::paths::Paths {
        coordinator_token_path: root.join("torcho/coordinator.token"),
        socket: root.join("run/core.sock"),
        holder_socket: root.join("run/core.holder.sock"),
        state: root.join("state"),
        config: root.join("config.toml"),
    };
    paths.create_dirs().expect("dirs");
    let core = Core::start(paths, CoreInfo { id: "test".into(), name: "test".into() }).expect("core starts");
    let (bound_id, free_id, address) = {
        let mut st = core.lock();
        let bound = st
            .reg
            .create(NewTerminal { argv: vec!["sh".into()], cwd: "/".into(), ..Default::default() }, 1000)
            .expect("bound terminal");
        let free = st
            .reg
            .create(NewTerminal { argv: vec!["sh".into()], cwd: "/".into(), ..Default::default() }, 1001)
            .expect("free terminal");
        let address = st.reg.terminals[&bound].address.clone();
        let mut record = crate::orchestration::run::sample_record(crate::orchestration::core_sm::NodeState::Active);
        record.terminal = Some(address.clone());
        crate::orchestration::run::test_add_run(
            &mut st.orchestration.core,
            record,
            crate::orchestration::core_sm::NodeState::Active,
        );
        (bound, free, address)
    };
    let snapshot = || {
        let st = core.lock();
        (
            serde_json::to_vec(&st.orchestration.core.runs().values().collect::<Vec<_>>()).expect("runs serialize"),
            serde_json::to_vec(&st.orchestration.workspaces.snapshot()).expect("workspaces serialize"),
        )
    };
    let before = snapshot();
    let refused = guard_run_bound(&core, bound_id, false, "kill").expect_err("refused without force");
    assert_eq!(refused.kind, "run_bound");
    assert!(refused.message.contains(&address), "names the terminal: {}", refused.message);
    assert!(refused.hint.contains("torcho run cancel"), "names the next command: {}", refused.hint);
    let rm_refused = guard_run_bound(&core, bound_id, false, "rm").expect_err("rm refused too");
    assert!(rm_refused.hint.contains("torcho run list"), "{}", rm_refused.hint);
    guard_run_bound(&core, bound_id, true, "kill").expect("forced proceeds");
    assert_eq!(
        guard_force_authority(&core, bound_id, Some(&address), false, true, "kill").unwrap_err().kind,
        "denied",
        "active run caller cannot force-kill bound terminal"
    );
    assert_eq!(
        guard_force_authority(&core, bound_id, None, true, true, "kill").unwrap_err().kind,
        "denied",
        "remote peer cannot force-kill bound terminal"
    );
    guard_force_authority(&core, bound_id, None, false, true, "kill").expect("local operator proceeds");
    guard_run_bound(&core, free_id, false, "kill").expect("unbound proceeds");
    let after = snapshot();
    assert_eq!(before, after, "the guard wrote no orchestration record");
    drop(core);
    let _ = std::fs::remove_dir_all(&root);
}

#[test]
fn parent_send_accepts_only_the_bound_live_child_parent_pair() {
    let root = crate::test_tmp().join(format!("hc-parent-send-{}", crate::platform::random_hex()));
    let paths = crate::paths::Paths {
        coordinator_token_path: root.join("torcho/coordinator.token"),
        socket: root.join("run/core.sock"),
        holder_socket: root.join("run/core.holder.sock"),
        state: root.join("state"),
        config: root.join("config.toml"),
    };
    paths.create_dirs().expect("dirs");
    let core = Core::start(paths, CoreInfo { id: "test".into(), name: "test".into() }).expect("core starts");
    let call = crate::api::Call { core: &core, conn: None, peer: None, plain: None, can_wait: false };
    let (parent, child, unrelated, stale, stale_token, token, waiting_address, waiting_token) = {
        let mut st = core.lock();
        let parent = st
            .reg
            .create(NewTerminal { argv: vec!["sh".into()], cwd: "/".into(), ..Default::default() }, 2000)
            .expect("parent terminal");
        let parent_address = st.reg.terminals[&parent].address.clone();
        let child = st
            .reg
            .create(
                NewTerminal {
                    argv: vec!["sh".into()],
                    cwd: "/".into(),
                    parent: Some(parent_address.clone()),
                    ..Default::default()
                },
                2001,
            )
            .expect("child terminal");
        st.reg.terminals.get_mut(&child).unwrap().pid = Some(4242);
        st.reg.terminals.get_mut(&child).unwrap().program_started_ms = Some(2000);
        let child_address = st.reg.terminals[&child].address.clone();
        let child_created_ms = st.reg.terminals[&child].created_ms;
        let unrelated = st
            .reg
            .create(
                NewTerminal {
                    argv: vec!["sh".into()],
                    cwd: "/".into(),
                    parent: Some(parent_address.clone()),
                    ..Default::default()
                },
                2002,
            )
            .expect("unrelated terminal");
        let unrelated_address = st.reg.terminals[&unrelated].address.clone();
        let stale = st
            .reg
            .create(
                NewTerminal {
                    argv: vec!["sh".into()],
                    cwd: "/".into(),
                    parent: Some(parent_address.clone()),
                    ..Default::default()
                },
                2003,
            )
            .expect("stale terminal");
        let stale_address = st.reg.terminals[&stale].address.clone();
        let stale_created_ms = st.reg.terminals[&stale].created_ms;
        st.reg.terminals.get_mut(&stale).unwrap().pid = Some(4243);
        st.reg.terminals.get_mut(&stale).unwrap().program_started_ms = Some(2000);
        let waiting = st
            .reg
            .create(
                NewTerminal {
                    argv: vec!["sh".into()],
                    cwd: "/".into(),
                    parent: Some(parent_address.clone()),
                    ..Default::default()
                },
                2004,
            )
            .expect("waiting terminal");
        let waiting_address = st.reg.terminals[&waiting].address.clone();
        let waiting_created_ms = st.reg.terminals[&waiting].created_ms;
        st.reg.terminals.get_mut(&waiting).unwrap().pid = Some(4244);
        st.reg.terminals.get_mut(&waiting).unwrap().program_started_ms = Some(2000);
        let waiting_token = "ef".repeat(32);
        let mut record = crate::orchestration::run::sample_record(crate::orchestration::core_sm::NodeState::Active);
        record.run_id = "bound-run".into();
        record.node_uuid = "node-bound-run".into();
        record.agent_uuid = "agent-bound-run".into();
        record.terminal = Some(child_address.clone());
        record.parent_terminal = Some(parent_address.clone());
        record.bound_pid = Some(4242);
        record.bound_started_ms = Some(child_created_ms);
        record.capability_generation = Some(7);
        let token = "ab".repeat(32);
        record.capability_digest = Some(crate::orchestration::identity::digest(&token).unwrap());
        crate::orchestration::run::test_add_run(
            &mut st.orchestration.core,
            record,
            crate::orchestration::core_sm::NodeState::Active,
        );
        let mut stale_record =
            crate::orchestration::run::sample_record(crate::orchestration::core_sm::NodeState::Active);
        stale_record.run_id = "stale-run".into();
        stale_record.node_uuid = "node-stale-run".into();
        stale_record.agent_uuid = "agent-stale-run".into();
        stale_record.terminal = Some(stale_address.clone());
        stale_record.parent_terminal = Some("t999".into());
        stale_record.bound_pid = Some(4243);
        stale_record.bound_started_ms = Some(stale_created_ms);
        stale_record.capability_generation = Some(7);
        let stale_token = "cd".repeat(32);
        stale_record.capability_digest = Some(crate::orchestration::identity::digest(&stale_token).unwrap());
        crate::orchestration::run::test_add_run(
            &mut st.orchestration.core,
            stale_record,
            crate::orchestration::core_sm::NodeState::Active,
        );
        let mut waiting_record =
            crate::orchestration::run::sample_record(crate::orchestration::core_sm::NodeState::Active);
        waiting_record.run_id = "waiting-run".into();
        waiting_record.node_uuid = "node-waiting-run".into();
        waiting_record.agent_uuid = "agent-waiting-run".into();
        waiting_record.terminal = Some(waiting_address.clone());
        waiting_record.parent_terminal = Some(parent_address.clone());
        waiting_record.bound_pid = Some(4244);
        waiting_record.bound_started_ms = Some(waiting_created_ms);
        waiting_record.capability_generation = Some(7);
        waiting_record.capability_digest = Some(crate::orchestration::identity::digest(&waiting_token).unwrap());
        crate::orchestration::run::test_add_run(
            &mut st.orchestration.core,
            waiting_record,
            crate::orchestration::core_sm::NodeState::Waiting,
        );
        (
            parent_address,
            child_address,
            unrelated_address,
            stale_address,
            stale_token,
            token,
            waiting_address,
            waiting_token,
        )
    };
    let params = |caller: &str, token: &str| crate::api::types::RunSendParams {
        run_id: None,
        child: None,
        text: None,
        parent: Some("final".into()),
        attempt: 1,
        force: false,
        only_if: None,
        wait: false,
        timeout: None,
        caller: Some(caller.into()),
        coordinator_token: None,
        run_capability: Some(token.into()),
        run_generation: Some(7),
    };
    let (target, _check) = super::orchestration::parent_target(&call, &params(&child, &token))
        .expect("bound child delivers to its recorded parent");
    assert_eq!(target, crate::terminals::parse_id(&parent).unwrap());
    let unrelated = super::orchestration::parent_target(&call, &params(&unrelated, &token))
        .map(|_| ())
        .expect_err("an unrelated child is refused");
    assert_eq!(unrelated.kind, "binding_lost", "{unrelated:?}");
    let stale = super::orchestration::parent_target(&call, &params(&stale, &stale_token))
        .map(|_| ())
        .expect_err("a stale parent binding is refused");
    assert_eq!(stale.kind, "binding_lost", "{stale:?}");
    let waiting = super::orchestration::parent_target(&call, &params(&waiting_address, &waiting_token))
        .map(|_| ())
        .expect_err("a waiting run is not success");
    assert_eq!(waiting.kind, "run_not_executing", "{waiting:?}");
    drop(call);
    drop(core);
    let _ = std::fs::remove_dir_all(&root);
}

#[tokio::test]
async fn raw_file_rpcs_refuse_managed_worktree_paths_but_allow_outside_files() {
    let root = crate::test_tmp().join(format!("hc-raw-file-gate-{}", crate::platform::random_hex()));
    let worktree = root.join("wt");
    std::fs::create_dir_all(&worktree).unwrap();
    let inside = worktree.join("secret.txt");
    std::fs::write(&inside, "secret").unwrap();
    let outside = root.join("outside.txt");
    std::fs::write(&outside, "outside").unwrap();
    let paths = crate::paths::Paths {
        coordinator_token_path: root.join("torcho/coordinator.token"),
        socket: root.join("run/core.sock"),
        holder_socket: root.join("run/core.holder.sock"),
        state: root.join("state"),
        config: root.join("config.toml"),
    };
    paths.create_dirs().expect("dirs");
    let core = Core::start(paths, CoreInfo { id: "test".into(), name: "test".into() }).expect("core starts");
    {
        let mut st = core.lock();
        st.orchestration
            .core
            .insert_worktree(crate::orchestration::core_store::WorktreeRecord {
                worktree_uuid: "wt-1".into(),
                generation: 1,
                repo_id: "repo-1".into(),
                path: worktree.display().to_string(),
                branch: "main".into(),
                created_ms: 1,
                common_dir: root.join(".git").display().to_string(),
                name: "wt".into(),
                machine_id: "test".into(),
                protected: false,
                remote_identity: None,
            })
            .unwrap();
    }
    let call = Call { core: &core, conn: None, peer: None, plain: None, can_wait: false };
    let at = |path: String| FileAt { path, cwd: Some(worktree.display().to_string()), on: None };
    let read_inside = file_read(
        &call,
        FileReadParams { at: at("secret.txt".into()), offset: None, limit: None },
    )
    .await
    .err()
    .expect("raw read inside managed worktree is refused");
    assert_eq!(read_inside.kind, "permission_denied", "{read_inside:?}");
    let write_inside = file_write(
        &call,
        FileWriteParams { at: at("secret.txt".into()), data: crate::put::encode(b"changed") },
    )
    .await
    .err()
    .expect("raw write inside managed worktree is refused");
    assert_eq!(write_inside.kind, "permission_denied", "{write_inside:?}");
    let edit_inside = file_edit(
        &call,
        FileEditParams {
            at: at("secret.txt".into()),
            edits: vec![Edit { old: "secret".into(), new: "changed".into() }],
            old: Vec::new(),
            new: Vec::new(),
        },
    )
    .await
    .err()
    .expect("raw edit inside managed worktree is refused");
    assert_eq!(edit_inside.kind, "permission_denied", "{edit_inside:?}");
    assert_eq!(std::fs::read_to_string(&inside).unwrap(), "secret");
    #[cfg(unix)]
    {
        let link = root.join("inside-link");
        std::os::unix::fs::symlink(&inside, &link).unwrap();
        let linked = file_read(
            &call,
            FileReadParams {
                at: FileAt { path: link.display().to_string(), cwd: Some(root.display().to_string()), on: None },
                offset: None,
                limit: None,
            },
        )
        .await
        .err()
        .expect("symlink into managed worktree is refused");
        assert_eq!(linked.kind, "permission_denied", "{linked:?}");
    }

    let outside_read = file_read(
        &call,
        FileReadParams { at: at(outside.display().to_string()), offset: None, limit: None },
    )
    .await
    .expect("raw read outside managed worktree still works");
    assert_eq!(outside_read.text, "outside");
    drop(call);
    drop(core);
    let _ = std::fs::remove_dir_all(&root);
}
