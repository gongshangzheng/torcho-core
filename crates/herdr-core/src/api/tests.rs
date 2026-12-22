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
    assert!(refused.hint.contains("torcho kill"), "names the next command: {}", refused.hint);
    let rm_refused = guard_run_bound(&core, bound_id, false, "rm").expect_err("rm refused too");
    assert!(rm_refused.hint.contains("torcho ls"), "{}", rm_refused.hint);
    guard_run_bound(&core, bound_id, true, "kill").expect("forced proceeds");
    guard_run_bound(&core, free_id, false, "kill").expect("unbound proceeds");
    let after = snapshot();
    assert_eq!(before, after, "the guard wrote no orchestration record");
    drop(core);
    let _ = std::fs::remove_dir_all(&root);
}
