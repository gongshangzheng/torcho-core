use super::*;

fn join(table: &mut Table, board: &str, name: &str, terminal: Option<&str>, now: u64) -> Member {
    table
        .join(
            board,
            JoinInput {
                name: name.into(),
                driver: DEFAULT_DRIVER.into(),
                state: None,
                role: Some("executor".into()),
                terminal: terminal.map(str::to_string),
                worktree: Some("/wt".into()),
            },
            now,
        )
        .unwrap()
}

fn post(table: &mut Table, board: &str, author: &str, body: &str, now: u64) -> Message {
    table
        .post(
            board,
            PostInput { author: author.into(), body: body.into(), kind: None, worktree: Some("/wt".into()) },
            now,
        )
        .unwrap()
}

#[test]
fn names_boards_and_states_are_validated() {
    for good in ["a", "verifier", "writer-a", "worker_2", &"a".repeat(24)] {
        assert!(is_member_name(good), "{good}");
        validate_member_name(good).unwrap();
    }
    for bad in ["all", "", "Verifier", "a b", "-a", "a.b", &"a".repeat(25), "a/b"] {
        assert!(!is_member_name(bad), "{bad}");
        assert_eq!(validate_member_name(bad).unwrap_err().kind, "invalid_member_name", "{bad}");
    }
    for good in ["board", "team-1", "a.b_c-d"] {
        validate_board_id(good).unwrap();
    }
    for bad in ["", " ", ".", "..", "a..b", "a/b", "-x", "a b"] {
        assert_eq!(validate_board_id(bad).unwrap_err().kind, "invalid_board", "{bad}");
    }
    assert_eq!(MemberState::parse("killed").unwrap(), MemberState::Killed);
    assert_eq!(MemberState::parse("alive").unwrap_err().kind, "invalid_member");
    assert_eq!(MessageKind::parse("report").unwrap(), MessageKind::Report);
    assert_eq!(MessageKind::parse("status").unwrap_err().kind, "invalid_message");
}

#[test]
fn mentions_ignore_email_glue_case_and_overlong_names_and_keep_order() {
    assert_eq!(extract_mentions("user@example.com @verifier, @verifier"), vec!["verifier"]);
    assert_eq!(extract_mentions("@Verifier @all @all"), vec!["all"]);
    assert_eq!(extract_mentions("foo.@bar (@baz) 中文@qux"), vec!["baz", "qux"]);
    assert_eq!(
        extract_mentions("@aaaaaaaaaaaaaaaaaaaaaaaaaaaaaa @bbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"),
        Vec::<String>::new()
    );
    assert_eq!(extract_mentions("@verifier@all @all_x @all."), vec!["all_x", "all"]);
    assert_eq!(extract_mentions("@worker_2 please check @verifier"), vec!["worker_2", "verifier"]);
}

#[test]
fn wake_targets_expand_all_without_author_or_killed_and_keep_explicit_flags() {
    let mut table = Table::default();
    join(&mut table, "b", "writer", Some("t1"), 1);
    join(&mut table, "b", "verifier", Some("t2"), 2);
    join(&mut table, "b", "stopped", Some("t3"), 3);
    join(&mut table, "b", "dead", Some("t4"), 4);
    table.set_state("b", "stopped", MemberState::Stopped, 5).unwrap();
    table.set_state("b", "dead", MemberState::Killed, 6).unwrap();
    let members = &table.boards["b"].members;

    let targets = resolve_wake_targets(&["all".into(), "verifier".into(), "ghost".into()], "writer", members);
    assert!(targets.broadcast);
    let names: Vec<&str> = targets.targets.iter().map(|target| target.name.as_str()).collect();
    assert_eq!(names, vec!["stopped", "verifier", "ghost"]);
    assert!(!targets.targets.iter().any(|target| target.name == "writer"));
    assert!(!targets.targets.iter().any(|target| target.name == "dead"));
    assert!(targets.targets.iter().find(|target| target.name == "verifier").unwrap().explicit);
    assert!(!targets.targets.iter().find(|target| target.name == "stopped").unwrap().explicit);
    assert!(targets.targets.iter().find(|target| target.name == "ghost").unwrap().explicit);

    let explicit = resolve_wake_targets(&["writer".into(), "ghost".into(), "ghost".into()], "writer", members);
    assert!(!explicit.broadcast);
    assert_eq!(explicit.targets, vec![WakeTarget { name: "ghost".into(), explicit: true }]);
}

#[test]
fn join_state_and_killed_terminal_rules_hold() {
    let mut table = Table::default();
    let member = table
        .join(
            "b",
            JoinInput {
                name: "writer".into(),
                driver: DEFAULT_DRIVER.into(),
                state: Some("waiting".into()),
                role: Some("executor".into()),
                terminal: Some("t1".into()),
                worktree: None,
            },
            10,
        )
        .unwrap();
    assert_eq!(member.state, MemberState::Waiting);
    assert_eq!(member.registered_ms, 10);
    assert_eq!(member.worktree, None);

    let rejoined = table
        .join(
            "b",
            JoinInput {
                name: "writer".into(),
                driver: DEFAULT_DRIVER.into(),
                state: None,
                role: None,
                terminal: Some("t2".into()),
                worktree: Some("/wt".into()),
            },
            20,
        )
        .unwrap();
    assert_eq!(rejoined.registered_ms, 10);
    assert_eq!(rejoined.role.as_deref(), Some("executor"));
    assert_eq!(rejoined.terminal.as_deref(), Some("t2"));
    assert_eq!(rejoined.wait_cursor, None);
    assert_eq!(
        table
            .join(
                "b",
                JoinInput {
                    name: "writer".into(),
                    driver: DEFAULT_DRIVER.into(),
                    state: Some("killed".into()),
                    role: None,
                    terminal: None,
                    worktree: None
                },
                21
            )
            .unwrap_err()
            .kind,
        "invalid_member"
    );

    assert_eq!(table.set_state("b", "writer", MemberState::Killed, 30).unwrap().state, MemberState::Killed);
    assert_eq!(table.set_state("b", "writer", MemberState::Killed, 31).unwrap().state, MemberState::Killed);
    for next in [MemberState::Working, MemberState::Waiting, MemberState::Stopped] {
        assert_eq!(table.set_state("b", "writer", next, 32).unwrap_err().kind, "member_killed");
    }
    let join_again = table
        .join(
            "b",
            JoinInput {
                name: "writer".into(),
                driver: DEFAULT_DRIVER.into(),
                state: None,
                role: None,
                terminal: None,
                worktree: None,
            },
            33,
        )
        .unwrap_err();
    assert_eq!(join_again.kind, "member_killed");
}

#[test]
fn post_is_append_only_and_records_author_last_post_seq() {
    let mut table = Table::default();
    join(&mut table, "b", "writer", None, 1);
    let first = post(&mut table, "b", "writer", "@all kickoff", 10);
    assert_eq!(first.seq, 1);
    assert_eq!(first.mentions, vec!["all"]);
    assert_eq!(first.kind, MessageKind::Note);
    let second = post(&mut table, "b", "writer", "progress", 20);
    assert_eq!(second.seq, 2);
    assert_eq!(second.mentions, Vec::<String>::new());
    let board = table.board("b").unwrap().unwrap();
    assert_eq!(board.messages.iter().map(|message| message.seq).collect::<Vec<_>>(), vec![1, 2]);
    let author = board.members.iter().find(|member| member.name == "writer").unwrap();
    assert_eq!(author.last_post_seq, Some(2));
    assert_eq!(author.updated_ms, 20);

    assert_eq!(
        table
            .post("b", PostInput { author: "writer".into(), body: "   ".into(), kind: None, worktree: None }, 21)
            .unwrap_err()
            .kind,
        "invalid_message"
    );
    assert_eq!(
        table
            .post(
                "b",
                PostInput { author: "writer".into(), body: "x".into(), kind: Some("chat".into()), worktree: None },
                21
            )
            .unwrap_err()
            .kind,
        "invalid_message"
    );
}

#[test]
fn wait_scan_respects_since_self_and_mention_mode() {
    let mut table = Table::default();
    join(&mut table, "b", "verifier", None, 1);
    join(&mut table, "b", "writer", None, 2);
    post(&mut table, "b", "writer", "unrelated @other", 3);
    post(&mut table, "b", "verifier", "self @verifier", 4);
    post(&mut table, "b", "writer", "@verifier review", 5);
    post(&mut table, "b", "writer", "@all frozen", 6);
    let board = table.board("b").unwrap().unwrap();

    let scan = scan_wait(Some(board), "verifier", 0, true);
    assert_eq!(scan.messages.iter().map(|m| m.seq).collect::<Vec<_>>(), vec![1, 2, 3, 4]);
    assert_eq!(scan.matched_seqs, vec![3, 4]);
    assert_eq!(scan.last_seq, 4);

    let all = scan_wait(Some(board), "verifier", 0, false);
    assert_eq!(all.matched_seqs, vec![1, 3, 4]);
    assert!(!is_wake_trigger(&board.messages[1], "verifier", false));
    assert_eq!(scan_wait(Some(board), "verifier", 3, true).matched_seqs, vec![4]);
    assert_eq!(scan_wait(Some(board), "verifier", 4, true).matched_seqs, Vec::<u64>::new());
}

#[test]
fn monitor_is_read_only_and_picks_one_deterministic_target() {
    let mut table = Table::default();
    join(&mut table, "b", "coordinator", Some("t1"), 1);
    join(&mut table, "b", "verifier", Some("t2"), 2);
    table.begin_wait("b", "verifier", 0, true, 3).unwrap();
    join(&mut table, "b", "stopped", Some("t3"), 4);
    table.set_state("b", "stopped", MemberState::Stopped, 5).unwrap();
    table.set_state("b", "coordinator", MemberState::Waiting, 6).unwrap();
    post(&mut table, "b", "coordinator", "@verifier review #1", 100);
    let before = table.board("b").unwrap().unwrap().clone();
    let facts = inspect(Some(&before), 200_000, 300.0, &BTreeMap::new());
    assert!(facts.stalled);
    assert_eq!(facts.reason, StallReason::UnreadMention);
    assert_eq!(facts.suggested_target.as_deref(), Some("verifier"));
    assert_eq!(facts.head_seq, 1);
    assert_eq!(facts.active_count, 0);
    assert_eq!(facts.stopped_members.iter().map(|m| m.name.as_str()).collect::<Vec<_>>(), vec!["stopped"]);
    let waiting = facts.waiting_members.iter().find(|m| m.member.name == "verifier").unwrap();
    assert_eq!(waiting.unread_seqs, vec![1]);
    assert!(waiting.unread_mentions);
    assert_eq!(facts.waiting_members.len(), 2);
    assert_eq!(facts.waiting_members[0].member.name, "verifier");
    assert_eq!(table.board("b").unwrap().unwrap(), &before);

    let mut quiet = Table::default();
    join(&mut quiet, "q", "coordinator", Some("t1"), 1);
    join(&mut quiet, "q", "verifier", Some("t2"), 2);
    quiet.set_state("q", "coordinator", MemberState::Waiting, 3).unwrap();
    quiet.begin_wait("q", "verifier", 0, true, 4).unwrap();
    let fresh_board = quiet.board("q").unwrap().unwrap();
    let fresh = inspect(Some(fresh_board), 300_000, 3600.0, &BTreeMap::new());
    assert!(!fresh.stalled);
    assert_eq!(fresh.reason, StallReason::WaitingOnIdleBoard);

    table.begin_wait("b", "verifier", 1, true, 150).unwrap();
    let stale_board = table.board("b").unwrap().unwrap();
    let stale = inspect(Some(stale_board), 5_000_000, 600.0, &BTreeMap::new());
    assert!(stale.stalled);
    assert_eq!(stale.reason, StallReason::IdleTimeout);
    assert_eq!(stale.suggested_target.as_deref(), Some("verifier"));

    let empty = inspect(None, 1, 300.0, &BTreeMap::new());
    assert!(!empty.stalled);
    assert_eq!(empty.reason, StallReason::EmptyRoster);
    assert_eq!(empty.idle_for_seconds, None);
}

#[test]
fn monitor_observation_corrects_declared_liveness_without_rewriting_members() {
    let mut table = Table::default();
    join(&mut table, "b", "writer", Some("t1"), 1);
    join(&mut table, "b", "verifier", Some("t2"), 2);
    join(&mut table, "b", "gone", Some("t3"), 3);
    post(&mut table, "b", "writer", "halfway", 10);
    let board = table.board("b").unwrap().unwrap().clone();
    let mut observed = BTreeMap::new();
    observed.insert("writer".into(), ObservedStatus::Live);
    observed.insert("verifier".into(), ObservedStatus::Stopped);
    observed.insert("gone".into(), ObservedStatus::Unknown);
    let facts = inspect(Some(&board), 20, 300.0, &observed);
    assert!(!facts.stalled);
    assert_eq!(facts.reason, StallReason::ActiveMembers);
    assert_eq!(facts.active_members, vec!["gone", "writer"]);
    assert_eq!(
        facts.stopped_members.iter().map(|m| (m.name.as_str(), m.observed)).collect::<Vec<_>>(),
        vec![("verifier", Some(ObservedStatus::Stopped))]
    );
    assert_eq!(table.board("b").unwrap().unwrap().members[1].state, MemberState::Working);
}

#[test]
fn nudge_body_targets_exactly_one_member_and_never_all() {
    let body = stall_nudge_body(&StallNudgeInput {
        board_id: "team",
        target: "verifier",
        reason: StallReason::UnreadMention,
        idle_for_seconds: Some(42.4),
        head_seq: 3,
        anchor_seq: 2,
    });
    assert!(body.starts_with("@verifier "), "{body}");
    assert!(body.contains("reason unread_mention"));
    assert!(body.contains("head #3"));
    assert!(body.contains("--since 1 --all-messages"));
    assert_eq!(extract_mentions(&body), vec!["verifier"]);
    assert!(!body.contains("@all"));
    let notice = wake_notice("team", 5, "writer", "verifier");
    assert!(notice.contains("board team #5 from writer for @verifier"));
    assert!(notice.contains("--since 4 --all-messages"));
}
