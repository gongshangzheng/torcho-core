use super::*;

fn board_id(name: &str) -> BoardId {
    BoardId::parse(name).unwrap()
}

fn ensure_board(table: &mut Table, name: &str, now: u64) {
    let id = board_id(name);
    if !table.boards.contains_key(&id) {
        table.create_group(name, &id, "owner", name, None, now).unwrap();
    }
}

fn join(table: &mut Table, board: &str, name: &str, terminal: Option<&str>, now: u64) -> Member {
    ensure_board(table, board, now);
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
    ensure_board(table, board, now);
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
fn mentions_ignore_quoted_and_code_text_and_escapes() {
    assert_eq!(extract_mentions("> @all quoted\n@verifier please"), vec!["verifier"]);
    assert_eq!(extract_mentions("  > @all\n> @verifier\n@writer"), vec!["writer"]);
    assert_eq!(extract_mentions("```\n@all\n```\n@verifier"), vec!["verifier"]);
    assert_eq!(extract_mentions("~~~text\n@all\n~~~\n@verifier"), vec!["verifier"]);
    assert_eq!(extract_mentions("use `@all` then @verifier"), vec!["verifier"]);
    assert_eq!(extract_mentions("say \"@all\" then @verifier"), vec!["verifier"]);
    assert_eq!(extract_mentions("\\@all and @verifier"), vec!["verifier"]);
    assert_eq!(extract_mentions("unmatched \" then @all"), vec!["all"]);
}

#[test]
fn wake_targets_expand_all_without_author_or_killed_and_keep_explicit_flags() {
    let mut table = Table::default();
    table.create_group("b", &board_id("b"), "owner", "b", None, 0).unwrap();
    join(&mut table, "b", "writer", Some("t1"), 1);
    join(&mut table, "b", "verifier", Some("t2"), 2);
    join(&mut table, "b", "stopped", Some("t3"), 3);
    join(&mut table, "b", "dead", Some("t4"), 4);
    table.set_state("b", "stopped", MemberState::Stopped, 5).unwrap();
    table.set_state("b", "dead", MemberState::Killed, 6).unwrap();
    let members = &table.boards[&board_id("b")].members;

    let targets = resolve_wake_targets(&["all".into(), "verifier".into(), "ghost".into()], "writer", 10, members);
    assert!(targets.broadcast);
    let names: Vec<&str> = targets.targets.iter().map(|target| target.name.as_str()).collect();
    assert_eq!(names, vec!["stopped", "verifier", "ghost"]);
    assert!(!targets.targets.iter().any(|target| target.name == "writer"));
    assert!(!targets.targets.iter().any(|target| target.name == "dead"));
    assert!(targets.targets.iter().find(|target| target.name == "verifier").unwrap().explicit);
    assert!(!targets.targets.iter().find(|target| target.name == "stopped").unwrap().explicit);
    assert!(targets.targets.iter().find(|target| target.name == "ghost").unwrap().explicit);

    let explicit = resolve_wake_targets(&["writer".into(), "ghost".into(), "ghost".into()], "writer", 10, members);
    assert!(!explicit.broadcast);
    assert_eq!(explicit.targets, vec![WakeTarget { name: "ghost".into(), explicit: true }]);

    let mut members = members.clone();
    for member in &mut members {
        if member.name == "verifier" {
            member.joined_seq = 2;
        }
    }
    let late = resolve_wake_targets(&["all".into(), "verifier".into(), "ghost".into()], "writer", 2, &members);
    assert_eq!(late.targets.iter().map(|target| target.name.as_str()).collect::<Vec<_>>(), vec!["stopped", "ghost"]);
    assert!(!late.targets.iter().any(|target| target.name == "verifier"));
}

#[test]
fn join_state_and_killed_terminal_rules_hold() {
    let mut table = Table::default();
    ensure_board(&mut table, "b", 0);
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
    table.create_group("b", &board_id("b"), "owner", "b", None, 0).unwrap();
    join(&mut table, "b", "coordinator", Some("t1"), 1);
    join(&mut table, "b", "verifier", Some("t2"), 2);
    table.begin_wait("b", "verifier", 0, true, 3).unwrap();
    join(&mut table, "b", "stopped", Some("t3"), 4);
    table.set_state("b", "stopped", MemberState::Stopped, 5).unwrap();
    table.set_state("b", "coordinator", MemberState::Waiting, 6).unwrap();
    post(&mut table, "b", "coordinator", "@verifier review #1", 100);
    let before = table.board("b").unwrap().unwrap().clone();
    let facts = inspect(&before, 200_000, 300.0, &BTreeMap::new());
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
    quiet.create_group("q", &board_id("q"), "owner", "q", None, 0).unwrap();
    join(&mut quiet, "q", "coordinator", Some("t1"), 1);
    join(&mut quiet, "q", "verifier", Some("t2"), 2);
    quiet.set_state("q", "coordinator", MemberState::Waiting, 3).unwrap();
    quiet.begin_wait("q", "verifier", 0, true, 4).unwrap();
    let fresh_board = quiet.board("q").unwrap().unwrap();
    let fresh = inspect(fresh_board, 300_000, 3600.0, &BTreeMap::new());
    assert!(!fresh.stalled);
    assert_eq!(fresh.reason, StallReason::WaitingOnIdleBoard);

    table.begin_wait("b", "verifier", 1, true, 150).unwrap();
    let stale_board = table.board("b").unwrap().unwrap();
    let stale = inspect(stale_board, 5_000_000, 600.0, &BTreeMap::new());
    assert!(stale.stalled);
    assert_eq!(stale.reason, StallReason::IdleTimeout);
    assert_eq!(stale.suggested_target.as_deref(), Some("verifier"));

    let mut empty_table = Table::default();
    empty_table.create_group("empty", &board_id("empty"), "owner", "empty", None, 0).unwrap();
    let empty = inspect(empty_table.board("empty").unwrap().unwrap(), 1, 300.0, &BTreeMap::new());
    assert!(!empty.stalled);
    assert_eq!(empty.reason, StallReason::EmptyRoster);
    assert_eq!(empty.board_id, "empty");
    assert_eq!(empty.idle_for_seconds, None);
}

#[test]
fn monitor_observation_corrects_declared_liveness_without_rewriting_members() {
    let mut table = Table::default();
    table.create_group("b", &board_id("b"), "owner", "b", None, 0).unwrap();
    join(&mut table, "b", "writer", Some("t1"), 1);
    join(&mut table, "b", "verifier", Some("t2"), 2);
    join(&mut table, "b", "gone", Some("t3"), 3);
    post(&mut table, "b", "writer", "halfway", 10);
    let board = table.board("b").unwrap().unwrap().clone();
    let mut observed = BTreeMap::new();
    observed.insert("writer".into(), ObservedStatus::Live);
    observed.insert("verifier".into(), ObservedStatus::Stopped);
    observed.insert("gone".into(), ObservedStatus::Unknown);
    let facts = inspect(&board, 20, 300.0, &observed);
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

#[test]
fn revive_plan_requires_stopped_worker_and_pending_mentions() {
    let mut table = Table::default();
    join(&mut table, "b", "worker", Some("t1"), 1);
    join(&mut table, "b", "other", Some("t2"), 2);
    table.set_state("b", "worker", MemberState::Stopped, 3).unwrap();
    post(&mut table, "b", "other", "@worker please resume", 10);
    let board = table.board("b").unwrap().unwrap().clone();
    let plan = revive_plan(&board, "worker", 10_000, 120_000).unwrap();
    assert_eq!(plan.member, "worker");
    assert_eq!(plan.unread_seqs, vec![1]);
    assert_eq!(plan.wake_seq, 1);
    assert_eq!(revive_plan(&board, "other", 10_000, 120_000).unwrap_err().kind, KIND_INVALID_TRANSITION);
    table.set_state("b", "worker", MemberState::Killed, 4).unwrap();
    let killed = table.board("b").unwrap().unwrap();
    assert_eq!(revive_plan(killed, "worker", 20_000, 120_000).unwrap_err().kind, "member_killed");
    let mut tombstone = board.clone();
    tombstone.removed_members.push("worker".into());
    assert_eq!(revive_plan(&tombstone, "worker", 20_000, 120_000).unwrap_err().kind, "member_killed");
}

#[test]
fn revive_attempt_records_outcome_and_rate_limits() {
    let mut table = Table::default();
    join(&mut table, "b", "worker", Some("t1"), 1);
    join(&mut table, "b", "other", Some("t2"), 2);
    table.set_state("b", "worker", MemberState::Stopped, 3).unwrap();
    post(&mut table, "b", "other", "@worker please resume", 10);
    let plan = table.revive_plan("b", "worker", 100, 120_000).unwrap();
    table.mark_revive_attempt("b", "worker", 100).unwrap();
    let state = table
        .record_revive("b", &plan, RecordedDeliveryStatus::Undelivered, "terminal_stopped".into(), 100)
        .unwrap();
    assert_eq!(state, MemberState::Stopped);
    assert_eq!(table.revive_plan("b", "worker", 200, 120_000).unwrap_err().kind, "rate_limited");
    assert_eq!(table.revive_plans("b", 200, 120_000).unwrap().len(), 0);
    let board = table.board("b").unwrap().unwrap();
    assert_eq!(board.revives.len(), 1);
    assert_eq!(board.revives[0].state_after, MemberState::Stopped);
    let plan = table.revive_plan("b", "worker", 120_100, 120_000).unwrap();
    let state = table
        .record_revive("b", &plan, RecordedDeliveryStatus::Delivered, "delivered".into(), 120_100)
        .unwrap();
    assert_eq!(state, MemberState::Working);
}

#[test]
fn turn_end_nudge_is_once_per_wake_and_respects_post_watermark() {
    let mut table = Table::default();
    join(&mut table, "b", "worker", Some("t1"), 1);
    join(&mut table, "b", "other", Some("t2"), 2);
    table.set_state("b", "worker", MemberState::Stopped, 3).unwrap();
    post(&mut table, "b", "other", "@worker first", 10);
    post(&mut table, "b", "other", "@worker second", 20);
    let board = table.board("b").unwrap().unwrap();
    let plans = turn_end_nudge_plans(board);
    assert_eq!(plans.len(), 1);
    assert_eq!(plans[0].wake_seq, 2);
    table.record_turn_end_nudge("b", "worker", 2, RecordedDeliveryStatus::Undelivered, "send_failed".into(), 30).unwrap();
    assert!(table.turn_end_nudge_plans("b").unwrap().is_empty());
    table.post("b", PostInput { author: "worker".into(), body: "done".into(), kind: None, worktree: None }, 50).unwrap();
    assert!(table.turn_end_nudge_plans("b").unwrap().is_empty());
}

#[test]
fn monitor_cadence_defaults_quiet_repeat_and_alert_cap() {
    let policy = MonitorPolicy::default();
    assert_eq!(policy.quiet_ms, 180_000);
    assert_eq!(policy.repeat_ms, 600_000);
    assert_eq!(policy.max_alerts, 3);
    let mut cadence = MonitorCadence::default();
    let (next, alert) = observe_cadence(&cadence, StallReason::UnreadMention, Some("worker"), 100, &policy);
    assert_eq!(next.quiet_since_ms, Some(100));
    assert!(!alert);
    cadence = next;
    let (next, alert) = observe_cadence(&cadence, StallReason::UnreadMention, Some("worker"), 100 + 180_000, &policy);
    assert!(alert);
    cadence = record_cadence_alert(&next, 100 + 180_000);
    assert_eq!(cadence.alert_count, 1);
    let (_, alert) = observe_cadence(&cadence, StallReason::UnreadMention, Some("worker"), 100 + 180_000 + 599_999, &policy);
    assert!(!alert);
    cadence = record_cadence_alert(&cadence, 100 + 180_000 + 600_000);
    cadence = record_cadence_alert(&cadence, 100 + 180_000 + 1_200_000);
    assert_eq!(cadence.alert_count, 3);
    let (_, alert) = observe_cadence(&cadence, StallReason::UnreadMention, Some("worker"), 100 + 180_000 + 1_800_000, &policy);
    assert!(!alert);
    let (cleared, alert) = observe_cadence(&cadence, StallReason::ActiveMembers, None, 100 + 2_000_000, &policy);
    assert!(!alert);
    assert_eq!(cleared.quiet_since_ms, None);
    assert_eq!(cleared.alert_count, 0);
}

#[test]
fn monitor_policy_validation_rejects_zero_values() {
    let quiet = MonitorPolicy { quiet_ms: 0, ..MonitorPolicy::default() };
    let quiet_error = quiet.validate().unwrap_err();
    assert_eq!(quiet_error.kind, "invalid_params");
    assert!(quiet_error.message.contains("quiet_ms"), "{quiet_error:?}");
    let repeat = MonitorPolicy { repeat_ms: 0, ..MonitorPolicy::default() };
    let repeat_error = repeat.validate().unwrap_err();
    assert_eq!(repeat_error.kind, "invalid_params");
    assert!(repeat_error.message.contains("repeat_ms"), "{repeat_error:?}");
    let alerts = MonitorPolicy { max_alerts: 0, ..MonitorPolicy::default() };
    let alerts_error = alerts.validate().unwrap_err();
    assert_eq!(alerts_error.kind, "invalid_params");
    assert!(alerts_error.message.contains("max_alerts"), "{alerts_error:?}");
    assert!(MonitorPolicy::default().validate().is_ok());
    assert!(MonitorPolicy { quiet_ms: 1, repeat_ms: 1, max_alerts: 1 }.validate().is_ok());
}

#[test]
fn cadence_failure_records_timestamp_without_advancing_alert_count() {
    let mut table = Table::default();
    ensure_board(&mut table, "b", 0);
    join(&mut table, "b", "worker", Some("t1"), 1);
    join(&mut table, "b", "writer", Some("t2"), 2);
    table.set_state("b", "worker", MemberState::Waiting, 3).unwrap();
    table.set_state("b", "writer", MemberState::Waiting, 4).unwrap();
    post(&mut table, "b", "writer", "@worker stalled", 10);
    let policy = MonitorPolicy::default();
    let facts = inspect(table.board("b").unwrap().unwrap(), 1_000, 300.0, &BTreeMap::new());
    assert_eq!(facts.reason, StallReason::UnreadMention);
    let (cadence, alert) = table.observe_monitor_cadence("b", &facts, &policy, 1_000).unwrap();
    assert!(!alert);
    assert_eq!(cadence.quiet_since_ms, Some(1_000));
    let after_failure = table.record_monitor_failure("b", 1_500).unwrap();
    assert_eq!(after_failure.last_failure_ms, Some(1_500));
    assert_eq!(after_failure.alert_count, 0);
    assert_eq!(after_failure.last_alert_ms, None);
    assert_eq!(after_failure.quiet_since_ms, Some(1_000));
}

#[test]
fn revive_plans_select_only_stopped_members_with_pending_mentions() {
    let mut table = Table::default();
    ensure_board(&mut table, "b", 0);
    join(&mut table, "b", "writer", Some("t1"), 1);
    join(&mut table, "b", "ready", Some("t2"), 2);
    join(&mut table, "b", "killed", Some("t3"), 3);
    join(&mut table, "b", "quiet", Some("t4"), 4);
    table.set_state("b", "writer", MemberState::Stopped, 5).unwrap();
    table.set_state("b", "killed", MemberState::Killed, 6).unwrap();
    table.set_state("b", "quiet", MemberState::Stopped, 7).unwrap();
    post(&mut table, "b", "ready", "@writer @killed @quiet resume", 10);
    let plans = table.revive_plans("b", 100, cadence::DEFAULT_REVIVE_INTERVAL_MS).unwrap();
    let names: Vec<&str> = plans.iter().map(|plan| plan.member.as_str()).collect();
    assert_eq!(names, vec!["writer", "quiet"]);
    assert!(plans.iter().all(|plan| plan.wake_seq == 1));
}

#[test]
fn revive_and_turn_end_nudge_exclude_coordinators() {
    let mut table = Table::default();
    ensure_board(&mut table, "b", 0);
    join(&mut table, "b", "worker", Some("t1"), 1);
    table
        .join(
            "b",
            JoinInput {
                name: "lead".into(),
                driver: DEFAULT_DRIVER.into(),
                state: None,
                role: Some("coordinator".into()),
                terminal: Some("t2".into()),
                worktree: Some("/wt".into()),
            },
            2,
        )
        .unwrap();
    table
        .join(
            "b",
            JoinInput {
                name: "chief".into(),
                driver: DEFAULT_DRIVER.into(),
                state: None,
                role: Some("Coordinator".into()),
                terminal: Some("t3".into()),
                worktree: Some("/wt".into()),
            },
            3,
        )
        .unwrap();
    join(&mut table, "b", "sender", Some("t4"), 4);
    table.set_state("b", "worker", MemberState::Stopped, 5).unwrap();
    table.set_state("b", "lead", MemberState::Stopped, 6).unwrap();
    table.set_state("b", "chief", MemberState::Stopped, 7).unwrap();
    post(&mut table, "b", "sender", "@worker @lead @chief wake up", 10);

    let board = table.board("b").unwrap().unwrap();
    assert_eq!(revive_plan(board, "lead", 100, 120_000).unwrap_err().kind, KIND_INVALID_TRANSITION);
    assert_eq!(revive_plan(board, "chief", 100, 120_000).unwrap_err().kind, KIND_INVALID_TRANSITION);
    let revives = table.revive_plans("b", 100, 120_000).unwrap();
    assert_eq!(revives.iter().map(|plan| plan.member.as_str()).collect::<Vec<_>>(), vec!["worker"]);
    let nudges = table.turn_end_nudge_plans("b").unwrap();
    assert_eq!(nudges.iter().map(|plan| plan.member.as_str()).collect::<Vec<_>>(), vec!["worker"]);
}

#[test]
fn group_requires_owner_title_and_gates_metadata_updates() {
    let mut table = Table::default();
    assert_eq!(table.create_group("g1", &board_id("g1"), "   ", "Scope", None, 1).unwrap_err().kind, "invalid_params");
    assert_eq!(table.create_group("g1", &board_id("g1"), "owner-a", "   ", None, 1).unwrap_err().kind, "invalid_params");

    let created = table.create_group("g1", &board_id("g1"), "owner-a", "Item 128", Some("Dispatch scope board"), 10).unwrap();
    assert_eq!(created.group_state, GroupState::Active);
    assert_eq!(created.owner_agent_uuid.as_deref(), Some("owner-a"));
    assert_eq!(created.revision, 1);
    assert_eq!(created.title, "Item 128");
    assert_eq!(created.description, "Dispatch scope board");

    let non_owner = table.update_group_metadata("g1", "worker-b", Some("Hijack"), None, 11).unwrap_err();
    assert_eq!(non_owner.kind, KIND_INVALID_TRANSITION);

    let (title, desc, rev) = table.update_group_metadata("g1", "owner-a", Some("Item 128 v2"), Some(""), 12).unwrap();
    assert_eq!((title.as_str(), desc.as_str(), rev), ("Item 128 v2", "", 2));

    let archived_rev = table.group_archive("g1", "owner-a", 2, 13).unwrap();
    assert_eq!(archived_rev, 3);
    let err = table.update_group_metadata("g1", "owner-a", Some("Frozen"), None, 14).unwrap_err();
    assert_eq!(err.kind, KIND_GROUP_ARCHIVED);
    assert_eq!(table.board("g1").unwrap().unwrap().title, "Item 128 v2");
    assert_eq!(
        table
            .post("g1", PostInput { author: "owner-a".into(), body: "late".into(), kind: None, worktree: None }, 15)
            .unwrap_err()
            .kind,
        KIND_GROUP_ARCHIVED
    );
}

#[test]
fn group_waiting_is_history_only_and_owner_wake_with_non_sender_broadcast() {
    let mut table = Table::default();
    table.create_group("g2", &board_id("g2"), "owner", "Coord", None, 1).unwrap();
    join(&mut table, "g2", "owner", Some("t1"), 2);
    join(&mut table, "g2", "alpha", Some("t2"), 3);
    join(&mut table, "g2", "beta", Some("t3"), 4);

    let (msg1, intents1) = table
        .post_group_message(
            "g2",
            "alpha",
            PostInput { author: "alpha".into(), body: "@all start".into(), kind: None, worktree: None },
            5,
        )
        .unwrap();
    assert_eq!(msg1.seq, 1);
    assert_eq!(intents1.iter().map(|i| i.recipient_agent_uuid.as_str()).collect::<Vec<_>>(), vec!["beta", "owner"]);

    let rev_wait = table.group_wait("g2", "owner", 1, 6).unwrap();
    assert_eq!(rev_wait, 2);

    let (msg2, intents2) = table
        .post_group_message(
            "g2",
            "beta",
            PostInput { author: "beta".into(), body: "@all @owner while waiting".into(), kind: None, worktree: None },
            7,
        )
        .unwrap();
    assert_eq!(msg2.seq, 2);
    assert!(intents2.is_empty(), "messages during Waiting must stay history-only");
    assert_eq!(table.board("g2").unwrap().unwrap().group_state, GroupState::Waiting);

    assert_eq!(table.group_wake("g2", "alpha", 2, 8).unwrap_err().kind, KIND_INVALID_TRANSITION);
    assert_eq!(table.group_wake("g2", "owner", 99, 9).unwrap_err().kind, KIND_REVISION_CONFLICT);

    let rev_wake = table.group_wake("g2", "owner", 2, 10).unwrap();
    assert_eq!(rev_wake, 3);
    assert_eq!(table.board("g2").unwrap().unwrap().group_state, GroupState::Active);

    let rev_wait2 = table.group_wait("g2", "owner", 3, 11).unwrap();
    let (rev_abandoned, abandon_intents) = table.group_abandon_wait("g2", "timeout", rev_wait2, true, 12).unwrap();
    assert_eq!(rev_abandoned, 5);
    assert!(abandon_intents.is_empty());
    assert_eq!(table.board("g2").unwrap().unwrap().group_state, GroupState::Active);
}

#[test]
fn group_fanout_uses_mentions_and_keeps_watermark() {
    let mut table = Table::default();
    table.create_group("g4", &board_id("g4"), "owner", "Mentions", None, 1).unwrap();
    join(&mut table, "g4", "owner", Some("t1"), 2);
    join(&mut table, "g4", "alpha", Some("t2"), 3);
    join(&mut table, "g4", "beta", Some("t3"), 4);

    let (_, explicit) = table
        .post_group_message(
            "g4",
            "alpha",
            PostInput { author: "alpha".into(), body: "@beta @beta ping".into(), kind: None, worktree: None },
            5,
        )
        .unwrap();
    assert_eq!(explicit.iter().map(|i| i.recipient_agent_uuid.as_str()).collect::<Vec<_>>(), vec!["beta"]);

    let (_, silent) = table
        .post_group_message(
            "g4",
            "alpha",
            PostInput { author: "alpha".into(), body: "plain note".into(), kind: None, worktree: None },
            6,
        )
        .unwrap();
    assert!(silent.is_empty());

    let (_, quoted) = table
        .post_group_message(
            "g4",
            "alpha",
            PostInput { author: "alpha".into(), body: "> @all old\nplain".into(), kind: None, worktree: None },
            7,
        )
        .unwrap();
    assert!(quoted.is_empty());

    let (_, broadcast) = table
        .post_group_message(
            "g4",
            "alpha",
            PostInput { author: "alpha".into(), body: "@all status".into(), kind: None, worktree: None },
            8,
        )
        .unwrap();
    assert_eq!(broadcast.iter().map(|i| i.recipient_agent_uuid.as_str()).collect::<Vec<_>>(), vec!["beta", "owner"]);
}

#[test]
fn group_fanout_excludes_killed_and_post_watermark_members() {
    let mut table = Table::default();
    table.create_group("g5", &board_id("g5"), "owner", "Delivery Guard", None, 1).unwrap();
    join(&mut table, "g5", "owner", Some("t1"), 2);
    join(&mut table, "g5", "alpha", Some("t2"), 3);
    join(&mut table, "g5", "beta", Some("t3"), 4);
    join(&mut table, "g5", "dead", Some("t4"), 5);
    table.set_state("g5", "dead", MemberState::Killed, 6).unwrap();
    join(&mut table, "g5", "late", Some("t5"), 7);
    for member in &mut table.boards.get_mut(&board_id("g5")).unwrap().members {
        if member.name == "late" {
            member.joined_seq = 99;
        }
    }

    let (_, explicit) = table
        .post_group_message(
            "g5",
            "alpha",
            PostInput { author: "alpha".into(), body: "@dead @late @beta ping".into(), kind: None, worktree: None },
            8,
        )
        .unwrap();
    assert_eq!(explicit.iter().map(|i| i.recipient_agent_uuid.as_str()).collect::<Vec<_>>(), vec!["beta"]);

    let (_, broadcast) = table
        .post_group_message(
            "g5",
            "alpha",
            PostInput { author: "alpha".into(), body: "@all status".into(), kind: None, worktree: None },
            9,
        )
        .unwrap();
    assert_eq!(broadcast.iter().map(|i| i.recipient_agent_uuid.as_str()).collect::<Vec<_>>(), vec!["beta", "owner"]);
}

#[test]
fn joined_seq_blocks_pre_join_history_and_resets_on_rejoin() {
    let mut table = Table::default();
    table.create_group("g3", &board_id("g3"), "owner", "History Guard", None, 1).unwrap();
    join(&mut table, "g3", "owner", None, 2);
    for seq in 1..=5 {
        post(&mut table, "g3", "owner", &format!("pre-{seq}"), 10 + seq);
    }

    let newcomer = join(&mut table, "g3", "newcomer", None, 20);
    assert_eq!(newcomer.joined_seq, 5);
    assert!(table.read_history_for_member("g3", "newcomer", None, false).unwrap().is_empty());
    assert_eq!(
        table.read_history_for_member("g3", "newcomer", Some(3), false).unwrap_err().kind,
        KIND_HISTORICAL_READ_DENIED
    );

    let granted = table.read_history_for_member("g3", "newcomer", Some(0), true).unwrap();
    assert_eq!(granted.len(), 5);

    post(&mut table, "g3", "owner", "post-6", 25);
    let visible = table.read_history_for_member("g3", "newcomer", None, false).unwrap();
    assert_eq!(visible.iter().map(|m| m.seq).collect::<Vec<_>>(), vec![6]);
    let scan = scan_wait(table.board("g3").unwrap(), "newcomer", 0, false);
    assert_eq!(scan.messages.iter().map(|m| m.seq).collect::<Vec<_>>(), vec![6]);

    // Re-registering while still active keeps joined_seq immutable.
    let updated = join(&mut table, "g3", "newcomer", Some("t-new"), 26);
    assert_eq!(updated.joined_seq, 5);

    // Removing and rejoining resets joined_seq to current head (12).
    table.remove_member("g3", "newcomer", 27).unwrap();
    for seq in 7..=12 {
        post(&mut table, "g3", "owner", &format!("mid-{seq}"), 30 + seq);
    }
    let rejoined = join(&mut table, "g3", "newcomer", None, 50);
    assert_eq!(rejoined.joined_seq, 12);
    assert_eq!(
        table.read_history_for_member("g3", "newcomer", Some(6), false).unwrap_err().kind,
        KIND_HISTORICAL_READ_DENIED
    );
    assert!(table.read_history_for_member("g3", "newcomer", None, false).unwrap().is_empty());
}

fn group_row(group_uuid: &str, board_uuid: Option<&str>) -> crate::orchestration::core_sm::GroupRow {
    crate::orchestration::core_sm::GroupRow {
        group_uuid: group_uuid.to_string(),
        board_id: board_uuid.map(board_id),
        revision: 0,
        state: crate::orchestration::core_sm::GroupState::Active,
        mode: crate::orchestration::core_sm::GroupMode::Hierarchical,
        owner_agent_uuid: "owner".to_string(),
        member_agent_uuids: Default::default(),
        joined_seq: Default::default(),
        acceptance_gate: None,
        history_ref: None,
    }
}

#[test]
fn orphan_and_legacy_group_links_fail_closed_for_reads_and_writes() {
    let mut table = Table::default();
    table.create_group("g1", &board_id("b1"), "owner", "Team", None, 1).unwrap();
    table.attach_groups(&BTreeMap::new());
    assert_eq!(table.board("b1").unwrap_err().kind, KIND_INVALID_BINDING);
    assert_eq!(table.board_for_group("g1").unwrap_err().kind, KIND_UNRESOLVED);
    let write = table
        .post(
            "b1",
            PostInput { author: "writer".into(), body: "hidden".into(), kind: None, worktree: None },
            2,
        )
        .unwrap_err();
    assert_eq!(write.kind, KIND_INVALID_BINDING);
    assert!(table.boards[&board_id("b1")].messages.is_empty());
    assert!(table.boards[&board_id("b1")].members.is_empty());

    let legacy: BTreeMap<String, crate::orchestration::core_sm::GroupRow> =
        [("g1".to_string(), group_row("g1", None))].into_iter().collect();
    table.attach_groups(&legacy);
    assert_eq!(table.board_for_group("g1").unwrap_err().kind, KIND_UNRESOLVED);
    assert_eq!(table.board("b1").unwrap_err().kind, KIND_INVALID_BINDING);
}

#[test]
fn duplicate_and_mismatched_group_links_fail_closed_and_rebinding_is_refused() {
    let mut table = Table::default();
    table.create_group("g1", &board_id("b1"), "owner", "One", None, 1).unwrap();
    table.create_group("g2", &board_id("b2"), "owner", "Two", None, 1).unwrap();
    let duplicate: BTreeMap<String, crate::orchestration::core_sm::GroupRow> = [
        ("g1".to_string(), group_row("g1", Some("b1"))),
        ("g2".to_string(), group_row("g2", Some("b1"))),
    ]
    .into_iter()
    .collect();
    table.attach_groups(&duplicate);
    assert_eq!(table.board_for_group("g1").unwrap_err().kind, KIND_UNRESOLVED);
    assert_eq!(table.board_for_group("g2").unwrap_err().kind, KIND_UNRESOLVED);
    assert_eq!(table.board("b1").unwrap_err().kind, KIND_INVALID_BINDING);

    let mismatched: BTreeMap<String, crate::orchestration::core_sm::GroupRow> = [
        ("g1".to_string(), group_row("g1", Some("b1"))),
        ("g2".to_string(), group_row("g2", Some("b2"))),
    ]
    .into_iter()
    .collect();
    table.attach_groups(&mismatched);
    table.boards.get_mut(&board_id("b2")).unwrap().group_uuid = Some("g1".to_string());
    assert_eq!(table.board_for_group("g2").unwrap_err().kind, KIND_INVALID_BINDING);
    assert_eq!(table.board("b2").unwrap_err().kind, KIND_INVALID_BINDING);

    assert_eq!(table.bind_group_board("g1", &board_id("b2")).unwrap_err().kind, KIND_INVALID_BINDING);
    assert_eq!(
        table.create_group("g2", &board_id("b1"), "owner", "Rebind", None, 2).unwrap_err().kind,
        KIND_INVALID_BINDING
    );
}
