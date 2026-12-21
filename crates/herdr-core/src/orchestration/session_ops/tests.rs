use super::*;
use crate::orchestration::core_sm::NodeState;
use crate::orchestration::run::{Evidence, Report, Round, sample_record};

fn source<'a>(agent: &'a str, live: bool, terminal_present: bool, send_completed: Option<bool>) -> SourceState<'a> {
    SourceState { agent, live, terminal_present, send_completed }
}

#[test]
fn compact_command_matches_the_four_native_agents_only() {
    for agent in ["claude", "codex", "pi", "opencode"] {
        assert_eq!(compact_command(agent), Some("/compact"), "{agent}");
    }
    for agent in ["agy", "gemini", "claude-code", ""] {
        assert_eq!(compact_command(agent), None, "{agent:?}");
    }
}

#[test]
fn budget_defaults_to_16k_tokens_and_64k_bytes() {
    let default = Budget::new(None);
    assert_eq!(default.tokens, 16_000);
    assert_eq!(default.bytes, 64_000);

    let small = Budget::new(Some(1_000));
    assert_eq!(small.tokens, 1_000);
    assert_eq!(small.bytes, 4_000);

    let capped = Budget::new(Some(50_000));
    assert_eq!(capped.tokens, 50_000);
    assert_eq!(capped.bytes, 64_000);

    let empty = Budget::new(Some(0));
    assert_eq!(empty.bytes, 0);
}

#[test]
fn decide_compact_uses_native_when_the_live_session_answers() {
    assert_eq!(
        decide_compact(&source("claude", true, true, Some(true)), Some("ignored")),
        CompactOutcome::Native
    );
    assert_eq!(
        decide_compact(&source("opencode", true, true, Some(true)), None),
        CompactOutcome::Native
    );
}

#[test]
fn decide_compact_falls_back_when_the_agent_does_not_advertise_it() {
    assert_eq!(
        decide_compact(&source("agy", true, true, None), Some("summary")),
        CompactOutcome::FallbackSummary
    );
    assert_eq!(decide_compact(&source("agy", true, true, None), None), CompactOutcome::Unavailable);
}

#[test]
fn decide_compact_falls_back_when_the_source_never_answered() {
    assert_eq!(
        decide_compact(&source("pi", true, true, Some(false)), Some("summary")),
        CompactOutcome::FallbackSummary
    );
    assert_eq!(
        decide_compact(&source("pi", false, true, Some(true)), Some("summary")),
        CompactOutcome::FallbackSummary
    );
    assert_eq!(
        decide_compact(&source("pi", true, false, Some(true)), Some("summary")),
        CompactOutcome::FallbackSummary
    );
    assert_eq!(
        decide_compact(&source("claude", true, true, None), Some("summary")),
        CompactOutcome::FallbackSummary
    );
}

#[test]
fn decide_compact_reports_unavailable_for_a_blank_fallback() {
    assert_eq!(
        decide_compact(&source("claude", false, false, Some(false)), Some("   ")),
        CompactOutcome::Unavailable
    );
    assert_eq!(
        decide_compact(&source("claude", false, false, Some(false)), Some("")),
        CompactOutcome::Unavailable
    );
}

#[test]
fn strip_reasoning_drops_fenced_thinking_and_thinking_tags() {
    let text = "visible one\n```thinking\nsecret thought\nsignature=abc\n```\nvisible two\n<thinking>hidden signature</thinking>\nvisible three";
    assert_eq!(strip_reasoning(text), "visible one\nvisible two\nvisible three\n");
}

#[test]
fn strip_reasoning_keeps_ordinary_code_fences() {
    let text = "```rust\nfn main() {}\n```";
    assert_eq!(strip_reasoning(text), "```rust\nfn main() {}\n```\n");
}

#[test]
fn fallback_summary_is_bounded_prefixed_and_reasoning_free() {
    let mut run = sample_record(NodeState::Active);
    run.rounds = vec![
        Round {
            round: 1,
            state: "completed".into(),
            ended_ms: 10,
            final_text: "first round".into(),
            delivered_ms: None,
        },
        Round {
            round: 2,
            state: "completed".into(),
            ended_ms: 20,
            final_text: "second round\n<thinking>secret</thinking>".into(),
            delivered_ms: None,
        },
    ];
    run.report = Report {
        location: Some("report body".into()),
        ..Report::default()
    };
    run.evidence = Evidence { recorded: true, commit: Some("abc123".into()), recorded_ms: None };
    let text = fallback_summary(&run, Budget::new(None)).expect("summary");
    assert!(text.starts_with(DECLARATION));
    let second = text.find("second round").expect("newest round present");
    let first = text.find("first round").expect("older round fits the default budget");
    assert!(second < first, "newest round comes first");
    assert!(!text.contains("secret"));
    assert!(text.contains("Report: report body"));
    assert!(text.contains("Commit: abc123"));
    assert!(text.len() <= 64_000);
}

#[test]
fn fallback_summary_trims_to_the_byte_budget() {
    let mut run = sample_record(NodeState::Active);
    run.rounds = vec![Round {
        round: 1,
        state: "completed".into(),
        ended_ms: 10,
        final_text: "x".repeat(4_000),
        delivered_ms: None,
    }];
    let text = fallback_summary(&run, Budget::new(Some(200))).expect("summary");
    assert!(text.len() <= 800, "byte cap is 4*200 = 800, got {}", text.len());
    assert!(text.starts_with(DECLARATION));
}

#[test]
fn fallback_summary_is_none_without_material() {
    let mut run = sample_record(NodeState::Active);
    run.rounds.clear();
    run.report = Report::default();
    run.evidence = Evidence::default();
    assert_eq!(fallback_summary(&run, Budget::new(None)), None);

    run.rounds = vec![Round {
        round: 1,
        state: "completed".into(),
        ended_ms: 10,
        final_text: "<thinking>only reasoning</thinking>".into(),
        delivered_ms: None,
    }];
    assert_eq!(fallback_summary(&run, Budget::new(None)), None);
}
