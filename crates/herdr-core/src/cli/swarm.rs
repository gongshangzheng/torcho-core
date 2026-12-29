//! `torcho group` board actions: roster, append-only messages, directed wakeup, event-driven
//! wait, and one-shot stall inspection. One subcommand is one API call.

use super::orch::with_caller;
use super::{Out, call, to};
use crate::api::{
    SwarmJoinParams, SwarmMonitorParams, SwarmPostParams, SwarmRosterParams, SwarmStateParams, SwarmWaitParams,
};
use crate::paths::Paths;
use crate::rpc::RpcError;
use clap::Subcommand;
use serde_json::Value;

#[derive(Subcommand)]
pub(super) enum SwarmCmd {
    /// Register or update a board member (coordinator credentials).
    Join(SwarmJoinParams),
    /// Print one board's roster; --probe observes terminal liveness.
    Roster(SwarmRosterParams),
    /// Transition one member state; killed is terminal (coordinator credentials).
    State(SwarmStateParams),
    /// Append one message, then wake its @name/@all targets.
    Post(SwarmPostParams),
    /// Wait on core change events for a matching message on a board.
    Wait(SwarmWaitParams),
    /// One-shot stall inspection; read-only unless --wake, --revive, --nudge, or --cadence.
    Monitor(SwarmMonitorParams),
}

fn cwd_text() -> Option<String> {
    std::env::current_dir().ok().map(|path| path.display().to_string())
}

fn member_line(member: &Value) -> String {
    let mut parts = vec![
        member["name"].as_str().unwrap_or("?").to_string(),
        member["driver"].as_str().unwrap_or("?").to_string(),
        member["state"].as_str().unwrap_or("?").to_string(),
    ];
    for (key, label) in [("role", "role"), ("terminal", "terminal"), ("worktree", "worktree")] {
        if let Some(value) = member[key].as_str() {
            parts.push(format!("{label}={value}"));
        }
    }
    format!("  {}", parts.join(" · "))
}

fn message_lines(message: &Value) -> Vec<String> {
    let mut lines = vec![format!(
        "  #{} {} {} {}",
        message["seq"],
        message["author"].as_str().unwrap_or("?"),
        message["kind"].as_str().unwrap_or("?"),
        message["ts_ms"]
    )];
    if let Some(body) = message["body"].as_str() {
        lines.extend(body.lines().map(|line| format!("    {line}")));
    }
    lines
}

fn wake_human(result: &Value) -> String {
    let board = result["board_id"].as_str().unwrap_or("?");
    let verb = if result["appended"] == true { "posted" } else { "re-woke" };
    let mut lines = vec![
        format!("{verb} #{} on {board} (persisted)", result["message"]["seq"]),
        format!(
            "  {} · {} · {}",
            result["message"]["author"].as_str().unwrap_or("?"),
            result["message"]["kind"].as_str().unwrap_or("?"),
            result["message"]["worktree"].as_str().unwrap_or("-")
        ),
    ];
    lines.extend(message_lines(&result["message"]));
    let deliveries = result["deliveries"].as_array().cloned().unwrap_or_default();
    if deliveries.is_empty() {
        lines.push(if result["appended"] == true {
            "  no @mention targets to wake".into()
        } else {
            "  no wake targets".into()
        });
    }
    for delivery in deliveries {
        let mut line = format!(
            "  {} {} ({})",
            delivery["status"].as_str().unwrap_or("?"),
            delivery["member"].as_str().unwrap_or("?"),
            delivery["reason"].as_str().unwrap_or("?")
        );
        if let Some(detail) = delivery["detail"].as_str() {
            line.push_str(&format!(": {detail}"));
        }
        lines.push(line);
    }
    for warning in result["warnings"].as_array().into_iter().flatten() {
        if let Some(warning) = warning.as_str() {
            lines.push(format!("  warning: {warning}"));
        }
    }
    if result["needs_authority"] == true {
        let domain = result["authority_domain"].as_str().unwrap_or("unspecified");
        lines.push(format!(
            "  needs authority ({domain}): #{} is persisted; re-send with `torcho group send {board} --author <name> --body <text>`",
            result["message"]["seq"]
        ));
    }
    lines.join("\n")
}

fn wait_human(result: &Value) -> String {
    let board = result["board_id"].as_str().unwrap_or("?");
    let member = result["member"].as_str().unwrap_or("?");
    let verdict = if result["timed_out"] == true {
        "timed out with no matching message".to_string()
    } else if result["aborted"] == true {
        "aborted".into()
    } else {
        format!(
            "woken by #{} with {} new message(s)",
            result["matched_seqs"]
                .as_array()
                .and_then(|seqs| seqs.first())
                .map_or_else(|| "?".into(), Value::to_string),
            result["messages"].as_array().map_or(0, Vec::len)
        )
    };
    let mut lines = vec![
        format!("wait {member} on {board}: {verdict}"),
        format!(
            "  since #{} · last seq {} · {member} is {}",
            result["since"],
            result["last_seq"],
            result["member_state"].as_str().unwrap_or("?")
        ),
    ];
    for message in result["messages"].as_array().into_iter().flatten() {
        lines.extend(message_lines(message));
    }
    lines.join("\n")
}

fn monitor_human(result: &Value) -> String {
    let board = result["board_id"].as_str().unwrap_or("?");
    let verdict = if result["stalled"] == true { "STALLED" } else { "healthy" };
    let mut lines = vec![
        format!(
            "monitor {board} · head #{} · {} working · {verdict} ({})",
            result["head_seq"],
            result["active_count"],
            result["reason"].as_str().unwrap_or("?")
        ),
        format!(
            "  last activity {} · idle {} · idle threshold {}s",
            result["last_activity_ms"],
            result["idle_for_seconds"].as_f64().map_or_else(|| "unknown".into(), |s| format!("{}s", s.round() as u64)),
            result["idle_seconds"].as_f64().unwrap_or(0.0)
        ),
    ];
    for member in result["waiting_members"].as_array().into_iter().flatten() {
        let unread: Vec<String> =
            member["unread_seqs"].as_array().into_iter().flatten().map(|seq| format!("#{seq}")).collect();
        lines.push(format!(
            "  waiting {}{}",
            member["name"].as_str().unwrap_or("?"),
            if unread.is_empty() { String::new() } else { format!(" · unread {}", unread.join(", ")) }
        ));
    }
    for member in result["stopped_members"].as_array().into_iter().flatten() {
        lines.push(format!("  stopped {}", member["name"].as_str().unwrap_or("?")));
    }
    if let Some(target) = result["suggested_target"].as_str() {
        lines.push(format!("  suggested target {target}"));
    }
    if let Some(nudge) = result.get("nudge").filter(|nudge| !nudge.is_null()) {
        lines.push(format!(
            "  nudged #{} → {} ({} deliveries)",
            nudge["message"]["seq"],
            nudge["target"].as_str().unwrap_or("?"),
            nudge["deliveries"].as_array().map_or(0, Vec::len)
        ));
    }
    for revive in result["revives"].as_array().into_iter().flatten() {
        lines.push(format!(
            "  revived {} from #{} → {}",
            revive["member"].as_str().unwrap_or("?"),
            revive["wake_seq"],
            revive["state_after"].as_str().unwrap_or("?")
        ));
    }
    for nudge in result["turn_nudges"].as_array().into_iter().flatten() {
        lines.push(format!("  turn-end nudge {} at #{}", nudge["member"].as_str().unwrap_or("?"), nudge["wake_seq"]));
    }
    if let Some(cadence) = result.get("cadence").filter(|cadence| !cadence.is_null()) {
        lines.push(format!(
            "  cadence quiet_since={} last_alert={} alerts={}",
            cadence["quiet_since_ms"],
            cadence["last_alert_ms"],
            cadence["alert_count"]
        ));
    }
    lines.join("\n")
}

fn call_swarm(paths: &Paths, method: &str, params: Value) -> Result<Value, RpcError> {
    call(paths, method, with_caller(paths, params))
}

pub(super) fn run(paths: &Paths, action: SwarmCmd) -> Result<Out, RpcError> {
    let (result, human) = match action {
        SwarmCmd::Join(p) => {
            let result = call_swarm(paths, "swarm.join", to(&p))?;
            let human = format!(
                "joined {} ({}) to board {} as {}\n{}",
                result["member"]["name"].as_str().unwrap_or("?"),
                result["member"]["driver"].as_str().unwrap_or("?"),
                result["board_id"].as_str().unwrap_or("?"),
                result["member"]["state"].as_str().unwrap_or("?"),
                member_line(&result["member"])
            );
            (result, human)
        }
        SwarmCmd::Roster(p) => {
            let result = call_swarm(paths, "swarm.roster", to(&p))?;
            let members = result["members"].as_array().cloned().unwrap_or_default();
            let mut lines =
                vec![format!("roster {} · {} member(s)", result["board_id"].as_str().unwrap_or("?"), members.len())];
            lines.extend(members.iter().map(member_line));
            for probe in result["probed"].as_array().into_iter().flatten() {
                lines.push(format!(
                    "  probed {} · terminal={} · status={} · declared={}",
                    probe["member"].as_str().unwrap_or("?"),
                    probe["terminal"].as_str().unwrap_or("?"),
                    probe["status"].as_str().unwrap_or("?"),
                    probe["declared_state"].as_str().unwrap_or("?")
                ));
            }
            (result, lines.join("\n"))
        }
        SwarmCmd::State(p) => {
            let result = call_swarm(paths, "swarm.state", to(&p))?;
            let human = format!(
                "{} is now {} on board {}",
                result["member"]["name"].as_str().unwrap_or("?"),
                result["member"]["state"].as_str().unwrap_or("?"),
                result["board_id"].as_str().unwrap_or("?")
            );
            (result, human)
        }
        SwarmCmd::Post(mut p) => {
            if let Some(path) = p.file.clone() {
                p.body = Some(std::fs::read_to_string(&path).map_err(|error| {
                    RpcError::new(
                        "io",
                        format!("cannot read swarm post body file {path:?}: {error}"),
                        "pass a readable --file path or --body <text>",
                    )
                })?);
            }
            if p.worktree.is_none() {
                p.worktree = cwd_text();
            }
            let result = call_swarm(paths, "swarm.post", to(&p))?;
            let human = wake_human(&result);
            (result, human)
        }
        SwarmCmd::Wait(p) => {
            let result = call_swarm(paths, "swarm.wait", to(&p))?;
            let human = wait_human(&result);
            (result, human)
        }
        SwarmCmd::Monitor(mut p) => {
            if p.worktree.is_none() {
                p.worktree = cwd_text();
            }
            let result = call_swarm(paths, "swarm.monitor", to(&p))?;
            let human = monitor_human(&result);
            (result, human)
        }
    };
    Ok(Out { json: result, human })
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn human_renderings_name_outcomes_and_wake_statuses() {
        let wake = json!({
            "board_id": "team", "persisted": true, "appended": true, "broadcast": false,
            "message": {"seq": 2, "author": "writer", "kind": "report", "ts_ms": 10, "body": "@verifier review"},
            "deliveries": [
                {"member": "verifier", "status": "delivered", "reason": "delivered", "explicit": true},
                {"member": "ghost", "status": "undelivered", "reason": "member_not_found", "explicit": true}
            ],
            "needs_authority": true,
            "authority_domain": "project_authority",
        });
        let text = wake_human(&wake);
        assert!(text.contains("posted #2 on team (persisted)"), "{text}");
        assert!(text.contains("delivered verifier (delivered)"), "{text}");
        assert!(text.contains("undelivered ghost (member_not_found)"), "{text}");
        assert!(text.contains("needs authority (project_authority)"), "{text}");
        assert!(text.contains("torcho group send team --author <name> --body <text>"), "{text}");

        let waited = json!({
            "board_id": "team", "member": "verifier", "since": 2, "mentions_only": true,
            "timed_out": false, "aborted": false, "matched_seqs": [5], "last_seq": 5,
            "member_state": "working",
            "messages": [{"seq": 5, "author": "writer", "kind": "note", "ts_ms": 10, "body": "hi"}],
        });
        let text = wait_human(&waited);
        assert!(text.contains("woken by #5 with 1 new message(s)"), "{text}");
        assert!(text.contains("verifier is working"), "{text}");

        let timed = json!({
            "board_id": "team", "member": "verifier", "since": 2, "mentions_only": true,
            "timed_out": true, "aborted": false, "matched_seqs": [], "last_seq": 5,
            "member_state": "working", "messages": [],
        });
        assert!(wait_human(&timed).contains("timed out with no matching message"));

        let monitor = json!({
            "board_id": "team", "head_seq": 2, "active_count": 0, "reason": "unread_mention",
            "stalled": true, "last_activity_ms": 10, "idle_for_seconds": 12.0, "idle_seconds": 300.0,
            "waiting_members": [{"name": "verifier", "unread_seqs": [2]}],
            "stopped_members": [{"name": "idle"}], "suggested_target": "verifier",
        });
        let text = monitor_human(&monitor);
        assert!(text.contains("STALLED (unread_mention)"), "{text}");
        assert!(text.contains("waiting verifier · unread #2"), "{text}");
        assert!(text.contains("suggested target verifier"), "{text}");

        let with_outcomes = json!({
            "board_id": "team", "head_seq": 2, "active_count": 0, "reason": "unread_mention",
            "stalled": true, "last_activity_ms": 10, "idle_for_seconds": 12.0, "idle_seconds": 300.0,
            "waiting_members": [{"name": "verifier", "unread_seqs": [2]}],
            "stopped_members": [], "suggested_target": "verifier",
            "revives": [{"member": "verifier", "wake_seq": 2, "state_after": "working"}],
            "turn_nudges": [{"member": "verifier", "wake_seq": 2}],
            "cadence": {"quiet_since_ms": 100, "last_alert_ms": 500, "alert_count": 1},
        });
        let text = monitor_human(&with_outcomes);
        assert!(text.contains("revived verifier from #2 → working"), "{text}");
        assert!(text.contains("turn-end nudge verifier at #2"), "{text}");
        assert!(text.contains("cadence quiet_since=100 last_alert=500 alerts=1"), "{text}");
    }
}
