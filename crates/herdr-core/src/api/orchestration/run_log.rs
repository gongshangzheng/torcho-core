use super::*;
use crate::orchestration::report::{
    REMOTE_RESULT_INLINE_MAX_BYTES, RemoteResultDelivery, RunLogQuery, RunLogSegmentRef, RunLogTruncation,
    load_result_file_record, mark_result_delivered, read_authorized_run_log, route_remote_result,
};

const DEFAULT_TAIL_LINES: usize = 20;
const DEFAULT_MAX_BYTES: usize = 64 * 1024;
const MAX_LOG_BYTES: usize = 1024 * 1024;

fn query(p: &RunLogParams) -> Result<RunLogQuery, RpcError> {
    let selected =
        [p.tail.is_some(), p.head.is_some(), p.lines.is_some()].into_iter().filter(|selected| *selected).count();
    if selected > 1 {
        return Err(RpcError::invalid_params("tail, head, and lines are mutually exclusive"));
    }
    if let Some(lines) = p.tail {
        if lines == 0 {
            return Err(RpcError::invalid_params("tail must be greater than zero"));
        }
        return Ok(RunLogQuery::Tail { lines: lines as usize });
    }
    if let Some(lines) = p.head {
        if lines == 0 {
            return Err(RpcError::invalid_params("head must be greater than zero"));
        }
        return Ok(RunLogQuery::Head { lines: lines as usize });
    }
    if let Some([start, end]) = p.lines {
        if start == 0 || end < start {
            return Err(RpcError::invalid_params("lines must be an increasing 1-based inclusive range"));
        }
        let limit = end
            .checked_sub(start)
            .and_then(|span| span.checked_add(1))
            .ok_or_else(|| RpcError::invalid_params("lines range overflows"))?;
        return Ok(RunLogQuery::Range { offset: start as usize, limit: limit as usize });
    }
    Ok(RunLogQuery::Tail { lines: DEFAULT_TAIL_LINES })
}

fn max_bytes(requested: Option<usize>) -> Result<usize, RpcError> {
    match requested {
        Some(0) => Err(RpcError::invalid_params("max_bytes must be greater than zero")),
        Some(bytes) => Ok(bytes.min(MAX_LOG_BYTES)),
        None => Ok(DEFAULT_MAX_BYTES),
    }
}

fn latest_attempt(st: &crate::runtime::State, run_id: &str) -> Option<u32> {
    st.orchestration.core.runs().get(run_id).map(|run| run.attempt)
}

fn resolve_machine_id(
    machines: &[crate::machines::Machine],
    run_id: &str,
    machine_ref: &str,
) -> Result<String, RpcError> {
    let matches: Vec<&crate::machines::Machine> =
        machines.iter().filter(|machine| machine.id == machine_ref || machine.name == machine_ref).collect();
    match matches.as_slice() {
        [machine] => Ok(machine.id.clone()),
        [] => Err(RpcError::new(
            "machine_unknown",
            format!("run {run_id} references unknown machine {machine_ref:?}"),
            "check added machines with `hc machine ls`",
        )),
        _ => Err(RpcError::invalid_params(format!("run {run_id} references ambiguous machine {machine_ref:?}"))),
    }
}

fn apply_remote_result_routing(
    run_id: &str,
    attempt: u32,
    machine_id: &str,
    remote: RunLogResult,
    large_threshold_bytes: usize,
) -> Result<RunLogResult, RpcError> {
    if remote.state == "reference_only" {
        return Ok(remote);
    }
    match route_remote_result(run_id, attempt, machine_id, &remote.text, remote.incomplete, large_threshold_bytes)? {
        RemoteResultDelivery::InlinePublish { .. } => Ok(remote),
        RemoteResultDelivery::ReferenceOnly { run_id, attempt, machine, bytes, total_lines, incomplete, summary } => {
            let header = format!(
                "machine={machine} run={run_id} attempt={attempt} bytes={bytes} total_lines={total_lines}"
            );
            let text = if summary.is_empty() { header } else { format!("{header}\n{summary}") };
            let next_range = (remote.start_line > 0)
                .then_some(RunLogSegmentRef { offset: remote.start_line, limit: 1 })
                .or(remote.next_range);
            Ok(RunLogResult {
                text,
                start_line: remote.start_line,
                end_line: remote.end_line,
                lines_returned: 0,
                total_lines: remote.total_lines.or(Some(total_lines as u64)),
                truncated: true,
                incomplete,
                state: "reference_only".to_string(),
                next_range,
            })
        }
    }
}

fn resolve_run(
    core: Ctx<'_>,
    auth: &super::batch_read::ReadCallerAuth,
    raw: &str,
) -> Result<String, RpcError> {
    let candidates: Vec<(String, Option<String>)> = {
        let st = core.lock();
        let state = st.orchestration.core.state();
        let run_ids: Vec<String> = if state.runs.contains_key(raw) {
            vec![raw.to_string()]
        } else {
            state
                .run_handles
                .iter()
                .filter(|(_, handle)| handle.as_str() == raw)
                .map(|(run_id, _)| run_id.clone())
                .collect()
        };
        run_ids
            .into_iter()
            .map(|run_id| {
                let machine = latest_attempt(&st, &run_id)
                    .and_then(|attempt| st.orchestration.core.get(&run_id, attempt))
                    .and_then(|run| run.machine.as_deref())
                    .map(|machine_ref| {
                        resolve_machine_id(&st.machines, &run_id, machine_ref)
                            .unwrap_or_else(|_| machine_ref.to_string())
                    });
                (run_id, machine)
            })
            .collect()
    };
    let mut authorized = Vec::new();
    let mut deferred = None;
    for (run_id, machine) in candidates {
        match super::batch_read::authorize_run_log(core, auth, &run_id, machine.as_deref()) {
            Ok(()) => authorized.push(run_id),
            Err(error) if error.kind == "permission_denied" => {}
            Err(error) => deferred = Some(error),
        }
    }
    match authorized.as_slice() {
        [run_id] => Ok(run_id.clone()),
        [] => Err(deferred.unwrap_or_else(|| {
            RpcError::new(
                "not_found",
                format!("run {raw} not found"),
                "run `torcho run list` and use a visible Run handle",
            )
        })),
        _ => Err(RpcError::new(
            "ambiguous_handle",
            format!("run handle {raw:?} is ambiguous in the caller scope"),
            "narrow the caller scope and retry",
        )),
    }
}

pub(in crate::api) async fn run_log(core: Ctx<'_>, p: RunLogParams) -> Result<RunLogResult, RpcError> {
    let mut p = p;
    let query = query(&p)?;
    let max_bytes = max_bytes(p.max_bytes)?;
    let auth = super::read_caller_auth(
        core.core,
        p.caller.as_deref(),
        p.coordinator_token.as_deref(),
        p.run_capability.as_deref(),
        p.run_generation,
    )?;
    p.run_id = resolve_run(core, &auth, &p.run_id)?;
    let (run_id, attempt, machine) = {
        let st = core.lock();
        let attempt = latest_attempt(&st, &p.run_id).ok_or_else(|| {
            RpcError::new("not_found", format!("run {} was not found", p.run_id), "run `torcho run list`")
        })?;
        let run = st.orchestration.core.get(&p.run_id, attempt).ok_or_else(|| {
            RpcError::new(
                "not_found",
                format!("run {} attempt {} was not found", p.run_id, attempt),
                "run `torcho run list`",
            )
        })?;
        let machine = match run.machine.as_deref() {
            None => None,
            Some(machine_ref) => Some(resolve_machine_id(&st.machines, &p.run_id, machine_ref)?),
        };
        (run.run_id.clone(), attempt, machine)
    };
    if let Some(machine) = machine.as_deref() {
        super::batch_read::authorize_run_log(core, &auth, &run_id, Some(machine))?;
        let machine =
            core.lock().machines.iter().find(|candidate| candidate.id == machine).cloned().ok_or_else(|| {
                RpcError::new(
                    "machine_unknown",
                    format!("run {run_id} references unknown machine {machine:?}"),
                    "check added machines with `hc machine ls`",
                )
            })?;
        let params = serde_json::to_value(&p)
            .map_err(|error| RpcError::internal(format!("cannot encode remote run.log request: {error}")))?;
        let reply = crate::remote::forward(core.core, &machine, "run.log", params).await?;
        let remote = serde_json::from_value::<RunLogResult>(reply).map_err(|error| {
            RpcError::new(
                "internal",
                format!("invalid remote run.log response: {error}"),
                "upgrade the remote herdr-core",
            )
        })?;
        return apply_remote_result_routing(&run_id, attempt, &machine.id, remote, REMOTE_RESULT_INLINE_MAX_BYTES);
    }
    let mut record = load_result_file_record(&core.paths.state, &run_id, attempt)?.ok_or_else(|| {
        RpcError::new(
            "not_found",
            format!("run {run_id} attempt {attempt} has no captured log"),
            "run logs are captured when the run settles",
        )
    })?;
    let segment = read_authorized_run_log(&core.paths.state, &record, None, true, query, max_bytes)?;
    mark_result_delivered(&core.paths.state, &mut record, crate::runtime::now_ms())?;
    let lines_returned = if segment.first == 0 && segment.last == 0 {
        0
    } else {
        segment.last.saturating_sub(segment.first).saturating_add(1)
    };
    Ok(RunLogResult {
        text: segment.text,
        start_line: segment.first,
        end_line: segment.last,
        lines_returned,
        total_lines: Some(segment.total_lines as u64),
        truncated: segment.truncated != RunLogTruncation::None,
        incomplete: segment.incomplete,
        state: "available".to_string(),
        next_range: segment.next_range,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn run_log_query_defaults_and_bounds_are_explicit() {
        assert_eq!(
            query(&RunLogParams {
                run_id: "run-1".into(),
                tail: None,
                head: None,
                lines: None,
                max_bytes: None,
                caller: None,
                coordinator_token: None,
                run_capability: None,
                run_generation: None,
            })
            .unwrap(),
            RunLogQuery::Tail { lines: 20 }
        );
        assert_eq!(
            query(&RunLogParams {
                run_id: "run-1".into(),
                tail: Some(50),
                head: None,
                lines: None,
                max_bytes: None,
                caller: None,
                coordinator_token: None,
                run_capability: None,
                run_generation: None,
            })
            .unwrap(),
            RunLogQuery::Tail { lines: 50 }
        );
        assert_eq!(
            query(&RunLogParams {
                run_id: "run-1".into(),
                tail: None,
                head: Some(30),
                lines: None,
                max_bytes: None,
                caller: None,
                coordinator_token: None,
                run_capability: None,
                run_generation: None,
            })
            .unwrap(),
            RunLogQuery::Head { lines: 30 }
        );
        assert_eq!(
            query(&RunLogParams {
                run_id: "run-1".into(),
                tail: None,
                head: None,
                lines: Some([100, 150]),
                max_bytes: None,
                caller: None,
                coordinator_token: None,
                run_capability: None,
                run_generation: None,
            })
            .unwrap(),
            RunLogQuery::Range { offset: 100, limit: 51 }
        );
    }

    #[test]
    fn run_log_query_rejects_empty_ambiguous_and_reversed_ranges() {
        for params in [
            RunLogParams {
                run_id: "run-1".into(),
                tail: Some(1),
                head: Some(1),
                lines: None,
                max_bytes: None,
                caller: None,
                coordinator_token: None,
                run_capability: None,
                run_generation: None,
            },
            RunLogParams {
                run_id: "run-1".into(),
                tail: Some(0),
                head: None,
                lines: None,
                max_bytes: None,
                caller: None,
                coordinator_token: None,
                run_capability: None,
                run_generation: None,
            },
            RunLogParams {
                run_id: "run-1".into(),
                tail: None,
                head: Some(0),
                lines: None,
                max_bytes: None,
                caller: None,
                coordinator_token: None,
                run_capability: None,
                run_generation: None,
            },
            RunLogParams {
                run_id: "run-1".into(),
                tail: None,
                head: None,
                lines: Some([0, 5]),
                max_bytes: None,
                caller: None,
                coordinator_token: None,
                run_capability: None,
                run_generation: None,
            },
            RunLogParams {
                run_id: "run-1".into(),
                tail: None,
                head: None,
                lines: Some([5, 4]),
                max_bytes: None,
                caller: None,
                coordinator_token: None,
                run_capability: None,
                run_generation: None,
            },
        ] {
            assert_eq!(query(&params).unwrap_err().kind, "invalid_params", "{params:?}");
        }
    }

    #[test]
    fn run_log_max_bytes_defaults_and_caps_the_server_budget() {
        assert_eq!(max_bytes(None).unwrap(), 64 * 1024);
        assert_eq!(max_bytes(Some(1024)).unwrap(), 1024);
        assert_eq!(max_bytes(Some(4 * 1024 * 1024)).unwrap(), 1024 * 1024);
        assert_eq!(max_bytes(Some(0)).unwrap_err().kind, "invalid_params");
    }

    fn test_machine(id: &str, name: &str) -> crate::machines::Machine {
        crate::machines::Machine {
            name: name.into(),
            target: format!("ssh://{name}"),
            via: false,
            temporary: false,
            session: None,
            id: id.into(),
            host: name.into(),
            version: "0.1.0".into(),
            keeps_running_after_logout: None,
            logout_linger_user: None,
        }
    }

    #[test]
    fn resolve_machine_id_handles_unique_unknown_and_ambiguous_entries() {
        let machines = vec![test_machine("m-1", "mac-b"), test_machine("m-2", "dup"), test_machine("m-3", "dup")];
        assert_eq!(resolve_machine_id(&machines, "run-1", "m-1").unwrap(), "m-1");
        assert_eq!(resolve_machine_id(&machines, "run-1", "mac-b").unwrap(), "m-1");
        assert_eq!(resolve_machine_id(&machines, "run-1", "missing").unwrap_err().kind, "machine_unknown");
        assert_eq!(resolve_machine_id(&machines, "run-1", "dup").unwrap_err().kind, "invalid_params");
    }

    #[test]
    fn apply_remote_result_routing_inlines_small_and_summarizes_large_results() {
        let small = RunLogResult {
            text: "ok\n".into(),
            start_line: 1,
            end_line: 1,
            lines_returned: 1,
            total_lines: Some(1),
            truncated: false,
            incomplete: false,
            state: "available".into(),
            next_range: None,
        };
        let kept = apply_remote_result_routing("run-r", 1, "m-1", small.clone(), 16).unwrap();
        assert_eq!(kept.state, "available");
        assert_eq!(kept.text, "ok\n");
        assert_eq!(kept.lines_returned, 1);

        let large_body = "line1\napi_key=sk-1234567890abcdefghijkl\n".repeat(4);
        let large = RunLogResult {
            text: large_body.clone(),
            start_line: 3,
            end_line: 10,
            lines_returned: 8,
            total_lines: Some(20),
            truncated: false,
            incomplete: true,
            state: "available".into(),
            next_range: Some(RunLogSegmentRef { offset: 11, limit: 8 }),
        };
        let routed = apply_remote_result_routing("run-r", 2, "m-1", large, 16).unwrap();
        assert_eq!(routed.state, "reference_only");
        assert!(routed.truncated);
        assert!(routed.incomplete);
        assert_eq!(routed.lines_returned, 0);
        assert_eq!(routed.total_lines, Some(20));
        assert_eq!(routed.next_range, Some(RunLogSegmentRef { offset: 3, limit: 1 }));
        assert!(routed.text.contains("machine=m-1 run=run-r attempt=2"), "{}", routed.text);
        assert!(!routed.text.contains("sk-1234567890abcdefghijkl"), "secret leaked: {}", routed.text);
        assert!(!routed.text.contains("hc "), "raw hc command leaked: {}", routed.text);

        let passthrough = apply_remote_result_routing("run-r", 2, "m-1", routed.clone(), 16).unwrap();
        assert_eq!(passthrough.text, routed.text);
        assert_eq!(passthrough.state, "reference_only");
    }
}
