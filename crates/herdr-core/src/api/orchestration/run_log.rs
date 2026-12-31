use super::*;
use crate::orchestration::report::{
    RunLogQuery, RunLogTruncation, load_result_file_record, mark_result_delivered, read_authorized_run_log,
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

fn resolve_run(
    core: Ctx<'_>,
    auth: &super::batch_read::ReadCallerAuth,
    raw: &str,
) -> Result<String, RpcError> {
    let candidates = {
        let st = core.lock();
        let state = st.orchestration.core.state();
        if state.runs.contains_key(raw) {
            vec![raw.to_string()]
        } else {
            state
                .run_handles
                .iter()
                .filter(|(_, handle)| handle.as_str() == raw)
                .map(|(run_id, _)| run_id.clone())
                .collect()
        }
    };
    let mut authorized = Vec::new();
    let mut deferred = None;
    for run_id in candidates {
        match super::batch_read::authorize_run_log(core, auth, &run_id, None) {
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
            Some(machine_ref) => {
                let matches: Vec<&crate::machines::Machine> = st
                    .machines
                    .iter()
                    .filter(|machine| machine.id == machine_ref || machine.name == machine_ref)
                    .collect();
                match matches.as_slice() {
                    [machine] => Some(machine.id.clone()),
                    [] => {
                        return Err(RpcError::new(
                            "machine_unknown",
                            format!("run {} references unknown machine {machine_ref:?}", p.run_id),
                            "check added machines with `hc machine ls`",
                        ));
                    }
                    _ => {
                        return Err(RpcError::invalid_params(format!(
                            "run {} references ambiguous machine {machine_ref:?}",
                            p.run_id
                        )));
                    }
                }
            }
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
        return serde_json::from_value::<RunLogResult>(reply).map_err(|error| {
            RpcError::new(
                "internal",
                format!("invalid remote run.log response: {error}"),
                "upgrade the remote herdr-core",
            )
        });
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
}
