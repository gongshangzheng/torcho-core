use super::*;
use clap::Args;

#[derive(Clone, Debug)]
pub(super) struct LineRange {
    pub(super) start: u32,
    pub(super) end: u32,
}

fn positive_u32(raw: &str) -> Result<u32, String> {
    match raw.parse::<u32>() {
        Ok(value) if value > 0 => Ok(value),
        _ => Err(format!("expected a positive integer, got {raw:?}")),
    }
}

fn line_range(raw: &str) -> Result<LineRange, String> {
    let Some((start, end)) = raw.split_once(':') else {
        return Err(format!("expected START:END, got {raw:?}"));
    };
    let start = positive_u32(start)?;
    let end = positive_u32(end)?;
    if end < start {
        return Err(format!("expected END >= START, got {raw:?}"));
    }
    Ok(LineRange { start, end })
}

#[derive(Args)]
pub(super) struct RunLogArgs {
    /// Run handle or run id.
    #[arg(value_name = "RUN_HANDLE")]
    pub run: String,
    /// Read this many lines from the end (default 20).
    #[arg(long, value_parser = positive_u32, conflicts_with_all = ["head", "lines"])]
    pub tail: Option<u32>,
    /// Read this many lines from the beginning.
    #[arg(long, value_parser = positive_u32, conflicts_with_all = ["tail", "lines"])]
    pub head: Option<u32>,
    /// Read an inclusive 1-based line range as START:END.
    #[arg(long, value_name = "START:END", value_parser = line_range, conflicts_with_all = ["tail", "head"])]
    pub lines: Option<LineRange>,
}

pub(super) fn run(paths: &Paths, args: RunLogArgs) -> Result<Out, RpcError> {
    let (run_id, _attempt) = super::child::resolve_run(paths, &args.run)?;
    let mut params = add_auth_keys(json!({
        "run_id": run_id,
        "caller": super::super::caller(),
    }));
    if let Some(tail) = args.tail {
        params["tail"] = json!(tail);
    }
    if let Some(head) = args.head {
        params["head"] = json!(head);
    }
    if let Some(lines) = args.lines {
        params["lines"] = json!([lines.start, lines.end]);
    }
    let result = call(paths, "run.log", with_caller(paths, params))?;
    Ok(Out { human: describe(&result), json: result })
}

fn describe(result: &Value) -> String {
    let mut out = result["text"].as_str().unwrap_or_default().to_string();
    if !out.is_empty() && !out.ends_with('\n') {
        out.push('\n');
    }
    out.push_str(&format!(
        "lines {}-{} of {} ({} returned); state={}",
        result["start_line"].as_u64().unwrap_or_default(),
        result["end_line"].as_u64().unwrap_or_default(),
        result["total_lines"].as_u64().unwrap_or_default(),
        result["lines_returned"].as_u64().unwrap_or_default(),
        result["state"].as_str().unwrap_or("unknown"),
    ));
    if result["truncated"] == true {
        out.push_str("; truncated");
    }
    if result["incomplete"] == true {
        out.push_str("; incomplete");
    }
    if let Some(next) = result["next_range"].as_object() {
        let offset = next["offset"].as_u64().unwrap_or_default();
        let limit = next["limit"].as_u64().unwrap_or_default();
        if limit > 0 {
            out.push_str(&format!("; next --lines {offset}:{}", offset.saturating_add(limit).saturating_sub(1)));
        }
    }
    out
}
