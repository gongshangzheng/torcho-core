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
    let mut params = add_auth_keys(json!({
        "run_id": args.run,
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn describe_reports_state_truncation_incomplete_and_next_range() {
        let rendered = describe(&json!({
            "text": "alpha\nbeta",
            "start_line": 2,
            "end_line": 3,
            "lines_returned": 2,
            "total_lines": 5,
            "state": "available",
            "truncated": true,
            "incomplete": true,
            "next_range": {"offset": 4, "limit": 2}
        }));
        assert_eq!(
            rendered,
            "alpha\nbeta\nlines 2-3 of 5 (2 returned); state=available; truncated; incomplete; next --lines 4:5"
        );
        let ref_only = describe(&json!({
            "text": "machine=mac-b run=run-1 attempt=1 bytes=5000 total_lines=10\nok\n",
            "start_line": 1,
            "end_line": 10,
            "lines_returned": 0,
            "total_lines": 10,
            "state": "reference_only",
            "truncated": true,
            "incomplete": false,
            "next_range": {"offset": 1, "limit": 1}
        }));
        assert!(ref_only.contains("state=reference_only; truncated; next --lines 1:1"), "{ref_only}");
        assert!(!ref_only.contains("\n\n"), "{ref_only}");
    }

    #[test]
    fn line_range_and_positive_u32_reject_invalid_bounds() {
        let parsed = line_range("10:20").unwrap();
        assert_eq!((parsed.start, parsed.end), (10, 20));
        assert_eq!(positive_u32("7").unwrap(), 7);
        for bad in ["0", "abc", "-1"] {
            assert!(positive_u32(bad).is_err(), "{bad}");
        }
        for bad in ["0:5", "5:4", "10", "1:0"] {
            assert!(line_range(bad).is_err(), "{bad}");
        }
    }
}
