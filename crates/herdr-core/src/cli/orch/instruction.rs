//! `torcho instruction`: embedded semantic-key guidance, read offline and read-only.

use super::Out;
use crate::guidance::default_guidance_sources;
use crate::rpc::RpcError;
use serde_json::{Value, json};

#[derive(clap::Args)]
pub struct InstructionArgs {
    /// Semantic key to read; omitted lists keys.
    pub key: Option<String>,
    /// List keys, optionally narrowed by an exact key or dotted prefix.
    #[arg(long, conflicts_with = "content")]
    pub list: bool,
    /// Print the selected key's embedded content.
    #[arg(long)]
    pub content: bool,
}

pub fn out(args: InstructionArgs) -> Result<Out, RpcError> {
    let sources = default_guidance_sources();
    if args.list && args.content {
        return Err(RpcError::new(
            "invalid_params",
            "--list and --content are mutually exclusive",
            "run `torcho instruction --list`",
        ));
    }
    if args.content && args.key.is_none() {
        return Err(RpcError::new(
            "invalid_params",
            "torcho instruction --content requires a key",
            "run `torcho instruction --list`",
        ));
    }
    if args.list || args.key.is_none() {
        let prefix = args.key.as_deref();
        let selected: Vec<_> = sources
            .iter()
            .filter(|source| {
                prefix.is_none_or(|prefix| source.key == prefix || source.key.starts_with(&format!("{prefix}.")))
            })
            .collect();
        if selected.is_empty() {
            return Err(unknown_key(prefix.unwrap_or_default()));
        }
        let human = selected
            .iter()
            .map(|source| format!("{} \u{2014} {}", source.key, source.description))
            .collect::<Vec<_>>()
            .join("\n");
        let rows: Vec<Value> =
            selected.iter().map(|source| json!({"key": source.key, "description": source.description})).collect();
        return Ok(Out { human, json: Value::Array(rows) });
    }

    let key = args.key.as_deref().expect("checked above");
    let source = sources.iter().find(|source| source.key == key).ok_or_else(|| unknown_key(key))?;
    if args.content {
        return Ok(Out {
            human: source.text.trim_end().to_owned(),
            json: json!({"key": source.key, "content": source.text}),
        });
    }
    Ok(Out {
        human: format!("key: {}\ndescription: {}\n\nuse --content for full text", source.key, source.description),
        json: json!({"key": source.key, "description": source.description}),
    })
}

fn unknown_key(key: &str) -> RpcError {
    RpcError::new(
        "unknown_instruction_key",
        format!("unknown instruction key {key:?}"),
        "run `torcho instruction --list`",
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    fn args(key: Option<&str>, list: bool, content: bool) -> InstructionArgs {
        InstructionArgs { key: key.map(str::to_owned), list, content }
    }

    #[test]
    fn root_list_carries_embedded_keys_and_descriptions() {
        let out = out(args(None, false, false)).unwrap();
        let rows = out.json.as_array().unwrap();
        assert_eq!(rows.len(), 2);
        assert_eq!(
            rows[0],
            json!({
                "key": "role.report_contract",
                "description": "Final reply sections for supervised run reports."
            })
        );
        assert_eq!(rows[1]["key"], "skill.torcho_stub");
        assert!(out.human.lines().all(|line| line.contains(" \u{2014} ")), "{}", out.human);
    }

    #[test]
    fn list_narrows_by_prefix_and_exact_key() {
        let role = out(args(Some("role"), true, false)).unwrap();
        assert_eq!(
            role.json,
            json!([{
                "key": "role.report_contract",
                "description": "Final reply sections for supervised run reports."
            }])
        );
        let exact = out(args(Some("skill.torcho_stub"), true, false)).unwrap();
        assert_eq!(exact.json.as_array().unwrap()[0]["key"], "skill.torcho_stub");
    }

    #[test]
    fn summary_omits_content_and_content_returns_the_embedded_page() {
        let summary = out(args(Some("role.report_contract"), false, false)).unwrap();
        assert_eq!(summary.json["key"], "role.report_contract");
        assert!(summary.json.get("content").is_none());

        let page = out(args(Some("role.report_contract"), false, true)).unwrap();
        assert_eq!(page.json["content"], crate::guidance::REPORT_CONTRACT);
        assert_eq!(page.human, crate::guidance::REPORT_CONTRACT.trim_end());
    }

    #[test]
    fn invalid_queries_report_stable_errors() {
        assert_eq!(out(args(Some("role.report_contract"), true, true)).unwrap_err().kind, "invalid_params");
        assert_eq!(out(args(None, false, true)).unwrap_err().kind, "invalid_params");
        assert_eq!(out(args(Some("missing"), false, false)).unwrap_err().kind, "unknown_instruction_key");
        assert_eq!(out(args(Some("missing"), true, false)).unwrap_err().kind, "unknown_instruction_key");
    }
}
