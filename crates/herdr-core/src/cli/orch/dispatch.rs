use super::*;

fn parse_env_pairs(entries: &[String]) -> Result<serde_json::Map<String, Value>, RpcError> {
    let mut map = serde_json::Map::new();
    for entry in entries {
        let Some((key, value)) = entry.split_once('=') else {
            return Err(RpcError::invalid_params(format!("--env {entry:?} must be KEY=VALUE")));
        };
        let mut chars = key.chars();
        let valid_key = match chars.next() {
            Some(first) if first.is_ascii_alphabetic() || first == '_' => {
                chars.all(|c| c.is_ascii_alphanumeric() || c == '_')
            }
            _ => false,
        };
        if !valid_key {
            return Err(RpcError::invalid_params(format!(
                "--env key {key:?} must be a valid environment variable name"
            )));
        }
        if value.contains('\0') {
            return Err(RpcError::invalid_params("--env value must not contain NUL"));
        }
        map.insert(key.to_string(), Value::String(value.to_string()));
    }
    Ok(map)
}

fn parse_dispatch_scope(text: &str, label: &str) -> Result<Value, RpcError> {
    let value: Value = serde_json::from_str(text)
        .map_err(|error| RpcError::invalid_params(format!("invalid {label} JSON: {error}")))?;
    if !value.is_object() {
        return Err(RpcError::invalid_params(format!("{label} must hold a JSON object")));
    }
    let parsed: crate::api::BatchDispatchScopeParams = serde_json::from_value(value.clone())
        .map_err(|error| RpcError::invalid_params(format!("invalid {label}: {error}")))?;
    crate::api::batch::batch_dispatch_scope(parsed)?;
    Ok(value)
}

pub(super) fn dispatch_request(p: DispatchArgs) -> Result<Value, RpcError> {
    let DispatchArgs {
        on: _,
        checkout,
        request_id,
        store_id,
        batch_id,
        changes,
        default_role,
        default_program,
        harness,
        model,
        effort,
        default_accept,
        default_worktree,
        default_prompt,
        task,
        to,
        independent_acceptance,
        fork,
        cmd,
        cwd,
        env,
        task_id,
        direct,
        title,
        files,
        whole_repo,
        resources,
        role,
        accept,
        items: inline_items,
        items_file,
        scope: inline_scope,
        scope_file,
        window,
        program,
        full: _,
    } = p;
    if let Some(mode) = window.as_deref()
        && !matches!(mode, "auto" | "tab" | "none")
    {
        return Err(RpcError::invalid_params(format!("window {mode:?} is not auto, tab, or none"))
            .with_hint("pass --window auto, --window tab, or --window none"));
    }
    let single_marker = task.is_some()
        || to.is_some()
        || independent_acceptance
        || fork.is_some()
        || cmd.is_some()
        || cwd.is_some()
        || !env.is_empty()
        || task_id.is_some()
        || direct
        || title.is_some()
        || !files.is_empty()
        || whole_repo
        || !resources.is_empty()
        || role.is_some()
        || !accept.is_empty()
        || harness.is_some()
        || model.is_some()
        || effort.is_some()
        || !program.is_empty();
    if inline_items.is_some() && items_file.is_some() {
        return Err(RpcError::invalid_params("dispatch accepts either --items or --items-file, not both"));
    }
    if inline_scope.is_some() && scope_file.is_some() {
        return Err(RpcError::invalid_params("dispatch accepts either --scope or --scope-file, not both"));
    }
    if items_file.as_deref() == Some("-") && scope_file.as_deref() == Some("-") {
        return Err(RpcError::invalid_params("dispatch cannot read both --items-file and --scope-file from stdin"));
    }
    if (inline_items.is_some() || items_file.is_some()) && single_marker {
        return Err(RpcError::invalid_params(
            "dispatch single-task flags cannot be combined with --items or --items-file",
        ));
    }
    let target_count = [to.as_ref(), fork.as_ref(), cmd.as_ref()].into_iter().filter(|value| value.is_some()).count();
    if target_count > 1 {
        return Err(RpcError::invalid_params("dispatch accepts only one of --to, --fork or --cmd")
            .with_hint("pass one target flag or see `torcho dispatch --help`"));
    }
    let items = if let Some(raw) = inline_items {
        parse_dispatch_items(&raw, "dispatch --items")?
    } else if let Some(path) = items_file {
        let text = if path == "-" {
            stdin_text()?
        } else {
            std::fs::read_to_string(&path)
                .map_err(|error| RpcError::invalid_params(format!("cannot read dispatch items file {path}: {error}")))?
        };
        parse_dispatch_items(&text, "dispatch --items-file")?
    } else {
        let single_has_identity = task.is_some() || task_id.is_some() || direct;
        if !single_has_identity && default_prompt.is_none() && cmd.is_none() {
            return Err(RpcError::invalid_params(
                "dispatch requires single-task flags (for example --task or --cmd), --items, or --items-file",
            )
            .with_hint("see `torcho dispatch --help`"));
        }
        if task.is_some() && (direct || task_id.is_some()) {
            return Err(RpcError::invalid_params("dispatch --task cannot be combined with --direct or --task-id")
                .with_hint("use --task for graph leaves or --direct --task-id for direct tasks; see `torcho dispatch --help`"));
        }
        let task_value = if let Some(selector) = task {
            let parsed = task_selector(&selector)?;
            parsed["task"].clone()
        } else if let Some(task_key) = task_id {
            json!({"source": "direct", "task_key": task_key})
        } else {
            Value::Null
        };
        let prompt = default_prompt.clone();
        let env_map = parse_env_pairs(&env)?;
        let program_line = if harness.is_some() || model.is_some() || effort.is_some() {
            let Some(harness_name) = harness.as_deref() else {
                return Err(RpcError::invalid_params("--model and --effort require --harness")
                    .with_hint("pass --harness codex or --harness pi with --model/--effort"));
            };
            if cmd.is_some() || to.is_some() || fork.is_some() || default_program.is_some() || !program.is_empty() {
                return Err(RpcError::invalid_params(
                    "--harness/--model/--effort cannot combine with --cmd, --to, --fork, --default-program or program after --",
                )
                .with_hint("use either --harness for a new-agent launch or one explicit program/target source"));
            }
            let argv =
                crate::orchestration::role_adapters::launch_argv(harness_name, model.as_deref(), effort.as_deref())?;
            Some(argv.iter().map(|arg| shell_quote_word(arg)).collect::<Vec<_>>().join(" "))
        } else if !program.is_empty() {
            Some(program.iter().map(|arg| shell_quote_word(arg)).collect::<Vec<_>>().join(" "))
        } else {
            default_program.clone()
        };
        let overrides = json!({
            "role": role.clone().or(default_role.clone()),
            "program": program_line,
            "accept": accept.first().cloned().or(default_accept.clone()),
            "prompt": prompt.clone(),
            "worktree_uuid": default_worktree.clone(),
            "title": title,
            "cwd": cwd,
            "env": env_map,
        });
        let claim = if whole_repo || !files.is_empty() || !resources.is_empty() {
            let scope = if whole_repo {
                "whole_repository"
            } else if files.is_empty() {
                "unscoped"
            } else {
                "proven"
            };
            Some(json!({"scope": scope, "files": files, "resources": resources}))
        } else {
            None
        };
        let mut item = json!({"overrides": overrides});
        if !task_value.is_null() {
            item["task"] = task_value;
        }
        if let Some(claim) = claim {
            item["claim"] = claim;
        }
        if let Some(prompt) = prompt {
            item["prompt"] = json!(prompt);
        }
        if let Some(to) = to {
            item["to"] = json!(to);
        }
        if independent_acceptance {
            item["independent_acceptance"] = json!(true);
        }
        if let Some(fork) = fork {
            item["fork"] = json!(fork);
        }
        if let Some(cmd) = cmd {
            item["cmd"] = json!(cmd);
        }
        validate_dispatch_items(vec![item], "dispatch single-task flags")?
    };
    let scope_value = if let Some(raw) = inline_scope {
        Some(parse_dispatch_scope(&raw, "dispatch --scope")?)
    } else if let Some(path) = scope_file {
        let text = if path == "-" {
            stdin_text()?
        } else {
            std::fs::read_to_string(&path)
                .map_err(|error| RpcError::invalid_params(format!("cannot read dispatch scope file {path}: {error}")))?
        };
        Some(parse_dispatch_scope(&text, "dispatch --scope-file")?)
    } else {
        None
    };
    let defaults = json!({
        "role": default_role,
        "program": default_program,
        "accept": default_accept,
        "prompt": default_prompt,
        "worktree_uuid": default_worktree,
    });
    let mut map = serde_json::Map::new();
    if let Some(checkout) = checkout {
        map.insert("checkout".into(), json!(checkout));
    }
    if let Some(request_id) = request_id {
        map.insert("request_id".into(), json!(request_id));
    }
    if let Some(store_id) = store_id {
        map.insert("store_id".into(), json!(store_id));
    }
    if let Some(batch_id) = batch_id {
        map.insert("batch_id".into(), json!(batch_id));
    }
    if !changes.is_empty() {
        map.insert("changes".into(), json!(changes));
    }
    let defaults_present = defaults.as_object().is_some_and(|map| map.values().any(|value| !value.is_null()));
    if defaults_present {
        let clean: serde_json::Map<String, Value> = defaults
            .as_object()
            .expect("defaults is an object")
            .clone()
            .into_iter()
            .filter(|(_, v)| !v.is_null())
            .collect();
        map.insert("defaults".into(), Value::Object(clean));
    }
    map.insert("items".into(), Value::Array(items));
    if let Some(scope_value) = scope_value {
        map.insert("scope".into(), scope_value);
    }
    if let Some(window) = window {
        map.insert("window".into(), json!(window));
    }
    let mut base = Value::Object(map);
    if !base.get("checkout").and_then(Value::as_str).is_some_and(|value| !value.trim().is_empty()) {
        return Err(RpcError::invalid_params("dispatch requires a checkout path"));
    }
    if !base.get("request_id").and_then(Value::as_str).is_some_and(|value| !value.trim().is_empty()) {
        return Err(RpcError::invalid_params("dispatch requires a non-empty request_id"));
    }
    base = add_auth_keys(base);
    Ok(base)
}
