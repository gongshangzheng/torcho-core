use super::{KIND_SCRIPT_PATH, LoadedAutomation, err};
use crate::platform::fs_link;
use crate::rpc::RpcError;
use std::path::{Component, Path, PathBuf};

fn script_path_err(message: String) -> RpcError {
    err(KIND_SCRIPT_PATH, message, "use a relative path confined to scripts/ and auto.dir")
}

fn check_contained(boundary: &Path, candidate: &Path, label: &str) -> Result<PathBuf, RpcError> {
    fs_link::ensure_contained_within(boundary, candidate)
        .map_err(|error| script_path_err(format!("{label} escapes confinement: {error}")))
}

pub(super) fn validate_automation_dir(checkout: &Path, auto: &LoadedAutomation) -> Result<PathBuf, RpcError> {
    if auto.dir.trim().is_empty() {
        return Err(script_path_err(format!("automation {} has no directory", auto.id)));
    }
    let canonical_checkout = std::fs::canonicalize(checkout)
        .map_err(|error| script_path_err(format!("cannot resolve checkout {}: {error}", checkout.display())))?;
    let raw_dir = Path::new(&auto.dir);
    let canonical_dir =
        check_contained(&canonical_checkout, raw_dir, &format!("automation dir {}", raw_dir.display()))?;
    if let Some(parent) = raw_dir.parent() {
        check_contained(parent, raw_dir, &format!("automation dir {}", raw_dir.display()))?;
    }
    if !auto.file_path.trim().is_empty() {
        let raw_file = Path::new(&auto.file_path);
        check_contained(&canonical_dir, raw_file, &format!("automation file {}", raw_file.display()))?;
    }
    Ok(canonical_dir)
}

fn split_simple_commands(command: &str) -> Vec<Vec<String>> {
    command
        .split(|c| matches!(c, ';' | '&' | '|' | '\n' | '\r' | '(' | ')' | '`'))
        .map(|chunk| {
            chunk
                .split(|c: char| c.is_whitespace() || matches!(c, '<' | '>' | '\'' | '"'))
                .filter(|token| !token.is_empty())
                .map(str::to_string)
                .collect::<Vec<_>>()
        })
        .filter(|tokens| !tokens.is_empty())
        .collect()
}

fn validate_path_segment(auto_dir: Option<&Path>, token: &str) -> Result<(), RpcError> {
    if token.is_empty() {
        return Ok(());
    }
    if token == ".."
        || token == "~"
        || token.starts_with("~/")
        || token.starts_with('~')
        || token.starts_with("./")
        || token.starts_with("../")
        || token.contains('\\')
    {
        return Err(script_path_err(format!("command path {token:?} is absolute or escapes scripts/")));
    }
    let path = Path::new(token);
    if path.is_absolute() || path.components().any(|part| matches!(part, Component::ParentDir)) {
        return Err(script_path_err(format!("command path {token:?} is absolute or escapes scripts/")));
    }
    if token.contains('/') {
        let Some(rest) = token.strip_prefix("scripts/") else {
            return Err(script_path_err(format!("command path {token:?} is outside scripts/")));
        };
        if Path::new(rest).components().any(|part| matches!(part, Component::ParentDir)) {
            return Err(script_path_err(format!("command path {token:?} escapes scripts/")));
        }
        if let Some(dir) = auto_dir {
            let scripts_dir = check_contained(dir, &dir.join("scripts"), "scripts/")?;
            check_contained(&scripts_dir, &dir.join(token), token)?;
        }
        return Ok(());
    }
    if let Some(dir) = auto_dir {
        check_contained(dir, &dir.join(token), token)?;
    }
    Ok(())
}

fn validate_token(auto_dir: Option<&Path>, token: &str) -> Result<(), RpcError> {
    if let Some((lhs, rhs)) = token.split_once('=') {
        validate_path_segment(auto_dir, lhs)?;
        for piece in rhs.split(':') {
            validate_path_segment(auto_dir, piece)?;
        }
        return Ok(());
    }
    if token.starts_with('-') {
        if token.contains('/') || token.contains('\\') || token.contains("..") || token.contains('~') {
            return Err(script_path_err(format!("command flag {token:?} contains a disallowed path")));
        }
        return Ok(());
    }
    validate_path_segment(auto_dir, token)
}

pub fn validate_command_paths_in(auto_dir: &Path, command: &str) -> Result<(), RpcError> {
    let scripts_candidate = auto_dir.join("scripts");
    if scripts_candidate.symlink_metadata().is_ok() {
        check_contained(auto_dir, &scripts_candidate, "scripts/")?;
    }
    for words in split_simple_commands(command) {
        if let Some(cmd_word) = words.iter().find(|word| !word.contains('='))
            && matches!(cmd_word.as_str(), "cd" | "pushd" | "popd")
        {
            return Err(script_path_err(format!("command {cmd_word:?} is not allowed inside automation nodes")));
        }
        for word in &words {
            validate_token(Some(auto_dir), word)?;
        }
    }
    Ok(())
}

pub fn validate_command_paths(command: &str) -> Result<(), RpcError> {
    for words in split_simple_commands(command) {
        if let Some(cmd_word) = words.iter().find(|word| !word.contains('='))
            && matches!(cmd_word.as_str(), "cd" | "pushd" | "popd")
        {
            return Err(script_path_err(format!("command {cmd_word:?} is not allowed inside automation nodes")));
        }
        for word in &words {
            validate_token(None, word)?;
        }
    }
    Ok(())
}
