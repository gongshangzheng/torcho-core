use crate::rpc::RpcError;
use std::collections::BTreeSet;
use std::path::{Component, Path, PathBuf};

enum AutoArg {
    Flag(&'static str),
    Value(PathBuf),
}

struct Options {
    no_skills: bool,
    skill_paths: Vec<PathBuf>,
}

fn normalize_path(path: &Path) -> PathBuf {
    if let Ok(canonical) = std::fs::canonicalize(path) {
        return canonical;
    }
    let mut normalized = PathBuf::new();
    for component in path.components() {
        match component {
            Component::CurDir => {}
            Component::ParentDir => {
                if !normalized.pop() {
                    normalized.push("..");
                }
            }
            other => normalized.push(other.as_os_str()),
        }
    }
    normalized
}

fn scan_options<'a>(tokens: impl IntoIterator<Item = &'a str>) -> Options {
    let mut no_skills = false;
    let mut skill_paths = Vec::new();
    let mut tokens = tokens.into_iter();
    while let Some(token) = tokens.next() {
        if token == "--" {
            break;
        }
        if token == "--no-skills" || token == "-ns" {
            no_skills = true;
            continue;
        }
        if token == "--skill"
            && let Some(path) = tokens.next()
        {
            skill_paths.push(PathBuf::from(path));
        }
    }
    Options { no_skills, skill_paths }
}

fn auto_args(tokens: &[&str], role_file: Option<&Path>, skills: &[PathBuf]) -> Vec<AutoArg> {
    let options = scan_options(tokens.iter().copied());
    let mut seen: BTreeSet<PathBuf> = options.skill_paths.iter().map(|path| normalize_path(path)).collect();
    let mut args = Vec::new();
    if !options.no_skills {
        for skill in skills {
            if seen.insert(normalize_path(skill)) {
                args.push(AutoArg::Flag("--skill"));
                args.push(AutoArg::Value(skill.clone()));
            }
        }
    }
    if let Some(role_file) = role_file.filter(|path| path.is_file()) {
        args.push(AutoArg::Flag("--append-system-prompt"));
        args.push(AutoArg::Value(role_file.to_path_buf()));
    }
    args
}

pub(super) fn is_pi(program: &str) -> bool {
    Path::new(program).file_name().is_some_and(|name| name == "pi")
}

/// `--fork <session file>`: Pi's native session id is resolved to the session
/// file path, and no model or provider flag is ever emitted.
pub(super) fn fork_args(session: &super::SessionRef) -> Result<Vec<String>, RpcError> {
    if session.native_session_id.trim().is_empty() {
        return Err(RpcError::invalid_params("pi fork requires a session file path"));
    }
    Ok(vec!["--fork".to_string(), session.native_session_id.clone()])
}

pub(super) fn adapt_argv(argv: &[String], role_file: Option<&Path>, skills: &[PathBuf]) -> Option<Vec<String>> {
    let program = argv.first()?;
    if !is_pi(program) {
        return None;
    }
    let tokens: Vec<&str> = argv[1..].iter().map(String::as_str).collect();
    let args = auto_args(&tokens, role_file, skills);
    if args.is_empty() {
        return Some(argv.to_vec());
    }
    let mut out = Vec::with_capacity(argv.len() + args.len());
    out.push(program.clone());
    for arg in args {
        match arg {
            AutoArg::Flag(flag) => out.push(flag.to_string()),
            AutoArg::Value(value) => out.push(value.to_string_lossy().into_owned()),
        }
    }
    out.extend(argv[1..].iter().cloned());
    Some(out)
}

struct Word {
    text: String,
    end: usize,
}

fn shell_words(input: &str) -> Option<Vec<Word>> {
    let chars: Vec<(usize, char)> = input.char_indices().collect();
    let mut words = Vec::new();
    let mut index = 0;
    while index < chars.len() {
        while index < chars.len() && chars[index].1.is_whitespace() {
            index += 1;
        }
        if index >= chars.len() {
            break;
        }
        let mut end = chars[index].0;
        let mut text = String::new();
        while index < chars.len() && !chars[index].1.is_whitespace() {
            let (byte, ch) = chars[index];
            match ch {
                '\'' => {
                    index += 1;
                    let mut closed = false;
                    while index < chars.len() {
                        let (byte, current) = chars[index];
                        end = byte + current.len_utf8();
                        index += 1;
                        if current == '\'' {
                            closed = true;
                            break;
                        }
                        text.push(current);
                    }
                    if !closed {
                        return None;
                    }
                }
                '"' => {
                    index += 1;
                    let mut closed = false;
                    while index < chars.len() {
                        let (byte, current) = chars[index];
                        end = byte + current.len_utf8();
                        index += 1;
                        if current == '"' {
                            closed = true;
                            break;
                        }
                        if current == '\\' && index < chars.len() {
                            let (byte, escaped) = chars[index];
                            end = byte + escaped.len_utf8();
                            index += 1;
                            text.push(escaped);
                            continue;
                        }
                        text.push(current);
                    }
                    if !closed {
                        return None;
                    }
                }
                '\\' => {
                    end = byte + ch.len_utf8();
                    index += 1;
                    if index < chars.len() {
                        let (byte, escaped) = chars[index];
                        end = byte + escaped.len_utf8();
                        index += 1;
                        text.push(escaped);
                    }
                }
                _ => {
                    end = byte + ch.len_utf8();
                    index += 1;
                    text.push(ch);
                }
            }
        }
        words.push(Word { text, end });
    }
    Some(words)
}

pub(super) fn has_extension(command: &str, extension: &Path) -> Option<bool> {
    let words = shell_words(command)?;
    let program_index = words.iter().position(|word| !is_assignment(&word.text))?;
    if !is_pi(&words[program_index].text) {
        return None;
    }
    let mut tokens = words[program_index + 1..].iter();
    while let Some(word) = tokens.next() {
        if word.text == "--" {
            break;
        }
        if let Some(value) = word.text.strip_prefix("--extension=") {
            if Path::new(value) == extension {
                return Some(true);
            }
        } else if word.text == "--extension" || word.text == "-e" {
            if let Some(value) = tokens.next() {
                if Path::new(&value.text) == extension {
                    return Some(true);
                }
            }
        }
    }
    Some(false)
}

fn is_assignment(text: &str) -> bool {
    let Some((name, _)) = text.split_once('=') else {
        return false;
    };
    let mut chars = name.chars();
    chars.next().is_some_and(|c| c == '_' || c.is_ascii_alphabetic())
        && chars.all(|c| c == '_' || c.is_ascii_alphanumeric())
}

fn shell_quote(value: &str) -> String {
    let mut quoted = String::from("'");
    for ch in value.chars() {
        if ch == '\'' {
            quoted.push_str("'\\''");
        } else {
            quoted.push(ch);
        }
    }
    quoted.push('\'');
    quoted
}

pub(super) fn adapt_command(command: &str, role_file: Option<&Path>, skills: &[PathBuf]) -> Option<String> {
    let words = shell_words(command)?;
    let program_index = words.iter().position(|word| !is_assignment(&word.text))?;
    let program = &words[program_index];
    if !is_pi(&program.text) {
        return None;
    }
    let tokens: Vec<&str> = words[program_index + 1..].iter().map(|word| word.text.as_str()).collect();
    let args = auto_args(&tokens, role_file, skills);
    if args.is_empty() {
        return Some(command.to_string());
    }
    let mut inserted = String::new();
    for arg in args {
        inserted.push(' ');
        match arg {
            AutoArg::Flag(flag) => inserted.push_str(flag),
            AutoArg::Value(value) => inserted.push_str(&shell_quote(value.to_string_lossy().as_ref())),
        }
    }
    let mut out = String::with_capacity(command.len() + inserted.len());
    out.push_str(&command[..program.end]);
    out.push_str(&inserted);
    out.push_str(&command[program.end..]);
    Some(out)
}
