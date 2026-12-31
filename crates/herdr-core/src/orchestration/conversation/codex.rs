//! Read-only Codex app-server v2 adapter plus the thread binding used when a
//! Codex subagent starts.
//!
//! Message admission is deliberately narrow: only items with a stable id in a
//! completed turn, user messages, and `agentMessage` items whose phase is
//! `final_answer` are searchable history. Everything else is excluded or
//! fails closed.

use super::{
    KIND_INCOMPLETE, KIND_INVALID_LOCATOR, KIND_STALE_CURSOR, KIND_UNAVAILABLE, KIND_UNRESOLVED,
    KIND_UNSUPPORTED,
};
use crate::orchestration::role_adapters::SessionRef;
use crate::rpc::RpcError;
use serde_json::{Value, json};
use std::collections::{BTreeMap, BTreeSet};
use std::io::{BufRead, BufReader, Write};
use std::path::{Path, PathBuf};
use std::process::{Child, ChildStdin, ChildStdout, Command, Stdio};
use std::time::{Duration, Instant};

const CLIENT_NAME: &str = "torcho";
const CLIENT_VERSION: &str = env!("CARGO_PKG_VERSION");
const REQUEST_TIMEOUT: Duration = Duration::from_secs(30);
const TURN_PAGE: u32 = 50;
const ITEM_PAGE: u32 = 100;
const OCCURRENCE_PAGE: u32 = 100;

fn unsupported(message: impl Into<String>) -> RpcError {
    RpcError::new(KIND_UNSUPPORTED, message, "only codex app-server v2 read-only history is supported in v1")
}

fn unavailable(message: impl Into<String>) -> RpcError {
    RpcError::new(KIND_UNAVAILABLE, message, "check the Codex app-server and CODEX_HOME, then retry")
}

fn unresolved(message: impl Into<String>) -> RpcError {
    RpcError::new(KIND_UNRESOLVED, message, "the session reference is missing or cannot be verified")
}

/// A running `codex app-server` speaking JSON-RPC over stdio.
pub struct CodexServer {
    child: Child,
    stdin: ChildStdin,
    reader: BufReader<ChildStdout>,
    next_id: u64,
}

impl CodexServer {
    pub fn start(codex_home: &Path) -> Result<CodexServer, RpcError> {
        Self::start_program("codex", codex_home)
    }

    pub fn start_program(program: &str, codex_home: &Path) -> Result<CodexServer, RpcError> {
        let mut child = Command::new(program)
            .args(["app-server", "--listen", "stdio://"])
            .env("CODEX_HOME", codex_home)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::null())
            .spawn()
            .map_err(|error| unavailable(format!("cannot start codex app-server: {error}")))?;
        let stdin = child.stdin.take().ok_or_else(|| unavailable("codex app-server has no stdin"))?;
        let stdout = child.stdout.take().ok_or_else(|| unavailable("codex app-server has no stdout"))?;
        Ok(CodexServer { child, stdin, reader: BufReader::new(stdout), next_id: 1 })
    }

    fn request(&mut self, method: &str, params: Value) -> Result<Value, RpcError> {
        let id = self.next_id;
        self.next_id = self.next_id.saturating_add(1);
        let line = serde_json::to_string(&json!({
            "jsonrpc": "2.0",
            "id": id,
            "method": method,
            "params": params,
        }))
        .map_err(|error| RpcError::internal(format!("cannot encode Codex request: {error}")))?;
        self.stdin
            .write_all(line.as_bytes())
            .and_then(|()| self.stdin.write_all(b"\n"))
            .and_then(|()| self.stdin.flush())
            .map_err(|error| unavailable(format!("cannot write to codex app-server: {error}")))?;
        let deadline = Instant::now() + REQUEST_TIMEOUT;
        loop {
            if Instant::now() > deadline {
                return Err(unavailable(format!("codex app-server timed out answering {method}")));
            }
            let mut line = String::new();
            let read = self
                .reader
                .read_line(&mut line)
                .map_err(|error| unavailable(format!("cannot read from codex app-server: {error}")))?;
            if read == 0 {
                return Err(unavailable("codex app-server closed its output"));
            }
            let message: Value = serde_json::from_str(line.trim())
                .map_err(|_| unavailable("codex app-server emitted malformed JSON"))?;
            if message.get("id").and_then(Value::as_u64) != Some(id) {
                continue;
            }
            if let Some(error) = message.get("error") {
                let detail = error["message"].as_str().unwrap_or("unknown error");
                if error["code"].as_i64() == Some(-32601) {
                    return Err(unsupported(format!(
                        "Codex app-server does not support {method} (method not found): {detail}"
                    )));
                }
                return Err(unavailable(format!("codex app-server rejected {method}: {detail}")));
            }
            return message.get("result").cloned().ok_or_else(|| unavailable("codex app-server returned no result"));
        }
    }

    pub fn initialize(&mut self) -> Result<Value, RpcError> {
        let response = self.request(
            "initialize",
            json!({
                "clientInfo": {"name": CLIENT_NAME, "version": CLIENT_VERSION},
                "capabilities": {"experimentalApi": true},
            }),
        )?;
        Ok(response)
    }

    pub fn thread_read(&mut self, thread_id: &str) -> Result<Value, RpcError> {
        self.request("thread/read", json!({"threadId": thread_id, "includeTurns": false}))
    }

    pub fn thread_turns_list(&mut self, thread_id: &str, cursor: Option<&str>) -> Result<Value, RpcError> {
        self.request(
            "thread/turns/list",
            json!({"threadId": thread_id, "cursor": cursor, "limit": TURN_PAGE, "itemsView": "notLoaded"}),
        )
    }

    pub fn thread_items_list(&mut self, thread_id: &str, cursor: Option<&str>) -> Result<Value, RpcError> {
        self.request(
            "thread/items/list",
            json!({
                "threadId": thread_id,
                "cursor": cursor,
                "limit": ITEM_PAGE,
                "sortDirection": "asc",
            }),
        )
    }

    pub fn thread_items_read(
        &mut self,
        thread_id: &str,
        turn_id: &str,
        item_ids: &[String],
    ) -> Result<Value, RpcError> {
        self.request(
            "thread/items/read",
            json!({"threadId": thread_id, "turnId": turn_id, "itemIds": item_ids}),
        )
    }

    pub fn thread_search_occurrences(
        &mut self,
        thread_id: &str,
        term: &str,
        cursor: Option<&str>,
    ) -> Result<Value, RpcError> {
        self.request(
            "thread/searchOccurrences",
            json!({"threadId": thread_id, "searchTerm": term, "cursor": cursor, "limit": OCCURRENCE_PAGE}),
        )
    }

    pub fn thread_start(
        &mut self,
        cwd: &Path,
        model: Option<&str>,
        provider: Option<&str>,
    ) -> Result<Value, RpcError> {
        let mut params = serde_json::Map::new();
        params.insert("cwd".into(), json!(cwd.display().to_string()));
        params.insert("historyMode".into(), json!("paginated"));
        if let Some(model) = model.filter(|value| !value.is_empty()) {
            params.insert("model".into(), json!(model));
        }
        if let Some(provider) = provider.filter(|value| !value.is_empty()) {
            params.insert("modelProvider".into(), json!(provider));
        }
        self.request("thread/start", Value::Object(params))
    }

    pub fn thread_resume(&mut self, thread_id: &str) -> Result<Value, RpcError> {
        self.request("thread/resume", json!({"threadId": thread_id, "excludeTurns": true}))
    }
}

impl Drop for CodexServer {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

/// One searchable Codex message item.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CodexMessage {
    pub thread_id: String,
    pub turn_id: String,
    pub item_id: String,
    pub role: String,
    pub ts_ms: Option<u64>,
    pub body: String,
}

impl CodexMessage {
    pub fn locator(&self) -> String {
        format!("codex:{}:{}:{}", self.thread_id, self.turn_id, self.item_id)
    }
}

pub fn parse_codex_locator(raw: &str) -> Result<(String, String, String), RpcError> {
    let invalid = || {
        RpcError::new(
            KIND_INVALID_LOCATOR,
            "locator is not a codex message locator",
            "use a locator returned by conversation search",
        )
    };
    let rest = raw.strip_prefix("codex:").ok_or_else(invalid)?;
    let parts: Vec<&str> = rest.split(':').collect();
    if parts.len() != 3 || parts.iter().any(|part| part.is_empty()) {
        return Err(invalid());
    }
    Ok((parts[0].to_string(), parts[1].to_string(), parts[2].to_string()))
}

fn is_uuid_like(value: &str) -> bool {
    let groups: Vec<&str> = value.split('-').collect();
    if groups.len() != 5 {
        return false;
    }
    let expected = [8usize, 4, 4, 4, 12];
    groups.iter().zip(expected).all(|(group, length)| {
        group.len() == length && group.bytes().all(|byte| byte.is_ascii_hexdigit())
    })
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct VerifiedThread {
    pub id: String,
    pub history_mode: String,
    pub model_provider: String,
    pub model: String,
    pub cwd: Option<String>,
}

/// Validate a `Thread` object against the required paginated contract.
pub fn verify_thread(thread: &Value) -> Result<VerifiedThread, RpcError> {
    let id = thread["id"].as_str().unwrap_or_default();
    if id.is_empty() || !is_uuid_like(id) {
        return Err(unresolved("Codex thread id is missing or not a UUID"));
    }
    let history_mode = thread["historyMode"].as_str().unwrap_or("legacy").to_string();
    if history_mode != "paginated" {
        return Err(unsupported(format!(
            "Codex thread {id} uses historyMode={history_mode}; paginated history is required"
        )));
    }
    let model_provider = thread["modelProvider"].as_str().unwrap_or_default().to_string();
    if model_provider.is_empty() {
        return Err(unresolved("Codex thread does not report its modelProvider"));
    }
    Ok(VerifiedThread {
        id: id.to_string(),
        history_mode,
        model_provider,
        model: thread["model"].as_str().unwrap_or_default().to_string(),
        cwd: thread["cwd"].as_str().map(str::to_string),
    })
}

/// Validate a SessionRef before reading; only a complete Codex reference is
/// admissible.
pub fn verify_session_ref(session: &SessionRef) -> Result<VerifiedSession, RpcError> {
    if session.agent != "codex" {
        return Err(match session.agent.as_str() {
            "agy" | "claude" | "pi" | "opencode" | "acp" => unsupported(format!(
                "provider {:?} has no verified native conversation reader in v1; only codex is supported",
                session.agent
            )),
            other => unresolved(format!(
                "session provider {other:?} cannot be verified as a Codex app-server thread"
            )),
        });
    }
    if !is_uuid_like(&session.native_session_id) {
        return Err(unresolved("Codex native_session_id is not a thread UUID"));
    }
    if session.provider.trim().is_empty() || session.model.trim().is_empty() || session.account_home.trim().is_empty() {
        return Err(unresolved("Codex session reference is missing provider, model, or account_home"));
    }
    if !Path::new(&session.account_home).is_absolute() {
        return Err(unresolved("Codex account_home must be an absolute path"));
    }
    Ok(VerifiedSession {
        thread_id: session.native_session_id.clone(),
        provider: session.provider.clone(),
        model: session.model.clone(),
        account_home: PathBuf::from(&session.account_home),
    })
}

#[derive(Debug)]
pub struct VerifiedSession {
    pub thread_id: String,
    pub provider: String,
    pub model: String,
    pub account_home: PathBuf,
}

/// A read result plus the source revision observed before and after reading.
#[derive(Debug)]
pub struct ThreadSnapshot {
    pub verified: VerifiedThread,
    pub items_revision: Option<Value>,
    pub capabilities: Option<Value>,
}

pub fn open_verified(server: &mut CodexServer, session: &VerifiedSession) -> Result<ThreadSnapshot, RpcError> {
    let response = server.thread_read(&session.thread_id)?;
    let thread = response
        .get("thread")
        .ok_or_else(|| unresolved("thread/read returned no thread object"))?;
    if thread["modelProvider"].as_str() != Some(session.provider.as_str()) {
        return Err(unresolved("Codex thread modelProvider does not match the session reference"));
    }
    if thread["model"].as_str() != Some(session.model.as_str()) {
        return Err(unresolved("Codex thread model does not match the session reference"));
    }
    let verified = verify_thread(thread)?;
    if verified.id != session.thread_id {
        return Err(unresolved("Codex thread id does not match the session reference"));
    }
    let items_revision = response
        .get("itemsRevision")
        .cloned()
        .filter(|value| !value.is_null());
    Ok(ThreadSnapshot { verified, items_revision, capabilities: None })
}

fn initialize_verified(server: &mut CodexServer, codex_home: &Path) -> Result<Option<Value>, RpcError> {
    let response = server.initialize()?;
    let reported = response
        .get("codexHome")
        .and_then(Value::as_str)
        .ok_or_else(|| unresolved("Codex app-server did not report its codexHome"))?;
    if !same_path(Path::new(reported), codex_home) {
        return Err(unresolved(format!(
            "Codex app-server codexHome {reported:?} does not match the session account_home {codex_home:?}"
        )));
    }
    let capabilities = response.get("capabilities").cloned().filter(|value| !value.is_null());
    if let Some(caps) = &capabilities {
        let Some(object) = caps.as_object() else {
            return Err(unsupported("Codex app-server returned malformed capabilities"));
        };
        if object.get("experimentalApi") == Some(&Value::Bool(false)) {
            return Err(unsupported("Codex app-server does not enable experimentalApi"));
        }
    }
    Ok(capabilities)
}

fn item_body(item: &Value) -> Option<String> {
    match item["type"].as_str()? {
        "userMessage" => {
            let parts = item["content"].as_array()?;
            let mut texts = Vec::new();
            for part in parts {
                if let Some(text) = part["text"].as_str() {
                    texts.push(text);
                }
            }
            (!texts.is_empty()).then(|| texts.join("\n"))
        }
        "agentMessage" => {
            let phase = item.get("phase").and_then(Value::as_str)?;
            if phase != "final_answer" {
                return None;
            }
            item["text"].as_str().filter(|text| !text.is_empty()).map(str::to_string)
        }
        _ => None,
    }
}

fn message_role(item: &Value) -> Option<&'static str> {
    match item["type"].as_str()? {
        "userMessage" => Some("user"),
        "agentMessage" => Some("assistant"),
        _ => None,
    }
}

fn turn_completed(turn: &Value) -> bool {
    turn["status"].as_str() == Some("completed")
}

fn turn_ts_ms(turn: &Value) -> Option<u64> {
    turn["completedAt"]
        .as_u64()
        .or_else(|| turn["startedAt"].as_u64())
        .map(|seconds| seconds.saturating_mul(1000))
}

fn message_from_item(
    thread_id: &str,
    turn_id: &str,
    ts_ms: Option<u64>,
    item: &Value,
) -> Option<CodexMessage> {
    if item["type"].as_str() == Some("contextCompaction") {
        return None;
    }
    let item_id = item["id"].as_str().filter(|id| !id.is_empty())?;
    let role = message_role(item)?;
    let body = item_body(item)?;
    Some(CodexMessage {
        thread_id: thread_id.to_string(),
        turn_id: turn_id.to_string(),
        item_id: item_id.to_string(),
        role: role.to_string(),
        ts_ms,
        body,
    })
}

/// Extract the admissible items from one complete turn payload.
pub fn admitted_items(thread_id: &str, turn: &Value) -> Result<Vec<CodexMessage>, RpcError> {
    if !turn_completed(turn) {
        return Ok(Vec::new());
    }
    let turn_id = turn["id"].as_str().unwrap_or_default();
    if turn_id.is_empty() {
        return Err(unresolved("Codex turn is missing its id"));
    }
    Ok(turn["items"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(|item| message_from_item(thread_id, turn_id, turn_ts_ms(turn), item))
        .collect())
}

fn merge_revision(current: &mut Option<Value>, candidate: Option<Value>) -> Result<(), RpcError> {
    let Some(candidate) = candidate else {
        return Err(RpcError::new(
            KIND_UNAVAILABLE,
            "Codex paginated history did not expose itemsRevision",
            "retry with a Codex app-server that provides a verifiable source revision",
        ));
    };
    match current {
        Some(existing) if existing != &candidate => Err(RpcError::new(
            KIND_STALE_CURSOR,
            "Codex itemsRevision changed during the read",
            "retry the query",
        )),
        Some(_) => Ok(()),
        None => {
            *current = Some(candidate);
            Ok(())
        }
    }
}

fn next_page_cursor(page: &Value, label: &str, seen: &mut BTreeSet<String>) -> Result<Option<String>, RpcError> {
    match page.get("nextCursor").and_then(Value::as_str) {
        Some(next) if !next.is_empty() => {
            if !seen.insert(next.to_string()) {
                return Err(RpcError::new(
                    KIND_INCOMPLETE,
                    format!("Codex {label} pagination repeated a cursor"),
                    "retry the query",
                ));
            }
            Ok(Some(next.to_string()))
        }
        _ => Ok(None),
    }
}

/// Read the whole thread's admissible messages, verifying the source revision
/// before and after paginated reads. An unresolvable revision fails closed.
pub fn read_thread_messages(
    server: &mut CodexServer,
    session: &VerifiedSession,
) -> Result<(ThreadSnapshot, Vec<CodexMessage>), RpcError> {
    let snapshot = open_verified(server, session)?;
    let mut observed_revision = snapshot.items_revision.clone();
    let mut turns: BTreeMap<String, (bool, Option<u64>)> = BTreeMap::new();
    let mut cursor: Option<String> = None;
    let mut seen_turn_cursors: BTreeSet<String> = BTreeSet::new();
    loop {
        let page = server.thread_turns_list(&session.thread_id, cursor.as_deref())?;
        merge_revision(
            &mut observed_revision,
            page.get("itemsRevision").cloned().filter(|value| !value.is_null()),
        )?;
        for turn in page["data"].as_array().into_iter().flatten() {
            let turn_id = turn["id"].as_str().unwrap_or_default();
            if turn_id.is_empty() {
                return Err(RpcError::new(
                    KIND_INCOMPLETE,
                    "Codex turn header is missing its id",
                    "retry the query",
                ));
            }
            turns.insert(turn_id.to_string(), (turn_completed(turn), turn_ts_ms(turn)));
        }
        cursor = next_page_cursor(&page, "turns", &mut seen_turn_cursors)?;
        if cursor.is_none() {
            break;
        }
    }

    let mut messages = Vec::new();
    let mut cursor: Option<String> = None;
    let mut seen_item_cursors: BTreeSet<String> = BTreeSet::new();
    let mut seen_items: BTreeSet<(String, String)> = BTreeSet::new();
    loop {
        let page = server.thread_items_list(&session.thread_id, cursor.as_deref())?;
        for entry in page["data"].as_array().into_iter().flatten() {
            let turn_id = entry["turnId"].as_str().unwrap_or_default();
            let item_id = entry["item"]["id"].as_str().unwrap_or_default();
            if turn_id.is_empty() || item_id.is_empty() {
                continue;
            }
            let Some((completed, ts_ms)) = turns.get(turn_id).copied() else {
                return Err(RpcError::new(
                    KIND_INCOMPLETE,
                    "Codex item names a turn that is absent from the turn listing",
                    "retry the query",
                ));
            };
            if !completed {
                continue;
            }
            if !seen_items.insert((turn_id.to_string(), item_id.to_string())) {
                return Err(RpcError::new(
                    KIND_INCOMPLETE,
                    "Codex item pagination repeated an item",
                    "retry the query",
                ));
            }
            let item_ids = vec![item_id.to_string()];
            let read = server.thread_items_read(&session.thread_id, turn_id, &item_ids)?;
            let verified = read["data"]
                .as_array()
                .and_then(|entries| {
                    entries.iter().find(|candidate| {
                        candidate["turnId"].as_str() == Some(turn_id)
                            && candidate["item"]["id"].as_str() == Some(item_id)
                    })
                })
                .ok_or_else(|| {
                    RpcError::new(
                        KIND_UNAVAILABLE,
                        "the original Codex item is no longer readable",
                        "the provider may have compacted the thread; no summary is substituted",
                    )
                })?;
            if verified.get("outputDeferred").and_then(Value::as_bool) == Some(true) {
                return Err(RpcError::new(
                    KIND_UNAVAILABLE,
                    "Codex did not return the complete original item",
                    "retry the query or inspect whether the provider compacted the thread",
                ));
            }
            if let Some(message) = message_from_item(&session.thread_id, turn_id, ts_ms, &verified["item"]) {
                messages.push(message);
            }
        }
        cursor = next_page_cursor(&page, "items", &mut seen_item_cursors)?;
        if cursor.is_none() {
            break;
        }
    }

    let final_page = server.thread_turns_list(&session.thread_id, None)?;
    merge_revision(
        &mut observed_revision,
        final_page.get("itemsRevision").cloned().filter(|value| !value.is_null()),
    )?;
    let items_revision = observed_revision.ok_or_else(|| {
        RpcError::new(
            KIND_UNAVAILABLE,
            "Codex thread itemsRevision is missing",
            "retry the query; a verifiable source snapshot is required",
        )
    })?;
    Ok((
        ThreadSnapshot {
            verified: snapshot.verified,
            items_revision: Some(items_revision),
            capabilities: snapshot.capabilities,
        },
        messages,
    ))
}

pub fn read_and_search_codex_messages(
    session: &VerifiedSession,
    query: Option<&str>,
    role: Option<&str>,
    start_ms: Option<u64>,
    end_ms: Option<u64>,
) -> Result<(ThreadSnapshot, Vec<CodexMessage>, Vec<CodexMessage>), RpcError> {
    let mut server = CodexServer::start(&session.account_home)?;
    let capabilities = initialize_verified(&mut server, &session.account_home)?;
    let (mut snapshot, all_messages) = read_thread_messages(&mut server, session)?;
    snapshot.capabilities = capabilities;
    let mut messages = all_messages.clone();
    if let Some(term) = query.map(str::trim).filter(|query| !query.is_empty()).and_then(|query| query.split_whitespace().next()) {
        let candidates = search_occurrence_pairs(&mut server, &session.thread_id, term)?;
        messages.retain(|message| {
            candidates.contains(&(message.turn_id.clone(), message.item_id.clone()))
        });
        let final_page = server.thread_turns_list(&session.thread_id, None)?;
        let final_revision = final_page.get("itemsRevision").cloned().filter(|value| !value.is_null());
        if snapshot.items_revision != final_revision {
            return Err(RpcError::new(
                KIND_STALE_CURSOR,
                "Codex itemsRevision changed during the occurrence search",
                "retry the query",
            ));
        }
    }
    messages.retain(|message| {
        super::match_text(query, &message.body)
            && role.is_none_or(|role| message.role == role)
            && start_ms.is_none_or(|start| message.ts_ms.is_some_and(|ts| ts >= start))
            && end_ms.is_none_or(|end| message.ts_ms.is_some_and(|ts| ts <= end))
    });
    Ok((snapshot, all_messages, messages))
}

pub fn search_codex_messages(
    session: &VerifiedSession,
    query: Option<&str>,
    role: Option<&str>,
    start_ms: Option<u64>,
    end_ms: Option<u64>,
) -> Result<(ThreadSnapshot, Vec<CodexMessage>), RpcError> {
    let (snapshot, _, messages) = read_and_search_codex_messages(session, query, role, start_ms, end_ms)?;
    Ok((snapshot, messages))
}

fn search_occurrence_pairs(
    server: &mut CodexServer,
    thread_id: &str,
    term: &str,
) -> Result<BTreeSet<(String, String)>, RpcError> {
    let mut pairs = BTreeSet::new();
    let mut cursor: Option<String> = None;
    let mut seen_cursors: BTreeSet<String> = BTreeSet::new();
    loop {
        let page = server.thread_search_occurrences(thread_id, term, cursor.as_deref())?;
        for hit in page["data"].as_array().into_iter().flatten() {
            let (Some(turn_id), Some(item_id)) = (hit["turnId"].as_str(), hit["itemId"].as_str()) else {
                continue;
            };
            pairs.insert((turn_id.to_string(), item_id.to_string()));
        }
        match page.get("nextCursor").and_then(Value::as_str) {
            Some(next) if !next.is_empty() => {
                if !seen_cursors.insert(next.to_string()) {
                    return Err(RpcError::new(
                        KIND_INCOMPLETE,
                        "Codex occurrence pagination repeated a cursor",
                        "retry the query",
                    ));
                }
                cursor = Some(next.to_string());
            }
            _ => break,
        }
    }
    Ok(pairs)
}

pub fn read_codex_item(
    session: &VerifiedSession,
    turn_id: &str,
    item_id: &str,
) -> Result<(ThreadSnapshot, CodexMessage), RpcError> {
    let mut server = CodexServer::start(&session.account_home)?;
    let capabilities = initialize_verified(&mut server, &session.account_home)?;
    let (mut snapshot, messages) = read_thread_messages(&mut server, session)?;
    snapshot.capabilities = capabilities;
    messages
        .into_iter()
        .find(|message| message.turn_id == turn_id && message.item_id == item_id)
        .map(|message| (snapshot, message))
        .ok_or_else(|| {
            RpcError::new(
                "not_found",
                "the Codex item is not part of verifiable completed history",
                "use a locator returned by conversation search",
            )
        })
}

/// Build the terminal-owned app-server plus `--remote` TUI invocation. The
/// socket lives beside the terminal's private runtime files and the wrapper
/// reaps the server on exit.
pub fn remote_wrapper_script(
    program: &str,
    codex_home: &Path,
    socket: &Path,
    thread_id: &str,
    cwd: &Path,
    extra_args: &[String],
) -> String {
    let program = shell_quote(program);
    let socket = shell_quote(&socket.display().to_string());
    let home = shell_quote(&codex_home.display().to_string());
    let cwd = shell_quote(&cwd.display().to_string());
    let extra = extra_args.iter().map(|arg| shell_quote(arg)).collect::<Vec<_>>().join(" ");
    let resume = shell_quote(thread_id);
    format!(
        "set -e; export CODEX_HOME={home}; cd {cwd}; {program} app-server --listen unix://{socket} >/dev/null 2>&1 & srv=$!; trap 'kill $srv 2>/dev/null' EXIT INT TERM; i=0; while [ ! -S {socket} ] && kill -0 $srv 2>/dev/null && [ $i -lt 100 ]; do i=$((i+1)); sleep 0.05; done; [ -S {socket} ]; {program} resume {resume} {extra} --remote unix://{socket}"
    )
}

fn shell_quote(value: &str) -> String {
    format!("'{}'", value.replace('\'', "'\\''"))
}

fn is_codex_program(program: &str) -> bool {
    Path::new(program)
        .file_name()
        .and_then(|name| name.to_str())
        .is_some_and(|name| name.eq_ignore_ascii_case("codex") || name.eq_ignore_ascii_case("codex.exe"))
}

fn requested_model(args: &[String]) -> Option<String> {
    let mut iter = args.iter();
    while let Some(arg) = iter.next() {
        if arg == "--model" || arg == "-m" {
            return iter.next().filter(|value| !value.is_empty()).cloned();
        }
        if let Some(value) = arg.strip_prefix("--model=").filter(|value| !value.is_empty()) {
            return Some(value.to_string());
        }
    }
    None
}

/// Build the terminal-owned Codex app-server wrapper and verified SessionRef
/// for a dispatch whose program is `codex`. Other programs return `Ok(None)`.
pub fn bind_dispatch_argv(
    program: &[String],
    cwd: &Path,
    runtime_dir: &Path,
) -> Result<Option<(Vec<String>, SessionRef)>, RpcError> {
    let Some(executable) = program.first() else { return Ok(None) };
    if !is_codex_program(executable) {
        return Ok(None);
    }
    let codex_home = default_codex_home()
        .ok_or_else(|| unresolved("CODEX_HOME is not absolute and no HOME is available for Codex dispatch"))?;
    let runtime_dir = runtime_dir.join("codex");
    crate::platform::tighten_private_dir(&runtime_dir)
        .map_err(|error| unavailable(format!("cannot create the Codex runtime directory: {error}")))?;
    let args = &program[1..];
    let session = bind_thread_with_program(
        executable,
        &codex_home,
        cwd,
        requested_model(args).as_deref(),
        None,
        None,
    )?;
    let socket = runtime_dir.join(format!("{}.sock", crate::platform::random_hex()));
    if socket.as_os_str().len() > crate::platform::MAX_SOCKET_PATH {
        return Err(unavailable("the Codex app-server socket path is too long; choose a shorter runtime directory"));
    }
    let script = remote_wrapper_script(
        executable,
        &codex_home,
        &socket,
        &session.native_session_id,
        cwd,
        args,
    );
    Ok(Some((vec!["sh".to_string(), "-c".to_string(), script], session)))
}

fn same_path(left: &Path, right: &Path) -> bool {
    match (left.canonicalize(), right.canonicalize()) {
        (Ok(left), Ok(right)) => left == right,
        _ => left == right,
    }
}

/// The dispatch CODEX_HOME: an explicit environment variable when absolute,
/// otherwise the user's `~/.codex` directory.
pub fn default_codex_home() -> Option<PathBuf> {
    if let Some(value) = std::env::var_os("CODEX_HOME") {
        let path = PathBuf::from(value);
        if path.is_absolute() {
            return Some(path);
        }
    }
    let home = std::env::var_os("HOME")
        .or_else(|| std::env::var_os("USERPROFILE"))
        .map(PathBuf::from)?;
    let path = home.join(".codex");
    path.is_absolute().then_some(path)
}

/// Verify a persisted or freshly started thread and produce the SessionRef
/// only after every identity field matches.
pub fn bind_thread(
    codex_home: &Path,
    cwd: &Path,
    model: Option<&str>,
    provider: Option<&str>,
    resume: Option<&SessionRef>,
) -> Result<SessionRef, RpcError> {
    bind_thread_with_program("codex", codex_home, cwd, model, provider, resume)
}

pub fn bind_thread_with_program(
    program: &str,
    codex_home: &Path,
    cwd: &Path,
    model: Option<&str>,
    provider: Option<&str>,
    resume: Option<&SessionRef>,
) -> Result<SessionRef, RpcError> {
    if !codex_home.is_absolute() {
        return Err(unresolved("CODEX_HOME must be an absolute path"));
    }
    let mut server = CodexServer::start_program(program, codex_home)?;
    initialize_verified(&mut server, codex_home)?;
    let response = match resume {
        Some(existing) => {
            let verified = verify_session_ref(existing)?;
            if !same_path(&verified.account_home, codex_home) {
                return Err(unresolved("Codex session account_home does not match the dispatch CODEX_HOME"));
            }
            server.thread_resume(&verified.thread_id)?
        }
        None => server.thread_start(cwd, model, provider)?,
    };
    let thread = response
        .get("thread")
        .ok_or_else(|| unresolved("Codex app-server returned no thread object"))?;
    let mut merged = thread.clone();
    let object = merged
        .as_object_mut()
        .ok_or_else(|| unresolved("Codex app-server returned a non-object thread"))?;
    for key in ["model", "modelProvider", "cwd"] {
        let from_thread = object.get(key).filter(|value| !value.is_null());
        let from_response = response.get(key).filter(|value| !value.is_null());
        match (from_thread, from_response) {
            (Some(thread_value), Some(response_value)) if thread_value != response_value => {
                return Err(unresolved(format!("Codex thread and response disagree about {key}")));
            }
            (None, Some(response_value)) => {
                object.insert(key.to_string(), response_value.clone());
            }
            _ => {}
        }
    }
    let verified = verify_thread(&merged)?;
    if verified.model.is_empty() {
        return Err(unresolved("Codex thread did not report its model"));
    }
    let Some(thread_cwd) = verified.cwd.as_deref() else {
        return Err(unresolved("Codex thread did not report its cwd"));
    };
    if !same_path(Path::new(thread_cwd), cwd) {
        return Err(unresolved("Codex thread cwd does not match the dispatch workspace"));
    }
    if let Some(provider) = provider.filter(|value| !value.is_empty())
        && verified.model_provider != provider
    {
        return Err(unresolved("Codex thread modelProvider does not match the requested provider"));
    }
    if let Some(model) = model
        && !model.is_empty()
        && verified.model != model
    {
        return Err(unresolved("Codex thread model does not match the requested model"));
    }
    if let Some(resume) = resume {
        if resume.native_session_id != verified.id
            || resume.provider != verified.model_provider
            || resume.model != verified.model
        {
            return Err(unresolved(
                "Codex thread/resume returned a thread that does not match the session reference",
            ));
        }
    }
    Ok(SessionRef {
        agent: "codex".to_string(),
        native_session_id: verified.id,
        provider: verified.model_provider,
        model: verified.model,
        account_home: codex_home.display().to_string(),
    })
}

