use super::*;
use crate::api::types::{
    ConversationItemView, ConversationSearchParams, ConversationSearchResult, ConversationShowItem,
    ConversationShowParams, ConversationShowResult, GroupGetParams, GroupListParams, GroupListResult, GroupSummaryView,
};
use crate::orchestration::conversation::codex::{self, CodexMessage, VerifiedSession};
use crate::orchestration::conversation::{
    CursorState, GroupMessageView, MAX_CONTEXT, Order, Scope, SearchQuery, filter_by_watermark, from_board,
    matched_terms, parse_group_locator, select_group_messages, snippet_for, summarize,
};
use crate::orchestration::core_sm::{AgentRow, GroupRow};
use crate::orchestration::swarm::{Board, BoardId};
use crate::rpc::RpcError;
use std::collections::BTreeMap;

#[derive(Clone, Debug)]
enum Caller {
    Coordinator,
    Run { agent_uuid: String, terminal: Option<String> },
}

impl Caller {
    fn id(&self) -> String {
        match self {
            Caller::Coordinator => "coordinator".to_string(),
            Caller::Run { agent_uuid, .. } => format!("agent:{agent_uuid}"),
        }
    }
}

fn resolve_caller(
    core: Ctx<'_>,
    run_capability: Option<&str>,
    run_generation: Option<u64>,
    caller: Option<&str>,
    coordinator_token: Option<&str>,
) -> Result<Caller, RpcError> {
    let st = core.lock();
    if let Some(run) = invoking_run(&st, run_capability, run_generation) {
        return Ok(Caller::Run { agent_uuid: run.agent_uuid.clone(), terminal: run.terminal.clone() });
    }
    let suppressed = caller_suppresses_coordinator(&st, caller)?;
    if !suppressed && crate::orchestration::identity::coordinator(core.core, coordinator_token) {
        return Ok(Caller::Coordinator);
    }
    Err(RpcError::new(
        "role_denied",
        "group and conversation reads require a bound run capability or coordinator credentials",
        "run from a bound agent session or pass coordinator credentials",
    ))
}

fn target_not_found(target: &str) -> RpcError {
    RpcError::new(
        "not_found",
        format!("no conversation target {target:?}"),
        "pass a stable group UUID, board id, agent UUID, or agent handle",
    )
}

fn invalid_locator(message: impl Into<String>) -> RpcError {
    RpcError::new(
        crate::orchestration::conversation::KIND_INVALID_LOCATOR,
        message,
        "use a locator returned by conversation search",
    )
}

fn historical_denied(watermark: u64) -> RpcError {
    RpcError::new(
        crate::orchestration::swarm::KIND_HISTORICAL_READ_DENIED,
        format!("cannot read messages at or before joined_seq {watermark} without an audited historical-read grant"),
        "search only after joined_seq or obtain an audited historical-read PermissionGrant",
    )
}

fn search_query(p: &ConversationSearchParams) -> Result<(Scope, SearchQuery), RpcError> {
    let scope = Scope::parse(&p.scope)?;
    let query = SearchQuery {
        query: p.query.clone(),
        start_ms: p.time_start_ms,
        end_ms: p.time_end_ms,
        role: p.role.clone(),
        author: p.author.clone(),
        member: p.member.clone(),
        kind: p.kind.clone(),
        source: p.source.clone(),
        limit: p.limit,
        order: Order::parse(&p.order)?,
    }
    .validate_for(scope)?;
    Ok((scope, query))
}

fn group_source_version(group: &GroupRow, board: &Board) -> String {
    let bytes = serde_json::to_vec(&serde_json::json!({
        "group_uuid": group.group_uuid,
        "group_board_id": group.board_id,
        "board": board,
    }))
    .unwrap_or_default();
    crate::orchestration::identity::hex_digest(&bytes)
}

fn revision_version(revision: &serde_json::Value) -> String {
    let bytes = serde_json::to_vec(revision).unwrap_or_default();
    crate::orchestration::identity::hex_digest(&bytes)
}

fn caller_can_read_group(caller: &Caller, group: &GroupRow) -> bool {
    match caller {
        Caller::Coordinator => true,
        Caller::Run { agent_uuid, .. } => {
            group.owner_agent_uuid == *agent_uuid || group.member_agent_uuids.contains(agent_uuid)
        }
    }
}

fn resolve_group(
    st: &crate::runtime::State,
    target: &str,
    caller: &Caller,
) -> Result<(GroupRow, Board), RpcError> {
    let groups = &st.orchestration.core.state().groups;
    let swarm = &st.orchestration.swarm;
    let group = match st.orchestration.core.resolve_group_handle(target, |uuid| {
        groups.get(uuid).is_some_and(|group| caller_can_read_group(caller, group))
    }) {
        Ok(uuid) => groups.get(&uuid).cloned().ok_or_else(|| target_not_found(target))?,
        Err(error) if error.kind != "not_found" => return Err(error),
        Err(_) if let Some(group) = groups.get(target) => group.clone(),
        Err(_) => {
            let matches: Vec<&GroupRow> =
                groups.values().filter(|group| group.board_id.as_ref().is_some_and(|id| id.as_str() == target)).collect();
            if matches.is_empty() {
                if let Ok(board_id) = BoardId::parse(target)
                    && swarm.boards.contains_key(&board_id)
                {
                    return Err(RpcError::new(
                        crate::orchestration::swarm::KIND_UNRESOLVED,
                        format!("board {target:?} has no unique owning Group"),
                        "orphan boards are not readable; create groups through group.create",
                    ));
                }
                return Err(target_not_found(target));
            }
            if matches.iter().all(|group| !caller_can_read_group(caller, group)) {
                return Err(target_not_found(target));
            }
            if matches.len() > 1 {
                return Err(RpcError::new(
                    crate::orchestration::swarm::KIND_INVALID_BINDING,
                    format!("board {target:?} is claimed by more than one Group"),
                    "each Board belongs to exactly one Group",
                ));
            }
            (*matches[0]).clone()
        }
    };
    if !caller_can_read_group(caller, &group) {
        return Err(target_not_found(target));
    }
    let board = swarm
        .board_for_group(&group.group_uuid)?
        .cloned()
        .ok_or_else(|| {
            RpcError::new(
                crate::orchestration::swarm::KIND_UNRESOLVED,
                format!("group {} has no unique subordinate Board", group.group_uuid),
                "legacy or half-written Group/Board correspondences are not guessed",
            )
        })?;
    Ok((group, board))
}

fn group_summary(
    st: &crate::runtime::State,
    group: &GroupRow,
    board: &Board,
) -> Result<GroupSummaryView, RpcError> {
    let state = st.orchestration.core.state();
    let agent_handle = |agent_uuid: &str| {
        state
            .agents
            .get(agent_uuid)
            .and_then(|agent| {
                agent
                    .terminal_address
                    .as_deref()
                    .and_then(crate::terminals::parse_id)
                    .and_then(|id| st.reg.terminals.get(&id))
                    .and_then(|terminal| {
                        terminal.terminal_label.as_ref().filter(|label| {
                            label.space == crate::terminals::CHILD_LABEL_SPACE
                                && label.terminal_id == terminal.address
                        })
                    })
                    .map(|label| label.label.as_str())
                    .or_else(|| (!agent.handle.trim().is_empty()).then_some(agent.handle.as_str()))
            })
            .map(str::to_string)
            .ok_or_else(|| {
                RpcError::internal(format!(
                    "group {} references agent without a readable handle",
                    group.group_uuid
                ))
            })
    };
    let handle = st
        .orchestration
        .core
        .group_handle(&group.group_uuid)
        .ok_or_else(|| target_not_found(&group.group_uuid))?;
    let mut members = group
        .member_agent_uuids
        .iter()
        .map(|agent_uuid| agent_handle(agent_uuid))
        .collect::<Result<Vec<_>, _>>()?;
    members.sort();
    members.dedup();
    Ok(GroupSummaryView {
        handle: handle.to_string(),
        mode: group.mode,
        state: group.state,
        revision: group.revision,
        owner: Some(agent_handle(&group.owner_agent_uuid)?),
        members,
        board: Some(board.board_id.as_str().to_string()),
        acceptance_gate: group.acceptance_gate.clone(),
        history_ref: group.history_ref.clone(),
    })
}

pub(in crate::api) async fn group_list(core: Ctx<'_>, p: GroupListParams) -> Result<GroupListResult, RpcError> {
    let caller = resolve_caller(
        core,
        p.run_capability.as_deref(),
        p.run_generation,
        p.caller.as_deref(),
        p.coordinator_token.as_deref(),
    )?;
    let st = core.lock();
    let mut groups = Vec::new();
    for group in st.orchestration.core.state().groups.values().filter(|group| caller_can_read_group(&caller, group)) {
        let (_, board) = resolve_group(&st, &group.group_uuid, &caller)?;
        groups.push(group_summary(&st, group, &board)?);
    }
    groups.sort_by(|left, right| left.handle.cmp(&right.handle));
    Ok(GroupListResult { groups })
}

pub(in crate::api) async fn group_get(core: Ctx<'_>, p: GroupGetParams) -> Result<GroupSummaryView, RpcError> {
    let caller = resolve_caller(
        core,
        p.run_capability.as_deref(),
        p.run_generation,
        p.caller.as_deref(),
        p.coordinator_token.as_deref(),
    )?;
    let st = core.lock();
    let (group, board) = resolve_group(&st, &p.group, &caller)?;
    group_summary(&st, &group, &board)
}

struct GroupAccess {
    watermark: u64,
    granted: bool,
    grant_id: Option<String>,
}

fn group_access(
    orch_dir: &std::path::Path,
    caller: &Caller,
    group: &GroupRow,
    board: &Board,
    agents: &BTreeMap<String, AgentRow>,
    historical_read_grant: bool,
) -> Result<GroupAccess, RpcError> {
    match caller {
        Caller::Coordinator => {
            Ok(GroupAccess { watermark: 0, granted: true, grant_id: Some("coordinator".to_string()) })
        }
        Caller::Run { agent_uuid, terminal } => {
            let terminal = terminal
                .clone()
                .or_else(|| agents.get(agent_uuid).and_then(|agent| agent.terminal_address.clone()));
            let mut matches = board
                .members
                .iter()
                .filter(|member| terminal.as_deref().is_some_and(|value| member.terminal.as_deref() == Some(value)));
            let member = matches.next();
            if matches.next().is_some() {
                return Err(target_not_found(&group.group_uuid));
            }
            let Some(member) = member else {
                return Err(target_not_found(&group.group_uuid));
            };
            let grant_id = {
                let store = load_authority_store(orch_dir)?;
                match store.evaluate(
                    &crate::orchestration::authority::Principal::Agent(agent_uuid.clone()),
                    crate::orchestration::authority::ACTION_SWARM_HISTORICAL_READ,
                    board.board_id.as_str(),
                    crate::orchestration::authority::AuthorityDomain::ScopedGrant,
                    None,
                    now_ms(),
                ) {
                    crate::orchestration::authority::GateDecision::Allow { grant_id, .. } => Some(grant_id),
                    _ => None,
                }
            };
            if historical_read_grant && grant_id.is_none() {
                return Err(historical_denied(member.joined_seq));
            }
            let granted = historical_read_grant && grant_id.is_some();
            Ok(GroupAccess {
                watermark: member.joined_seq,
                granted,
                grant_id: granted.then_some(grant_id).flatten(),
            })
        }
    }
}

fn board_join_ts(board: &Board, watermark: u64) -> u64 {
    board.messages.iter().find(|message| message.seq == watermark).map_or(0, |message| message.ts_ms)
}

fn explicit_prejoin_query(
    all: &[GroupMessageView],
    watermark: u64,
    query: &SearchQuery,
    board: &Board,
) -> bool {
    let explicit = query.query.is_some()
        || query.start_ms.is_some()
        || query.end_ms.is_some()
        || query.author.is_some()
        || query.member.is_some()
        || query.kind.is_some()
        || query.source.is_some();
    if !explicit {
        return false;
    }
    if query.end_ms.is_some_and(|end| end <= board_join_ts(board, watermark)) {
        return true;
    }
    let hidden: Vec<GroupMessageView> = all.iter().filter(|message| message.seq <= watermark).cloned().collect();
    !select_group_messages(&hidden, query).is_empty()
}

fn group_item(message: &GroupMessageView, query: &SearchQuery) -> ConversationItemView {
    let terms = matched_terms(query.query.as_deref(), &message.body);
    let (snippet, truncated) = snippet_for(&message.body, &terms);
    ConversationItemView {
        locator: message.locator(),
        role: None,
        author: Some(message.author.clone()),
        ts_ms: Some(message.ts_ms),
        kind: Some(message.kind.clone()),
        snippet,
        truncated,
        matched_terms: terms,
        board_id: Some(message.board_id.clone()),
        seq: Some(message.seq),
        thread_id: None,
        turn_id: None,
        item_id: None,
    }
}

fn group_context_item(message: &GroupMessageView, full: bool) -> ConversationItemView {
    let (snippet, truncated) = if full { (message.body.clone(), false) } else { summarize(&message.body) };
    ConversationItemView {
        locator: message.locator(),
        role: None,
        author: Some(message.author.clone()),
        ts_ms: Some(message.ts_ms),
        kind: Some(message.kind.clone()),
        snippet,
        truncated,
        matched_terms: Vec::new(),
        board_id: Some(message.board_id.clone()),
        seq: Some(message.seq),
        thread_id: None,
        turn_id: None,
        item_id: None,
    }
}

fn group_search(
    st: &crate::runtime::State,
    state: &std::path::Path,
    orch_dir: &std::path::Path,
    caller: &Caller,
    p: &ConversationSearchParams,
    scope: Scope,
    query: &SearchQuery,
) -> Result<ConversationSearchResult, RpcError> {
    let (group, board) = resolve_group(st, &p.target, caller)?;
    let access = group_access(
        orch_dir,
        caller,
        &group,
        &board,
        &st.orchestration.core.state().agents,
        p.historical_read_grant,
    )?;
    let source_version = group_source_version(&group, &board);
    let canonical_target = group.group_uuid.clone();
    let authorization = format!(
        "watermark={};granted={};grant={};board={}",
        access.watermark,
        access.granted,
        access.grant_id.as_deref().unwrap_or(""),
        board.board_id
    );
    let offset = match p.cursor.as_deref() {
        Some(raw) => CursorState::decode(raw)?.check_binding(
            scope,
            &canonical_target,
            query,
            &source_version,
            &caller.id(),
            &authorization,
        )?,
        None => 0,
    };
    let all = from_board(&board);
    let visible = filter_by_watermark(all.clone(), access.watermark, false, access.granted)?;
    let _ = crate::orchestration::conversation::index::ensure(
        state,
        scope.name(),
        &canonical_target,
        &source_version,
        &all,
    )?;
    let matched = select_group_messages(&visible, query);
    if matched.is_empty() && !access.granted && access.watermark > 0 && explicit_prejoin_query(&all, access.watermark, query, &board) {
        return Err(historical_denied(access.watermark));
    }
    let total = matched.len();
    let start = offset.min(total);
    let end = start.saturating_add(query.limit).min(total);
    let items = matched[start..end].iter().map(|message| group_item(message, query)).collect();
    let has_more = end < total;
    let next_cursor = has_more.then(|| {
        CursorState {
            scope: scope.name().to_string(),
            target: canonical_target.clone(),
            signature: query.signature(),
            source_version: source_version.clone(),
            caller: caller.id(),
            authorization: authorization.clone(),
            offset: end,
        }
        .encode()
    });
    Ok(ConversationSearchResult {
        scope: scope.name().to_string(),
        source: "group".to_string(),
        target: canonical_target,
        source_version,
        items,
        next_cursor,
        has_more,
    })
}

fn group_show(
    st: &crate::runtime::State,
    orch_dir: &std::path::Path,
    caller: &Caller,
    p: &ConversationShowParams,
    scope: Scope,
) -> Result<ConversationShowResult, RpcError> {
    let (locator_board, seq) = parse_group_locator(&p.locator)?;
    let (group, board) = resolve_group(st, &p.target, caller)?;
    if board.board_id.as_str() != locator_board {
        return Err(invalid_locator("locator board does not match the resolved Group"));
    }
    let access = group_access(
        orch_dir,
        caller,
        &group,
        &board,
        &st.orchestration.core.state().agents,
        p.historical_read_grant,
    )?;
    if !access.granted && seq <= access.watermark {
        return Err(historical_denied(access.watermark));
    }
    let messages = from_board(&board);
    let position = messages
        .iter()
        .position(|message| message.seq == seq)
        .ok_or_else(|| RpcError::new("not_found", "the group message locator does not exist", "use a locator returned by conversation search"))?;
    let target = &messages[position];
    let before_start = position.saturating_sub(p.before);
    let before: Vec<ConversationItemView> = messages[before_start..position]
        .iter()
        .filter(|message| access.granted || message.seq > access.watermark)
        .map(|message| group_context_item(message, p.full))
        .collect();
    let after_end = position.saturating_add(1).saturating_add(p.after).min(messages.len());
    let after: Vec<ConversationItemView> = messages[position + 1..after_end]
        .iter()
        .filter(|message| access.granted || message.seq > access.watermark)
        .map(|message| group_context_item(message, p.full))
        .collect();
    let source_version = group_source_version(&group, &board);
    Ok(ConversationShowResult {
        scope: scope.name().to_string(),
        source: "group".to_string(),
        target: group.group_uuid,
        source_version,
        item: ConversationShowItem {
            locator: target.locator(),
            body: target.body.clone(),
            truncated: false,
            role: None,
            author: Some(target.author.clone()),
            ts_ms: Some(target.ts_ms),
            kind: Some(target.kind.clone()),
            board_id: Some(target.board_id.clone()),
            seq: Some(target.seq),
            thread_id: None,
            turn_id: None,
            item_id: None,
        },
        before,
        after,
        truncated_before: before_start > 0,
        truncated_after: after_end < messages.len(),
    })
}

fn caller_can_read_agent(
    caller: &Caller,
    agents: &BTreeMap<String, AgentRow>,
    target: &str,
) -> bool {
    match caller {
        Caller::Coordinator => true,
        Caller::Run { agent_uuid, .. } => {
            let mut current = Some(target);
            for _ in 0..64 {
                let Some(id) = current else { break };
                if id == agent_uuid {
                    return true;
                }
                current = agents.get(id).and_then(|agent| agent.parent_agent_uuid.as_deref());
            }
            false
        }
    }
}

fn resolve_subagent(
    st: &crate::runtime::State,
    target: &str,
    caller: &Caller,
) -> Result<(AgentRow, VerifiedSession), RpcError> {
    let agents = &st.orchestration.core.state().agents;
    let agent = if let Some(agent) = agents.get(target) {
        agent.clone()
    } else {
        let mut matches: Vec<&AgentRow> = agents
            .values()
            .filter(|agent| agent.handle == target)
            .filter(|agent| caller_can_read_agent(caller, agents, &agent.agent_uuid))
            .collect();
        match matches.len() {
            0 => return Err(target_not_found(target)),
            1 => matches.remove(0).clone(),
            _ => {
                return Err(RpcError::invalid_params(format!(
                    "agent handle {target:?} is ambiguous; pass an agent UUID"
                )));
            }
        }
    };
    if !caller_can_read_agent(caller, agents, &agent.agent_uuid) {
        return Err(target_not_found(target));
    }
    let Some(session) = agent.session.as_ref() else {
        return Err(RpcError::new(
            crate::orchestration::conversation::KIND_UNRESOLVED,
            format!("agent {} has no verifiable native session reference", agent.agent_uuid),
            "legacy records without a session reference are not searchable",
        ));
    };
    let verified = codex::verify_session_ref(session)?;
    Ok((agent, verified))
}

fn sort_codex_messages(messages: &mut [CodexMessage], order: Order) {
    messages.sort_by(|left, right| {
        let combined = left
            .ts_ms
            .unwrap_or(0)
            .cmp(&right.ts_ms.unwrap_or(0))
            .then(left.turn_id.cmp(&right.turn_id))
            .then(left.item_id.cmp(&right.item_id));
        if order == Order::Ascending { combined } else { combined.reverse() }
    });
}

fn codex_item(message: &CodexMessage, query: &SearchQuery) -> ConversationItemView {
    let terms = matched_terms(query.query.as_deref(), &message.body);
    let (snippet, truncated) = snippet_for(&message.body, &terms);
    ConversationItemView {
        locator: message.locator(),
        role: Some(message.role.clone()),
        author: None,
        ts_ms: message.ts_ms,
        kind: None,
        snippet,
        truncated,
        matched_terms: terms,
        board_id: None,
        seq: None,
        thread_id: Some(message.thread_id.clone()),
        turn_id: Some(message.turn_id.clone()),
        item_id: Some(message.item_id.clone()),
    }
}

fn codex_context_item(message: &CodexMessage, full: bool) -> ConversationItemView {
    let (snippet, truncated) = if full { (message.body.clone(), false) } else { summarize(&message.body) };
    ConversationItemView {
        locator: message.locator(),
        role: Some(message.role.clone()),
        author: None,
        ts_ms: message.ts_ms,
        kind: None,
        snippet,
        truncated,
        matched_terms: Vec::new(),
        board_id: None,
        seq: None,
        thread_id: Some(message.thread_id.clone()),
        turn_id: Some(message.turn_id.clone()),
        item_id: Some(message.item_id.clone()),
    }
}

fn codex_search(
    state: &std::path::Path,
    session: &VerifiedSession,
    target: &str,
    caller: &Caller,
    p: &ConversationSearchParams,
    scope: Scope,
    query: &SearchQuery,
) -> Result<ConversationSearchResult, RpcError> {
    let (snapshot, all_messages, mut messages) = codex::read_and_search_codex_messages(
        session,
        query.query.as_deref(),
        query.role.as_deref(),
        query.start_ms,
        query.end_ms,
    )?;
    let revision = snapshot.items_revision.as_ref().ok_or_else(|| {
        RpcError::new(
            crate::orchestration::conversation::KIND_UNAVAILABLE,
            "Codex thread did not expose a verifiable itemsRevision",
            "retry the query",
        )
    })?;
    let source_version = revision_version(revision);
    let _ = crate::orchestration::conversation::index::ensure_codex(
        state,
        scope.name(),
        target,
        &source_version,
        &snapshot,
        &all_messages,
    )?;
    let authorization = format!("session={}", session.thread_id);
    let offset = match p.cursor.as_deref() {
        Some(raw) => {
            CursorState::decode(raw)?.check_binding(
                scope,
                target,
                query,
                &source_version,
                &caller.id(),
                &authorization,
            )?
        }
        None => 0,
    };
    sort_codex_messages(&mut messages, query.order);
    let total = messages.len();
    let start = offset.min(total);
    let end = start.saturating_add(query.limit).min(total);
    let items = messages[start..end].iter().map(|message| codex_item(message, query)).collect();
    let has_more = end < total;
    let next_cursor = has_more.then(|| {
        CursorState {
            scope: scope.name().to_string(),
            target: target.to_string(),
            signature: query.signature(),
            source_version: source_version.clone(),
            caller: caller.id(),
            authorization: authorization.clone(),
            offset: end,
        }
        .encode()
    });
    Ok(ConversationSearchResult {
        scope: scope.name().to_string(),
        source: "codex".to_string(),
        target: target.to_string(),
        source_version,
        items,
        next_cursor,
        has_more,
    })
}

fn codex_show(
    session: &VerifiedSession,
    target: &str,
    _caller: &Caller,
    p: &ConversationShowParams,
    scope: Scope,
) -> Result<ConversationShowResult, RpcError> {
    let (thread_id, turn_id, item_id) = codex::parse_codex_locator(&p.locator)?;
    if thread_id != session.thread_id {
        return Err(invalid_locator("locator thread does not match the resolved session"));
    }
    let (snapshot, mut messages) = codex::search_codex_messages(session, None, None, None, None)?;
    let revision = snapshot.items_revision.ok_or_else(|| {
        RpcError::new(
            crate::orchestration::conversation::KIND_UNAVAILABLE,
            "Codex thread did not expose a verifiable itemsRevision",
            "retry the query",
        )
    })?;
    sort_codex_messages(&mut messages, Order::Ascending);
    let position = messages
        .iter()
        .position(|message| message.turn_id == turn_id && message.item_id == item_id)
        .ok_or_else(|| {
            RpcError::new(
                "not_found",
                "the Codex item is not part of verifiable completed history",
                "use a locator returned by conversation search",
            )
        })?;
    let target_message = &messages[position];
    let before_start = position.saturating_sub(p.before);
    let before: Vec<ConversationItemView> =
        messages[before_start..position].iter().map(|message| codex_context_item(message, p.full)).collect();
    let after_end = position.saturating_add(1).saturating_add(p.after).min(messages.len());
    let after: Vec<ConversationItemView> =
        messages[position + 1..after_end].iter().map(|message| codex_context_item(message, p.full)).collect();
    Ok(ConversationShowResult {
        scope: scope.name().to_string(),
        source: "codex".to_string(),
        target: target.to_string(),
        source_version: revision_version(&revision),
        item: ConversationShowItem {
            locator: target_message.locator(),
            body: target_message.body.clone(),
            truncated: false,
            role: Some(target_message.role.clone()),
            author: None,
            ts_ms: target_message.ts_ms,
            kind: None,
            board_id: None,
            seq: None,
            thread_id: Some(target_message.thread_id.clone()),
            turn_id: Some(target_message.turn_id.clone()),
            item_id: Some(target_message.item_id.clone()),
        },
        before,
        after,
        truncated_before: before_start > 0,
        truncated_after: after_end < messages.len(),
    })
}

pub(in crate::api) async fn conversation_search(
    core: Ctx<'_>,
    p: ConversationSearchParams,
) -> Result<ConversationSearchResult, RpcError> {
    let (scope, query) = search_query(&p)?;
    let caller = resolve_caller(
        core,
        p.run_capability.as_deref(),
        p.run_generation,
        p.caller.as_deref(),
        p.coordinator_token.as_deref(),
    )?;
    if scope == Scope::Group {
        let dir = orch_dir(core);
        let st = core.lock();
        return group_search(&st, &core.paths.state, &dir, &caller, &p, scope, &query);
    }
    let (agent, session) = {
        let st = core.lock();
        resolve_subagent(&st, &p.target, &caller)?
    };
    codex_search(&core.paths.state, &session, &agent.agent_uuid, &caller, &p, scope, &query)
}

pub(in crate::api) async fn conversation_show(
    core: Ctx<'_>,
    p: ConversationShowParams,
) -> Result<ConversationShowResult, RpcError> {
    let scope = Scope::parse(&p.scope)?;
    if p.before > MAX_CONTEXT || p.after > MAX_CONTEXT {
        return Err(RpcError::invalid_params(format!(
            "before and after must each be at most {MAX_CONTEXT}"
        )));
    }
    let caller = resolve_caller(
        core,
        p.run_capability.as_deref(),
        p.run_generation,
        p.caller.as_deref(),
        p.coordinator_token.as_deref(),
    )?;
    if scope == Scope::Group {
        let dir = orch_dir(core);
        let st = core.lock();
        return group_show(&st, &dir, &caller, &p, scope);
    }
    let (agent, session) = {
        let st = core.lock();
        resolve_subagent(&st, &p.target, &caller)?
    };
    codex_show(&session, &agent.agent_uuid, &caller, &p, scope)
}
