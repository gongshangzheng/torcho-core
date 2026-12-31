//! Parents and children: news about a child is typed into its parent agent
//! as a marked note, only when the parent can take it and hasn't seen it.

use crate::input::{Step, paste};
use crate::rpc::RpcError;
use crate::runtime::{Core, State, now_ms};
use crate::terminals::{Terminal, parse_id};
use std::sync::Arc;
use std::time::Duration;

/// Work that can't happen on the thread that noticed it.
pub enum Job {
    /// Try to type pending notes into this parent.
    Notes(u32),
    /// The parent finished: end children that asked to die with it.
    Orphaned(u32),
    /// News for a parent on a core that dialed in (`desktop/t3`).
    NotesAfar(String),
    /// Persist Core's settle capture and record its report disposition outside `Core.state`.
    PersistReport { run_id: String, attempt: u32, captured: crate::orchestration::report::Captured },
    /// Converge an orphaned child run after proven exit outside `Core.state`.
    ConvergeOrphan { run_id: String, attempt: u32, captured: crate::orchestration::report::Captured },
    /// Verify a finished batch runtime Node's acceptance commands and settle it.
    VerifyBatchNode { scope: crate::orchestration::batch::BatchScopeKey, node_uuid: String, workspace_path: String },
    /// Launch the next queued Node on an Agent after its predecessor settled.
    PromoteQueuedBatchNode { scope: crate::orchestration::batch::BatchScopeKey, agent_uuid: String },
    /// Re-run compact_control for a Mode B handoff that restarted in Compacting with its source live.
    RecoverCompactingHandoff { handoff_id: String },
}

fn parent_id(t: &Terminal) -> Option<u32> {
    t.parent.as_deref().and_then(parse_id)
}

fn says(t: &Terminal, word: &str) -> bool {
    t.is_live() && crate::status::state(t) == Some(word)
}

fn blocked(t: &Terminal) -> bool {
    says(t, "blocked")
}

/// Blocked or errored: stuck in a way it can't report itself.
fn stuck(t: &Terminal) -> bool {
    blocked(t) || says(t, "error")
}

/// The last lines a plain program wrote, for its exit note: blanks dropped,
/// long lines cut, no control characters (the note is typed in).
pub(crate) fn last_lines(text: &str) -> Vec<String> {
    const LINES: usize = 20;
    const WIDTH: usize = 300;
    let mut lines: Vec<String> = text
        .lines()
        .rev()
        .map(|l| l.chars().filter(|c| !c.is_control() || *c == '\t').take(WIDTH).collect::<String>())
        .filter(|l| !l.trim().is_empty())
        .take(LINES)
        .collect();
    lines.reverse();
    lines
}

/// A parent can take a note: a live agent with current status, not on a dialog
/// (typing could answer it), with a program to type into. Never relies on the
/// sticky `reported` flag, which stays true after an agent exits back to a shell.
pub(crate) fn can_take_note(t: &Terminal) -> bool {
    t.is_live() && t.status.is_some() && !blocked(t) && t.check_program().is_ok()
}

/// A queued remote note for a local parent terminal.
/// Retained in `State.afar_notes` until delivered or pruned so total queued + in-flight
/// notes stay bounded at `MAX_AFAR_NOTES_PER_PARENT`.
#[derive(Clone)]
pub struct AfarNote {
    pub seq: u64,
    pub text: String,
    pub grant: String,
    pub(crate) peer: Option<crate::network::Peer>,
}

/// `t7 reviewer`: address, then name or template.
pub fn who(t: &Terminal) -> String {
    match t.name.as_ref().or(t.template.as_ref()) {
        Some(name) => format!("{} {name}", t.address),
        None => t.address.clone(),
    }
}

/// Keeps the trailing lines that fit in `budget` bytes (trimming from the front
/// so the final diagnostic survives). If even the last line alone exceeds `budget`,
/// keeps its valid UTF-8 suffix.
fn fit_tail_lines(lines: &[String], budget: usize) -> Vec<&str> {
    if lines.is_empty() || budget == 0 {
        return Vec::new();
    }
    let mut kept = Vec::new();
    let mut used = 0usize;
    for line in lines.iter().rev() {
        let sep = usize::from(!kept.is_empty());
        if used + sep + line.len() <= budget {
            kept.push(line.as_str());
            used += sep + line.len();
        } else {
            if kept.is_empty() {
                let mut start = line.len().saturating_sub(budget);
                while start < line.len() && !line.is_char_boundary(start) {
                    start += 1;
                }
                if start < line.len() {
                    kept.push(&line[start..]);
                }
            }
            break;
        }
    }
    kept.reverse();
    kept
}

/// What a child can't say itself: it is blocked, it hit an error, or it is
/// gone. Everything else it reports with hc send. `address`: the child as
/// its parent calls it (`rohan/t7` from another machine). `last`: the last
/// lines of a plain program that ended, shown before where to read more.
fn note(t: &Terminal, address: &str, last: &[String], max_bytes: Option<usize>) -> String {
    let status = crate::status::active(t);
    let (what, look) = if blocked(t) {
        let kind = status.and_then(|s| s.kind.as_deref()).unwrap_or("waiting");
        (format!("is blocked ({kind})"), "See")
    } else if stuck(t) {
        match status.and_then(|s| s.msg.lines().next()).map(|m| m.trim_end_matches('.')).filter(|m| !m.is_empty()) {
            Some(msg) => (format!("hit an error: {}", msg.chars().take(200).collect::<String>()), "See"),
            None => ("hit an error".into(), "See"),
        }
    } else {
        let how = match (t.exit_code, t.signal) {
            (Some(code), _) => format!("exit {code}"),
            (_, Some(sig)) => format!("signal {sig}"),
            _ => t.reason.clone().unwrap_or_else(|| "ended".into()),
        };
        (format!("exited ({how})"), "Read")
    };
    let name = t.name.as_ref().or(t.template.as_ref()).map(|n| format!(" {n}")).unwrap_or_default();
    let head = format!("<hc>{address}{name} {what}");
    let tail = format!("{look}: hc read {address}</hc>");
    let kept: Vec<&str> = match max_bytes {
        Some(limit) => {
            let overhead = head.len() + ". Last lines:\n\n".len() + tail.len();
            fit_tail_lines(last, limit.saturating_sub(overhead))
        }
        None => last.iter().map(String::as_str).collect(),
    };
    if kept.is_empty() {
        format!("{head}. {tail}")
    } else {
        format!("{head}. Last lines:\n{}\n{tail}", kept.join("\n"))
    }
}

fn verify_record_for<'a>(st: &'a State, address: &str) -> Option<&'a crate::orchestration::run::Run> {
    st.orchestration
        .core
        .runs()
        .values()
        .filter(|record| {
            record.terminal.as_deref() == Some(address)
                && record.verify.as_ref().is_some_and(|verify| verify.notified_ms.is_none())
        })
        .max_by_key(|record| record.updated_ms)
}

fn pending_verify_header(st: &State, t: &Terminal) -> Option<String> {
    let record = verify_record_for(st, &t.address)?;
    let verify = record.verify.as_ref()?;
    let handle = st
        .orchestration
        .core
        .state()
        .nodes
        .get(&record.node_uuid)
        .map(|node| node.handle.clone())
        .unwrap_or_else(|| record.task.leaf.clone());
    let summary = if verify.summary.trim().is_empty() {
        verify.commit.chars().take(7).collect::<String>()
    } else {
        verify.summary.trim().to_string()
    };
    Some(crate::orchestration::verify_state::header(&handle, &summary))
}

fn has_pending_verify(st: &State, t: &Terminal) -> bool {
    verify_record_for(st, &t.address).is_some()
}

fn hint_target_for(st: &State, t: &Terminal) -> Option<(std::path::PathBuf, String)> {
    if stuck(t) && t.is_live() {
        return None;
    }
    let record = st
        .orchestration
        .core
        .runs()
        .values()
        .filter(|record| record.terminal.as_deref() == Some(t.address.as_str()))
        .max_by_key(|record| record.updated_ms)?;
    crate::orchestration::graph::unlocked_hint_target(record, &st.orchestration.workspaces)
}

impl Core {
    /// Undelivered round-end notes for the long-lived or non-chain when_done
    /// run bound to `t`, one per round, each carrying that round's captured
    /// final lines. Empty when the terminal has no such run or every round was
    /// delivered.
    fn round_notes(st: &State, t: &Terminal) -> Vec<String> {
        let Some(record) = st.orchestration.core.runs().values().find(|r| {
            r.terminal.as_deref() == Some(t.address.as_str())
                && (r.is_long_lived()
                    || (r.chain.is_none() && r.reclaim_policy == crate::orchestration::run::ReclaimPolicy::WhenDone))
        }) else {
            return Vec::new();
        };
        record
            .rounds
            .iter()
            .filter(|r| r.delivered_ms.is_none())
            .map(|r| {
                let last = r.final_text.lines().rfind(|l| !l.trim().is_empty()).unwrap_or("(no output)");
                let name = t.name.as_ref().or(t.template.as_ref()).map(|n| format!(" {n}")).unwrap_or_default();
                format!(
                    "<hc>{}{} round {} ended ({}). Final: {}\n{}\nRead: hc read {}</hc>",
                    t.address, name, r.round, r.state, last, r.final_text, t.address
                )
            })
            .collect()
    }

    /// The note about child `id`, called `address` by its parent.
    fn note_for(
        &self,
        st: &State,
        id: u32,
        address: &str,
        max_bytes: Option<usize>,
        unlocked_hint: Option<&str>,
    ) -> String {
        let t = &st.reg.terminals[&id];
        let hint = if stuck(t) && t.is_live() {
            None
        } else {
            unlocked_hint.map(str::trim).filter(|h| !h.is_empty())
        };
        let hint_reserve = hint.map_or(0, |h| 1 + h.len());
        let header = pending_verify_header(st, t);
        let rounds = Self::round_notes(st, t);
        if !rounds.is_empty() {
            let mut text = rounds.join("\n");
            if let Some(header) = &header {
                text = format!("{header}\n{text}");
            }
            let body = match max_bytes {
                Some(limit) => {
                    let body_limit = limit.saturating_sub(hint_reserve);
                    if text.len() > body_limit {
                        // Keep the newest round whole within the remote cap.
                        let last = rounds.last().expect("one round");
                        let budget = body_limit.saturating_sub(header.as_ref().map_or(0, |h| h.len() + 1));
                        let trimmed = fit_tail_lines(std::slice::from_ref(last), budget).join("\n");
                        match header.as_deref() {
                            Some(header) => format!("{header}\n{trimmed}"),
                            None => trimmed,
                        }
                    } else {
                        text
                    }
                }
                None => text,
            };
            return crate::orchestration::graph::append_unlocked_task_hint(body, hint);
        }
        // Any end the parent hasn't seen is news, a success too: a background
        // build that worked is what it waits to hear. A plain program's shows its last lines.
        let last = match !t.is_live() && !t.reported {
            true => last_lines(&self.screen_text(st, id).unwrap_or_default()),
            false => Vec::new(),
        };
        let base = note(t, address, &last, max_bytes.map(|limit| limit.saturating_sub(hint_reserve)));
        let body = match header {
            Some(header) if t.is_live() => header,
            Some(header) => {
                let text = format!("{header}\n{base}");
                match max_bytes {
                    Some(limit) if text.len() > limit.saturating_sub(hint_reserve) => header,
                    _ => text,
                }
            }
            None => base,
        };
        crate::orchestration::graph::append_unlocked_task_hint(body, hint)
    }

    /// Something notable happened to `id` (a turn ended, it got stuck, it exited).
    pub fn news(&self, st: &mut State, id: u32) {
        let Some(t) = st.reg.terminals.get_mut(&id) else { return };
        t.news += 1;
        if std::mem::take(&mut t.told_parent) && !stuck(t) && t.is_live() {
            t.seen = t.news; // a turn that ended after reporting to the parent
        }
        match (parent_id(t), &t.parent) {
            (Some(p), _) if t.notify => drop(self.jobs.send(Job::Notes(p))),
            (None, Some(afar)) if t.notify => {
                let parent = afar.clone();
                drop(self.jobs.send(Job::NotesAfar(crate::remote::stable_address(st, &parent))));
            }
            _ => {}
        }
    }

    /// The caller looked at `id`; if it is the parent, that news is seen.
    pub fn saw(&self, caller: Option<&str>, id: u32) {
        let mut st = self.lock();
        let caller = caller.map(|c| crate::remote::display_address(&st, c));
        if let Some(t) = st.reg.terminals.get_mut(&id)
            && caller.is_some()
            && t.parent == caller
            && t.seen < t.news
        {
            t.seen = t.news;
            t.seen_ms = Some(now_ms());
            self.save(&st);
        }
    }

    /// Text from the agent `from` (a caller address) to the agent `to`, wrapped in
    /// a tag that says who sent it. As is when either isn't an agent: a person,
    /// a shell, a dialog. `reach`: also say how to answer (a worker's first message).
    pub fn tagged(&self, from: Option<&str>, to: u32, text: &str, reach: bool) -> String {
        // `notes = false`: nothing hc adds on its own, tags included.
        if !self.notes_on() {
            return text.to_string();
        }
        let st = self.lock();
        let sender = from.and_then(parse_id).filter(|f| *f != to).and_then(|f| st.reg.terminals.get(&f));
        let target = st.reg.terminals.get(&to);
        // A child on another machine calling back (`rohan/t7`), not a shell there (`rohan/ppid:12`).
        if let Some(afar) = from.filter(|f| f.rsplit_once('/').is_some_and(|(_, local)| parse_id(local).is_some()))
            && target.is_some_and(|t| t.status.is_some())
        {
            let afar = crate::remote::display_address(&st, afar);
            return format!("<hc from=\"{afar}\">{text}</hc>");
        }
        match sender.filter(|s| s.reported && target.is_some_and(|t| t.reported)) {
            Some(s) if reach => {
                format!("<hc from=\"{}\" reach=\"hc send {} when done or stuck\">{text}</hc>", who(s), s.address)
            }
            Some(s) => format!("<hc from=\"{}\">{text}</hc>", who(s)),
            None => text.to_string(),
        }
    }

    /// Children of `parent` that are stuck or gone with news it hasn't seen,
    /// been told, or isn't already waiting for.
    fn unseen(&self, st: &State, address: &str) -> Vec<u32> {
        let key = crate::remote::stable_address(st, address);
        st.reg
            .terminals
            .values()
            .filter(|t| t.parent.as_deref() == Some(address) && t.notify)
            .filter(|t| {
                let noisy =
                    t.news > t.seen.max(t.noted) && (stuck(t) || !t.is_live() || !Self::round_notes(st, t).is_empty());
                noisy || has_pending_verify(st, t)
            })
            .filter(|t| !st.waited_removals.contains(&t.id()) && !st.waiting.contains_key(&(key.clone(), t.id())))
            .map(Terminal::id)
            .collect()
    }

    /// Runs jobs for as long as the core runs.
    pub async fn run_jobs(self: Arc<Self>, mut jobs: tokio::sync::mpsc::UnboundedReceiver<Job>) {
        while let Some(job) = jobs.recv().await {
            match job {
                Job::Notes(parent) => {
                    let start = self.lock().note_tasks.insert(parent);
                    if start {
                        tokio::spawn(self.clone().deliver_notes(parent));
                    }
                }
                Job::NotesAfar(parent) => {
                    let (parent, targets): (String, Vec<(u32, std::path::PathBuf, String)>) = {
                        let mut st = self.lock();
                        let parent = crate::remote::display_address(&st, &parent);
                        let Some((called, network)) = crate::remote::called_there(&st, &parent) else { continue };
                        let kids = self.unseen(&st, &parent);
                        if kids.is_empty() {
                            continue;
                        }
                        let targets: Vec<(u32, std::path::PathBuf, String)> = kids
                            .iter()
                            .filter_map(|id| {
                                let t = st.reg.terminals.get(id)?;
                                let (checkout, change) = hint_target_for(&st, t)?;
                                Some((*id, checkout, change))
                            })
                            .collect();
                        if targets.is_empty() {
                            let notes: Vec<String> = kids
                                .iter()
                                .map(|id| {
                                    self.note_for(
                                        &st,
                                        *id,
                                        &format!("{called}/{}", crate::terminals::address(*id)),
                                        network.then_some(crate::remote::MAX_AFAR_NOTE_BYTES),
                                        None,
                                    )
                                })
                                .collect();
                            for id in &kids {
                                let t = st.reg.terminals.get_mut(id).expect("listed");
                                t.noted = t.noted.max(t.news);
                            }
                            self.save(&st);
                            crate::remote::tell_peer(&self, &mut st, &parent, &notes);
                            continue;
                        }
                        (parent, targets)
                    };
                    let core = self.clone();
                    tokio::spawn(async move {
                        let mut hints = std::collections::BTreeMap::new();
                        for (id, checkout, change) in targets {
                            if let Some(hint) =
                                crate::orchestration::graph::query_unlocked_task_hint_async(&checkout, &change).await
                            {
                                hints.insert(id, hint);
                            }
                        }
                        let mut st = core.lock();
                        let parent = crate::remote::display_address(&st, &parent);
                        let Some((called, network)) = crate::remote::called_there(&st, &parent) else { return };
                        let kids = core.unseen(&st, &parent);
                        if kids.is_empty() {
                            return;
                        }
                        let notes: Vec<String> = kids
                            .iter()
                            .map(|id| {
                                core.note_for(
                                    &st,
                                    *id,
                                    &format!("{called}/{}", crate::terminals::address(*id)),
                                    network.then_some(crate::remote::MAX_AFAR_NOTE_BYTES),
                                    hints.get(&id).map(String::as_str),
                                )
                            })
                            .collect();
                        for id in &kids {
                            let t = st.reg.terminals.get_mut(id).expect("listed");
                            t.noted = t.noted.max(t.news);
                        }
                        core.save(&st);
                        crate::remote::tell_peer(&core, &mut st, &parent, &notes);
                    });
                }
                Job::Orphaned(parent) => {
                    let address = crate::terminals::address(parent);
                    let (kids, marked) = {
                        let mut st = self.lock();
                        let state = &mut *st;
                        let marked = crate::orchestration::run::orphan::mark_parent_exited(
                            &mut state.orchestration.core,
                            &state.orchestration.workspaces,
                            &address,
                            now_ms(),
                        );
                        if marked {
                            crate::orchestration::docs::publish(&self, state);
                            self.save(state);
                        }
                        let kids: Vec<u32> = st
                            .reg
                            .terminals
                            .values()
                            .filter(|t| {
                                t.is_live() && t.die_with_parent && t.parent.as_deref() == Some(address.as_str())
                            })
                            .map(Terminal::id)
                            .collect();
                        st.killing.extend(&kids);
                        (kids, marked)
                    };
                    let core = self.clone();
                    tokio::spawn(async move {
                        if marked || !kids.is_empty() {
                            let _ = core.flush_saved().await;
                        }
                        core.kill(&kids).await;
                    });
                }
                Job::PersistReport { run_id, attempt, captured } => {
                    let core = self.clone();
                    tokio::spawn(async move {
                        crate::orchestration::report::persist_captured(&core, &run_id, attempt, &captured).await;
                    });
                }
                Job::ConvergeOrphan { run_id, attempt, captured } => {
                    let core = self.clone();
                    tokio::spawn(async move {
                        crate::orchestration::run::orphan::converge(core, run_id, attempt, captured).await;
                    });
                }
                Job::VerifyBatchNode { scope, node_uuid, workspace_path } => {
                    let core = self.clone();
                    tokio::spawn(async move {
                        crate::orchestration::batch_finish::verify_node(
                            core,
                            crate::orchestration::batch_finish::VerifyBatchNode { scope, node_uuid, workspace_path },
                        )
                        .await;
                    });
                }
                Job::PromoteQueuedBatchNode { scope, agent_uuid } => {
                    let core = self.clone();
                    tokio::spawn(async move {
                        crate::api::promote_batch_node(core, scope, agent_uuid).await;
                    });
                }
                Job::RecoverCompactingHandoff { handoff_id } => {
                    let core = self.clone();
                    tokio::spawn(async move {
                        crate::api::recover_compacting_handoff(core, handoff_id).await;
                    });
                }
            }
        }
    }

    /// Types notes into `parent` whenever it can take them, until there are none.
    fn notes_on(&self) -> bool {
        crate::config::load(&self.paths.config).map(|c| c.notes.unwrap_or(true)).unwrap_or(true)
    }

    async fn deliver_notes(self: Arc<Self>, parent: u32) {
        let enabled = self.notes_on();
        loop {
            let ready = |st: &State| st.reg.terminals.get(&parent).is_none_or(|t| !t.is_live() || can_take_note(t));
            while !self.wait_for(Duration::from_secs(60), ready).await {}
            let alive = self.lock().reg.terminals.get(&parent).is_some_and(|t| t.is_live());
            if !alive || !enabled {
                break;
            }
            match self.type_note(parent).await {
                Ok(true) => continue,
                Ok(false) => {}
                Err(_) => continue, // it got busy while we waited for quiet: try again
            }
            let mut st = self.lock();
            if self.unseen(&st, &crate::terminals::address(parent)).is_empty() && !st.afar_notes.contains_key(&parent) {
                st.note_tasks.remove(&parent);
                return;
            }
        }
        self.lock().note_tasks.remove(&parent);
    }

    /// One batch of notes, built at typing time so stale news is dropped.
    /// Keeps pending remote notes in `State.afar_notes` until delivered so the per-parent
    /// cap covers in-flight retries, and drops notes whose sender peer has ended.
    async fn type_note(&self, parent: u32) -> Result<bool, RpcError> {
        let targets: Vec<(u32, std::path::PathBuf, String)> = {
            let st = self.lock();
            if !st.reg.terminals.get(&parent).is_some_and(can_take_note) {
                return Err(RpcError::new("busy", "the parent got busy", ""));
            }
            self.unseen(&st, &crate::terminals::address(parent))
                .into_iter()
                .filter_map(|id| {
                    let t = st.reg.terminals.get(&id)?;
                    let (checkout, change) = hint_target_for(&st, t)?;
                    Some((id, checkout, change))
                })
                .collect()
        };
        let mut hints = std::collections::BTreeMap::new();
        for (id, checkout, change) in targets {
            if let Some(hint) = crate::orchestration::graph::query_unlocked_task_hint_async(&checkout, &change).await {
                hints.insert(id, hint);
            }
        }
        let quiet = crate::config::delivery(&self.paths.config).notes_quiet.unwrap_or_else(crate::input::quiet);
        let typed = self
            .type_in(parent, quiet, true, |st, t| {
                if !can_take_note(t) {
                    return Err(RpcError::new("busy", "the parent got busy", ""));
                }
                let kids = self.unseen(st, &crate::terminals::address(parent));
                let mut text: Vec<String> = kids
                    .iter()
                    .map(|id| {
                        self.note_for(
                            st,
                            *id,
                            &st.reg.terminals[id].address,
                            None,
                            hints.get(id).map(String::as_str),
                        )
                    })
                    .collect();
                let mut delivered_seqs = Vec::new();
                let mut stale_seqs = Vec::new();
                if let Some(notes) = st.afar_notes.get(&parent) {
                    for note in notes {
                        if !t.afar.contains(&note.grant)
                            || note.peer.as_ref().is_some_and(crate::network::Peer::is_ended)
                        {
                            stale_seqs.push(note.seq);
                            continue;
                        }
                        text.push(note.text.clone());
                        delivered_seqs.push(note.seq);
                    }
                }
                if kids.is_empty() && delivered_seqs.is_empty() {
                    return Ok(((Vec::new(), delivered_seqs, stale_seqs), Vec::new()));
                }
                let told = kids.iter().map(|id| (*id, st.reg.terminals[id].news)).collect();
                let bracketed = st.screens.get(&parent).is_some_and(|s| s.dec_mode(2004));
                let steps = vec![
                    Step::Write(paste(bracketed, &text.join("\n"))),
                    Step::Pause(crate::input::PASTE_GAP),
                    Step::Write(b"\r".to_vec()),
                ];
                Ok(((told, delivered_seqs, stale_seqs), steps))
            })
            .await;
        let (told, delivered_seqs, stale_seqs) = match typed {
            Ok(out) => out,
            Err(e) => {
                {
                    let mut st = self.lock();
                    let afar = st.reg.terminals.get(&parent).map(|t| t.afar.clone());
                    if let Some(queue) = st.afar_notes.get_mut(&parent) {
                        match afar {
                            Some(afar) => queue.retain(|n| {
                                afar.contains(&n.grant) && !n.peer.as_ref().is_some_and(crate::network::Peer::is_ended)
                            }),
                            None => queue.clear(),
                        }
                        if queue.is_empty() {
                            st.afar_notes.remove(&parent);
                        }
                    }
                }
                if e.kind == "busy" {
                    tokio::time::sleep(Duration::from_millis(250)).await;
                }
                return Err(e);
            }
        };
        let sent_afar = !delivered_seqs.is_empty();
        let mut st = self.lock();
        if (!delivered_seqs.is_empty() || !stale_seqs.is_empty())
            && let Some(queue) = st.afar_notes.get_mut(&parent)
        {
            queue.retain(|n| !delivered_seqs.contains(&n.seq) && !stale_seqs.contains(&n.seq));
            if queue.is_empty() {
                st.afar_notes.remove(&parent);
            }
        }
        for (id, news) in &told {
            if let Some(t) = st.reg.terminals.get_mut(id) {
                t.noted = t.noted.max(*news);
            }
        }
        // Rounds typed with this batch are delivered; rounds never typed
        // (parent busy, gone, or notes off) stay undelivered on the record.
        let now = now_ms();
        let told_addresses: Vec<String> =
            told.iter().filter_map(|(id, _)| st.reg.terminals.get(id)).map(|t| t.address.clone()).collect();
        let mut record_marks = false;
        for record in st.orchestration.core.state_mut().runs.values_mut() {
            let mut changed = false;
            if record.terminal.as_deref().is_some_and(|a| told_addresses.iter().any(|t| t == a)) {
                for round in &mut record.rounds {
                    if round.delivered_ms.is_none() {
                        round.delivered_ms = Some(now);
                        record_marks = true;
                        changed = true;
                    }
                }
                if let Some(verify) = record.verify.as_mut()
                    && verify.notified_ms.is_none()
                {
                    verify.notified_ms = Some(now);
                    record_marks = true;
                    changed = true;
                }
            }
            if changed {
                record.revision = record.revision.saturating_add(1);
            }
        }
        let _ = record_marks;
        st.orchestration.save_dirty();
        self.save(&st);
        Ok(!told.is_empty() || sent_afar)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::terminals::{NewTerminal, Registry};

    #[test]
    fn notes_say_what_happened_and_where_to_look() {
        let mut r = Registry::default();
        let id = r
            .create(NewTerminal { name: Some("reviewer".into()), argv: vec!["x".into()], ..Default::default() }, 0)
            .unwrap();
        let t = r.terminals.get_mut(&id).unwrap();
        t.turn = 2;
        t.status = Some(crate::status::Status {
            state: "done".into(),
            kind: None,
            progress: None,
            app: String::new(),
            title: String::new(),
            msg: String::new(),
        });
        t.status.as_mut().unwrap().state = "blocked".into();
        t.status.as_mut().unwrap().kind = Some("permission".into());
        assert_eq!(note(t, "t1", &[], None), "<hc>t1 reviewer is blocked (permission). See: hc read t1</hc>");
        t.status.as_mut().unwrap().state = "error".into();
        t.status.as_mut().unwrap().msg = format!("rate limited\n{}", "x".repeat(500));
        assert_eq!(
            note(t, "t1", &[], None),
            "<hc>t1 reviewer hit an error: rate limited. See: hc read t1</hc>",
            "its first line"
        );
        t.status.as_mut().unwrap().msg.clear();
        assert_eq!(note(t, "t1", &[], None), "<hc>t1 reviewer hit an error. See: hc read t1</hc>");
        r.finish(id, Some(3), None, "exited", 1);
        assert_eq!(
            note(&r.terminals[&id], "vps/t1", &[], Some(crate::remote::MAX_AFAR_NOTE_BYTES)),
            "<hc>vps/t1 reviewer exited (exit 3). Read: hc read vps/t1</hc>"
        );
        let last = last_lines("a\n\n  \nb\x1b[201~\tc\n");
        assert_eq!(last, ["a", "b[201~\tc"], "blanks and control characters dropped");
        assert_eq!(
            note(&r.terminals[&id], "t1", &last, None),
            "<hc>t1 reviewer exited (exit 3). Last lines:\na\nb[201~\tc\nRead: hc read t1</hc>"
        );
    }

    #[test]
    fn long_exit_note_trims_output_from_front_and_keeps_identity_diagnostic_and_read_hint() {
        let mut r = Registry::default();
        let id = r.create(NewTerminal { argv: vec!["sh".into()], ..Default::default() }, 0).unwrap();
        r.finish(id, Some(1), None, "exited", 1);
        let mut lines: Vec<String> = (1..=20).map(|i| format!("early-{i:02}: {}", "x".repeat(240))).collect();
        lines.push("FINAL DIAGNOSTIC: build failed at main.rs:42".into());
        // Local parent (`None`): keeps all lines under existing line-count/width limits without 4 KiB trimming.
        let local = note(&r.terminals[&id], "t1", &lines, None);
        assert!(local.len() > crate::remote::MAX_AFAR_NOTE_BYTES);
        assert!(local.contains("early-01:"));
        assert!(local.contains("FINAL DIAGNOSTIC: build failed at main.rs:42"));

        // Remote parent (`Some(MAX_AFAR_NOTE_BYTES)`): trims from the front so identity, diagnostic, and read hint fit.
        let rendered = note(&r.terminals[&id], "vps/t1", &lines, Some(crate::remote::MAX_AFAR_NOTE_BYTES));
        assert!(rendered.len() <= crate::remote::MAX_AFAR_NOTE_BYTES, "len={}", rendered.len());
        assert!(rendered.starts_with("<hc>vps/t1 exited (exit 1). Last lines:\n"));
        assert!(rendered.contains("FINAL DIAGNOSTIC: build failed at main.rs:42"));
        assert!(rendered.ends_with("\nRead: hc read vps/t1</hc>"));
        assert!(!rendered.contains("early-01:"), "earliest lines should be trimmed from the front");

        // Even a single oversized multibyte line keeps its valid UTF-8 suffix plus identity and read hint.
        let huge_single = vec![format!("{}TAIL_OK", "é".repeat(3000))];
        let rendered_huge = note(&r.terminals[&id], "vps/t1", &huge_single, Some(crate::remote::MAX_AFAR_NOTE_BYTES));
        assert!(rendered_huge.len() <= crate::remote::MAX_AFAR_NOTE_BYTES);
        assert!(rendered_huge.contains("TAIL_OK"));
        assert!(rendered_huge.ends_with("\nRead: hc read vps/t1</hc>"));
    }

    #[test]
    fn verify_header_names_handle_short_hash_subject_and_reminder_once() {
        let mut st = State::default();
        let id = st.reg.create(NewTerminal { argv: vec!["x".into()], ..Default::default() }, 0).unwrap();
        let address = st.reg.terminals[&id].address.clone();
        let mut record = crate::orchestration::run::sample_record(crate::orchestration::core_sm::NodeState::Verifying);
        record.terminal = Some(address);
        record.verify = Some(crate::orchestration::run::VerifyRecord {
            commit: "abcdef0123456789abcdef0123456789abcdef01".into(),
            summary: "abcdef0 seed commit".into(),
            entered_ms: Some(1000),
            notified_ms: None,
        });
        let node_uuid = record.node_uuid.clone();
        let run_uuid = record.run_id.clone();
        st.orchestration.core.put_run(record).unwrap();
        st.orchestration
            .core
            .insert_node(crate::orchestration::core_sm::NodeRow {
                node_uuid,
                handle: "node-1".into(),
                node_kind: crate::orchestration::core_sm::NodeKind::Task,
                title: "test node".into(),
                summary: "test node summary".into(),
                revision: 0,
                state: crate::orchestration::core_sm::NodeState::Verifying,
                attempt: 1,
                queue_reservation: None,
                wait: None,
                park_cause: None,
                code_writers: Default::default(),
                deterministic_receipt: None,
                decision_cursor: None,
            })
            .unwrap();
        let header = pending_verify_header(&st, &st.reg.terminals[&id]);
        assert_eq!(header.as_deref(), Some("[VERIFY] node-1 · abcdef0 seed commit · Ready for independent verifier."));
        assert!(has_pending_verify(&st, &st.reg.terminals[&id]));
        st.orchestration
            .core
            .state_mut()
            .runs
            .get_mut(&run_uuid)
            .expect("record")
            .verify
            .as_mut()
            .expect("verify")
            .notified_ms = Some(2000);
        assert_eq!(pending_verify_header(&st, &st.reg.terminals[&id]), None);
        assert!(!has_pending_verify(&st, &st.reg.terminals[&id]));
    }

    #[test]
    fn a_kept_parent_without_a_program_takes_no_note_until_it_has_one() {
        let mut r = Registry::default();
        let id = r.create(NewTerminal { argv: vec!["x".into()], keep: true, ..Default::default() }, 0).unwrap();
        let idle = crate::status::Status {
            state: "idle".into(),
            kind: None,
            progress: None,
            app: String::new(),
            title: String::new(),
            msg: String::new(),
        };
        let t = r.terminals.get_mut(&id).unwrap();
        t.reported = true;
        t.pid = Some(42);
        // Sticky `reported` without a live status (agent exited back to shell) must NOT take notes.
        assert!(!can_take_note(t));
        t.status = Some(idle.clone());
        assert!(can_take_note(t));
        for reason in ["signaled", "spawn_pending"] {
            t.pid = None;
            t.reason = Some(reason.into());
            assert!(!can_take_note(t), "{reason}: typing would fail, and the delivery loop would retry at once");
        }
        t.pid = Some(43);
        t.reason = None;
        t.reported = false; // a fresh shell, as recovery leaves it
        t.status = None;
        assert!(!can_take_note(t));
        t.reported = true;
        t.status = Some(idle);
        assert!(can_take_note(t), "its new program reported");
    }

    #[test]
    fn hint_target_skips_live_stuck_and_direct_runs_and_remote_cap_preserves_trailing_hint() {
        let mut st = State::default();
        let id = st.reg.create(NewTerminal { argv: vec!["sh".into()], ..Default::default() }, 0).unwrap();
        let addr = st.reg.terminals[&id].address.clone();
        st.orchestration.workspaces.workspaces.insert(
            "ws-1".into(),
            crate::orchestration::types::WorkspaceRecord {
                workspace_id: "ws-1".into(),
                generation: 1,
                repo_id: "repo-1".into(),
                path: "/repo/wt-1".into(),
                branch: "main".into(),
                created_ms: 0,
                common_dir: "/repo/.git".into(),
                name: "wt-1".into(),
            },
        );
        let mut record = crate::orchestration::run::sample_record(crate::orchestration::core_sm::NodeState::Active);
        record.terminal = Some(addr.clone());
        record.workspace_id = Some("ws-1".into());
        record.task = crate::orchestration::run::TaskRef::openspec("fix-audio-sync", "leaf-1");
        let run_id = record.run_id.clone();
        st.orchestration.core.put_run(record).unwrap();

        st.reg.terminals.get_mut(&id).unwrap().status = Some(crate::status::Status {
            state: "blocked".into(),
            kind: Some("permission".into()),
            progress: None,
            app: String::new(),
            title: String::new(),
            msg: String::new(),
        });
        assert_eq!(hint_target_for(&st, &st.reg.terminals[&id]), None, "live blocked omits hint");

        st.reg.finish(id, Some(0), None, "exited", 10);
        assert_eq!(
            hint_target_for(&st, &st.reg.terminals[&id]),
            Some((std::path::PathBuf::from("/repo/wt-1"), "fix-audio-sync".into()))
        );

        st.orchestration.core.state_mut().runs.get_mut(&run_id).unwrap().task =
            crate::orchestration::run::TaskRef::direct("direct-1", None);
        assert_eq!(hint_target_for(&st, &st.reg.terminals[&id]), None, "direct run omits hint");

        let hint = crate::orchestration::graph::format_unlocked_task_hint("fix-audio-sync", 2).unwrap();
        let mut lines: Vec<String> = (1..=20).map(|i| format!("early-{i:02}: {}", "x".repeat(240))).collect();
        lines.push("FINAL LINE".into());
        let base = note(
            &st.reg.terminals[&id],
            "vps/t1",
            &lines,
            Some(crate::remote::MAX_AFAR_NOTE_BYTES.saturating_sub(1 + hint.len())),
        );
        let full = crate::orchestration::graph::append_unlocked_task_hint(base, Some(&hint));
        assert!(full.len() <= crate::remote::MAX_AFAR_NOTE_BYTES, "len={}", full.len());
        assert!(full.contains("FINAL LINE"));
        assert!(full.ends_with(&format!("</hc>\n{hint}")));
    }
}
