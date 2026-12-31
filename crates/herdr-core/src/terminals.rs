//! Terminal records: ids, names, labels, lifecycle facts and retention.
//! Pure state, no IO; the core persists `Registry` as JSON.

use crate::rpc::RpcError;
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};

pub const RETAIN_MS: u64 = 24 * 60 * 60 * 1000;
pub const MAX_FINISHED: usize = 500;
pub const KEEP_RETRY_MS: u64 = 1500;
pub const SPACE_LABEL: &str = "herdr.space";
pub const CHILD_LABEL_SPACE: &str = "torcho.children";
pub const KIND_LABEL_TAKEN: &str = "label_taken";
pub const KIND_LABEL_FORBIDDEN: &str = "forbidden";

#[derive(Serialize, Deserialize, JsonSchema, Clone, Copy, Debug, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum LabelSource {
    Generated,
    Caller,
    Workspace,
    Dispatch,
}

#[derive(Serialize, Deserialize, JsonSchema, Clone, Debug, PartialEq, Eq)]
pub struct TerminalLabel {
    pub label: String,
    pub space: String,
    pub source: LabelSource,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub owner: Option<String>,
    pub terminal_id: String,
}

fn sized_by_default() -> bool {
    true
}

#[derive(Serialize, Deserialize, JsonSchema, Clone, Debug, PartialEq)]
pub struct Terminal {
    /// `t7`: this terminal forever on this core.
    pub address: String,
    pub name: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub terminal_label: Option<TerminalLabel>,
    pub labels: BTreeMap<String, String>,
    pub argv: Vec<String>,
    pub cwd: String,
    /// Recover a lost terminal in place using its OSC 7577 resume command or a shell. Ordinary exits and kills are final.
    pub keep: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_cwd: Option<String>,
    /// Only caller overrides, never the inherited core environment.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub restart_env: BTreeMap<String, String>,
    pub restart_after_ms: u64,
    pub restart_delay_ms: u64,
    pub program_started_ms: Option<u64>,
    /// "live" or "finished".
    pub state: String,
    pub pid: Option<u32>,
    pub exit_code: Option<i32>,
    pub signal: Option<i32>,
    /// Why its program ended or is pending (`spawn_pending` means its initial
    /// spawn timed out, but the holder may still be starting it):
    /// exited, killed, server_stop, host_shutdown (Windows
    /// is ending the session, including logout), signaled (a kept program
    /// died by signal without an exit code), holder_lost (its holder
    /// died), stopped_by_restart (nothing ran it any more after a restart).
    pub reason: Option<String>,
    pub created_ms: u64,
    pub finished_ms: Option<u64>,
    /// "exact", or "inexact" after a core crash (older history may be missing).
    pub screen: String,
    pub cols: u16,
    pub rows: u16,
    /// A launch size or viewer has set the grid at least once.
    #[serde(default = "sized_by_default")]
    pub(crate) sized: bool,
    /// Which terminal the program believes it runs in (TERM_PROGRAM and
    /// version), fixed at start; XTVERSION answers with it.
    pub identity: String,
    /// The program's own word for what it's doing (OSC 7501 root record);
    /// null if it never said, or after it exited.
    pub status: Option<crate::status::Status>,
    /// When that word last changed, ms since the epoch; null if it never said.
    pub status_ms: Option<u64>,
    /// Other 7501 records by id (programs reporting on several things).
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub records: BTreeMap<String, crate::status::Status>,
    /// Goes up each time the status leaves `working`.
    pub turn: u64,
    /// A sent launch task still awaiting its first completed turn (private).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub first_task_turn: Option<u64>,
    /// Whether the program ever sent a 7501 report.
    pub reported: bool,
    pub title: String,
    /// The terminal that started it (`t3`), set once at start.
    pub parent: Option<String>,
    /// Its parent gets notes about it (see `--no-notify`).
    pub notify: bool,
    pub die_with_parent: bool,
    /// Removed right after it exits (once a waiting parent has the exit code).
    pub rm: bool,
    /// Notable events so far: turns that ended, blocks, the exit.
    pub news: u64,
    /// How many of those its parent has seen (read, get, wait, send, keys, kill).
    pub seen: u64,
    /// How many of those a note already told its parent about.
    pub noted: u64,
    /// It messaged its parent during this turn: the turn's end tells nothing new.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub told_parent: bool,
    /// Lines it printed, at least: more than its history holds means some
    /// were dropped, so a read reaching back that far is not complete.
    #[serde(default, skip_serializing_if = "is_zero")]
    pub printed: u64,
    /// It used the full screen, whose history the app keeps to itself: once
    /// it has exited, nobody can scroll it back.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub full_screen: bool,
    /// The program asked for win32-input-mode (ConPTY does, at start): a new
    /// viewer must hear it too.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub win32_input: bool,
    /// Crash-only cleanup token: used if its holder is lost, never on a normal end.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub scope: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[schemars(skip)]
    pub(crate) resume: Option<crate::resume::Resume>,
    pub seen_ms: Option<u64>,
    /// The template that started it.
    pub template: Option<String>,
    /// A template first message that was not sent; retained for later inspection.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub first_message: Option<crate::templates::FirstMessage>,
    /// The holder (its instance) that runs it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub holder: Option<String>,
    /// Template overrides: the key that submits a message, the stop key, the pause
    /// between paste and submit.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub submit: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub stop: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub paste_gap_ms: Option<u64>,
    /// What runs in it right now and where (null once it has finished).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub foreground: Option<crate::foreground::Foreground>,
    /// Machines (core ids) it started work on: they may call back to it.
    #[serde(default, skip_serializing_if = "std::collections::BTreeSet::is_empty")]
    pub afar: std::collections::BTreeSet<String>,
}

impl Terminal {
    pub fn id(&self) -> u32 {
        parse_id(&self.address).expect("addresses are t<number>")
    }
    pub fn is_live(&self) -> bool {
        self.state == "live"
    }

    pub(crate) fn program_lost(&self) -> bool {
        self.is_live() && self.pid.is_none() && self.reason.as_deref().is_some_and(|r| r != "spawn_pending")
    }

    pub fn check_program(&self) -> Result<(), RpcError> {
        if self.is_live() && self.pid.is_none() && self.reason.is_some() {
            return Err(RpcError::new(
                "unavailable",
                format!("{} is lost, waiting for its new shell", self.address),
                "retry after the restarted event",
            ));
        }
        Ok(())
    }
}

/// How a launch request ended. `Launched` needs placement evidence; the other
/// three keep the request and everything observed about it.
#[derive(Serialize, Deserialize, JsonSchema, Clone, Copy, Debug, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum LaunchOutcome {
    Launched,
    Timeout,
    Failed,
    Unknown,
}

/// What a launch request fixed before it waited: the address, labels, parent
/// and program generation that alone can prove its placement.
#[derive(Serialize, Deserialize, JsonSchema, Clone, Debug, PartialEq, Eq)]
pub struct LaunchTarget {
    pub request_id: String,
    pub address: String,
    pub labels: BTreeMap<String, String>,
    pub parent: Option<String>,
    pub holder: String,
}

/// What a holder reported about that address, under the event identity that
/// deduplicates a repeat of the same observation.
#[derive(Serialize, Deserialize, JsonSchema, Clone, Debug, PartialEq, Eq)]
pub struct LaunchObservation {
    pub observation_id: String,
    pub address: String,
    pub labels: BTreeMap<String, String>,
    pub parent: Option<String>,
    pub snapshot: bool,
    pub holder: String,
    pub pid: Option<u32>,
}

/// What an observation did to the request that kept it.
#[derive(Serialize, Deserialize, JsonSchema, Clone, Copy, Debug, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum Observed {
    /// It proved placement: the request is launched.
    Placement,
    /// It proved no placement (another address, label, parent or program
    /// generation, no readable snapshot); kept as evidence, request unsettled.
    Unproven,
    /// It arrived after the request settled: kept once, the settlement unchanged.
    Late,
    /// Its identity is already kept.
    Duplicate,
}

/// A launch request: its target, its one settlement, and separate pre/post-settlement observations.
#[derive(Serialize, Deserialize, JsonSchema, Clone, Debug, PartialEq, Eq)]
pub struct LaunchRecord {
    pub target: LaunchTarget,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub machine: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub core_instance: Option<String>,
    pub outcome: Option<LaunchOutcome>,
    pub reason: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error_source: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub elapsed_ms: Option<u64>,
    pub observations: Vec<LaunchObservation>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub late_observations: Vec<LaunchObservation>,
}

impl LaunchRecord {
    pub fn new(target: LaunchTarget) -> Self {
        Self {
            target,
            machine: None,
            core_instance: None,
            outcome: None,
            reason: None,
            error_source: None,
            elapsed_ms: None,
            observations: Vec::new(),
            late_observations: Vec::new(),
        }
    }

    /// Settles a request that no observation placed: timeout at the deadline,
    /// failed on a confirmable error, unknown when the observation source lost
    /// the ability to confirm. It never overwrites a settlement and never
    /// proves placement; neither is decided from a clock this code does not own.
    pub fn settle(&mut self, outcome: LaunchOutcome, reason: Option<String>) -> bool {
        self.settle_with_evidence(outcome, reason, None, None)
    }

    pub fn settle_with_evidence(
        &mut self,
        outcome: LaunchOutcome,
        reason: Option<String>,
        error_source: Option<String>,
        elapsed_ms: Option<u64>,
    ) -> bool {
        if self.outcome.is_some() || outcome == LaunchOutcome::Launched {
            return false;
        }
        self.outcome = Some(outcome);
        self.reason = reason;
        self.error_source = error_source;
        self.elapsed_ms = elapsed_ms;
        true
    }

    /// Preserves an `EINTR` boundary on external storage without claiming
    /// launch, exit, or safe re-dispatch.
    pub fn settle_storage_interrupt(&mut self, stage: &str, timed_out: bool, elapsed_ms: u64) -> bool {
        let outcome = if timed_out { LaunchOutcome::Timeout } else { LaunchOutcome::Unknown };
        self.settle_with_evidence(
            outcome,
            Some(format!("external storage interrupted by EINTR during {stage}")),
            Some("external_storage_eintr".into()),
            Some(elapsed_ms),
        )
    }

    /// Returns `(key, expected, observed)` for every requested label that did not match.
    pub fn label_mismatch(&self, observation: &LaunchObservation) -> Vec<(String, String, Option<String>)> {
        self.target
            .labels
            .iter()
            .filter_map(|(key, expected)| {
                let observed = observation.labels.get(key);
                (observed != Some(expected)).then(|| (key.clone(), expected.clone(), observed.cloned()))
            })
            .collect()
    }

    pub fn observe(&mut self, observation: LaunchObservation) -> Observed {
        let duplicate = self.observations.iter().any(|kept| kept.observation_id == observation.observation_id)
            || self.late_observations.iter().any(|kept| kept.observation_id == observation.observation_id);
        if duplicate {
            return Observed::Duplicate;
        }
        if self.outcome.is_some() {
            self.late_observations.push(observation);
            return Observed::Late;
        }
        let placed_now = placed(&self.target, &observation);
        self.observations.push(observation);
        if placed_now {
            self.outcome = Some(LaunchOutcome::Launched);
            Observed::Placement
        } else {
            Observed::Unproven
        }
    }
}

/// Only the facts the request asked for, all observed for this generation of
/// the program, prove placement.
fn placed(target: &LaunchTarget, observation: &LaunchObservation) -> bool {
    !target.address.trim().is_empty()
        && observation.address == target.address
        && observation.pid.is_some()
        && observation.snapshot
        && observation.holder == target.holder
        && observation.parent == target.parent
        && target.labels.iter().all(|(key, value)| observation.labels.get(key) == Some(value))
}

/// After `t` and a first digit 1-9, ids count in these 30: no vowels (no
/// words), no `l` (reads as 1).
const SYMBOLS: &[u8; 30] = b"0123456789bcdfghjkmnpqrstvwxyz";

/// Counter `n` (from 1) as written: t1..t9, t10..t9z, t100..t9zz, ...
pub fn address(n: u32) -> String {
    let (mut rest, mut size, mut len) = (u64::from(n) - 1, 9u64, 0);
    while rest >= size {
        rest -= size;
        size *= 30;
        len += 1;
    }
    let mut tail = vec![0u8; len];
    for b in tail.iter_mut().rev() {
        *b = SYMBOLS[(rest % 30) as usize];
        rest /= 30;
    }
    format!("t{}{}", rest + 1, String::from_utf8(tail).expect("ascii"))
}

/// Shaped like an id, whether or not the number fits: names may not be.
pub fn id_shaped(local: &str) -> bool {
    let Some(rest) = local.strip_prefix('t') else { return false };
    rest.starts_with(|c: char| matches!(c, '1'..='9')) && rest.bytes().all(|b| SYMBOLS.contains(&b))
}

pub fn parse_id(local: &str) -> Option<u32> {
    if !id_shaped(local) {
        return None;
    }
    let mut symbols = local[1..].bytes().map(|b| SYMBOLS.iter().position(|&s| s == b).unwrap() as u64);
    let mut rest = symbols.next()? - 1;
    let (mut before, mut size) = (0u64, 9u64);
    for v in symbols {
        rest = rest.checked_mul(30)?.checked_add(v)?;
        before = before.checked_add(size)?;
        size = size.checked_mul(30)?;
    }
    u32::try_from(before.checked_add(rest)? + 1).ok()
}

#[derive(Serialize, Deserialize, Default)]
pub struct Registry {
    pub next_id: u32,
    /// Last observed holder PIDs, retained for startup loss diagnostics.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub holder_pids: BTreeMap<String, u32>,
    pub terminals: BTreeMap<u32, Terminal>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    retired_labels: BTreeMap<String, BTreeSet<String>>,
    /// Viewer drafts saved only for planned handover; older cores ignore this field.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub drafts: BTreeMap<u32, crate::input::SavedGate>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub replies: BTreeMap<u32, Vec<u8>>,
}

#[derive(Default)]
pub struct NewTerminal {
    pub template: Option<crate::templates::Template>,
    pub parent: Option<String>,
    pub notify: bool,
    pub die_with_parent: bool,
    pub rm: bool,
    pub keep: bool,
    pub name: Option<String>,
    pub labels: BTreeMap<String, String>,
    pub argv: Vec<String>,
    pub cwd: String,
    pub cols: u16,
    pub rows: u16,
    pub sized: bool,
    pub identity: String,
}

impl Registry {
    pub fn reserve_id(&mut self) -> Result<u32, RpcError> {
        let id = self.next_id.max(1);
        self.next_id = id.checked_add(1).ok_or_else(|| {
            RpcError::new("unavailable", "this core has used every terminal id", "wipe its state to start over")
        })?;
        Ok(id)
    }

    fn validate_new(&self, new: &NewTerminal) -> Result<(), RpcError> {
        if let Some(name) = &new.name {
            crate::addr::check_name(name)?;
            if self.live_named(name).is_some() {
                return Err(RpcError::new(
                    "name_taken",
                    format!("a live terminal is already named {name:?}"),
                    "pick another name, or kill the one holding it",
                ));
            }
        }
        for key in new.labels.keys() {
            check_label_key(key)?;
        }
        if new.argv.is_empty() {
            return Err(RpcError::invalid_params("nothing to run"));
        }
        Ok(())
    }

    fn insert_new(&mut self, id: u32, new: NewTerminal, now_ms: u64) {
        self.terminals.insert(
            id,
            Terminal {
                address: address(id),
                name: new.name,
                terminal_label: None,
                labels: new.labels.into_iter().filter(|(_, v)| !v.is_empty()).collect(),
                argv: new.argv,
                cwd: new.cwd,
                keep: new.keep,
                last_cwd: None,
                restart_env: BTreeMap::new(),
                restart_after_ms: 0,
                restart_delay_ms: 0,
                program_started_ms: None,
                state: "live".into(),
                pid: None,
                exit_code: None,
                signal: None,
                reason: None,
                created_ms: now_ms,
                finished_ms: None,
                screen: "exact".into(),
                cols: new.cols,
                rows: new.rows,
                sized: new.sized,
                identity: new.identity,
                status: None,
                status_ms: None,
                records: BTreeMap::new(),
                turn: 0,
                first_task_turn: None,
                reported: false,
                title: String::new(),
                parent: new.parent,
                notify: new.notify,
                die_with_parent: new.die_with_parent,
                rm: new.rm,
                news: 0,
                seen: 0,
                noted: 0,
                told_parent: false,
                scope: None,
                resume: None,
                printed: 0,
                full_screen: false,
                win32_input: false,
                seen_ms: None,
                submit: new.template.as_ref().and_then(|t| t.submit.clone()),
                stop: new.template.as_ref().and_then(|t| t.stop.clone()),
                paste_gap_ms: new.template.as_ref().and_then(|t| t.paste_gap_ms),
                foreground: None,
                afar: Default::default(),
                template: new.template.map(|t| t.name),
                first_message: None,
                holder: None,
            },
        );
    }

    /// Validates and records a new live terminal (pid set once the holder spawned it).
    pub fn create(&mut self, new: NewTerminal, now_ms: u64) -> Result<u32, RpcError> {
        self.validate_new(&new)?;
        let id = self.reserve_id()?;
        self.insert_new(id, new, now_ms);
        Ok(id)
    }

    /// Validates and records a new live terminal under a pre-allocated ID without reusing existing IDs.
    pub fn create_with_id(&mut self, id: u32, new: NewTerminal, now_ms: u64) -> Result<u32, RpcError> {
        if id == 0 {
            return Err(RpcError::invalid_params("preallocated terminal id must be at least 1"));
        }
        if self.terminals.contains_key(&id) {
            return Err(RpcError::new(
                crate::orchestration::core_sm::KIND_RESERVATION_CONFLICT,
                format!("terminal {} already exists", address(id)),
                "inspect runtime and holder registries before retrying",
            ));
        }
        self.validate_new(&new)?;
        let next = id.checked_add(1).ok_or_else(|| {
            RpcError::new("unavailable", "this core has used every terminal id", "wipe its state to start over")
        })?;
        self.next_id = self.next_id.max(next);
        self.insert_new(id, new, now_ms);
        Ok(id)
    }

    fn live_named(&self, name: &str) -> Option<&Terminal> {
        self.terminals.values().find(|t| t.is_live() && t.name.as_deref() == Some(name))
    }

    /// An id means that terminal forever; a name means whoever holds it now,
    /// else the most recent finished terminal that had it.
    pub fn resolve(&self, local: &str) -> Result<u32, RpcError> {
        let found = match parse_id(local) {
            Some(id) => self.terminals.get(&id),
            None => self
                .live_named(local)
                .or_else(|| self.terminals.values().rev().find(|t| t.name.as_deref() == Some(local))),
        };
        found
            .map(Terminal::id)
            .ok_or_else(|| RpcError::new("not_found", format!("no terminal {local:?}"), "see `hc ls --all`"))
    }

    pub fn assign_terminal_label(
        &mut self,
        id: u32,
        space: &str,
        desired: Option<&str>,
        source: LabelSource,
        owner: Option<&str>,
    ) -> Result<TerminalLabel, RpcError> {
        check_space(space)?;
        let (address, existing_owner) = match self.terminals.get(&id).filter(|t| t.is_live()) {
            Some(t) => (t.address.clone(), t.terminal_label.as_ref().and_then(|tl| tl.owner.clone())),
            None => {
                return Err(RpcError::new(
                    "not_found",
                    format!("no live terminal {}", address(id)),
                    "create the terminal before assigning its label",
                ));
            }
        };
        let current_label =
            self.terminals.get(&id).and_then(|terminal| terminal.terminal_label.as_ref()).map(|label| {
                (label.space.clone(), label.label.clone())
            });
        if let Some(current_owner) = existing_owner.as_deref()
            && owner != Some(current_owner)
        {
            return Err(RpcError::new(
                KIND_LABEL_FORBIDDEN,
                format!("terminal {address} label is owned by {current_owner:?}"),
                "use the owning principal or keep the existing label",
            ));
        }
        let (label, effective_source) = match desired {
            Some(raw) => {
                check_label_value(raw)?;
                if space == CHILD_LABEL_SPACE
                    && self.retired_labels.get(space).is_some_and(|retired| retired.contains(raw))
                {
                    return Err(RpcError::new(
                        KIND_LABEL_TAKEN,
                        format!("label {raw:?} in space {space:?} was retired by an earlier child"),
                        "use the new handle returned by child list",
                    ));
                }
                if let Some(other) = self.terminals.values().find(|t| {
                    t.is_live()
                        && t.id() != id
                        && t.terminal_label.as_ref().is_some_and(|tl| tl.space == space && tl.label == raw)
                }) {
                    return Err(RpcError::new(
                        KIND_LABEL_TAKEN,
                        format!("label {raw:?} in space {space:?} is already bound to {}", other.address),
                        format!("use {} or pick another label", other.address),
                    ));
                }
                (raw.to_string(), source)
            }
            None => (address.clone(), LabelSource::Generated),
        };
        let bound = TerminalLabel {
            label: label.clone(),
            space: space.to_string(),
            source: effective_source,
            owner: owner.map(str::to_string),
            terminal_id: address,
        };
        self.terminals.get_mut(&id).expect("checked live").terminal_label = Some(bound.clone());
        if let Some((old_space, old_label)) = current_label
            && old_space == CHILD_LABEL_SPACE
            && (old_space != space || old_label != label)
        {
            self.retired_labels.entry(old_space).or_default().insert(old_label);
        }
        Ok(bound)
    }

    pub fn next_semantic_terminal_label(&self, space: &str, uuid: &str) -> Result<String, RpcError> {
        for offset in 0..4096u64 {
            let candidate = crate::orchestration::handles::semantic_word_pair(uuid, offset);
            let taken = self
                .terminals
                .values()
                .any(|terminal| terminal.terminal_label.as_ref().is_some_and(|label| label.space == space && label.label == candidate))
                || self
                    .retired_labels
                    .get(space)
                    .is_some_and(|retired| retired.contains(&candidate));
            if !taken {
                return Ok(candidate);
            }
        }
        Err(RpcError::new(
            "unavailable",
            format!("no unused semantic child handle remains in space {space:?}"),
            "retire unused children before creating more",
        ))
    }

    pub fn assign_semantic_terminal_label(
        &mut self,
        id: u32,
        space: &str,
        uuid: &str,
        source: LabelSource,
        owner: Option<&str>,
    ) -> Result<TerminalLabel, RpcError> {
        let existing = self
            .terminals
            .get(&id)
            .filter(|terminal| terminal.is_live())
            .and_then(|terminal| {
                terminal.terminal_label.as_ref().filter(|label| {
                    label.space == space && label.terminal_id == terminal.address && label.owner.as_deref() == owner
                })
            })
            .cloned();
        if let Some(existing) = existing {
            return Ok(existing);
        }
        let candidate = self.next_semantic_terminal_label(space, uuid)?;
        self.assign_terminal_label(id, space, Some(&candidate), source, owner)
    }

    /// Resolves a live terminal strictly by `(space, label)`; deleted or finished
    /// terminals never match and never fall back to historical entries.
    pub fn resolve_by_label(&self, space: &str, label: &str) -> Result<u32, RpcError> {
        if space.trim().is_empty() || label.trim().is_empty() {
            return Err(RpcError::new(
                "not_found",
                format!("no live terminal with label {label:?} in space {space:?}"),
                "use the terminal identity directly",
            ));
        }
        self.terminals
            .values()
            .find(|t| {
                t.is_live()
                    && t.terminal_label
                        .as_ref()
                        .is_some_and(|tl| tl.space == space && tl.label == label && tl.terminal_id == t.address)
            })
            .map(Terminal::id)
            .ok_or_else(|| {
                RpcError::new(
                    "not_found",
                    format!("no live terminal with label {label:?} in space {space:?}"),
                    "use the terminal identity directly",
                )
            })
    }

    pub fn resolve_terminal_label(&self, id: u32) -> Result<TerminalLabel, RpcError> {
        let Some(t) = self.terminals.get(&id).filter(|t| t.is_live()) else {
            return Err(RpcError::new(
                "not_found",
                format!("no live terminal {}", address(id)),
                "use a live terminal identity",
            ));
        };
        match t.terminal_label.as_ref() {
            Some(tl) if tl.terminal_id == t.address => Ok(tl.clone()),
            _ => Err(RpcError::new(
                "not_found",
                format!("terminal {} has no bound label", t.address),
                "assign a label through core before resolving it",
            )),
        }
    }

    pub fn terminal_label_view(&self, id: u32) -> Option<TerminalLabel> {
        self.resolve_terminal_label(id).ok()
    }

    pub fn resolve_terminal_label_by_address(&self, addr: &str) -> Option<TerminalLabel> {
        parse_id(addr).filter(|&id| address(id) == addr).and_then(|id| self.terminal_label_view(id))
    }

    pub fn is_label_retired(&self, space: &str, label: &str) -> bool {
        self.retired_labels.get(space).is_some_and(|retired| retired.contains(label))
    }

    pub fn finish(&mut self, id: u32, code: Option<i32>, signal: Option<i32>, reason: &str, now_ms: u64) {
        let retired = self.terminals.get(&id).filter(|t| t.is_live()).and_then(|t| {
            let pending = t.keep
                && matches!(
                    reason,
                    "holder_lost" | "stopped_by_restart" | "server_stop" | "host_shutdown" | "signaled"
                );
            (!pending)
                .then(|| t.terminal_label.as_ref().filter(|label| label.space == CHILD_LABEL_SPACE).cloned())
                .flatten()
        });
        if let Some(label) = retired {
            self.retired_labels.entry(label.space).or_default().insert(label.label);
        }
        if let Some(t) = self.terminals.get_mut(&id).filter(|t| t.is_live()) {
            let pending = t.keep
                && matches!(
                    reason,
                    "holder_lost" | "stopped_by_restart" | "server_stop" | "host_shutdown" | "signaled"
                );
            t.state = if pending { "live" } else { "finished" }.into();
            if let Some(f) = &t.foreground {
                t.last_cwd = Some(f.cwd.clone());
            }
            if pending {
                if let Some(resume) = &mut t.resume {
                    let drop_root = reason == "signaled"
                        && signal.is_some_and(|signal| !crate::platform::resume_shutdown_signal(signal));
                    resume.lost(t.program_started_ms, now_ms, drop_root);
                }
                t.schedule_restart(now_ms);
                t.pid = None;
                t.holder = None;
            } else {
                t.resume = None;
            }
            t.exit_code = code;
            t.signal = signal;
            t.reason = Some(reason.into());
            t.finished_ms = (!pending).then_some(now_ms);
            t.foreground = None;
        }
    }

    pub fn retire_terminal_label(&mut self, id: u32) {
        let retired = self
            .terminals
            .get(&id)
            .and_then(|terminal| terminal.terminal_label.as_ref())
            .filter(|label| label.space == CHILD_LABEL_SPACE)
            .cloned();
        if let Some(label) = retired {
            self.retired_labels.entry(label.space).or_default().insert(label.label);
        }
    }

    /// Applies `key=value` changes; an empty value removes the key.
    pub fn label(&mut self, id: u32, changes: &BTreeMap<String, String>) -> Result<(), RpcError> {
        for key in changes.keys() {
            check_label_key(key)?;
        }
        let t = self.terminals.get_mut(&id).expect("resolved id");
        for (k, v) in changes {
            if v.is_empty() {
                t.labels.remove(k);
            } else {
                t.labels.insert(k.clone(), v.clone());
            }
        }
        Ok(())
    }

    /// Finished terminals past retention, for the caller to remove.
    /// Kept a day after its live parent has seen the result (no live parent:
    /// a day after it finished); kept while a live parent hasn't seen it.
    /// At most MAX_FINISHED, oldest first, whatever the rest says.
    pub fn expired(&self, now_ms: u64) -> Vec<u32> {
        let parent_live = |t: &Terminal| {
            let id = t.parent.as_deref().and_then(parse_id);
            id.and_then(|id| self.terminals.get(&id)).is_some_and(Terminal::is_live)
        };
        let mut finished: Vec<(u64, u32, Option<u64>)> = self
            .terminals
            .values()
            .filter_map(|t| {
                let at = t.finished_ms?;
                let clock = match parent_live(t) {
                    true if t.seen < t.news => None,
                    true => Some(t.seen_ms.unwrap_or(at).max(at)),
                    false => Some(at),
                };
                Some((at, t.id(), clock))
            })
            .collect();
        finished.sort();
        let over = finished.len().saturating_sub(MAX_FINISHED);
        finished
            .iter()
            .enumerate()
            .filter(|(i, (_, _, clock))| *i < over || clock.is_some_and(|c| now_ms.saturating_sub(c) > retain_ms()))
            .map(|(_, (_, id, _))| *id)
            .collect()
    }
}

/// The core's own bookkeeping in the record: saved with it, never shown.
const PRIVATE: &[&str] = &[
    "sized",
    "first_task_turn",
    "news",
    "seen",
    "noted",
    "seen_ms",
    "told_parent",
    "scope",
    "resume",
    "holder",
    "printed",
    "full_screen",
    "win32_input",
    "afar",
    "last_cwd",
    "restart_env",
    "restart_after_ms",
    "restart_delay_ms",
    "program_started_ms",
];

/// A terminal as clients see it (API results, events): its facts, without
/// the core's bookkeeping, which would only make it harder to keep stable.
#[derive(Clone)]
pub struct Public(pub Terminal);

impl Serialize for Public {
    fn serialize<S: serde::Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
        let mut value = serde_json::to_value(&self.0).map_err(serde::ser::Error::custom)?;
        if let Some(fields) = value.as_object_mut() {
            PRIVATE.iter().for_each(|k| drop(fields.remove(*k)));
        }
        value.serialize(s)
    }
}

impl JsonSchema for Public {
    fn schema_name() -> std::borrow::Cow<'static, str> {
        "Terminal".into()
    }

    fn json_schema(generator: &mut schemars::SchemaGenerator) -> schemars::Schema {
        let mut schema = Terminal::json_schema(generator);
        if let Some(props) = schema.get_mut("properties").and_then(|p| p.as_object_mut()) {
            PRIVATE.iter().for_each(|k| drop(props.remove(*k)));
        }
        if let Some(required) = schema.get_mut("required").and_then(|r| r.as_array_mut()) {
            required.retain(|k| !k.as_str().is_some_and(|k| PRIVATE.contains(&k)));
        }
        schema
    }
}

/// `RETAIN_MS`, or `HC_RETAIN_MS` (tests can't wait a day).
fn retain_ms() -> u64 {
    std::env::var("HC_RETAIN_MS").ok().and_then(|v| v.parse().ok()).unwrap_or(RETAIN_MS)
}

fn is_zero(n: &u64) -> bool {
    *n == 0
}

fn check_label_key(key: &str) -> Result<(), RpcError> {
    if key.is_empty() || key.contains('=') {
        return Err(RpcError::invalid_params(format!("bad label key {key:?}")));
    }
    Ok(())
}

pub fn check_label_value(label: &str) -> Result<(), RpcError> {
    let valid_char = |c: char| c.is_ascii_alphanumeric() || matches!(c, '-' | '_' | '.');
    let starts_valid = label.starts_with(|c: char| c.is_ascii_alphanumeric());
    if !starts_valid || label.len() > 64 || !label.chars().all(valid_char) {
        return Err(RpcError::invalid_params(format!(
            "bad label {label:?}: use 1-64 of a-z A-Z 0-9 - _ . starting with a letter or digit"
        )));
    }
    Ok(())
}

pub fn check_space(space: &str) -> Result<(), RpcError> {
    if space.is_empty()
        || space.len() > 128
        || space.chars().any(|c| c.is_whitespace() || c.is_control() || matches!(c, '/' | '='))
    {
        return Err(RpcError::invalid_params(format!("bad space {space:?}")));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sizing_survives_registry_reload_and_defaults_to_sticky_for_old_records() {
        let mut reg = Registry::default();
        let id = reg.create(new(None), 0).unwrap();
        let mut saved = serde_json::to_value(&reg.terminals[&id]).unwrap();
        assert_eq!(saved["sized"], false);
        let restored: Terminal = serde_json::from_value(saved.clone()).unwrap();
        assert!(!restored.sized);
        saved.as_object_mut().unwrap().remove("sized");
        let upgraded: Terminal = serde_json::from_value(saved).unwrap();
        assert!(upgraded.sized);
        assert!(serde_json::to_value(Public(upgraded)).unwrap().get("sized").is_none());
    }

    fn new(name: Option<&str>) -> NewTerminal {
        NewTerminal { name: name.map(Into::into), argv: vec!["true".into()], cwd: "/".into(), ..Default::default() }
    }

    #[test]
    fn keep_preserves_losses_without_retention_or_rm_but_exit_and_kill_are_final() {
        for reason in
            ["holder_lost", "stopped_by_restart", "host_shutdown", "server_stop", "signaled", "exited", "killed"]
        {
            for keep in [false, true] {
                let mut r = Registry::default();
                let id = r.create(NewTerminal { keep, rm: true, ..new(None) }, 0).unwrap();
                r.finish(id, Some(3), None, reason, 5);
                let pending = keep && !matches!(reason, "exited" | "killed");
                assert_eq!(r.terminals[&id].is_live(), pending, "{reason}, keep={keep}");
                assert_eq!(r.expired(RETAIN_MS * 5).is_empty(), pending);
                assert_eq!(r.terminals[&id].finished_ms.is_none(), pending);
            }
        }
    }

    #[test]
    fn a_child_is_kept_until_its_live_parent_has_seen_it() {
        let mut r = Registry::default();
        let parent = r.create(new(None), 0).unwrap();
        let child = r.create(NewTerminal { parent: Some(address(parent)), ..new(None) }, 0).unwrap();
        r.finish(child, Some(0), None, "exited", 0);
        r.terminals.get_mut(&child).unwrap().news = 2;
        assert!(r.expired(RETAIN_MS * 5).is_empty(), "unseen by a live parent");
        let c = r.terminals.get_mut(&child).unwrap();
        c.seen = 2;
        c.seen_ms = Some(RETAIN_MS * 5);
        assert!(r.expired(RETAIN_MS * 5 + 10).is_empty(), "a day after it was seen");
        assert_eq!(r.expired(RETAIN_MS * 6 + 10), vec![child]);
        // Without a live parent, the day runs from the finish.
        r.terminals.get_mut(&child).unwrap().seen = 0;
        r.finish(parent, Some(0), None, "exited", 0);
        assert!(r.expired(RETAIN_MS + 10).contains(&child));
    }

    #[test]
    fn ids_are_never_reused_and_names_follow_their_live_holder() {
        let mut r = Registry::default();
        let a = r.create(new(Some("w")), 0).unwrap();
        assert_eq!(r.create(new(Some("w")), 0).unwrap_err().kind, "name_taken");
        r.finish(a, Some(0), None, "exited", 1);
        assert_eq!(r.resolve("w").unwrap(), a);
        let b = r.create(new(Some("w")), 2).unwrap();
        assert_eq!(r.resolve("w").unwrap(), b);
        r.terminals.remove(&b);
        assert_eq!(r.create(new(None), 3).unwrap(), b + 1);
        assert_eq!(r.resolve("t99").unwrap_err().kind, "not_found");
    }

    #[test]
    fn ids_count_with_a_digit_then_digits_and_consonants() {
        for (n, a) in
            [(1, "t1"), (9, "t9"), (10, "t10"), (19, "t19"), (20, "t1b"), (39, "t1z"), (40, "t20"), (279, "t9z")]
        {
            assert_eq!(address(n), a);
        }
        for (n, a) in [(280, "t100"), (8379, "t9zz"), (8380, "t1000"), (148377, "t65jk")] {
            assert_eq!(address(n), a);
            assert_eq!(parse_id(a), Some(n), "{a}");
        }
        assert_eq!(parse_id(&address(u32::MAX)), Some(u32::MAX));
        for not_id in ["t", "t0", "t01", "tb", "t1l", "t1a", "T1", "t1B", "x1", "tmp", "t3po"] {
            assert_eq!(parse_id(not_id), None, "{not_id}");
        }
        assert!(id_shaped("t9zzzzzzzzzz") && parse_id("t9zzzzzzzzzz").is_none(), "too big is still id-shaped");
        let mut r = Registry { next_id: u32::MAX - 1, ..Default::default() };
        r.create(new(None), 0).unwrap();
        assert_eq!(r.create(new(None), 0).unwrap_err().kind, "unavailable");
    }

    #[test]
    fn reserve_id_and_create_with_id_keep_monotonic_ids_and_reject_conflicts() {
        let mut r = Registry::default();
        let reserved = r.reserve_id().unwrap();
        assert_eq!(reserved, 1);
        assert_eq!(r.create(new(None), 0).unwrap(), 2);
        assert_eq!(r.create_with_id(0, new(None), 0).unwrap_err().kind, "invalid_params");
        let err_next = r.next_id;
        assert_eq!(r.create_with_id(reserved, NewTerminal { argv: vec![], ..Default::default() }, 0).unwrap_err().kind, "invalid_params");
        assert_eq!(r.next_id, err_next);
        assert_eq!(r.create_with_id(reserved, new(Some("handoff")), 1).unwrap(), reserved);
        assert_eq!(r.terminals[&reserved].address, address(reserved));
        assert_eq!(
            r.create_with_id(reserved, new(None), 2).unwrap_err().kind,
            crate::orchestration::core_sm::KIND_RESERVATION_CONFLICT
        );
        assert_eq!(r.create_with_id(10, new(None), 3).unwrap(), 10);
        assert_eq!(r.reserve_id().unwrap(), 11);
    }

    #[test]
    fn retention_keeps_a_day_and_at_most_500_finished() {
        let mut r = Registry::default();
        for i in 0..502u64 {
            let id = r.create(new(None), i).unwrap();
            r.finish(id, Some(0), None, "exited", i);
        }
        let live = r.create(new(None), 0).unwrap();
        assert_eq!(r.expired(1000), vec![1, 2]);
        // Over the cap, plus finished at 0..=99 now over a day old.
        let old = r.expired(RETAIN_MS + 100);
        assert_eq!(old.len(), 100);
        assert!(!old.contains(&live));
    }

    fn launch_target() -> LaunchTarget {
        LaunchTarget {
            request_id: "req-1".into(),
            address: address(7),
            labels: [("space".to_string(), "ws-1".to_string()), ("label".to_string(), "233".to_string())]
                .into_iter()
                .collect(),
            parent: Some(address(3)),
            holder: "holder-a".into(),
        }
    }

    fn placement(target: &LaunchTarget) -> LaunchObservation {
        LaunchObservation {
            observation_id: "event-1".into(),
            address: target.address.clone(),
            labels: target.labels.clone(),
            parent: target.parent.clone(),
            snapshot: true,
            holder: target.holder.clone(),
            pid: Some(4242),
        }
    }

    fn observe_mutation(
        target: &LaunchTarget,
        mutate: impl Fn(&mut LaunchObservation),
    ) -> (Option<LaunchOutcome>, usize, Observed) {
        let mut record = LaunchRecord::new(target.clone());
        let mut observation = placement(target);
        mutate(&mut observation);
        let observed = record.observe(observation);
        (record.outcome, record.observations.len(), observed)
    }

    #[test]
    fn placement_needs_the_requested_address_labels_parent_snapshot_and_program_generation() {
        let target = launch_target();
        let unproven = (None, 1, Observed::Unproven);
        assert_eq!(observe_mutation(&target, |o| o.address = address(8)), unproven);
        assert_eq!(
            observe_mutation(&target, |o| {
                o.labels.insert("label".into(), "235".into());
            }),
            unproven
        );
        assert_eq!(
            observe_mutation(&target, |o| {
                o.labels.remove("space");
            }),
            unproven
        );
        assert_eq!(observe_mutation(&target, |o| o.parent = Some(address(4))), unproven);
        assert_eq!(observe_mutation(&target, |o| o.parent = None), unproven);
        assert_eq!(observe_mutation(&target, |o| o.snapshot = false), unproven);
        assert_eq!(observe_mutation(&target, |o| o.holder = "holder-b".into()), unproven);
        assert_eq!(observe_mutation(&target, |o| o.pid = None), unproven);
        let mut record = LaunchRecord::new(target.clone());
        assert!(!record.settle(LaunchOutcome::Launched, None), "no settlement proves placement");
        assert_eq!(record.outcome, None);
        assert_eq!(record.observe(placement(&target)), Observed::Placement);
        assert_eq!(record.outcome, Some(LaunchOutcome::Launched));
        assert_eq!(record.target, target, "the requested target stays readable");
    }

    #[test]
    fn a_settled_launch_keeps_its_outcome_and_deduplicates_late_evidence() {
        for outcome in [LaunchOutcome::Timeout, LaunchOutcome::Failed, LaunchOutcome::Unknown] {
            let target = launch_target();
            let mut record = LaunchRecord::new(target.clone());
            assert!(record.settle(outcome, Some("observed outcome".into())));
            assert_eq!(record.outcome, Some(outcome));
            assert!(record.observations.is_empty(), "a settlement invents no address evidence");
            assert!(record.late_observations.is_empty());
            assert_eq!(record.observe(placement(&target)), Observed::Late);
            assert_eq!(record.outcome, Some(outcome));
            assert!(record.observations.is_empty(), "late evidence stays in separate history");
            assert_eq!(record.late_observations.len(), 1);
            assert_eq!(record.observe(placement(&target)), Observed::Duplicate);
            assert_eq!(record.late_observations.len(), 1);
            let mut second = placement(&target);
            second.observation_id = "event-2".into();
            assert_eq!(record.observe(second), Observed::Late);
            assert_eq!(record.late_observations.len(), 2);
            assert!(!record.settle(LaunchOutcome::Launched, None));
            assert!(!record.settle(LaunchOutcome::Timeout, None));
            assert_eq!(record.outcome, Some(outcome), "settlement is final");
            assert_eq!(record.target, target);
        }
    }

    #[test]
    fn launch_record_round_trips_records_label_mismatch_and_handles_eintr_interrupt() {
        let target = launch_target();
        let mut record = LaunchRecord::new(target.clone());
        record.machine = Some("box-1".into());
        record.core_instance = Some("core-abc".into());

        let mut wrong = placement(&target);
        wrong.labels.insert("label".into(), "999".into());
        wrong.labels.remove("space");
        assert_eq!(
            record.label_mismatch(&wrong),
            vec![
                ("label".into(), "233".into(), Some("999".into())),
                ("space".into(), "ws-1".into(), None),
            ]
        );
        assert_eq!(record.observe(wrong), Observed::Unproven);
        assert!(record.settle_storage_interrupt("snapshot_write", false, 450));
        assert_eq!(record.outcome, Some(LaunchOutcome::Unknown));
        assert_eq!(record.error_source.as_deref(), Some("external_storage_eintr"));
        assert_eq!(record.elapsed_ms, Some(450));
        assert!(record.reason.as_deref().is_some_and(|r| r.contains("EINTR") && r.contains("snapshot_write")));

        let bytes = serde_json::to_vec(&record).unwrap();
        let reloaded: LaunchRecord = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(reloaded, record);

        let mut timed_out = LaunchRecord::new(target);
        assert!(timed_out.settle_storage_interrupt("snapshot_read", true, 5000));
        assert_eq!(timed_out.outcome, Some(LaunchOutcome::Timeout));
        assert_eq!(timed_out.error_source.as_deref(), Some("external_storage_eintr"));
        assert_eq!(timed_out.elapsed_ms, Some(5000));
    }

    #[test]
    fn another_program_generation_is_kept_without_launching_the_request() {
        let target = launch_target();
        let mut record = LaunchRecord::new(target.clone());
        let mut previous = placement(&target);
        previous.observation_id = "old-event".into();
        previous.holder = "holder-old".into();
        assert_eq!(record.observe(previous), Observed::Unproven);
        assert_eq!(record.outcome, None);
        assert_eq!(record.observations.len(), 1, "the mismatch is retained");
        assert_eq!(record.observe(placement(&target)), Observed::Placement);
        assert_eq!(record.outcome, Some(LaunchOutcome::Launched));
    }

    #[test]
    fn terminal_label_enforces_uniqueness_owner_spaces_and_identity_authority() {
        let mut reg = Registry::default();
        let t1 = reg.create(new(None), 1000).unwrap();
        let t2 = reg.create(new(None), 1001).unwrap();
        let t3 = reg.create(new(None), 1002).unwrap();

        let bound = reg
            .assign_terminal_label(t1, "ws-1", Some("planner-1"), LabelSource::Workspace, Some("owner-a"))
            .unwrap();
        assert_eq!(
            bound,
            TerminalLabel {
                label: "planner-1".into(),
                space: "ws-1".into(),
                source: LabelSource::Workspace,
                owner: Some("owner-a".into()),
                terminal_id: address(t1),
            }
        );
        assert_eq!(reg.resolve_by_label("ws-1", "planner-1").unwrap(), t1);
        assert_eq!(reg.resolve_terminal_label_by_address(&address(t1)), Some(bound.clone()));
        assert_eq!(reg.resolve_terminal_label_by_address("planner-1"), None, "labels are not identities");
        assert_eq!(reg.resolve_terminal_label_by_address("t01"), None, "non-canonical addresses rejected");

        // Duplicate in the same space fails and points to existing identity without renaming.
        let dup = reg
            .assign_terminal_label(t2, "ws-1", Some("planner-1"), LabelSource::Dispatch, Some("owner-a"))
            .unwrap_err();
        assert_eq!(dup.kind, KIND_LABEL_TAKEN);
        assert!(dup.message.contains(&address(t1)), "{}", dup.message);
        assert_eq!(reg.terminal_label_view(t2), None);

        // Wrong owner cannot overwrite an owned label.
        let denied = reg
            .assign_terminal_label(t1, "ws-1", Some("other"), LabelSource::Caller, Some("owner-b"))
            .unwrap_err();
        assert_eq!(denied.kind, KIND_LABEL_FORBIDDEN);
        assert_eq!(reg.resolve_terminal_label(t1).unwrap(), bound);

        // Same label in another space is valid and preserves its own space and owner.
        let other_space = reg
            .assign_terminal_label(t2, "ws-2", Some("planner-1"), LabelSource::Dispatch, Some("owner-b"))
            .unwrap();
        assert_eq!(other_space.space, "ws-2");
        assert_eq!(other_space.terminal_id, address(t2));
        assert_eq!(reg.resolve_by_label("ws-1", "planner-1").unwrap(), t1);
        assert_eq!(reg.resolve_by_label("ws-2", "planner-1").unwrap(), t2);

        // Generated label uses permanent terminal address with zero random suffix.
        let generated = reg.assign_terminal_label(t3, "ws-1", None, LabelSource::Caller, None).unwrap();
        assert_eq!(generated.label, address(t3));
        assert_eq!(generated.source, LabelSource::Generated);
        assert_eq!(generated.terminal_id, address(t3));

        // Finishing the terminal releases its workspace label and rejects stale lookups.
        reg.finish(t1, Some(0), None, "exited", 1010);
        assert_eq!(reg.resolve_by_label("ws-1", "planner-1").unwrap_err().kind, "not_found");
        assert_eq!(reg.resolve_terminal_label(t1).unwrap_err().kind, "not_found");
        assert_eq!(reg.terminal_label_view(t1), None);

        // Workspace labels keep their existing reuse behavior after a terminal finishes.
        let rebound = reg
            .assign_terminal_label(t3, "ws-1", Some("planner-1"), LabelSource::Dispatch, Some("owner-c"))
            .unwrap();
        assert_eq!(rebound.label, "planner-1");
        assert_eq!(reg.resolve_by_label("ws-1", "planner-1").unwrap(), t3);

        // Child handles use semantic word pairs and never reuse a retired handle.
        let t4 = reg.create(new(None), 1003).unwrap();
        let generated_child = reg
            .assign_semantic_terminal_label(t4, CHILD_LABEL_SPACE, "agent-1", LabelSource::Dispatch, Some("agent-1"))
            .unwrap();
        assert!(crate::orchestration::handles::is_semantic_word_pair(&generated_child.label));
        assert_eq!(reg.resolve_by_label(CHILD_LABEL_SPACE, &generated_child.label).unwrap(), t4);
        let again = reg
            .assign_semantic_terminal_label(t4, CHILD_LABEL_SPACE, "agent-1", LabelSource::Dispatch, Some("agent-1"))
            .unwrap();
        assert_eq!(again, generated_child, "semantic assignment is idempotent for the same terminal and owner");

        let unowned_err = reg
            .assign_semantic_terminal_label(t4, CHILD_LABEL_SPACE, "node-1", LabelSource::Dispatch, None)
            .unwrap_err();
        assert_eq!(unowned_err.kind, KIND_LABEL_FORBIDDEN);
        let wrong_owner_err = reg
            .assign_semantic_terminal_label(t4, CHILD_LABEL_SPACE, "agent-2", LabelSource::Dispatch, Some("agent-2"))
            .unwrap_err();
        assert_eq!(wrong_owner_err.kind, KIND_LABEL_FORBIDDEN);
        assert_eq!(reg.resolve_terminal_label(t4).unwrap(), generated_child);

        reg.label(t4, &BTreeMap::from([("role".into(), "reviewer".into()), ("name".into(), "renamed".into())]))
            .unwrap();
        assert_eq!(reg.resolve_terminal_label(t4).unwrap(), generated_child);
        assert_eq!(reg.resolve_by_label(CHILD_LABEL_SPACE, &generated_child.label).unwrap(), t4);

        reg.retire_terminal_label(t4);
        reg.terminals.remove(&t4);
        assert_eq!(reg.resolve_by_label(CHILD_LABEL_SPACE, &generated_child.label).unwrap_err().kind, "not_found");
        let replacement_terminal = reg.create(new(None), 1004).unwrap();
        let replacement = reg
            .assign_semantic_terminal_label(
                replacement_terminal,
                CHILD_LABEL_SPACE,
                "agent-1",
                LabelSource::Dispatch,
                Some("agent-1"),
            )
            .unwrap();
        assert_ne!(replacement.label, generated_child.label);

        let t_mismatch = reg.create(new(None), 1005).unwrap();
        let initial_mismatch = reg
            .assign_semantic_terminal_label(
                t_mismatch,
                CHILD_LABEL_SPACE,
                "agent-mismatch",
                LabelSource::Dispatch,
                Some("agent-mismatch"),
            )
            .unwrap();
        reg.terminals.get_mut(&t_mismatch).unwrap().terminal_label.as_mut().unwrap().terminal_id = address(t1);
        let repaired = reg
            .assign_semantic_terminal_label(
                t_mismatch,
                CHILD_LABEL_SPACE,
                "agent-mismatch",
                LabelSource::Dispatch,
                Some("agent-mismatch"),
            )
            .unwrap();
        assert_eq!(repaired.terminal_id, address(t_mismatch));
        assert_ne!(repaired.label, initial_mismatch.label);
        assert!(reg.is_label_retired(CHILD_LABEL_SPACE, &initial_mismatch.label));
        assert_eq!(reg.resolve_by_label(CHILD_LABEL_SPACE, &repaired.label).unwrap(), t_mismatch);

        reg.terminals.remove(&t3);
        assert_eq!(reg.resolve_by_label("ws-1", "planner-1").unwrap_err().kind, "not_found");
        assert_eq!(reg.resolve_terminal_label_by_address(&address(t3)), None);

        // Invalid label and space values fail closed.
        for bad in ["", "bad label", "a/b", "-lead", "a=b", &"a".repeat(65)] {
            assert_eq!(check_label_value(bad).unwrap_err().kind, "invalid_params", "{bad:?}");
        }
        for bad in ["", "ws 1", "ws/1", "ws=1"] {
            assert_eq!(check_space(bad).unwrap_err().kind, "invalid_params", "{bad:?}");
        }

        // Mismatched terminal_id inside a persisted label fails closed.
        reg.terminals.get_mut(&t2).unwrap().terminal_label.as_mut().unwrap().terminal_id = address(t1);
        assert_eq!(reg.resolve_terminal_label(t2).unwrap_err().kind, "not_found");
        assert_eq!(reg.resolve_by_label("ws-2", "planner-1").unwrap_err().kind, "not_found");
    }

    #[test]
    fn retired_child_labels_survive_serde_and_keep_pending_restart_labels() {
        let mut reg = Registry::default();
        let kept = reg.create(NewTerminal { keep: true, ..new(None) }, 1000).unwrap();
        let kept_label = reg
            .assign_semantic_terminal_label(
                kept,
                CHILD_LABEL_SPACE,
                "agent-keep",
                LabelSource::Dispatch,
                Some("agent-keep"),
            )
            .unwrap();
        reg.finish(kept, None, None, "stopped_by_restart", 1010);
        assert_eq!(reg.resolve_by_label(CHILD_LABEL_SPACE, &kept_label.label).unwrap(), kept);
        assert_eq!(
            reg.assign_semantic_terminal_label(
                kept,
                CHILD_LABEL_SPACE,
                "agent-keep",
                LabelSource::Dispatch,
                Some("agent-keep")
            )
            .unwrap(),
            kept_label
        );

        reg.finish(kept, Some(0), None, "exited", 1020);
        assert_eq!(reg.resolve_by_label(CHILD_LABEL_SPACE, &kept_label.label).unwrap_err().kind, "not_found");

        let saved = serde_json::to_value(&reg).unwrap();
        let mut restored: Registry = serde_json::from_value(saved).unwrap();
        let fresh = restored.create(new(None), 1030).unwrap();
        let err = restored
            .assign_terminal_label(
                fresh,
                CHILD_LABEL_SPACE,
                Some(&kept_label.label),
                LabelSource::Dispatch,
                Some("agent-new"),
            )
            .unwrap_err();
        assert_eq!(err.kind, KIND_LABEL_TAKEN);
        let rebound = restored
            .assign_semantic_terminal_label(
                fresh,
                CHILD_LABEL_SPACE,
                "agent-keep",
                LabelSource::Dispatch,
                Some("agent-keep"),
            )
            .unwrap();
        assert_ne!(rebound.label, kept_label.label);
        assert_eq!(restored.resolve_by_label("", &rebound.label).unwrap_err().kind, "not_found");
        assert_eq!(restored.resolve_by_label(CHILD_LABEL_SPACE, "").unwrap_err().kind, "not_found");
        assert_eq!(restored.resolve_by_label("ws-other", &rebound.label).unwrap_err().kind, "not_found");
    }
}
