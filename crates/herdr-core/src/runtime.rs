//! The core's live side: its link to the holder, one parsed screen per live
//! terminal, adoption after a restart, and what happens when a program ends.

use crate::api::CoreInfo;
use crate::holder_proto::{self as proto, Exit, Goodbye};
use crate::paths::Paths;
use crate::paths::{read_state, write_atomic};
use crate::platform::{self, Stream as UnixStream, signal};
use crate::relay::Relay;
use crate::terminals::Registry;
use crate::viewers::Viewer;
use ghostty_vt::Terminal as Screen;
use std::collections::{HashMap, HashSet};
use std::io::{self, Write};
use std::path::PathBuf;
use std::sync::{Arc, Mutex, MutexGuard, mpsc};
use std::time::{Duration, Instant, SystemTime};
use tokio::sync::{Notify, oneshot};

mod holder_log;
mod holders;
pub(crate) mod persistence;
use persistence::RegistryWriter;

pub struct Core {
    pub(crate) coordinator_digest: Option<String>,
    pub coordinator_token_path: PathBuf,
    pub info: CoreInfo,
    pub(crate) network: Mutex<Option<Arc<crate::network::Network>>>,
    pub(crate) network_enrollment: crate::network::Enrollment,
    pub(crate) network_login: crate::network::LoginFlow,
    pub login_session: Option<platform::LoginSession>,
    pub started: Instant,
    pub stop: Notify,
    /// Set by `server.restart`: on stop, hand over instead of ending programs.
    pub restart: std::sync::atomic::AtomicBool,
    pub paths: Paths,
    pub state: Mutex<State>,
    /// Woken on every lifecycle change; waiters re-check what they need.
    pub changed: Notify,
    /// Work for the runtime that the holder thread can't do itself.
    pub jobs: tokio::sync::mpsc::UnboundedSender<crate::notes::Job>,
    pub jobs_rx: Mutex<Option<tokio::sync::mpsc::UnboundedReceiver<crate::notes::Job>>>,
    /// Sweeps of lost terminals in flight: stop and restart wait for them.
    pub(crate) sweeps: Arc<std::sync::atomic::AtomicUsize>,
    /// Holder startup and goodbye cannot cross, or a stop could leave a new holder behind.
    holder_start: Mutex<()>,
    /// The registry changed in a way a crash may lose: `save_soon` writes it shortly.
    dirty: std::sync::atomic::AtomicBool,
    save_due: Notify,
    pub(crate) image_due: Notify,
    /// Set once `start` has adopted every holder and reconciled the run
    /// records. Admission reads it: a pass before this point refuses every leaf,
    /// so no dispatch can start against unclassified records. The reconcile's
    /// own once-per-boot guard stays in `orchestration::Tables`; this is the
    /// published observation of it, not a second guard.
    startup_reconciled: std::sync::atomic::AtomicBool,
    verification: Mutex<crate::orchestration::report::VerificationTracker>,
    registry_writer: RegistryWriter,
}

#[derive(Default)]
pub struct State {
    pub reg: Registry,
    pub docs: std::collections::BTreeMap<String, crate::api::DocGetResult>,
    /// Workspace and lease records; no disk IO under this lock.
    pub orchestration: crate::orchestration::Tables,
    pub screens: HashMap<u32, Screen>,
    pub relays: HashMap<u32, Relay>,
    /// One deadline per terminal; image streams replace it instead of spawning timers.
    pub image_deadlines: HashMap<u32, (u64, tokio::time::Instant)>,
    pub viewers: HashMap<u32, Vec<Viewer>>,
    pub events: crate::events::Events,
    pub gates: HashMap<u32, crate::input::Gate>,
    pub queues: HashMap<u32, Arc<tokio::sync::Mutex<()>>>,
    pub sends: HashMap<u32, Arc<tokio::sync::Mutex<()>>>,
    pub foreground: HashMap<u32, Vec<oneshot::Sender<i32>>>,
    /// Waits matching output: they get every byte viewers get.
    pub output_watch: HashMap<u32, Vec<tokio::sync::mpsc::UnboundedSender<Vec<u8>>>>,
    /// The turn of each caller's last send to a terminal, until a bare wait reports it.
    pub last_send: HashMap<(String, u32), u64>,
    /// Waits in progress by (caller, terminal): a parent waiting needs no note.
    pub waiting: HashMap<(String, u32), usize>,
    /// Waited runs holding their `--rm` terminal through output collection.
    pub waited_removals: HashSet<u32>,
    /// A message was typed into this agent while it worked (so it sits in its
    /// queue) and no wait of its has returned since: who sent it.
    pub messages: HashMap<u32, Option<String>>,
    /// Chain runs whose prompt or acceptance task is in flight in this boot.
    pub chain_inflight: HashSet<(String, u32)>,
    /// Parents with a note delivery running.
    pub note_tasks: HashSet<u32>,
    /// When each terminal last printed anything, and how many times.
    pub last_output: HashMap<u32, Instant>,
    pub output_seq: HashMap<u32, u64>,
    /// Terminals a read is scrolling right now (viewers paused).
    pub stitching: HashSet<u32>,
    /// The last stitched read per terminal, good while it prints nothing:
    /// (output count after it, what it captured).
    pub stitched: HashMap<u32, (u64, crate::stitch::Capture)>,
    /// Every holder we talk to: one of our build takes new terminals, older ones drain.
    pub holders: Vec<Link>,
    pub pending: HashMap<u32, oneshot::Sender<Result<crate::terminals::Terminal, String>>>,
    pub killing: HashSet<u32>,
    pub stopping: bool,
    pub machines: Vec<crate::machines::Machine>,
    /// The line to each machine, by its core id, and the task keeping it up.
    pub lines: HashMap<String, crate::remote::LineState>,
    pub line_tasks: HashMap<String, tokio::task::AbortHandle>,
    /// Viewers here on terminals there, by (connection, channel here).
    pub relayed: HashMap<(usize, u32), crate::remote::Relayed>,
    /// Cores that dialed in, by id (kept), and the line to each while connected.
    pub peers: std::collections::BTreeMap<String, crate::remote::Peer>,
    pub peer_lines: HashMap<String, (usize, Arc<crate::remote::Line>)>,
    /// Notes from other machines for parents here, until typed.
    pub afar_notes: HashMap<u32, Vec<crate::notes::AfarNote>>,
    /// Monotonic sequence number for queued `afar_notes`.
    pub next_note_seq: u64,
    /// Active network id, mirrored here so state-locked paths never acquire `core.network`.
    pub network_id: Option<[u8; 32]>,
    /// Provisional callback grants: (parent, machine) -> (runs pending, keep after failure).
    pub afar_runs: HashMap<(u32, String), (usize, bool)>,
    /// What a machine must hear once its line is back (a parent here finished).
    pub machine_outbox: HashMap<String, Vec<serde_json::Value>>,
    /// When each holder was last reconnected to after our reading of it failed.
    pub relinked: HashMap<String, Instant>,
    /// Failed relinks still own programs; explicit stop must tell them to exit.
    pub disconnected: HashMap<String, PathBuf>,
    /// Each connected machine's terminals as seen from here, kept current by
    /// its events: machine id -> address (`rohan/t7`) -> record.
    pub mirrors: HashMap<String, std::collections::BTreeMap<String, serde_json::Value>>,
    /// Approximate retained JSON bytes per machine mirror (capped per machine).
    pub mirror_bytes: HashMap<String, usize>,
    /// Puts arriving in pieces from other cores, by transfer handle.
    pub puts: HashMap<String, crate::put::Transfer>,
}

pub struct Link {
    /// Frames for the holder, written by their own thread: the core never
    /// blocks on the socket while holding its lock (the holder writes to us
    /// under its own lock; both waiting would freeze the session).
    writer: mpsc::Sender<Vec<u8>>,
    pub pid: u32,
    pub instance: String,
    /// Same build as this core: new terminals go here.
    pub current: bool,
    bye: mpsc::Sender<()>,
    bye_rx: Option<mpsc::Receiver<()>>,
}

pub(crate) type TerminalCheck = dyn Fn(&State) -> Result<(), crate::rpc::RpcError> + Send + Sync;

impl State {
    /// The holder that runs terminal `id`.
    pub fn link(&self, id: u32) -> Option<&Link> {
        let instance = self.reg.terminals.get(&id)?.holder.as_deref()?;
        self.holders.iter().find(|l| l.instance == instance)
    }

    /// The holder new terminals go to.
    pub fn current(&self) -> Option<&Link> {
        self.holders.iter().find(|l| l.current)
    }
}

impl Link {
    pub fn send(&self, frame: &[u8]) {
        let _ = self.writer.send(frame.to_vec());
    }

    pub fn input(&self, id: u32, bytes: &[u8]) {
        if !bytes.is_empty() {
            self.send(&proto::frame(proto::INPUT, id, bytes));
        }
    }
}

thread_local! {
    static STATE_LOCK_DEPTH: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

/// Returns `true` if the current thread currently holds `Core`'s state lock.
/// Used by debug assertions to enforce the global `network.view` -> `core.state` lock order.
impl Core {
    /// Whether the startup reconcile has run. Admission refuses every leaf
    /// until it has, which is how I24 is checked rather than assumed.
    pub(crate) fn startup_reconciled(&self) -> bool {
        self.startup_reconciled.load(std::sync::atomic::Ordering::SeqCst)
    }
}

pub(crate) fn holding_state_lock() -> bool {
    STATE_LOCK_DEPTH.with(|depth| depth.get() > 0)
}

/// Test-only: take and release the state-lock depth so lease decisions that
/// assert the lock can be exercised without a whole `Core`. Compiles only under
/// `#[cfg(test)]`, touches no runtime behavior.
#[cfg(test)]
pub(crate) fn take_state_lock_depth_for_tests() {
    STATE_LOCK_DEPTH.with(|depth| depth.set(depth.get() + 1));
}

#[cfg(test)]
pub(crate) fn release_state_lock_depth_for_tests() {
    STATE_LOCK_DEPTH.with(|depth| depth.set(depth.get().saturating_sub(1)));
}

/// Guard for `Core.state` that tracks lock nesting in debug builds to catch lock-order inversions.
pub struct StateGuard<'a>(MutexGuard<'a, State>);

impl std::ops::Deref for StateGuard<'_> {
    type Target = State;
    fn deref(&self) -> &State {
        &self.0
    }
}

impl std::ops::DerefMut for StateGuard<'_> {
    fn deref_mut(&mut self) -> &mut State {
        &mut self.0
    }
}

impl Drop for StateGuard<'_> {
    fn drop(&mut self) {
        STATE_LOCK_DEPTH.with(|depth| depth.set(depth.get().saturating_sub(1)));
    }
}

const SAVE_SOON: Duration = Duration::from_secs(2);
/// At most one reconnect per holder in this long: a failure that comes back is not retried.
const RELINK_GAP: Duration = Duration::from_secs(5);
/// How long a reconnect waits for the holder's welcome.
const RELINK_WAIT: Duration = Duration::from_millis(if cfg!(test) { 200 } else { 5000 });

/// Each machine line's settled state, keyed by machine id, as the run reconcile
/// reads it. A line nobody has dialed yet has not settled, which is not the same
/// as failing, and only a settled failure may park a run.
pub(crate) fn line_states(st: &State) -> std::collections::BTreeMap<String, crate::orchestration::run::recover::Line> {
    use crate::orchestration::run::recover::Line;
    use crate::remote::LineState;
    st.machines
        .iter()
        .map(|machine| {
            let settled = match st.lines.get(&machine.id) {
                Some(LineState::Connected(_)) => Line::Connected,
                Some(LineState::Connecting) | None => Line::NotYetKnown,
                Some(_) => Line::Failed,
            };
            (machine.id.clone(), settled)
        })
        .collect()
}

pub fn now_ms() -> u64 {
    SystemTime::now().duration_since(SystemTime::UNIX_EPOCH).map_or(0, |d| d.as_millis() as u64)
}

pub(crate) fn handoff_launch_observation(
    st: &State,
    address: &str,
) -> crate::orchestration::core_store::HandoffLaunchObservation {
    use crate::orchestration::core_store::HandoffLaunchObservation;
    let Some(id) = crate::terminals::parse_id(address) else {
        return HandoffLaunchObservation::Absent;
    };
    match st.reg.terminals.get(&id) {
        Some(t) if t.is_live() && t.pid.is_some() => HandoffLaunchObservation::Live,
        Some(t) if !t.is_live() => HandoffLaunchObservation::Absent,
        Some(_) => HandoffLaunchObservation::Unknown,
        None => HandoffLaunchObservation::Absent,
    }
}

fn finish_reason(killed: bool, stopping: bool, host_shutdown: bool) -> &'static str {
    if killed {
        "killed"
    } else if stopping {
        "server_stop"
    } else if host_shutdown {
        "host_shutdown"
    } else {
        "exited"
    }
}

impl Core {
    pub fn start(paths: Paths, info: CoreInfo) -> io::Result<Arc<Core>> {
        let mut reg: Registry = read_state(&paths.state.join("terminals.json"))?;
        crate::resume::prepare_state(&paths.state, &mut reg);
        let docs_path = paths.state.join("docs.json");
        let docs = read_state(&docs_path).unwrap_or_else(|e| {
            let _ = writeln!(io::stderr(), "core: cannot load documents, starting empty: {e}");
            if let Err(e) = std::fs::rename(&docs_path, paths.state.join("docs.json.bad")) {
                let _ = writeln!(io::stderr(), "core: cannot quarantine documents: {e}");
            }
            Default::default()
        });
        std::fs::create_dir_all(paths.state.join("screens"))?;
        let orchestration = crate::orchestration::Tables::load(&paths.state)?;
        let mut machines: Vec<crate::machines::Machine> = read_state(&paths.state.join("machines.json"))?;
        machines.retain(|machine| !machine.is_network());
        let peers = read_state(&paths.state.join("peers.json"))?;
        let (jobs, jobs_rx) = tokio::sync::mpsc::unbounded_channel();
        let coordinator_token_path = paths.coordinator_token_path.clone();
        let coordinator_digest =
            crate::orchestration::identity::coordinator_digest_from_env_and_file(&coordinator_token_path)
                .map_err(|error| io::Error::new(io::ErrorKind::InvalidInput, error.message))?;
        let core = Arc::new(Core {
            coordinator_digest,
            coordinator_token_path,
            info,
            network: Default::default(),
            network_enrollment: Default::default(),
            network_login: Default::default(),
            login_session: platform::login_session(),
            started: Instant::now(),
            stop: Notify::new(),
            restart: Default::default(),
            registry_writer: RegistryWriter::new(paths.state.join("terminals.json"))?,
            paths,
            state: Mutex::new(State { reg, docs, machines, peers, orchestration, ..Default::default() }),
            changed: Notify::new(),
            jobs,
            jobs_rx: Mutex::new(Some(jobs_rx)),
            sweeps: Default::default(),
            holder_start: Default::default(),
            dirty: Default::default(),
            save_due: Notify::new(),
            image_due: Notify::new(),
            startup_reconciled: std::sync::atomic::AtomicBool::new(false),
            verification: Mutex::new(crate::orchestration::report::VerificationTracker::default()),
        });
        core.attach_all()?;
        core.reconcile_handoffs_at_startup();
        core.reconcile_batch_launches_at_startup();
        core.run_startup_reconcile_gate();
        Ok(core)
    }

    fn run_startup_reconcile_gate(&self) {
        let orch_dir = self.paths.state.join(crate::orchestration::DIR);
        let barrier = crate::orchestration::barrier::Barrier::new(&orch_dir);
        let authority_audit = crate::orchestration::audit::AuthorityAudit::new(&orch_dir);
        if let Err(err) = authority_audit.read() {
            let msg = match barrier.raise(&err.message) {
                Ok(()) => err.message,
                Err(io_err) => format!("{}; also failed to raise barrier: {io_err}", err.message),
            };
            let _ = writeln!(io::stderr(), "core: startup audit scan failed: {msg}");
            self.lock().orchestration.set_startup_error(Some(msg));
            return;
        }
        let recovery_audit = crate::orchestration::audit::Audit::new(&orch_dir);
        if let Err(err) = recovery_audit.read() {
            let msg = match barrier.raise(&err.message) {
                Ok(()) => err.message,
                Err(io_err) => format!("{}; also failed to raise barrier: {io_err}", err.message),
            };
            let _ = writeln!(io::stderr(), "core: startup audit scan failed: {msg}");
            self.lock().orchestration.set_startup_error(Some(msg));
            return;
        }
        if barrier.is_set() {
            let msg = format!("recovery barrier stands at {}", barrier.path().display());
            let _ = writeln!(io::stderr(), "core: {msg}");
            self.lock().orchestration.set_startup_error(Some(msg));
            return;
        }
        let unreadable = self.lock().orchestration.unreadable_tables();
        if !unreadable.is_empty() {
            let msg = format!("unreadable orchestration tables: {}", unreadable.join("; "));
            let _ = writeln!(io::stderr(), "core: {msg}");
            self.lock().orchestration.set_startup_error(Some(msg));
            return;
        }
        let now = now_ms();
        let planned = {
            let mut st = self.lock();
            let state = &mut *st;
            if state.orchestration.is_reconciled() {
                Ok(None)
            } else {
                let lines = line_states(state);
                let facts = crate::orchestration::run::recover::Facts {
                    terminals: &state.reg.terminals,
                    workspaces: &state.orchestration.workspaces,
                    lines: &lines,
                    now_ms: now,
                };
                crate::orchestration::run::recover::plan_reconcile(
                    &mut state.orchestration.core,
                    &facts,
                    &barrier,
                    None,
                )
                .map(Some)
            }
        };
        let (mut report, pending) = match planned {
            Ok(Some(pair)) => pair,
            Ok(None) => {
                self.startup_reconciled.store(true, std::sync::atomic::Ordering::SeqCst);
                return;
            }
            Err(err) => {
                let _ = writeln!(io::stderr(), "core: startup reconcile failed: {}", err.message);
                self.lock().orchestration.set_startup_error(Some(err.message));
                return;
            }
        };
        for item in pending {
            let mut st = self.lock();
            let state = &mut *st;
            if let Err(err) = crate::orchestration::run::recover::finish_orphaned(
                &mut state.orchestration.core,
                &state.orchestration.workspaces,
                &mut report,
                item,
                now,
            ) {
                let _ = writeln!(io::stderr(), "core: startup reconcile finish failed: {}", err.message);
                state.orchestration.set_startup_error(Some(err.message));
                return;
            }
        }
        let writers = {
            let mut st = self.lock();
            st.orchestration.set_reconciled(true);
            if st.orchestration.core.has_records() {
                crate::orchestration::docs::publish(self, &mut st);
            }
            st.orchestration.save_dirty();
            st.orchestration.writers()
        };
        for writer in writers {
            if let Err(err) = writer.flush_blocking() {
                let msg = format!("startup reconcile flush failed: {err}");
                let _ = writeln!(io::stderr(), "core: {msg}");
                let mut st = self.lock();
                st.orchestration.set_reconciled(false);
                st.orchestration.set_startup_error(Some(msg));
                return;
            }
        }
        let _ = writeln!(io::stderr(), "core: reconciled {} run records (startup)", report.verdicts.len());
        self.startup_reconciled.store(true, std::sync::atomic::Ordering::SeqCst);
    }

    #[cfg(all(test, unix))]
    pub(crate) fn start_with_registry_writer_for_tests(
        paths: Paths,
        info: CoreInfo,
        registry_writer: RegistryWriter,
    ) -> io::Result<Arc<Self>> {
        let mut core = Self::start(paths, info)?;
        if let Some(c) = Arc::get_mut(&mut core) {
            c.registry_writer = registry_writer;
        }
        Ok(core)
    }

    pub(crate) fn lock_verification(
        &self,
    ) -> std::sync::MutexGuard<'_, crate::orchestration::report::VerificationTracker> {
        debug_assert!(
            !holding_state_lock(),
            "lock order violation: Core.verification must be acquired before Core.state"
        );
        self.verification.lock().unwrap_or_else(|p| p.into_inner())
    }

    /// Hand one observed finish to the run side. The caller holds the state lock,
    /// and nothing here touches disk: the run and lease tables only mark
    /// themselves dirty for the ordered writer, and report file persistence is
    /// dispatched off-lock through `notes::Job::PersistReport`.
    pub(crate) fn advance_handoff_after_source_exit(&self, st: &mut State, id: &str) {
        use crate::orchestration::handoff::HandoffPhase;
        let Some(transaction) = st.orchestration.core.state().handoffs.get(id).cloned() else {
            return;
        };
        if !matches!(transaction.record.phase, HandoffPhase::Requested | HandoffPhase::Compacting) {
            return;
        }
        let request = transaction.record.request;
        let Some(node_uuid) = request.node_uuid.as_deref() else {
            return;
        };
        let Some(source_agent_uuid) = request.source_agent_uuid.as_deref() else {
            return;
        };
        if let Err(error) = st.orchestration.core.tx_handoff_source_exited(id, node_uuid, transaction.attempt) {
            let _ = writeln!(io::stderr(), "core: cannot record handoff source exit: {}", error.message);
            return;
        }
        if let Err(error) = st.orchestration.save_core_state() {
            let _ = writeln!(io::stderr(), "core: cannot persist handoff source exit: {}", error.message);
            return;
        }
        let revisions = (
            st.orchestration.core.state().nodes.get(node_uuid).map(|node| node.revision),
            st.orchestration.core.state().agents.get(source_agent_uuid).map(|agent| agent.revision),
        );
        let (Some(node_revision), Some(source_revision)) = revisions else {
            return;
        };
        if let Err(error) = st.orchestration.core.tx_handoff_release(id, node_revision, source_revision) {
            let _ = writeln!(io::stderr(), "core: cannot release handoff: {}", error.message);
            return;
        }
        if let Err(error) = st.orchestration.save_core_state() {
            let _ = writeln!(io::stderr(), "core: cannot persist handoff release: {}", error.message);
        }
    }

    fn observe_handoff_exit(&self, st: &mut State, address: &str) {
        use crate::orchestration::handoff::HandoffPhase;
        let awaiting: Vec<String> = st
            .orchestration
            .core
            .state()
            .handoffs
            .iter()
            .filter(|(_, h)| matches!(h.record.phase, HandoffPhase::Requested | HandoffPhase::Compacting))
            .filter(|(_, h)| {
                h.record
                    .request
                    .source_agent_uuid
                    .as_deref()
                    .and_then(|source| st.orchestration.core.state().agents.get(source))
                    .and_then(|agent| agent.terminal_address.as_deref())
                    == Some(address)
            })
            .map(|(id, _)| id.clone())
            .collect();
        for id in awaiting {
            self.advance_handoff_after_source_exit(st, &id);
        }
    }

    fn reconcile_handoffs_at_startup(&self) {
        use crate::orchestration::core_store::{HandoffLaunchRecovery, HandoffLaunchState};
        use crate::orchestration::handoff::HandoffPhase;
        let mut st = self.lock();
        let pending: Vec<(String, String, u32, Option<String>)> = st
            .orchestration
            .core
            .state()
            .handoffs
            .iter()
            .filter(|(_, h)| {
                h.record.phase == HandoffPhase::Admitted
                    && h.record.request.mode != crate::orchestration::handoff::HandoffMode::Portable
                    && matches!(
                        h.launch_state,
                        Some(HandoffLaunchState::PendingStart | HandoffLaunchState::LaunchAmbiguous)
                    )
            })
            .filter_map(|(id, h)| {
                h.record
                    .request
                    .node_uuid
                    .clone()
                    .map(|node_uuid| (id.clone(), node_uuid, h.attempt, h.reserved_terminal_id.clone()))
            })
            .collect();
        if pending.is_empty() {
            return;
        }
        let mut changed = false;
        for (id, node_uuid, attempt, reserved) in pending {
            let observation = reserved
                .as_deref()
                .map(|address| handoff_launch_observation(&st, address))
                .unwrap_or(crate::orchestration::core_store::HandoffLaunchObservation::Unknown);
            match st.orchestration.core.reconcile_handoff_launch(&id, observation) {
                Ok(HandoffLaunchRecovery::AdoptExisting) => {
                    match st.orchestration.core.tx_handoff_finish(&id, &node_uuid, attempt, true) {
                        Ok(()) => changed = true,
                        Err(error) => {
                            let _ = writeln!(io::stderr(), "core: cannot adopt handoff launch: {}", error.message);
                        }
                    }
                }
                Ok(HandoffLaunchRecovery::SafeToRetryAfterFail) => {
                    match st.orchestration.core.tx_handoff_finish(&id, &node_uuid, attempt, false) {
                        Ok(()) => changed = true,
                        Err(error) => {
                            let _ = writeln!(io::stderr(), "core: cannot fail handoff launch: {}", error.message);
                        }
                    }
                }
                Ok(HandoffLaunchRecovery::NoAction | HandoffLaunchRecovery::KeepAmbiguousBarrier) => {}
                Err(error) => {
                    let _ = writeln!(io::stderr(), "core: cannot reconcile handoff launch: {}", error.message);
                }
            }
        }
        if changed && let Err(error) = st.orchestration.save_core_state() {
            let _ = writeln!(io::stderr(), "core: cannot persist handoff launch recovery: {}", error.message);
        }
    }

    fn reconcile_batch_launches_at_startup(&self) {
        use crate::orchestration::batch::{BatchItemState, BatchScopeKey};
        use crate::orchestration::core_store::HandoffLaunchObservation;
        let mut st = self.lock();
        let pending: Vec<(BatchScopeKey, String, Option<u32>, String)> = st
            .orchestration
            .core
            .state()
            .batches
            .records
            .values()
            .flat_map(|record| {
                record.items.iter().filter_map(|item| {
                    if item.state != BatchItemState::Unknown {
                        return None;
                    }
                    item.reserved_terminal_id.clone().and_then(|address| {
                        item.node_uuid.clone().map(|node| (record.scope.clone(), node, item.attempt, address))
                    })
                })
            })
            .collect();
        if pending.is_empty() {
            return;
        }
        let mut changed = false;
        for (scope, node_uuid, attempt, address) in pending {
            let mut outcome = match handoff_launch_observation(&st, &address) {
                HandoffLaunchObservation::Live => BatchItemState::Started,
                HandoffLaunchObservation::Absent => BatchItemState::Failed,
                HandoffLaunchObservation::Unknown => BatchItemState::Unknown,
            };
            let mut reason = match outcome {
                BatchItemState::Started => None,
                BatchItemState::Failed => {
                    Some("reserved terminal confirmed absent during startup reconciliation".to_string())
                }
                BatchItemState::Unknown => {
                    Some("reserved terminal outcome remains unknown after startup reconciliation".to_string())
                }
                BatchItemState::Pending => unreachable!("startup observation never yields pending"),
            };
            if outcome == BatchItemState::Started
                && let Some(attempt) = attempt
            {
                let parent_terminal = crate::terminals::parse_id(&address)
                    .and_then(|id| st.reg.terminals.get(&id).and_then(|terminal| terminal.parent.clone()));
                if let Err(error) = st.orchestration.core.tx_batch_launch_started(
                    &scope,
                    &node_uuid,
                    attempt,
                    &address,
                    parent_terminal.as_deref(),
                    now_ms(),
                ) {
                    eprintln!("core: cannot bind reconciled batch launch: {}", error.message);
                    outcome = BatchItemState::Unknown;
                    reason = Some(format!("terminal launch binding failed: {}", error.message));
                }
            }
            match st.orchestration.core.tx_batch_launch_finish(&scope, &node_uuid, outcome, attempt, reason, now_ms()) {
                Ok(_) => changed = true,
                Err(error) => {
                    let _ = writeln!(io::stderr(), "core: cannot reconcile batch launch: {}", error.message);
                }
            }
        }
        if changed && let Err(error) = st.orchestration.save_core_state() {
            let _ = writeln!(io::stderr(), "core: cannot persist batch launch recovery: {}", error.message);
        }
    }

    fn observe_run_finish(&self, st: &mut State, id: u32) {
        let Some(terminal) = st.reg.terminals.get(&id).cloned() else { return };
        let batch_output = self.screen_text(st, id);
        let batch_actions =
            crate::orchestration::batch_finish::observe_terminal_finish(st, &terminal, batch_output, now_ms());
        for job in batch_actions.verify {
            let _ = self.jobs.send(crate::notes::Job::VerifyBatchNode {
                scope: job.scope,
                node_uuid: job.node_uuid,
                workspace_path: job.workspace_path,
            });
        }
        for (scope, agent_uuid) in batch_actions.promote {
            let _ = self.jobs.send(crate::notes::Job::PromoteQueuedBatchNode { scope, agent_uuid });
        }
        let orchestration = &mut st.orchestration;
        let recorded = crate::orchestration::run::hooks::observe_finish_in(
            &mut orchestration.core,
            &orchestration.workspaces,
            &terminal,
            now_ms(),
        );
        match recorded {
            Ok(crate::orchestration::run::hooks::Finish::Ignored)
            | Ok(crate::orchestration::run::hooks::Finish::AlreadyObserved) => return,
            Ok(crate::orchestration::run::hooks::Finish::Verifying)
            | Ok(crate::orchestration::run::hooks::Finish::Recorded) => {
                let candidates: Vec<(String, u32)> = st
                    .orchestration
                    .core
                    .runs()
                    .values()
                    .filter(|r| {
                        r.terminal.as_deref() == Some(terminal.address.as_str())
                            && !st.orchestration.core.run_state(r).is_terminal()
                            && r.report.status != crate::orchestration::run::ReportStatus::Preserved
                            && r.report.status != crate::orchestration::run::ReportStatus::AbsentConfirmed
                    })
                    .map(|r| (r.run_id.clone(), r.attempt))
                    .collect();
                match candidates.as_slice() {
                    [] => {}
                    [(run_id, attempt)] => {
                        let captured = crate::orchestration::report::trailing_in_state(self, st, &terminal);
                        let _ = self.jobs.send(crate::notes::Job::PersistReport {
                            run_id: run_id.clone(),
                            attempt: *attempt,
                            captured,
                        });
                    }
                    _ => {
                        let _ = writeln!(
                            io::stderr(),
                            "core: multiple non-terminal runs share terminal {}; report disposition stays unknown",
                            terminal.address
                        );
                    }
                }
            }
            Ok(crate::orchestration::run::hooks::Finish::OrphanedConverging { run_id, attempt }) => {
                let captured = crate::orchestration::report::trailing_in_state(self, st, &terminal);
                let _ = self.jobs.send(crate::notes::Job::ConvergeOrphan { run_id, attempt, captured });
            }
            Ok(crate::orchestration::run::hooks::Finish::Waiting(_)) => {}
            Err(e) => {
                let _ = writeln!(io::stderr(), "core: cannot record a run finish: {}", e.message);
            }
        }
        crate::orchestration::docs::publish(self, st);
    }

    /// Reconcile the runs the daemon just learned something about: the whole
    /// layer once at startup, or one machine's runs when its line settles. The
    /// once-per-boot guard lives in the orchestration tables.
    pub(crate) fn reconcile_runs(&self, st: &mut State, machine: Option<&str>) {
        let terminals = st.reg.terminals.clone();
        let lines = line_states(st);
        let barrier = crate::orchestration::barrier::Barrier::new(&self.paths.state.join(crate::orchestration::DIR));
        let now = now_ms();
        let reconciled = match machine {
            None => st
                .orchestration
                .reconcile_runs_once(&terminals, &lines, &barrier, now)
                .map(|report| report.map(|r| r.verdicts.len())),
            Some(machine) => st
                .orchestration
                .reconcile_runs_on(machine, &terminals, &lines, &barrier, now)
                .map(|report| Some(report.verdicts.len())),
        };
        match reconciled {
            Ok(Some(count)) => {
                let where_ = machine.unwrap_or("startup");
                let _ = writeln!(io::stderr(), "core: reconciled {count} run records ({where_})");
                if count > 0 {
                    crate::orchestration::docs::publish(self, st);
                }
            }
            Ok(None) => {}
            Err(e) => {
                let _ = writeln!(io::stderr(), "core: cannot reconcile run records: {}", e.message);
            }
        }
        st.orchestration.save_dirty();
        self.changed.notify_waiters();
    }

    /// Settings from config.toml, read fresh (a broken file means defaults here;
    /// `run` reports it).
    pub fn settings(&self) -> crate::config::Config {
        crate::config::load(&self.paths.config).unwrap_or_default()
    }

    pub fn history_bytes(&self) -> usize {
        self.settings().history_bytes()
    }

    /// Global lock order: `network.view` MUST always be acquired before `core.state`.
    pub fn lock(&self) -> StateGuard<'_> {
        let guard = self.state.lock().unwrap_or_else(|p| p.into_inner());
        STATE_LOCK_DEPTH.with(|depth| depth.set(depth.get() + 1));
        StateGuard(guard)
    }

    pub(crate) fn snapshot_path(&self, id: u32) -> PathBuf {
        self.paths.state.join("screens").join(format!("{}.snap", crate::terminals::address(id)))
    }

    /// A live terminal's saved screen, read once: a later loss must not bring back an older one.
    pub(crate) fn take_saved_screen(&self, id: u32) -> Option<Screen> {
        let path = self.snapshot_path(id);
        let bytes = std::fs::read(&path).ok();
        let _ = std::fs::remove_file(&path);
        Screen::restore(&bytes?, self.history_bytes())
    }

    pub fn save(&self, st: &State) {
        self.dirty.store(false, std::sync::atomic::Ordering::SeqCst);
        let bytes = serde_json::to_vec(&st.reg).expect("registry serializes");
        self.registry_writer.save(bytes);
        st.orchestration.save_dirty();
    }

    /// Acknowledged mutations wait here without holding the state lock or blocking the executor.
    /// Attach, events.subscribe snapshots, forwarded run `afar`, and NotesAfar replies do not wait.
    /// A failed write is reported here and retried in the background.
    pub async fn flush_saved(&self) -> Result<(), crate::rpc::RpcError> {
        self.wait_for_save().await?.map_err(|e| {
            crate::rpc::RpcError::new(
                "unavailable",
                format!("cannot save terminals: {e}; the operation may already have completed"),
                "check the terminal and disk before retrying",
            )
        })
    }

    /// Return the action's observed result even when a registry write failed.
    pub async fn flush_observed(&self) -> Result<(), crate::rpc::RpcError> {
        self.wait_for_save().await.map(drop)
    }

    async fn wait_for_save(&self) -> Result<io::Result<()>, crate::rpc::RpcError> {
        let orchestration = self.lock().orchestration.writers();
        tokio::time::timeout(Duration::from_secs(10), async {
            self.registry_writer.flush().await?;
            for writer in &orchestration {
                writer.flush().await?;
            }
            Ok(())
        })
        .await
        .map_err(|_| {
            crate::rpc::RpcError::new(
                "unavailable",
                "persistence timed out; the operation may already have completed",
                "check the terminal and disk before retrying",
            )
        })
    }

    /// For frequent changes a crash may lose (the next start rebuilds them):
    /// saved within `SAVE_SOON`, once for a burst. Call with the lock held.
    pub fn save_soon(&self) {
        if !self.dirty.swap(true, std::sync::atomic::Ordering::SeqCst) {
            self.save_due.notify_one();
        }
    }

    pub async fn save_when_due(self: Arc<Self>) {
        loop {
            self.save_due.notified().await;
            tokio::time::sleep(SAVE_SOON).await;
            let st = self.lock();
            if self.dirty.load(std::sync::atomic::Ordering::SeqCst) {
                self.save(&st);
            }
        }
    }

    /// Snapshot the active Network handle without retaining the mutex across calls.
    pub(crate) fn network(&self) -> Option<Arc<crate::network::Network>> {
        self.network.lock().unwrap().clone()
    }

    /// A program ended: record it, keep its final screen on disk, let the holder forget it.
    pub fn finish(&self, st: &mut State, id: u32, exit: Exit) {
        let reason = finish_reason(st.killing.contains(&id), st.stopping, platform::host_shutdown_in_progress());
        if let Some(link) = st.link(id) {
            link.send(&proto::frame(proto::RELEASE, id, &[]));
        }
        self.record_finish(st, id, exit, reason);
        self.save(st);
        self.changed.notify_waiters();
    }

    pub(crate) fn record_finish(&self, st: &mut State, id: u32, exit: Exit, reason: &str) {
        if !st.reg.terminals.get(&id).is_some_and(|t| t.is_live()) {
            return;
        }
        let reason = if st.killing.remove(&id) {
            "killed"
        } else if reason == "exited" && st.reg.terminals[&id].keep && exit.code.is_none() && exit.signal.is_some() {
            "signaled"
        } else {
            reason
        };
        if let Some(t) = st.reg.terminals.get_mut(&id) {
            if let Some(resume) = &mut t.resume {
                crate::resume::remove_launch(&self.paths.state, resume.launch.take().as_deref());
            }
            t.first_task_turn = None;
            let change = crate::status::reset(t);
            self.status_changed(st, id, change);
        }
        let finished_address = st.reg.terminals.get(&id).map(|terminal| terminal.address.clone());
        st.reg.finish(id, exit.code, exit.signal, reason, now_ms());
        self.observe_run_finish(st, id);
        if let Some(address) = finished_address.as_deref() {
            self.observe_handoff_exit(st, address);
        }
        let finished_ms = st.reg.terminals.get(&id).and_then(|t| t.finished_ms);
        let end = serde_json::json!({"reason": reason, "exit_code": exit.code, "signal": exit.signal, "finished_ms": finished_ms});
        let pending = st.reg.terminals[&id].is_live();
        self.emit(st, if pending { "lost" } else { "finished" }, id, end.clone());
        if pending {
            let t = st.reg.terminals.get_mut(&id).expect("lost");
            t.news += 1;
            t.told_parent = false;
        } else {
            let parent_addr = crate::terminals::address(id);
            if crate::orchestration::run::orphan::mark_parent_exited(
                &mut st.orchestration.core,
                &st.orchestration.workspaces,
                &parent_addr,
                now_ms(),
            ) {
                crate::orchestration::docs::publish(self, st);
            }
            self.news(st, id);
            let _ = self.jobs.send(crate::notes::Job::Orphaned(id));
            crate::remote::orphaned_afar(self, st, id); // before `--rm` forgets where it reached
        }
        if let (Some(relay), Some(screen)) = (st.relays.get_mut(&id), st.screens.get_mut(&id)) {
            relay.flush(screen);
        }
        self.queue_resize_paints(st, id, None);
        for v in st.viewers.remove(&id).unwrap_or_default() {
            v.conn.with(|out| out.finish(v.channel, end.to_string().as_bytes()));
        }
        st.relays.remove(&id);
        if let Some(snapshot) = st.screens.remove(&id).and_then(|s| s.snapshot())
            && let Err(e) = write_atomic(&self.snapshot_path(id), &snapshot)
        {
            let _ = writeln!(io::stderr(), "core: cannot save screen of {}: {e}", crate::terminals::address(id));
        }
        // `--rm`: gone now, unless a run or its parent is waiting for the result.
        let rm = st.reg.terminals.get(&id).is_some_and(|t| {
            !t.is_live()
                && t.rm
                && !st.waited_removals.contains(&id)
                && !t.parent.as_ref().is_some_and(|p| st.waiting.contains_key(&(p.clone(), id)))
        });
        if rm {
            self.remove(st, id);
        }
        self.prune(st);
    }

    /// Forgets finished terminals past their retention. Runs when one finishes,
    /// at startup and on every list, so a quiet core keeps nothing too long.
    pub fn prune(&self, st: &mut State) {
        for gone in st.reg.expired(now_ms()) {
            if !st.waited_removals.contains(&gone) {
                self.remove(st, gone);
            }
        }
    }

    /// The screen text of a live or finished terminal.
    pub fn screen_text(&self, st: &State, id: u32) -> Option<String> {
        self.screen_text_checked(st, id).ok()
    }

    pub(crate) fn screen_text_checked(&self, st: &State, id: u32) -> Result<String, String> {
        match st.screens.get(&id) {
            Some(screen) => Ok(screen.plain_text()),
            None => {
                let path = self.snapshot_path(id);
                let bytes =
                    std::fs::read(&path).map_err(|e| format!("cannot read screen snapshot {}: {e}", path.display()))?;
                Screen::restore(&bytes, self.history_bytes())
                    .map(|s| s.plain_text())
                    .ok_or_else(|| format!("cannot decode screen snapshot {}", path.display()))
            }
        }
    }

    pub fn remove(&self, st: &mut State, id: u32) {
        // Gone before it is announced: a fresh snapshot for a subscriber that
        // fell behind must not bring it back.
        let Some(was) = st.reg.terminals.remove(&id) else { return };
        self.emit_from(st, "removed", id, serde_json::json!({}), Some(&was));
        let _ = std::fs::remove_file(self.snapshot_path(id));
        crate::api::forget_puts(st, |t| t.terminal == id);
        let _ = std::fs::remove_dir_all(crate::put::dir(&self.paths.state, id));
        self.save(st);
    }

    pub fn signal(&self, st: &State, id: u32, signal: i32) {
        if let Some(link) = st.link(id) {
            link.send(&proto::json_frame(proto::SIGNAL, id, &proto::Signal { signal }));
        }
    }

    /// Waits until `done` holds or the timeout passes; returns whether it held.
    pub async fn wait_for(&self, timeout: Duration, done: impl Fn(&State) -> bool) -> bool {
        let deadline = tokio::time::Instant::now() + timeout;
        loop {
            let notified = self.changed.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            if done(&self.lock()) {
                return true;
            }
            if tokio::time::timeout_at(deadline, notified).await.is_err() {
                return done(&self.lock());
            }
        }
    }

    /// Hang up, then escalate. Returns once the program ended or KILL timed out.
    pub async fn kill(&self, ids: &[u32]) {
        let all_done = |st: &State| {
            ids.iter().all(|id| !st.reg.terminals.get(id).is_some_and(|t| t.is_live() && t.holder.is_some()))
        };
        {
            let mut st = self.lock();
            for &id in ids {
                if st.killing.contains(&id)
                    && let Some(resume) = st.reg.terminals.get_mut(&id).and_then(|t| t.resume.take())
                {
                    crate::resume::remove_launch(&self.paths.state, resume.launch.as_deref());
                }
                if st
                    .reg
                    .terminals
                    .get(&id)
                    .is_some_and(|t| t.is_live() && (t.holder.is_none() || (t.reason.is_some() && t.pid.is_none())))
                {
                    let reason = if st.killing.contains(&id) { "killed" } else { "server_stop" };
                    if let Some(link) = st.link(id) {
                        link.send(&proto::json_frame(proto::SIGNAL, id, &proto::Signal { signal: signal::KILL }));
                        link.send(&proto::frame(proto::RELEASE, id, &[]));
                    }
                    self.record_finish(&mut st, id, Exit { code: None, signal: None }, reason);
                }
            }
            self.save(&st);
        }
        for (signal, wait) in [(signal::HUP, 500), (signal::TERM, 500), (signal::KILL, 2000)] {
            {
                let st = self.lock();
                for &id in ids {
                    self.signal(&st, id, signal);
                }
            }
            if self.wait_for(Duration::from_millis(wait), all_done).await {
                return;
            }
        }
    }

    /// Ends every link on purpose and waits until each holder confirms.
    fn goodbye(&self, mode: Goodbye) {
        let _starting = self.holder_start.lock().unwrap_or_else(|p| p.into_inner());
        let byes: Vec<mpsc::Receiver<()>> = {
            let mut st = self.lock();
            st.holders
                .iter_mut()
                .filter_map(|link| {
                    link.send(&proto::json_frame(proto::GOODBYE, 0, &mode));
                    link.bye_rx.take()
                })
                .collect()
        };
        if mode == Goodbye::Shutdown {
            let sockets: Vec<_> = self.lock().disconnected.drain().map(|(_, path)| path).collect();
            for path in sockets {
                if let Ok(mut stream) = platform::connect(&path) {
                    let Ok(watch) = stream.try_clone() else { continue };
                    let (done, waiting) = mpsc::channel::<()>();
                    std::thread::spawn(move || {
                        if waiting.recv_timeout(Duration::from_secs(6)) == Err(mpsc::RecvTimeoutError::Timeout) {
                            let _ = watch.shutdown(std::net::Shutdown::Both);
                        }
                    });
                    // The welcome may be unreadable (the reason relink failed).
                    // Shutdown needs no inventory: the holder ends its own programs.
                    let hello = proto::json_frame(proto::HELLO, 0, &proto::Hello { version: proto::VERSION });
                    if io::Write::write_all(&mut stream, &hello).is_ok()
                        && io::Write::write_all(&mut stream, &proto::json_frame(proto::GOODBYE, 0, &mode)).is_ok()
                    {
                        let _ = io::copy(&mut stream, &mut io::sink());
                    }
                    drop(done);
                }
            }
        }
        for rx in byes {
            // A holder told to shut down ends any unacknowledged programs first.
            let _ = rx.recv_timeout(Duration::from_secs(6));
        }
    }

    /// Crash-only cleanup after losing a holder, never a normal terminal end.
    /// Stop and restart wait for it. Tokens avoid signaling reused session IDs.
    fn sweep_in_background(&self, scopes: Vec<String>) {
        if scopes.is_empty() {
            return;
        }
        self.sweeps.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        let sweeps = self.sweeps.clone();
        std::thread::spawn(move || {
            crate::sweep::sweep(&scopes);
            sweeps.fetch_sub(1, std::sync::atomic::Ordering::SeqCst);
        });
    }

    fn wait_for_sweeps(&self) {
        let deadline = Instant::now() + Duration::from_secs(6);
        while self.sweeps.load(std::sync::atomic::Ordering::SeqCst) > 0 && Instant::now() < deadline {
            std::thread::sleep(Duration::from_millis(25));
        }
    }

    /// Planned restart: the holder keeps programs; we save every screen exactly.
    pub async fn handover(&self) -> io::Result<()> {
        self.wait_for_sweeps();
        self.goodbye(Goodbye::Handover);
        self.wait_for_sweeps(); // a holder that died during goodbye left one
        {
            let mut st = self.lock();
            st.holders.clear();
            // Goodbye has consumed all output before the holder's cutoff. Carry
            // replies taken out of the screen, including those from that last output.
            st.reg.replies = st
                .relays
                .iter_mut()
                .filter_map(|(id, relay)| {
                    let replies = relay.end_wait();
                    (!replies.is_empty()).then_some((*id, replies))
                })
                .collect();
            st.reg.drafts = st
                .gates
                .iter()
                .filter(|(id, _)| st.reg.terminals.get(*id).is_some_and(|t| t.is_live()))
                .filter_map(|(id, gate)| Some((*id, gate.snapshot()?)))
                .collect();
            let State { screens, relays, .. } = &mut *st;
            for (id, screen) in screens.iter_mut() {
                if let Some(relay) = relays.get_mut(id) {
                    relay.flush(screen);
                }
                if let Some(snapshot) = screen.snapshot() {
                    let _ = write_atomic(&self.snapshot_path(*id), &snapshot);
                }
            }
            self.save(&st);
        }
        self.registry_writer.flush().await
    }

    /// Server stop: end every program, then let the holder exit.
    pub async fn shutdown(&self) -> Result<(), crate::rpc::RpcError> {
        let live: Vec<u32> = {
            let mut st = self.lock();
            st.stopping = true;
            st.reg.terminals.values().filter(|t| t.is_live()).map(|t| t.id()).collect()
        };
        self.changed.notify_waiters(); // execs end
        self.kill(&live).await;
        crate::exec::wait_all().await;
        self.wait_for_sweeps();
        self.goodbye(Goodbye::Shutdown);
        self.wait_for_sweeps(); // a holder that died during goodbye left one
        {
            let mut st = self.lock();
            for id in live {
                self.record_finish(&mut st, id, Exit { code: None, signal: None }, "server_stop");
            }
            self.save(&st);
        }
        self.flush_saved().await
    }
}

#[cfg(test)]
mod tests;
#[cfg(test)]
mod tests_orchestration;
