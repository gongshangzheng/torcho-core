//! The change's leaf graph as the tspec CLI reports it: the CLI seam, the
//! parsed leaves, the startable rule, the write-domain and resource claims, and
//! the glob intersection two claims conflict on. Nothing here reads Org text.

use crate::rpc::RpcError;
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

pub mod pattern;
pub use pattern::Pattern;
use sha2::{Digest, Sha256};
use std::collections::BTreeSet;
use std::io;
use std::path::{Path, PathBuf};
use std::sync::{Arc, LazyLock, Mutex};

pub const KIND_UNAVAILABLE: &str = "tspec_unavailable";
pub const KIND_UNREADABLE: &str = "tspec_unreadable";
pub const KIND_WRITE_DOMAIN: &str = "write_domain_conflict";
pub const KIND_RESOURCE: &str = "resource_conflict";
pub const KIND_NOT_REGISTERED: &str = "repository_not_registered";

pub const TSPEC_BIN: &str = "tspec";
pub const TSPEC_DIR_ENV: &str = "TSPEC_DIR";
pub const DEFAULT_PLANNING_DIR: &str = ".torcho/tspec";
pub const FALLBACK_PLANNING_DIR: &str = "tspec";

/// The checkout token prefix: a resource named `worktree/<name>` is both the
/// mutual exclusion between its leaves and the workspace name admission asks
/// for, so the second member lands in the checkout the first created.
pub const CHECKOUT_PREFIX: &str = "worktree/";

/// One leaf as the CLI reports it. Every field beyond the identity is optional
/// so a CLI that stops emitting one degrades to absent.
#[derive(Deserialize, Clone, Debug, Default, PartialEq)]
pub struct Leaf {
    pub id: String,
    pub position: String,
    pub title: String,
    pub state: String,
    /// The leaf's own `:ROLE:` hint; the CLI reports it as `taskRole` because
    /// `role` on a node is its graph position (leaf or parent).
    #[serde(default, rename = "taskRole")]
    pub task_role: Option<String>,
    /// The leaf's `:DRIVER:` declaration, when it names one.
    #[serde(default)]
    pub driver: Option<String>,
    #[serde(default)]
    pub files: Vec<String>,
    #[serde(default)]
    pub resources: Vec<String>,
    #[serde(default)]
    pub dependencies: Vec<String>,
    #[serde(default)]
    pub entry: Entry,
    #[serde(default)]
    pub delivery: Delivery,
}

#[derive(Deserialize, Clone, Debug, Default, PartialEq)]
pub struct Entry {
    #[serde(default)]
    pub ready: bool,
    #[serde(default, rename = "blockedBy")]
    pub blocked_by: Vec<Blocker>,
}

#[derive(Deserialize, Serialize, JsonSchema, Clone, Debug, Default, PartialEq)]
pub struct Blocker {
    #[serde(default, rename = "dependencyId")]
    pub dependency: String,
    #[serde(default)]
    pub reason: String,
}

#[derive(Deserialize, Clone, Debug, Default, PartialEq)]
pub struct Delivery {
    #[serde(default)]
    pub delivered: bool,
    #[serde(default)]
    pub closed: bool,
    #[serde(default)]
    pub cancelled: bool,
}

/// The document `tspec task graph --change <change> --json` writes.
#[derive(Deserialize, Clone, Debug, Default, PartialEq)]
pub struct Document {
    #[serde(default)]
    pub change: String,
    pub graph: Graph,
}

#[derive(Deserialize, Clone, Debug, Default, PartialEq)]
pub struct Graph {
    #[serde(default)]
    pub nodes: Vec<Node>,
    #[serde(default)]
    pub diagnostics: Vec<Diagnostic>,
}

#[derive(Deserialize, Clone, Debug, Default, PartialEq)]
pub struct Node {
    #[serde(default)]
    pub id: String,
    #[serde(default)]
    pub position: String,
    #[serde(default)]
    pub title: String,
    #[serde(default)]
    pub role: String,
    #[serde(default)]
    pub state: String,
    #[serde(default, rename = "taskRole")]
    pub task_role: Option<String>,
    #[serde(default)]
    pub driver: Option<String>,
    #[serde(default)]
    pub files: Vec<String>,
    #[serde(default)]
    pub resources: Vec<String>,
    #[serde(default)]
    pub dependencies: Vec<String>,
    #[serde(default)]
    pub entry: Entry,
    #[serde(default)]
    pub delivery: Delivery,
}

#[derive(Deserialize, Clone, Debug, Default, PartialEq)]
pub struct Diagnostic {
    #[serde(default)]
    pub code: String,
    #[serde(default)]
    pub message: String,
    #[serde(default)]
    pub positions: Vec<String>,
}

/// The CLI's error envelope: `{"status":[{"severity":"error",...}]}`. It is the
/// only shape the CLI uses for a task error, and it exits 1 while printing it.
#[derive(Deserialize, Clone, Debug, Default, PartialEq)]
pub struct Status {
    #[serde(default)]
    pub status: Vec<StatusEntry>,
}

#[derive(Deserialize, Clone, Debug, Default, PartialEq)]
pub struct StatusEntry {
    #[serde(default)]
    pub severity: String,
    #[serde(default)]
    pub code: String,
    #[serde(default)]
    pub message: String,
}

/// What one CLI run produced, and everything a refusal has to name.
#[derive(Clone, Debug)]
pub struct Run {
    pub command: String,
    pub status: Option<i32>,
    pub stdout: String,
    pub stderr: String,
}

/// The CLI seam: every call a test may substitute goes through a function with
/// this shape, so the rule that the CLI is the source of truth never turns into
/// a spawned process in a unit test. The slice is the tspec subcommand and
/// its arguments, without `-C`.
pub type Runner<'a> = dyn Fn(&Path, &[&str]) -> Run + 'a;

/// Where the tspec root is resolved from and which change is read.
pub struct Target<'a> {
    pub checkout: &'a Path,
    pub change: &'a str,
}

/// The arguments of the two commands this module runs.
pub const GRAPH_ARGS: &[&str] = &["task", "graph", "--change", "--full", "--json"];
pub const VALIDATE_ARGS: &[&str] = &["validate", "--strict", "--json"];
pub const TSPEC_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(15);

fn validate_planning_dir_override(raw: &str) -> Option<PathBuf> {
    let trimmed = raw.trim();
    if trimmed.is_empty()
        || trimmed.starts_with('/')
        || trimmed.starts_with('\\')
        || (trimmed.len() >= 2 && trimmed.as_bytes()[0].is_ascii_alphabetic() && trimmed.as_bytes()[1] == b':')
    {
        return None;
    }
    let mut normalized = PathBuf::new();
    for segment in trimmed.split(['/', '\\']) {
        match segment {
            "" | "." => continue,
            ".." => {
                if !normalized.pop() {
                    return None;
                }
            }
            part => normalized.push(part),
        }
    }
    if normalized.as_os_str().is_empty() { None } else { Some(normalized) }
}

fn resolve_planning_dir_with_override(checkout: &Path, override_dir: Option<&std::ffi::OsStr>) -> Option<PathBuf> {
    if let Some(raw) = override_dir {
        let raw_str = raw.to_str()?;
        return validate_planning_dir_override(raw_str);
    }
    if checkout.join(DEFAULT_PLANNING_DIR).is_dir() {
        return Some(PathBuf::from(DEFAULT_PLANNING_DIR));
    }
    if checkout.join(FALLBACK_PLANNING_DIR).is_dir() {
        return Some(PathBuf::from(FALLBACK_PLANNING_DIR));
    }
    None
}

fn apply_planning_dir_env(checkout: &Path, override_dir: Option<&std::ffi::OsStr>) -> Option<&'static str> {
    if override_dir.is_none() && checkout.join(DEFAULT_PLANNING_DIR).is_dir() {
        Some(DEFAULT_PLANNING_DIR)
    } else {
        None
    }
}

pub fn command(checkout: &Path, args: &[&str]) -> String {
    format!("{TSPEC_BIN} {} -C {}", args.join(" "), checkout.display())
}

pub async fn run_async_with_timeout(checkout: &Path, args: &[&str], timeout: std::time::Duration) -> Run {
    let _permit = crate::orchestration::subprocess_permit().await;
    let mut cmd = tokio::process::Command::new(TSPEC_BIN);
    let override_dir = std::env::var_os(TSPEC_DIR_ENV);
    if let Some(dir) = apply_planning_dir_env(checkout, override_dir.as_deref()) {
        cmd.env(TSPEC_DIR_ENV, dir);
    }
    cmd.args(args).arg("-C").arg(checkout).kill_on_drop(true);
    match tokio::time::timeout(timeout, cmd.output()).await {
        Ok(Ok(output)) => Run {
            command: command(checkout, args),
            status: output.status.code(),
            stdout: String::from_utf8_lossy(&output.stdout).into_owned(),
            stderr: String::from_utf8_lossy(&output.stderr).into_owned(),
        },
        Ok(Err(e)) => {
            Run { command: command(checkout, args), status: None, stdout: String::new(), stderr: e.to_string() }
        }
        Err(_) => Run {
            command: command(checkout, args),
            status: None,
            stdout: String::new(),
            stderr: format!("timed out after {}s", timeout.as_secs()),
        },
    }
}

pub async fn run_async(checkout: &Path, args: &[&str]) -> Run {
    run_async_with_timeout(checkout, args, TSPEC_TIMEOUT).await
}

pub fn run(checkout: &Path, args: &[&str]) -> Run {
    let mut cmd = std::process::Command::new(TSPEC_BIN);
    let override_dir = std::env::var_os(TSPEC_DIR_ENV);
    if let Some(dir) = apply_planning_dir_env(checkout, override_dir.as_deref()) {
        cmd.env(TSPEC_DIR_ENV, dir);
    }
    let output = cmd.args(args).arg("-C").arg(checkout).output();
    match output {
        Ok(output) => Run {
            command: command(checkout, args),
            status: output.status.code(),
            stdout: String::from_utf8_lossy(&output.stdout).into_owned(),
            stderr: String::from_utf8_lossy(&output.stderr).into_owned(),
        },
        Err(e) => Run { command: command(checkout, args), status: None, stdout: String::new(), stderr: e.to_string() },
    }
}

fn graph_args(change: &str) -> Vec<String> {
    vec!["task".into(), "graph".into(), "--change".into(), change.into(), "--full".into(), "--json".into()]
}

fn validate_args(change: &str) -> Vec<String> {
    vec!["validate".into(), change.into(), "--strict".into(), "--json".into()]
}

fn call(runner: &Runner<'_>, checkout: &Path, args: &[String]) -> Run {
    let borrowed: Vec<&str> = args.iter().map(String::as_str).collect();
    runner(checkout, &borrowed)
}

/// Read one change's leaves, or refuse with a kind and the command it ran.
pub fn read(target: &Target<'_>, runner: &Runner<'_>) -> Result<Vec<Leaf>, RpcError> {
    let run = call(runner, target.checkout, &graph_args(target.change));
    parse_read_output(&run)
}

/// Async version of [`read`] using bounded-concurrency `tokio::process::Command`
/// with `TSPEC_TIMEOUT`.
pub async fn read_async(target: &Target<'_>) -> Result<Vec<Leaf>, RpcError> {
    let args = graph_args(target.change);
    let borrowed: Vec<&str> = args.iter().map(String::as_str).collect();
    let run = run_async(target.checkout, &borrowed).await;
    parse_read_output(&run)
}

/// In-process content-addressed cache for the two tspec queries. Only
/// successful answers are stored; the key hashes the change directory, the
/// specs tree, the repository's HEAD and the exact command arguments, so any
/// edit to either side produces a miss. The cache is bounded and exists per
/// process: nothing here persists across a restart.
const CACHE_LIMIT: usize = 64;
const FLIGHT_LIMIT: usize = 256;

struct ContentCache<T> {
    entries: Mutex<std::collections::BTreeMap<String, T>>,
}

impl<T> ContentCache<T> {
    fn new() -> ContentCache<T> {
        ContentCache { entries: Mutex::new(std::collections::BTreeMap::new()) }
    }

    fn get(&self, key: &str) -> Option<T>
    where
        T: Clone,
    {
        self.entries.lock().unwrap_or_else(|p| p.into_inner()).get(key).cloned()
    }

    fn insert(&self, key: String, value: T) {
        let mut entries = self.entries.lock().unwrap_or_else(|p| p.into_inner());
        if entries.len() >= CACHE_LIMIT && !entries.contains_key(&key) {
            entries.clear();
        }
        entries.insert(key, value);
    }
}

static READ_CACHE: LazyLock<ContentCache<Vec<Leaf>>> = LazyLock::new(ContentCache::new);
static ACCEPTED_CACHE: LazyLock<ContentCache<()>> = LazyLock::new(ContentCache::new);
static IN_FLIGHT: LazyLock<Mutex<std::collections::BTreeMap<String, Arc<tokio::sync::Mutex<()>>>>> =
    LazyLock::new(Default::default);

fn flight(key: &str) -> Arc<tokio::sync::Mutex<()>> {
    let mut flights = IN_FLIGHT.lock().unwrap_or_else(|p| p.into_inner());
    if flights.len() >= FLIGHT_LIMIT && !flights.contains_key(key) {
        flights.clear();
    }
    flights.entry(key.to_string()).or_insert_with(|| Arc::new(tokio::sync::Mutex::new(()))).clone()
}

fn hash_tree(hasher: &mut Sha256, root: &Path, dir: &Path) -> io::Result<()> {
    let mut paths: Vec<PathBuf> = std::fs::read_dir(dir)?
        .map(|entry| entry.map(|entry| entry.path()))
        .collect::<Result<Vec<PathBuf>, io::Error>>()?;
    paths.sort();
    for path in paths {
        let meta = std::fs::symlink_metadata(&path)?;
        let rel = path.strip_prefix(root).unwrap_or(&path);
        hasher.update(rel.to_string_lossy().as_bytes());
        hasher.update([0]);
        if meta.is_dir() {
            hasher.update(b"D");
            hash_tree(hasher, root, &path)?;
        } else if meta.is_file() {
            hasher.update(b"F");
            let bytes = std::fs::read(&path)?;
            hasher.update((bytes.len() as u64).to_le_bytes());
            hasher.update(&bytes);
        } else if meta.file_type().is_symlink() {
            hasher.update(b"L");
            hasher.update(std::fs::read_link(&path)?.to_string_lossy().as_bytes());
        }
    }
    Ok(())
}

/// Content address of one query: the repository path, the change name, the
/// exact command arguments, and every byte under that change and the specs
/// tree, plus the repository's HEAD. Any unreadable input disables the cache
/// for the call, so the CLI still answers and its error reaches the caller.
fn content_key_with_override(
    target: &Target<'_>,
    args: &[String],
    override_dir: Option<&std::ffi::OsStr>,
) -> Option<String> {
    let rel_root = resolve_planning_dir_with_override(target.checkout, override_dir)?;
    let tspec_root = target.checkout.join(&rel_root);
    let change_dir = tspec_root.join("changes").join(target.change);
    if !change_dir.is_dir() {
        return None;
    }
    let canonical = std::fs::canonicalize(target.checkout).ok()?;
    let mut hasher = Sha256::new();
    hasher.update(canonical.to_string_lossy().as_bytes());
    hasher.update([0]);
    hasher.update(rel_root.to_string_lossy().as_bytes());
    hasher.update([0]);
    hasher.update(target.change.as_bytes());
    hasher.update([0]);
    for arg in args {
        hasher.update(arg.as_bytes());
        hasher.update([0]);
    }
    hash_tree(&mut hasher, &tspec_root, &change_dir).ok()?;
    let specs = tspec_root.join("specs");
    if specs.is_dir() {
        hash_tree(&mut hasher, &tspec_root, &specs).ok()?;
    }
    for name in ["config.yaml", "config.yml"] {
        if let Ok(config) = std::fs::read(tspec_root.join(name)) {
            hasher.update(name.as_bytes());
            hasher.update([0]);
            hasher.update(config);
        }
    }
    if let Ok(head) = std::fs::read(target.checkout.join(".git/HEAD")) {
        hasher.update(head);
    }
    Some(format!("{:x}", hasher.finalize()))
}

fn content_key(target: &Target<'_>, args: &[String]) -> Option<String> {
    let override_dir = std::env::var_os(TSPEC_DIR_ENV);
    content_key_with_override(target, args, override_dir.as_deref())
}

async fn memoized<T, Fut>(cache: &'static ContentCache<T>, key: Option<String>, produce: Fut) -> Result<T, RpcError>
where
    T: Clone + Send,
    Fut: std::future::Future<Output = Result<T, RpcError>>,
{
    let Some(key) = key else { return produce.await };
    if let Some(hit) = cache.get(&key) {
        return Ok(hit);
    }
    let gate = flight(&key);
    let _guard = gate.lock().await;
    if let Some(hit) = cache.get(&key) {
        return Ok(hit);
    }
    let result = produce.await;
    if let Ok(value) = &result {
        cache.insert(key, value.clone());
    }
    result
}

/// [`read_async`] with an in-process content-addressed cache and one flight
/// per key. Successes are cached; failures are always re-run and never stored.
pub async fn read_async_cached(target: &Target<'_>) -> Result<Vec<Leaf>, RpcError> {
    let args = graph_args(target.change);
    let key = content_key(target, &args);
    memoized(&READ_CACHE, key, read_async(target)).await
}

/// [`accepted_async`] with the same content addressing as [`read_async_cached`].
pub async fn accepted_async_cached(target: &Target<'_>) -> Result<(), RpcError> {
    let args = validate_args(target.change);
    let key = content_key(target, &args);
    memoized(&ACCEPTED_CACHE, key, accepted_async(target)).await
}

/// Pure parser for `tspec task graph --change <c> --json` output.
pub fn parse_read_output(run: &Run) -> Result<Vec<Leaf>, RpcError> {
    let hint = "a change whose graph cannot be read is refused for this pass; it is not a change with no work";
    if run.status != Some(0) {
        let said = !run.stderr.trim().is_empty();
        return Err(RpcError::new(
            KIND_UNAVAILABLE,
            format!(
                "`{}` failed with {}: {}",
                run.command,
                run.status.map_or_else(|| "no exit status".into(), |s| format!("exit status {s}")),
                if said { run.stderr.trim() } else { run.stdout.trim() }
            ),
            hint,
        ));
    }
    if let Ok(status) = serde_json::from_str::<Status>(&run.stdout)
        && let Some(entry) = status.status.iter().find(|entry| entry.severity == "error")
    {
        return Err(RpcError::new(
            KIND_UNREADABLE,
            format!("`{}` reported {}: {}", run.command, entry.code, entry.message),
            hint,
        ));
    }
    let document = serde_json::from_str::<Document>(&run.stdout).map_err(|e| {
        RpcError::new(KIND_UNREADABLE, format!("`{}` answered a document that cannot be read: {e}", run.command), hint)
    })?;
    Ok(document
        .graph
        .nodes
        .into_iter()
        .filter(|node| node.role == "leaf")
        .map(|node| Leaf {
            id: node.id,
            position: node.position,
            title: node.title,
            state: node.state,
            task_role: node.task_role,
            driver: node.driver,
            files: node.files,
            resources: node.resources,
            dependencies: node.dependencies,
            entry: node.entry,
            delivery: node.delivery,
        })
        .collect())
}

/// Startable: a leaf whose state is TODO and whose dependency gate the CLI
/// reports open. `entry.ready` alone is true for a DOING or ABORTED leaf, and
/// state alone is true for a leaf whose dependency was never delivered, so the
/// two are needed together.
pub fn startable(leaf: &Leaf) -> bool {
    leaf.state == "TODO" && leaf.entry.ready && !leaf.delivery.closed
}

pub fn delivered(leaf: &Leaf) -> bool {
    leaf.delivery.delivered
}

/// The checkout a leaf's resources name, if exactly one `worktree/<name>` token
/// is declared. Zero tokens means admission picks the name; two different ones,
/// or an empty name, is an ambiguity the caller reports.
pub fn checkout(leaf: &Leaf) -> Result<Option<String>, String> {
    let names: Vec<&str> = leaf.resources.iter().filter_map(|token| token.strip_prefix(CHECKOUT_PREFIX)).collect();
    let mut unique: BTreeSet<&str> = names.iter().copied().collect();
    match unique.len() {
        0 => Ok(None),
        1 => {
            let name = unique.pop_first().unwrap_or_default();
            if name.is_empty() || name.contains('/') {
                Err(format!("its checkout token names no checkout: `{CHECKOUT_PREFIX}{name}`"))
            } else {
                Ok(Some(name.to_string()))
            }
        }
        _ => Err(format!(
            "it declares {} different checkouts: {}",
            unique.len(),
            unique.iter().map(|name| format!("`{CHECKOUT_PREFIX}{name}`")).collect::<Vec<_>>().join(", ")
        )),
    }
}

/// What a leaf claims: its write scope and its exclusive tokens.
#[derive(Clone, Debug, PartialEq)]
pub struct Claim {
    pub leaf: String,
    pub position: String,
    pub scope: Scope,
    pub patterns: Vec<String>,
    pub resources: Vec<String>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Scope {
    /// Parsed patterns that stay inside the repository.
    Proven,
    /// No `:FILES:` entry was declared, so the leaf names no write domain.
    Unscoped,
    /// Something declared that cannot be proven to be a repository path:
    /// absolute, escaping, empty-segment, volume-qualified, NUL, or a leading
    /// exclusion marker.
    WholeRepository,
}

impl Claim {
    pub fn of(leaf: &Leaf) -> Claim {
        let (scope, patterns) = if leaf.files.is_empty() {
            (Scope::Unscoped, Vec::new())
        } else {
            match patterns(&leaf.files) {
                Some(patterns) => (Scope::Proven, patterns),
                None => (Scope::WholeRepository, Vec::new()),
            }
        };
        Claim {
            leaf: leaf.id.clone(),
            position: leaf.position.clone(),
            scope,
            patterns,
            resources: leaf.resources.clone(),
        }
    }
}

/// The seven-bit exclusion prefix the CLI ignores rather than claims: it is not
/// a claim the daemon can prove, so it makes the whole scope unprovable.
fn patterns(declared: &[String]) -> Option<Vec<String>> {
    let mut parsed = Vec::with_capacity(declared.len());
    for pattern in declared {
        parsed.push(Pattern::parse(pattern)?);
    }
    Some(parsed.into_iter().map(|pattern| pattern.text).collect())
}

/// What two claims collide on, named so a reader can act.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema)]
pub enum Crash {
    /// Both scopes are the whole repository.
    WholeRepository,
    /// A whole-repository scope against one pattern.
    WholeAgainst { pattern: String },
    /// Two patterns whose languages intersect.
    Patterns { one: String, other: String },
    /// One exclusive token both claims name.
    Resource { token: String },
}

/// A conflict between a candidate claim and a claim already held by a run or by
/// another candidate leaf.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct Conflict {
    pub candidate: String,
    pub candidate_position: String,
    pub holder: HeldBy,
    pub crash: Crash,
    /// The command that waits on the holding run; absent when the holder is a
    /// leaf that has not started, because there is nothing to wait on yet.
    pub wait: Option<String>,
    pub cancel: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub enum HeldBy {
    /// A run record, with its state, and the leaf it claims.
    Run { run_id: String, attempt: u32, state: String, leaf: String, position: String },
    /// Another candidate leaf of the same pass.
    Leaf { leaf: String, position: String },
    /// A direct candidate admitted earlier in the same pass.
    Direct { task_id: String, position: String },
}

impl Conflict {
    pub fn detail(&self) -> String {
        let holder = match &self.holder {
            HeldBy::Run { run_id, attempt, state, position, .. } => {
                format!("run {run_id} attempt {attempt} ({state}) at leaf {position}")
            }
            HeldBy::Leaf { position, .. } => format!("leaf {position} of this change"),
            HeldBy::Direct { task_id, .. } => format!("direct task {task_id}"),
        };
        let crash = match &self.crash {
            Crash::WholeRepository => {
                "both scopes are the whole repository, because a declared scope could not be proven".to_string()
            }
            Crash::WholeAgainst { pattern } => format!("a whole-repository scope against `{pattern}`"),
            Crash::Patterns { one, other } => format!("pattern `{one}` intersects `{other}`"),
            Crash::Resource { token } => format!("both declare the exclusive resource `{token}`"),
        };
        format!("{} ({}) is in the write domain of {holder}: {crash}", self.candidate, self.candidate_position)
    }
}

fn crash(one: &Claim, other: &Claim) -> Option<Crash> {
    let shared = one.resources.iter().find(|token| other.resources.contains(token));
    if let Some(token) = shared {
        return Some(Crash::Resource { token: token.clone() });
    }
    match (&one.scope, &other.scope) {
        (Scope::Unscoped, _) | (_, Scope::Unscoped) => None,
        (Scope::WholeRepository, Scope::WholeRepository) => Some(Crash::WholeRepository),
        (Scope::WholeRepository, Scope::Proven) => {
            Some(Crash::WholeAgainst { pattern: other.patterns.first().cloned().unwrap_or_default() })
        }
        (Scope::Proven, Scope::WholeRepository) => {
            Some(Crash::WholeAgainst { pattern: one.patterns.first().cloned().unwrap_or_default() })
        }
        (Scope::Proven, Scope::Proven) => {
            for left in &one.patterns {
                for right in &other.patterns {
                    let (Some(left), Some(right)) = (Pattern::parse(left), Pattern::parse(right)) else {
                        return Some(Crash::WholeRepository);
                    };
                    if left.intersects(&right) {
                        return Some(Crash::Patterns { one: left.text, other: right.text });
                    }
                }
            }
            None
        }
    }
}

/// The conflict between two claims, bound to the pair that produced it.
pub fn conflict(one: &Claim, other: &Claim, holder: HeldBy) -> Option<Conflict> {
    let crash = crash(one, other)?;
    let (wait, cancel) = match &holder {
        HeldBy::Run { run_id, .. } => (Some(format!("torcho wait {run_id}")), Some(format!("torcho kill {run_id}"))),
        HeldBy::Leaf { .. } | HeldBy::Direct { .. } => (None, None),
    };
    Some(Conflict {
        candidate: one.leaf.clone(),
        candidate_position: one.position.clone(),
        holder,
        crash,
        wait,
        cancel,
    })
}

pub const KIND_UNACCEPTED: &str = "change_not_accepted";

/// Assemble the `graph.list` answer for one change from its document and the
/// pass's verdict. Read-only: it reads the plan, writes nothing.
pub fn report(
    change: &str,
    repo_id: &str,
    source: &Result<GraphFacts, RpcError>,
    result: &crate::orchestration::admission::TargetResult,
    runs: &[crate::orchestration::admission::LiveRun],
    now_ms: u64,
) -> Report {
    let mut report = Report {
        change: change.to_string(),
        repo_id: repo_id.to_string(),
        evaluated_ms: now_ms,
        capacity: result.capacity.clone(),
        leaves: Vec::new(),
        counts: Counts::default(),
        refusal: result.refusal.clone(),
        sample_failure: None,
    };
    let leaves: &[Leaf] = match source {
        Ok(facts) => &facts.leaves,
        Err(_) => &[],
    };
    for leaf in leaves {
        let startable = startable(leaf);
        let admitted = result.ready.iter().find(|admission| admission.leaf == leaf.id);
        let held = result.not_admitted.iter().find(|held| held.leaf == leaf.id);
        let run = runs.iter().find(|run| {
            run.key == crate::orchestration::run::TaskKey::OpenSpec(change.to_string(), leaf.id.clone())
                && run.repo_id.as_ref().is_none_or(|known| repo_id.is_empty() || known == repo_id)
        });
        let readiness = match run.map(|run| run.state) {
            Some(crate::orchestration::core_sm::NodeState::Waiting) => "waiting",
            Some(crate::orchestration::core_sm::NodeState::Verifying) => "verifying",
            Some(state) if !state.is_terminal() => "running",
            _ if startable => "ready",
            _ => match leaf.state.as_str() {
                "DONE" => "done",
                "CANCELLED" => "cancelled",
                "ABORTED" => "aborted",
                _ => "blocked",
            },
        };
        let admission = match (admitted, held, run) {
            (Some(_), _, _) => "admitted",
            (_, Some(_), _) => "held",
            (_, _, Some(_)) => "running",
            _ if startable => "eligible",
            _ => "not_startable",
        };
        report.leaves.push(LeafReport {
            id: leaf.id.clone(),
            title: leaf.title.clone(),
            state: leaf.state.clone(),
            readiness: readiness.to_string(),
            startable,
            blocked_by: leaf.entry.blocked_by.clone(),
            files: leaf.files.clone(),
            resources: leaf.resources.clone(),
            checkout: checkout(leaf).ok().flatten(),
            conflicts: held.and_then(|held| held.conflict.clone()).into_iter().collect(),
            run: run.map(|run| run.run_id.clone()),
            run_state: run.map(|run| run.state.name().to_string()),
            admission: admission.to_string(),
            reason: held.map(|held| held.reason.name().to_string()),
            detail: held.map(|held| held.detail.clone()).unwrap_or_else(|| {
                if let Ok(Some(name)) = checkout(leaf) {
                    format!("would ask for workspace {name}")
                } else {
                    String::new()
                }
            }),
            slot: admitted.map(|admission| admission.slot),
            role: Some(leaf.task_role.clone().unwrap_or_else(|| "worker".to_string())),
            driver: leaf.driver.clone(),
        });
    }
    let counts = &mut report.counts;
    counts.leaves = report.leaves.len();
    for row in &report.leaves {
        counts.startable += usize::from(row.startable);
        counts.ready += usize::from(row.readiness == "ready");
        counts.admitted += usize::from(row.admission == "admitted");
        counts.held += usize::from(row.admission == "held");
        counts.blocked += usize::from(row.readiness == "blocked");
        counts.running += usize::from(row.readiness == "running");
        counts.parked += usize::from(row.readiness == "parked" || row.readiness == "needs_authority");
    }
    report
}

/// The CLI's validation report: `{"items":[{"valid":bool,"issues":[...]}]}`.
#[derive(Deserialize, Clone, Debug, Default, PartialEq)]
struct Validation {
    #[serde(default)]
    items: Vec<ValidatedItem>,
}

#[derive(Deserialize, Clone, Debug, Default, PartialEq)]
struct ValidatedItem {
    #[serde(default)]
    valid: bool,
    #[serde(default)]
    issues: Vec<Issue>,
}

#[derive(Deserialize, Clone, Debug, Default, PartialEq)]
struct Issue {
    #[serde(default)]
    level: String,
    #[serde(default)]
    message: String,
}

/// Whether the change's artifacts are accepted, which every leaf's readiness
/// depends on. One `tspec validate --strict --json` per change per pass.
pub fn accepted(target: &Target<'_>, runner: &Runner<'_>) -> Result<(), RpcError> {
    let run = call(runner, target.checkout, &validate_args(target.change));
    parse_accepted_output(target.change, &run)
}

/// Async version of [`accepted`] using bounded-concurrency `tokio::process::Command`
/// with `TSPEC_TIMEOUT`.
pub async fn accepted_async(target: &Target<'_>) -> Result<(), RpcError> {
    let args = validate_args(target.change);
    let borrowed: Vec<&str> = args.iter().map(String::as_str).collect();
    let run = run_async(target.checkout, &borrowed).await;
    parse_accepted_output(target.change, &run)
}

/// Pure parser for `tspec validate <c> --strict --json` output.
pub fn parse_accepted_output(change: &str, run: &Run) -> Result<(), RpcError> {
    let hint = "a leaf is admitted only from an accepted change; fix the artifact the validation report names, then wake admission again";
    if run.status != Some(0) {
        return Err(RpcError::new(
            KIND_UNAVAILABLE,
            format!(
                "`{}` failed with {}: {}",
                run.command,
                run.status.map_or_else(|| "no exit status".into(), |s| format!("exit status {s}")),
                if run.stderr.trim().is_empty() { run.stdout.trim() } else { run.stderr.trim() }
            ),
            hint,
        ));
    }
    let report = serde_json::from_str::<Validation>(&run.stdout).map_err(|e| {
        RpcError::new(KIND_UNREADABLE, format!("`{}` answered a report that cannot be read: {e}", run.command), hint)
    })?;
    let item = report.items.first();
    if item.is_some_and(|item| item.valid) {
        return Ok(());
    }
    let said = item
        .and_then(|item| item.issues.iter().find(|issue| issue.level == "ERROR").or_else(|| item.issues.first()))
        .map(|issue| issue.message.clone())
        .unwrap_or_else(|| "the report names no item".to_string());
    Err(RpcError::new(KIND_UNACCEPTED, format!("change {change} is not accepted: {said}"), hint))
}

/// One change's leaves and whether its artifacts are accepted. Read once per
/// change per pass, with no lock held.
#[derive(Clone, Debug)]
pub struct GraphFacts {
    pub leaves: Vec<Leaf>,
    pub accepted: Result<(), RpcError>,
}

/// A refusal as the report and the plan carry it: the three fields a caller
/// acts on, without the RPC envelope's code.
#[derive(Serialize, Deserialize, JsonSchema, Clone, Debug, Default, PartialEq, Eq)]
pub struct Refusal {
    pub kind: String,
    pub message: String,
    pub hint: String,
}

impl Refusal {
    pub fn of(error: &RpcError) -> Refusal {
        Refusal { kind: error.kind.clone(), message: error.message.clone(), hint: error.hint.clone() }
    }
}

/// One leaf's row of `graph.list`, assembled from the CLI document and the
/// pass's plan. Every field is a value a client asserts on; none is prose.
#[derive(Serialize, Deserialize, JsonSchema, Clone, Debug, Default, PartialEq)]
pub struct LeafReport {
    pub id: String,
    pub title: String,
    pub state: String,
    pub readiness: String,
    pub startable: bool,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub blocked_by: Vec<Blocker>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub files: Vec<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub resources: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub checkout: Option<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub conflicts: Vec<Conflict>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub run: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub run_state: Option<String>,
    pub admission: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub detail: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub slot: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub role: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub driver: Option<String>,
}

#[derive(Serialize, Deserialize, JsonSchema, Clone, Debug, Default, PartialEq)]
pub struct Counts {
    pub leaves: usize,
    pub startable: usize,
    pub ready: usize,
    pub admitted: usize,
    pub held: usize,
    pub blocked: usize,
    pub running: usize,
    pub parked: usize,
}

/// The `graph.list` answer: one row per leaf, the counts, and the refusals that
/// kept the pass from admitting. Read-only.
#[derive(Serialize, Deserialize, JsonSchema, Clone, Debug, Default, PartialEq)]
pub struct Report {
    pub change: String,
    pub repo_id: String,
    pub evaluated_ms: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub capacity: Option<crate::orchestration::admission::Capacity>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub leaves: Vec<LeafReport>,
    pub counts: Counts,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub refusal: Option<Refusal>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sample_failure: Option<Refusal>,
}

#[cfg(test)]
mod tests;
