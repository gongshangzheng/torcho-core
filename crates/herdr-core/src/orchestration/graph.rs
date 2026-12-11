//! The change's leaf graph as the OpenSpec CLI reports it: the CLI seam, the
//! parsed leaves, the startable rule, the write-domain and resource claims, and
//! the glob intersection two claims conflict on. Nothing here reads Org text.

use crate::rpc::RpcError;
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use std::collections::BTreeSet;
use std::path::Path;

pub const KIND_UNAVAILABLE: &str = "openspec_unavailable";
pub const KIND_UNREADABLE: &str = "openspec_unreadable";
pub const KIND_WRITE_DOMAIN: &str = "write_domain_conflict";
pub const KIND_RESOURCE: &str = "resource_conflict";
pub const KIND_NOT_REGISTERED: &str = "repository_not_registered";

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

/// The document `openspec task graph --change <change> --json` writes.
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
/// a spawned process in a unit test. The slice is the OpenSpec subcommand and
/// its arguments, without `-C`.
pub type Runner<'a> = dyn Fn(&Path, &[&str]) -> Run + 'a;

/// Where the OpenSpec root is resolved from and which change is read.
pub struct Target<'a> {
    pub checkout: &'a Path,
    pub change: &'a str,
}

/// The arguments of the two commands this module runs.
pub const GRAPH_ARGS: &[&str] = &["task", "graph", "--change", "--json"];
pub const VALIDATE_ARGS: &[&str] = &["validate", "--strict", "--json"];

pub fn command(checkout: &Path, args: &[&str]) -> String {
    format!("openspec {} -C {}", args.join(" "), checkout.display())
}

pub fn run(checkout: &Path, args: &[&str]) -> Run {
    let output = std::process::Command::new("openspec").args(args).arg("-C").arg(checkout).output();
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
    vec!["task".into(), "graph".into(), "--change".into(), change.into(), "--json".into()]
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
    /// Nothing declared, or something that cannot be proven to be a repository
    /// path: absolute, escaping, empty-segment, volume-qualified, NUL, or a
    /// leading exclusion marker.
    WholeRepository,
}

impl Claim {
    pub fn of(leaf: &Leaf) -> Claim {
        let (scope, patterns) = match patterns(&leaf.files) {
            Some(patterns) => (Scope::Proven, patterns),
            None => (Scope::WholeRepository, Vec::new()),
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
    if declared.is_empty() {
        return None;
    }
    let mut parsed = Vec::with_capacity(declared.len());
    for pattern in declared {
        parsed.push(Pattern::parse(pattern)?);
    }
    Some(parsed.into_iter().map(|pattern| pattern.text).collect())
}

/// One repository-relative glob: `**` as a whole segment, `*` and `?` inside a
/// segment, every other character literal.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Pattern {
    pub text: String,
    segments: Vec<Segment>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
enum Segment {
    AnyDepth,
    Part(Vec<Part>),
}

#[derive(Clone, Debug, PartialEq, Eq)]
enum Part {
    Char(char),
    One,
    Star,
}

impl Pattern {
    pub fn parse(declared: &str) -> Option<Pattern> {
        if declared.is_empty()
            || declared.starts_with('/')
            || declared.starts_with('!')
            || declared.contains('\0')
            || declared.contains('\\')
            || declared.contains(':')
        {
            return None;
        }
        let mut segments = Vec::new();
        for text in declared.split('/') {
            if text.is_empty() || text == "." || text == ".." {
                return None;
            }
            if text == "**" {
                segments.push(Segment::AnyDepth);
                continue;
            }
            let mut parts = Vec::new();
            for c in text.chars() {
                match c {
                    '*' => parts.push(Part::Star),
                    '?' => parts.push(Part::One),
                    c => parts.push(Part::Char(c)),
                }
            }
            segments.push(Segment::Part(parts));
        }
        Some(Pattern { text: declared.to_string(), segments })
    }

    /// Whether the two patterns accept at least one common path.
    pub fn intersects(&self, other: &Pattern) -> bool {
        let mut seen = vec![vec![false; other.segments.len() + 1]; self.segments.len() + 1];
        intersect(self, 0, other, 0, &mut seen)
    }

    /// Whether this pattern accepts the given repository-relative path as it is
    /// spelled, without touching the filesystem.
    pub fn matches(&self, path: &str) -> bool {
        let names: Vec<&str> = path.split('/').collect();
        match_segments(&self.segments, &names)
    }
}

fn intersect(a: &Pattern, i: usize, b: &Pattern, j: usize, seen: &mut [Vec<bool>]) -> bool {
    if seen[i][j] {
        return false;
    }
    seen[i][j] = true;
    let left = a.segments.get(i);
    let right = b.segments.get(j);
    match (left, right) {
        (None, None) => true,
        (Some(Segment::AnyDepth), _) => {
            intersect(a, i + 1, b, j, seen) || (right.is_some() && intersect(a, i, b, j + 1, seen))
        }
        (_, Some(Segment::AnyDepth)) => {
            intersect(a, i, b, j + 1, seen) || (left.is_some() && intersect(a, i + 1, b, j, seen))
        }
        (Some(Segment::Part(one)), Some(Segment::Part(two))) => {
            parts_intersect(one, two) && intersect(a, i + 1, b, j + 1, seen)
        }
        _ => false,
    }
}

/// Two single-segment globs intersect when some string both accept exists.
fn parts_intersect(one: &[Part], two: &[Part]) -> bool {
    let mut seen = vec![vec![false; two.len() + 1]; one.len() + 1];
    fn walk(one: &[Part], i: usize, two: &[Part], j: usize, seen: &mut [Vec<bool>]) -> bool {
        if seen[i][j] {
            return false;
        }
        seen[i][j] = true;
        match (one.get(i), two.get(j)) {
            (None, None) => true,
            (Some(Part::Star), _) => {
                walk(one, i + 1, two, j, seen) || (two.get(j).is_some() && walk(one, i, two, j + 1, seen))
            }
            (_, Some(Part::Star)) => {
                walk(one, i, two, j + 1, seen) || (one.get(i).is_some() && walk(one, i + 1, two, j, seen))
            }
            (Some(Part::One), Some(Part::One)) => walk(one, i + 1, two, j + 1, seen),
            (Some(Part::One), Some(Part::Char(_))) | (Some(Part::Char(_)), Some(Part::One)) => {
                walk(one, i + 1, two, j + 1, seen)
            }
            (Some(Part::Char(a)), Some(Part::Char(b))) => a == b && walk(one, i + 1, two, j + 1, seen),
            _ => false,
        }
    }
    walk(one, 0, two, 0, &mut seen)
}

fn match_segments(segments: &[Segment], names: &[&str]) -> bool {
    match segments.first() {
        None => names.is_empty(),
        Some(Segment::AnyDepth) => {
            match_segments(&segments[1..], names) || (!names.is_empty() && match_segments(segments, &names[1..]))
        }
        Some(Segment::Part(parts)) => match names.split_first() {
            Some((name, rest)) => match_parts(parts, name) && match_segments(&segments[1..], rest),
            None => false,
        },
    }
}

fn match_parts(parts: &[Part], name: &str) -> bool {
    match parts.first() {
        None => name.is_empty(),
        Some(Part::Star) => {
            match_parts(&parts[1..], name)
                || (!name.is_empty() && match_parts(parts, &name[name.chars().next().map_or(0, char::len_utf8)..]))
        }
        Some(Part::One) => name.chars().next().is_some_and(|c| match_parts(&parts[1..], &name[c.len_utf8()..])),
        Some(Part::Char(expected)) => {
            name.starts_with(*expected) && match_parts(&parts[1..], &name[expected.len_utf8()..])
        }
    }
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
}

impl Conflict {
    pub fn detail(&self) -> String {
        let holder = match &self.holder {
            HeldBy::Run { run_id, attempt, state, position, .. } => {
                format!("run {run_id} attempt {attempt} ({state}) at leaf {position}")
            }
            HeldBy::Leaf { position, .. } => format!("leaf {position} of this change"),
        };
        let crash = match &self.crash {
            Crash::WholeRepository => {
                "both scopes are the whole repository, because a scope was missing or could not be proven".to_string()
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
        HeldBy::Leaf { .. } => (None, None),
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
        let run = runs.iter().find(|run| run.change == change && run.leaf == leaf.id);
        let readiness = match run.map(|run| run.state) {
            Some(crate::orchestration::run::State::Blocked) => "parked",
            Some(crate::orchestration::run::State::NeedsHuman) => "awaiting_person",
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
            leaf: leaf.id.clone(),
            position: leaf.position.clone(),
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
        counts.parked += usize::from(row.readiness == "parked" || row.readiness == "awaiting_person");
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
/// depends on. One `openspec validate --strict --json` per change per pass.
pub fn accepted(target: &Target<'_>, runner: &Runner<'_>) -> Result<(), RpcError> {
    let run = call(runner, target.checkout, &validate_args(target.change));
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
    Err(RpcError::new(KIND_UNACCEPTED, format!("change {} is not accepted: {said}", target.change), hint))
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
    pub leaf: String,
    pub position: String,
    pub title: String,
    pub state: String,
    pub readiness: String,
    pub startable: bool,
    pub blocked_by: Vec<Blocker>,
    pub files: Vec<String>,
    pub resources: Vec<String>,
    pub checkout: Option<String>,
    pub conflicts: Vec<Conflict>,
    pub run: Option<String>,
    pub run_state: Option<String>,
    pub admission: String,
    pub reason: Option<String>,
    pub detail: String,
    pub slot: Option<u32>,
    pub role: Option<String>,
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
    pub capacity: Option<crate::orchestration::admission::Capacity>,
    pub leaves: Vec<LeafReport>,
    pub counts: Counts,
    pub refusal: Option<Refusal>,
    pub sample_failure: Option<Refusal>,
}

#[cfg(test)]
mod tests {
    use super::*;

    fn leaf(position: &str, files: &[&str], resources: &[&str]) -> Leaf {
        Leaf {
            id: format!("id-{position}"),
            position: position.into(),
            title: format!("leaf {position}"),
            state: "TODO".into(),
            files: files.iter().map(|f| f.to_string()).collect(),
            resources: resources.iter().map(|r| r.to_string()).collect(),
            entry: Entry { ready: true, blocked_by: Vec::new() },
            ..Default::default()
        }
    }

    fn claim(one: &Leaf) -> Claim {
        Claim::of(one)
    }

    fn document(change: &str, nodes: &str) -> String {
        format!(
            r#"{{"change":"{change}","graph":{{"nodes":[{nodes}],"diagnostics":[]}},"root":{{"path":"/tmp","source":"nearest"}}}}"#
        )
    }

    fn ok(stdout: &str) -> Run {
        Run {
            command: "openspec task graph --change c --json -C /tmp".into(),
            status: Some(0),
            stdout: stdout.to_string(),
            stderr: String::new(),
        }
    }

    fn validation(valid: bool, issue: &str) -> String {
        if valid {
            r#"{"items":[{"id":"c","type":"change","valid":true,"issues":[]}]}"#.to_string()
        } else {
            format!(
                r#"{{"items":[{{"id":"c","type":"change","valid":false,"issues":[{{"level":"ERROR","message":"{issue}"}}]}}]}}"#
            )
        }
    }

    #[test]
    fn reads_the_cli_document() {
        let nodes = r#"{"id":"p","position":"1","title":"parent","role":"parent","state":"TODO"},
            {"id":"a","position":"1.1","title":"A","role":"leaf","state":"TODO","files":["crates/a/**"],
             "resources":["worktree/neomacs"],"taskRole":"reviewer","driver":"cargo test",
             "dependencies":[],"entry":{"ready":true,"blockedBy":[]},
             "delivery":{"delivered":false,"closed":false,"cancelled":false}}"#;
        let document = document("c", nodes);
        let captured = std::cell::RefCell::new(Vec::new());
        let reader: &Runner<'_> = &|checkout: &Path, args: &[&str]| {
            captured.borrow_mut().push((checkout.display().to_string(), args.join(" ")));
            ok(&document)
        };
        let leaves = read(&Target { checkout: Path::new("/tmp"), change: "c" }, reader).expect("the CLI answered");
        assert_eq!(
            captured.into_inner(),
            vec![("/tmp".to_string(), "task graph --change c --json".to_string())],
            "the seam got the graph command for the checkout"
        );
        assert_eq!(leaves.len(), 1, "a parent node is not a leaf");
        let one = &leaves[0];
        assert_eq!((one.position.as_str(), one.state.as_str()), ("1.1", "TODO"));
        assert_eq!(one.files, vec!["crates/a/**".to_string()]);
        assert_eq!(one.resources, vec!["worktree/neomacs".to_string()]);
        assert_eq!(one.task_role.as_deref(), Some("reviewer"), "the leaf's own :ROLE: is taskRole");
        assert_eq!(one.driver.as_deref(), Some("cargo test"));
        assert!(startable(one));
    }

    #[test]
    fn startable_needs_todo_and_the_entry_gate() {
        let mut one = leaf("1.1", &["a.rs"], &[]);
        assert!(startable(&one), "a TODO leaf with an open gate is startable");
        one.state = "DOING".into();
        assert!(!startable(&one), "a DOING leaf holds the program that exists; entry.ready is true for it");
        one.state = "ABORTED".into();
        assert!(!startable(&one), "an ABORTED leaf is not startable though its own gate is open");
        one.state = "TODO".into();
        one.entry.ready = false;
        assert!(!startable(&one), "a closed entry gate blocks the leaf");
        one.entry.ready = true;
        one.delivery.closed = true;
        assert!(!startable(&one), "a closed leaf is not startable");
    }

    #[test]
    fn error_envelope_is_a_refusal() {
        let envelope = r#"{"status":[{"severity":"error","code":"task_error","message":"WAITING is only allowed on parent tasks"}]}"#;
        let reader = |_: &Path, _: &[&str]| Run {
            command: "openspec task graph --change c --json -C /tmp".into(),
            status: Some(0),
            stdout: envelope.to_string(),
            stderr: String::new(),
        };
        let err = read(&Target { checkout: Path::new("/tmp"), change: "c" }, &reader)
            .expect_err("an envelope is not a graph");
        assert_eq!(err.kind, KIND_UNREADABLE);
        assert!(err.message.contains("task_error"), "names the code: {}", err.message);
        assert!(err.message.contains("WAITING is only allowed"), "names the CLI's message: {}", err.message);
        assert!(err.message.contains("openspec task graph"), "names the command: {}", err.message);
    }

    #[test]
    fn unparsable_document_is_a_refusal() {
        let reader = |_: &Path, _: &[&str]| Run {
            command: "openspec task graph --change c --json -C /tmp".into(),
            status: Some(0),
            stdout: "not a document".to_string(),
            stderr: String::new(),
        };
        let err =
            read(&Target { checkout: Path::new("/tmp"), change: "c" }, &reader).expect_err("garbage is not a graph");
        assert_eq!(err.kind, KIND_UNREADABLE);
        assert!(err.message.contains("cannot be read"), "{}", err.message);
    }

    #[test]
    fn missing_binary_is_a_refusal() {
        let reader = |_: &Path, _: &[&str]| Run {
            command: "openspec task graph --change c --json -C /tmp".into(),
            status: None,
            stdout: String::new(),
            stderr: "No such file or directory (os error 2)".to_string(),
        };
        let err =
            read(&Target { checkout: Path::new("/tmp"), change: "c" }, &reader).expect_err("no tool is no answer");
        assert_eq!(err.kind, KIND_UNAVAILABLE);
        assert!(err.message.contains("no exit status"), "{}", err.message);
        assert!(err.message.contains("No such file"), "names the stderr: {}", err.message);
    }

    #[test]
    fn a_failing_command_reports_its_exit_status() {
        let reader = |_: &Path, _: &[&str]| Run {
            command: "openspec task graph --change c --json -C /tmp".into(),
            status: Some(1),
            stdout: String::new(),
            stderr: "Change 'c' not found".to_string(),
        };
        let err = read(&Target { checkout: Path::new("/tmp"), change: "c" }, &reader).expect_err("exit 1 is a refusal");
        assert_eq!(err.kind, KIND_UNAVAILABLE);
        assert!(err.message.contains("exit status 1"), "{}", err.message);
        assert!(err.message.contains("Change 'c' not found"), "{}", err.message);
    }

    #[test]
    fn accepted_reads_the_validation_report() {
        let captured = std::cell::RefCell::new(Vec::new());
        let report = validation(true, "");
        let reader: &Runner<'_> = &|_: &Path, args: &[&str]| {
            captured.borrow_mut().push(args.join(" "));
            ok(&report)
        };
        accepted(&Target { checkout: Path::new("/tmp"), change: "c" }, reader).expect("an accepted change");
        assert_eq!(captured.into_inner(), vec!["validate c --strict --json".to_string()]);

        let reader = |_: &Path, _: &[&str]| ok(&validation(false, "Change must have at least one delta"));
        let err = accepted(&Target { checkout: Path::new("/tmp"), change: "c" }, &reader)
            .expect_err("an unacceptable change is refused");
        assert_eq!(err.kind, KIND_UNACCEPTED);
        assert!(err.message.contains("at least one delta"), "names the issue: {}", err.message);
        assert!(err.message.contains("change c is not accepted"), "names the change: {}", err.message);
    }

    #[test]
    fn a_validation_that_cannot_run_is_unavailable() {
        let reader = |_: &Path, _: &[&str]| Run {
            command: "openspec validate c --strict --json -C /tmp".into(),
            status: Some(1),
            stdout: String::new(),
            stderr: "Error: no such command".to_string(),
        };
        let err = accepted(&Target { checkout: Path::new("/tmp"), change: "c" }, &reader).expect_err("exit 1 refuses");
        assert_eq!(err.kind, KIND_UNAVAILABLE);
        assert!(err.message.contains("openspec validate c --strict --json"), "names the command: {}", err.message);
        assert!(err.message.contains("exit status 1"), "names the status: {}", err.message);
        assert!(err.message.contains("no such command"), "names the stderr: {}", err.message);
    }

    #[test]
    fn dependencies_block_as_the_cli_says() {
        let one = Leaf {
            id: "b".into(),
            position: "1.2".into(),
            state: "TODO".into(),
            entry: Entry {
                ready: false,
                blocked_by: vec![Blocker { dependency: "a".into(), reason: "cancelled".into() }],
            },
            ..Default::default()
        };
        assert!(!startable(&one));
        assert_eq!(one.entry.blocked_by[0].dependency, "a");
        assert_eq!(one.entry.blocked_by[0].reason, "cancelled");
        let done_without_evidence = Leaf { state: "DONE".into(), delivery: Delivery::default(), ..one.clone() };
        assert!(!startable(&done_without_evidence), "state DONE alone is not startable");
        assert!(!delivered(&done_without_evidence), "DONE without evidence is not delivered");
    }

    #[test]
    fn globs_intersect() {
        let cases = [
            ("crates/x/**", "crates/x/a.rs", true),
            ("crates/x/**", "crates/x", true),
            ("crates/x/*.rs", "crates/x/a.rs", true),
            ("crates/x/*.rs", "crates/x/deep/a.rs", false),
            ("crates/**/a.rs", "crates/deep/nest/a.rs", true),
            ("crates/**/a.rs", "crates/a.rs", true),
            ("**", "anything/at/all", true),
            ("a?c", "abc", true),
            ("a?c", "abbc", false),
            ("crates/x/y.rs", "crates/z/**", false),
            ("src/*", "src", false),
        ];
        for (one, other, expected) in cases {
            let left = Pattern::parse(one).expect(one);
            let right = Pattern::parse(other).expect(other);
            assert_eq!(left.intersects(&right), expected, "{one} against {other}");
            assert_eq!(right.intersects(&left), expected, "intersection is symmetric: {other} against {one}");
        }
    }

    #[test]
    fn globs_stay_disjoint() {
        let left = claim(&leaf("1.1", &["crates/herdr-core/src/orchestration/graph.rs"], &[]));
        let right = claim(&leaf("1.2", &["crates/herdr-core/src/orchestration/admission.rs"], &[]));
        assert_eq!(left.scope, Scope::Proven);
        assert!(conflict(&left, &right, HeldBy::Leaf { leaf: "x".into(), position: "1.2".into() }).is_none());
        let rider = Claim { scope: Scope::WholeRepository, patterns: Vec::new(), ..right.clone() };
        let err = conflict(&left, &rider, HeldBy::Leaf { leaf: "y".into(), position: "1.3".into() })
            .expect("a whole-repository scope conflicts with a proven one");
        assert_eq!(err.crash, Crash::WholeAgainst { pattern: "crates/herdr-core/src/orchestration/graph.rs".into() });
    }

    #[test]
    fn missing_scope_is_whole_repository() {
        let empty = claim(&leaf("1.1", &[], &[]));
        assert_eq!(empty.scope, Scope::WholeRepository);
        let anything = claim(&leaf("1.2", &["src/lib.rs"], &[]));
        let blocked = conflict(&anything, &empty, HeldBy::Leaf { leaf: empty.leaf.clone(), position: "1.1".into() })
            .expect("conflicts with everything");
        assert!(matches!(blocked.crash, Crash::WholeAgainst { .. } | Crash::WholeRepository));
        let other = claim(&leaf("1.3", &[], &[]));
        let both = conflict(&empty, &other, HeldBy::Leaf { leaf: other.leaf.clone(), position: "1.3".into() })
            .expect("two whole-repository scopes conflict");
        assert_eq!(both.crash, Crash::WholeRepository);
    }

    #[test]
    fn unprovable_scope_is_whole_repository() {
        for declared in ["/etc/passwd", "../escape.rs", "a//b.rs", "C:/windows.rs", "!crates/**", "a\0b.rs"] {
            let one = claim(&leaf("1.1", &[declared], &[]));
            assert_eq!(one.scope, Scope::WholeRepository, "{declared} is not provable");
        }
    }

    #[test]
    fn a_shared_resource_conflicts() {
        let one = claim(&leaf("1.1", &["a.rs"], &["gpu"]));
        let two = claim(&leaf("1.2", &["b.rs"], &["gpu"]));
        let err = conflict(&two, &one, HeldBy::Leaf { leaf: one.leaf.clone(), position: "1.1".into() })
            .expect("a shared token serializes");
        assert_eq!(err.crash, Crash::Resource { token: "gpu".into() });
        assert!(err.detail().contains("gpu"), "{}", err.detail());
        let three = claim(&leaf("1.3", &["c.rs"], &["db"]));
        assert!(conflict(&three, &one, HeldBy::Leaf { leaf: one.leaf.clone(), position: "1.1".into() }).is_none());
    }

    #[test]
    fn checkout_token_names_the_workspace() {
        let one = leaf("1.1", &["a.rs"], &["worktree/neomacs"]);
        assert_eq!(checkout(&one), Ok(Some("neomacs".into())));
        let plain = leaf("1.2", &["b.rs"], &["gpu"]);
        assert_eq!(checkout(&plain), Ok(None));
        let shared = claim(&leaf("1.3", &["c.rs"], &["worktree/neomacs"]));
        let first = claim(&one);
        let err = conflict(&shared, &first, HeldBy::Leaf { leaf: first.leaf.clone(), position: "1.1".into() })
            .expect("one checkout is one writer at a time");
        assert_eq!(err.crash, Crash::Resource { token: "worktree/neomacs".into() });
    }

    #[test]
    fn an_ambiguous_checkout_token_is_reported() {
        let two = leaf("1.1", &["a.rs"], &["worktree/one", "worktree/two"]);
        let error = checkout(&two).expect_err("two checkouts cannot both be the workspace");
        assert!(error.contains("2 different checkouts"), "{error}");
        assert!(error.contains("worktree/one") && error.contains("worktree/two"), "{error}");
        let empty = leaf("1.2", &["b.rs"], &["worktree/"]);
        assert!(checkout(&empty).is_err(), "an empty name names no checkout");
    }

    #[test]
    fn a_conflict_names_the_holder_and_the_commands() {
        let candidate = claim(&leaf("3.2", &["crates/herdr-core/src/orchestration/admission.rs"], &[]));
        let holder = claim(&leaf("3.4", &["crates/herdr-core/src/orchestration/*.rs"], &[]));
        let conflict = conflict(
            &candidate,
            &holder,
            HeldBy::Run {
                run_id: "0123456789abcdef01234567".into(),
                attempt: 1,
                state: "Executing".into(),
                leaf: holder.leaf.clone(),
                position: "3.4".into(),
            },
        )
        .expect("a path and a glob over it intersect");
        assert_eq!(conflict.wait.as_deref(), Some("torcho wait 0123456789abcdef01234567"));
        assert_eq!(conflict.cancel.as_deref(), Some("torcho kill 0123456789abcdef01234567"));
        let detail = conflict.detail();
        assert!(detail.contains("0123456789abcdef01234567"), "{detail}");
        assert!(detail.contains("3.2"), "{detail}");
        assert!(detail.contains("admission.rs"), "{detail}");
        assert!(detail.contains("orchestration/*.rs"), "{detail}");
    }

    #[test]
    fn pattern_matching_agrees_with_intersection() {
        let cases = [("crates/**/a.rs", "crates/deep/nest/a.rs"), ("crates/x/*.rs", "crates/x/a.rs"), ("**", "a/b/c")];
        for (pattern, path) in cases {
            let one = Pattern::parse(pattern).expect(pattern);
            let exact = Pattern::parse(path).expect(path);
            assert!(one.intersects(&exact), "{pattern} should intersect {path}");
            assert!(one.matches(path), "{pattern} should match {path}");
        }
        assert!(!Pattern::parse("crates/x/*.rs").unwrap().matches("crates/x/deep/a.rs"));
    }

    fn held_plan() -> crate::orchestration::admission::TargetResult {
        use crate::orchestration::admission::{Admission, Capacity, Held, HeldReason, TargetResult};
        TargetResult {
            repo_id: "repo1".into(),
            change: "c".into(),
            capacity: Some(Capacity { window: 2, slots_in_use: 0, ..Capacity::default() }),
            ready: vec![Admission {
                change: "c".into(),
                leaf: "id-1.1".into(),
                position: "1.1".into(),
                workspace_name: "1.1".into(),
                role: "worker".into(),
                driver: Some("cargo test".into()),
                patterns: vec!["a.rs".into()],
                resources: Vec::new(),
                slot: 0,
            }],
            not_admitted: vec![Held {
                leaf: "id-1.3".into(),
                position: "1.3".into(),
                reason: HeldReason::Capped,
                detail: "this pass admits at most 2".into(),
                conflict: None,
            }],
            refusal: None,
        }
    }

    #[test]
    fn report_explains_a_held_leaf() {
        let mut one = leaf("1.1", &["a.rs"], &[]);
        one.task_role = Some("reviewer".into());
        one.driver = Some("cargo test".into());
        let blocked = Leaf {
            id: "id-1.2".into(),
            position: "1.2".into(),
            title: "blocked".into(),
            state: "TODO".into(),
            entry: Entry {
                ready: false,
                blocked_by: vec![Blocker { dependency: "id-1.1".into(), reason: "not_delivered".into() }],
            },
            ..Default::default()
        };
        let mut capped = leaf("1.3", &["c.rs"], &["worktree/neomacs"]);
        capped.id = "id-1.3".into();
        let source = Ok(GraphFacts { leaves: vec![one, blocked, capped], accepted: Ok(()) });
        let report = report("c", "repo1", &source, &held_plan(), &[], 1_000);
        assert_eq!(report.counts.leaves, 3);
        assert_eq!(report.counts.admitted, 1);
        assert_eq!(report.counts.held, 1);
        assert_eq!(report.counts.blocked, 1);
        assert_eq!(report.evaluated_ms, 1_000);
        let admitted = &report.leaves[0];
        assert_eq!((admitted.admission.as_str(), admitted.readiness.as_str()), ("admitted", "ready"));
        assert_eq!(admitted.slot, Some(0));
        assert_eq!(admitted.role.as_deref(), Some("reviewer"));
        assert_eq!(admitted.driver.as_deref(), Some("cargo test"));
        let blocked = &report.leaves[1];
        assert_eq!((blocked.admission.as_str(), blocked.readiness.as_str()), ("not_startable", "blocked"));
        assert_eq!(blocked.blocked_by[0].reason, "not_delivered", "the blocker names the CLI's reason");
        assert_eq!(blocked.blocked_by[0].dependency, "id-1.1");
        let capped = &report.leaves[2];
        assert_eq!((capped.admission.as_str(), capped.readiness.as_str()), ("held", "ready"));
        assert_eq!(capped.reason.as_deref(), Some("capped"));
        assert_eq!(capped.checkout.as_deref(), Some("neomacs"), "the checkout token is the workspace name");
        assert_eq!(capped.detail, "this pass admits at most 2");
    }

    #[test]
    fn report_is_read_only() {
        let one = leaf("1.1", &["a.rs"], &[]);
        let source = Ok(GraphFacts { leaves: vec![one], accepted: Ok(()) });
        let first = report("c", "repo1", &source, &held_plan(), &[], 1_000);
        let second = report("c", "repo1", &source, &held_plan(), &[], 1_000);
        assert_eq!(first, second, "the report is a function of its inputs");
        assert_eq!(
            serde_json::to_vec(&first).expect("serializes"),
            serde_json::to_vec(&second).expect("serializes"),
            "byte for byte, including the order"
        );
    }
}
