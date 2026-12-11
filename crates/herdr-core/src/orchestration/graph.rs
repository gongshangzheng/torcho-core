//! The change's leaf graph as the OpenSpec CLI reports it: the CLI seam, the
//! parsed leaves, the startable rule, the write-domain and resource claims, and
//! the glob intersection two claims conflict on. Nothing here reads Org text.

use crate::rpc::RpcError;
use serde::Deserialize;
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

#[derive(Deserialize, Clone, Debug, Default, PartialEq)]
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

/// The CLI seam's answer. `read` takes any function with this shape, so a test
/// substitutes a captured document and the rule that the CLI is the source of
/// truth never turns into a spawned process in a unit test.
pub type Reader = fn(&Path, &str) -> Run;

/// Where the OpenSpec root is resolved from and which change is read.
pub struct Target<'a> {
    pub checkout: &'a Path,
    pub change: &'a str,
}

pub fn command(checkout: &Path, change: &str) -> String {
    format!("openspec task graph --change {change} --json -C {}", checkout.display())
}

pub fn run(checkout: &Path, change: &str) -> Run {
    let output = std::process::Command::new("openspec")
        .arg("task")
        .arg("graph")
        .arg("--change")
        .arg(change)
        .arg("--json")
        .arg("-C")
        .arg(checkout)
        .output();
    match output {
        Ok(output) => Run {
            command: command(checkout, change),
            status: output.status.code(),
            stdout: String::from_utf8_lossy(&output.stdout).into_owned(),
            stderr: String::from_utf8_lossy(&output.stderr).into_owned(),
        },
        Err(e) => {
            Run { command: command(checkout, change), status: None, stdout: String::new(), stderr: e.to_string() }
        }
    }
}

/// Read one change's leaves, or refuse with a kind and the command it ran.
pub fn read(target: &Target<'_>, reader: impl Fn(&Path, &str) -> Run) -> Result<Vec<Leaf>, RpcError> {
    let run = reader(target.checkout, target.change);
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
#[derive(Clone, Debug, PartialEq)]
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
#[derive(Clone, Debug, PartialEq)]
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

#[derive(Clone, Debug, PartialEq, Eq)]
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

    fn reader_free(document: String) -> Run {
        Run {
            command: "openspec task graph --change c --json -C /tmp".into(),
            status: Some(0),
            stdout: document,
            stderr: String::new(),
        }
    }

    #[test]
    fn reads_the_cli_document() {
        let nodes = r#"{"id":"p","position":"1","title":"parent","role":"parent","state":"TODO"},
            {"id":"a","position":"1.1","title":"A","role":"leaf","state":"TODO","files":["crates/a/**"],
             "resources":["gpu"],"dependencies":[],"entry":{"ready":true,"blockedBy":[]},
             "delivery":{"delivered":false,"closed":false,"cancelled":false}}"#;
        let document = document("c", nodes);
        let captured = std::cell::RefCell::new(None);
        let reader = |checkout: &Path, change: &str| {
            captured.replace(Some((checkout.display().to_string(), change.to_string())));
            reader_free(document.clone())
        };
        let leaves = read(&Target { checkout: Path::new("/tmp"), change: "c" }, reader).expect("the CLI answered");
        assert_eq!(
            captured.into_inner(),
            Some(("/tmp".to_string(), "c".to_string())),
            "the seam got the checkout and the change"
        );
        assert_eq!(leaves.len(), 1, "a parent node is not a leaf");
        let one = &leaves[0];
        assert_eq!((one.position.as_str(), one.state.as_str()), ("1.1", "TODO"));
        assert_eq!(one.files, vec!["crates/a/**".to_string()]);
        assert_eq!(one.resources, vec!["gpu".to_string()]);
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
        let reader = |_: &Path, _: &str| Run {
            command: "openspec task graph --change c --json -C /tmp".into(),
            status: Some(0),
            stdout: envelope.to_string(),
            stderr: String::new(),
        };
        let err =
            read(&Target { checkout: Path::new("/tmp"), change: "c" }, reader).expect_err("an envelope is not a graph");
        assert_eq!(err.kind, KIND_UNREADABLE);
        assert!(err.message.contains("task_error"), "names the code: {}", err.message);
        assert!(err.message.contains("WAITING is only allowed"), "names the CLI's message: {}", err.message);
        assert!(err.message.contains("openspec task graph"), "names the command: {}", err.message);
    }

    #[test]
    fn unparsable_document_is_a_refusal() {
        let reader = |_: &Path, _: &str| Run {
            command: "openspec task graph --change c --json -C /tmp".into(),
            status: Some(0),
            stdout: "not a document".to_string(),
            stderr: String::new(),
        };
        let err =
            read(&Target { checkout: Path::new("/tmp"), change: "c" }, reader).expect_err("garbage is not a graph");
        assert_eq!(err.kind, KIND_UNREADABLE);
        assert!(err.message.contains("cannot be read"), "{}", err.message);
    }

    #[test]
    fn missing_binary_is_a_refusal() {
        let reader = |_: &Path, _: &str| Run {
            command: "openspec task graph --change c --json -C /tmp".into(),
            status: None,
            stdout: String::new(),
            stderr: "No such file or directory (os error 2)".to_string(),
        };
        let err = read(&Target { checkout: Path::new("/tmp"), change: "c" }, reader).expect_err("no tool is no answer");
        assert_eq!(err.kind, KIND_UNAVAILABLE);
        assert!(err.message.contains("no exit status"), "{}", err.message);
        assert!(err.message.contains("No such file"), "names the stderr: {}", err.message);
    }

    #[test]
    fn a_failing_command_reports_its_exit_status() {
        let reader = |_: &Path, _: &str| Run {
            command: "openspec task graph --change c --json -C /tmp".into(),
            status: Some(1),
            stdout: String::new(),
            stderr: "Change 'c' not found".to_string(),
        };
        let err = read(&Target { checkout: Path::new("/tmp"), change: "c" }, reader).expect_err("exit 1 is a refusal");
        assert_eq!(err.kind, KIND_UNAVAILABLE);
        assert!(err.message.contains("exit status 1"), "{}", err.message);
        assert!(err.message.contains("Change 'c' not found"), "{}", err.message);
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
}
