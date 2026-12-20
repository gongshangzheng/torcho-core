//! The v2 single-file run store: a manifest index followed by the record bodies,
//! so startup reads the index and only parses the records a decision needs.
//!
//! The file is one JSON object: `{"format":"hc-runs-v2","index":[...],"runs":
//! [<record>,...]}`. The index carries the key, the state, outcome, and
//! handover facts startup uses to decide whether a body must be parsed, plus
//! the body range and SHA-256. The `runs` array stays a normal JSON array, so a
//! record's bytes are copied unchanged when it was not edited.

use super::{Outcome, Run, State, record_park_inconsistency, trim_history, trim_rounds};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, BTreeSet};
use std::io;
use std::path::{Path, PathBuf};
use std::sync::Arc;

pub(crate) type Key = (String, u32);
const FORMAT: &str = "hc-runs-v2";
const RUNS_MARKER: &[u8] = b",\"runs\":[";
const WIDTH: usize = 10;

#[derive(Serialize, Deserialize, Clone, Debug, PartialEq)]
pub(crate) struct IndexEntry {
    pub(crate) run_id: String,
    pub(crate) attempt: u32,
    pub(crate) state: State,
    pub(crate) handover: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) outcome: Option<Outcome>,
    pub(crate) offset: String,
    pub(crate) length: String,
    pub(crate) sha256: String,
}

impl IndexEntry {
    fn key(&self) -> Key {
        (self.run_id.clone(), self.attempt)
    }

    fn range(&self, bytes: &[u8]) -> Result<(usize, usize), String> {
        let start = self.offset.parse::<usize>().map_err(|_| format!("invalid offset {:?}", self.offset))?;
        let len = self.length.parse::<usize>().map_err(|_| format!("invalid length {:?}", self.length))?;
        let end = start.checked_add(len).ok_or_else(|| "record range overflows".to_string())?;
        if end > bytes.len() {
            return Err(format!("record range {start}..{end} exceeds the file's {} bytes", bytes.len()));
        }
        Ok((start, end))
    }

    fn body<'a>(&self, bytes: &'a [u8]) -> Result<&'a [u8], String> {
        let (start, end) = self.range(bytes)?;
        Ok(&bytes[start..end])
    }
}

#[derive(Serialize, Deserialize)]
struct Manifest {
    format: String,
    index: Vec<IndexEntry>,
}

#[derive(Clone)]
pub(crate) struct Source {
    pub(crate) path: PathBuf,
    pub(crate) bytes: Arc<[u8]>,
    pub(crate) entries: BTreeMap<Key, IndexEntry>,
}

#[derive(Default)]
pub(crate) struct Loaded {
    pub(crate) runs: BTreeMap<Key, Run>,
    pub(crate) pending: BTreeSet<Key>,
    pub(crate) source: Option<Source>,
    pub(crate) unreadable: Option<String>,
}

pub(crate) struct Snapshot {
    pub(crate) loaded: BTreeMap<Key, Run>,
    pub(crate) pending: BTreeSet<Key>,
    pub(crate) source: Option<Source>,
}

impl Snapshot {
    pub(crate) fn to_bytes(&self) -> io::Result<Vec<u8>> {
        let mut records = Vec::with_capacity(self.loaded.len() + self.pending.len());
        for (key, record) in &self.loaded {
            records.push(Encoded {
                key: key.clone(),
                state: record.state,
                handover: record.handover.is_some(),
                outcome: record.outcome,
                body: serde_json::to_vec(record).map_err(io::Error::other)?,
            });
        }
        for key in &self.pending {
            if self.loaded.contains_key(key) {
                return Err(io::Error::other(format!("run {key:?} is both loaded and pending")));
            }
            let source =
                self.source.as_ref().ok_or_else(|| io::Error::other(format!("no source for pending run {key:?}")))?;
            let entry = source
                .entries
                .get(key)
                .ok_or_else(|| io::Error::other(format!("no index entry for pending run {key:?}")))?;
            records.push(Encoded {
                key: key.clone(),
                state: entry.state,
                handover: entry.handover,
                outcome: entry.outcome,
                body: entry.body(&source.bytes).map_err(io::Error::other)?.to_vec(),
            });
        }
        records.sort_by(|a, b| a.key.cmp(&b.key));
        encode_records(records)
    }
}

struct Encoded {
    key: Key,
    state: State,
    handover: bool,
    outcome: Option<Outcome>,
    body: Vec<u8>,
}

fn hash(bytes: &[u8]) -> String {
    let mut digest = Sha256::new();
    digest.update(bytes);
    format!("{:x}", digest.finalize())
}

fn fixed(value: usize) -> io::Result<String> {
    if value >= 10usize.pow(WIDTH as u32) {
        return Err(io::Error::other(format!("run file field {value} exceeds {WIDTH} decimal digits")));
    }
    Ok(format!("{:0width$}", value, width = WIDTH))
}

fn prefix(entries: &[IndexEntry]) -> io::Result<Vec<u8>> {
    let mut out = serde_json::to_vec(&Manifest { format: FORMAT.to_string(), index: entries.to_vec() })
        .map_err(io::Error::other)?;
    out.pop();
    out.extend_from_slice(RUNS_MARKER);
    Ok(out)
}

fn encode_records(records: Vec<Encoded>) -> io::Result<Vec<u8>> {
    let mut entries = Vec::with_capacity(records.len());
    for record in &records {
        entries.push(IndexEntry {
            run_id: record.key.0.clone(),
            attempt: record.key.1,
            state: record.state,
            handover: record.handover,
            outcome: record.outcome,
            offset: "0".repeat(WIDTH),
            length: fixed(record.body.len())?,
            sha256: hash(&record.body),
        });
    }
    let empty_prefix = prefix(&entries)?;
    let mut cursor = empty_prefix.len();
    for (entry, record) in entries.iter_mut().zip(&records) {
        entry.offset = fixed(cursor)?;
        cursor += record.body.len() + 1;
    }
    let header = prefix(&entries)?;
    if header.len() != empty_prefix.len() {
        return Err(io::Error::other("run file index width is not stable"));
    }
    let mut out = header;
    for (index, record) in records.iter().enumerate() {
        out.extend_from_slice(&record.body);
        if index + 1 < records.len() {
            out.push(b',');
        }
    }
    out.push(b']');
    out.push(b'}');
    Ok(out)
}

fn encoded_from_values(values: &[Value]) -> io::Result<Vec<Encoded>> {
    let mut records = Vec::with_capacity(values.len());
    for value in values {
        let run_id =
            value.get("run_id").and_then(Value::as_str).ok_or_else(|| io::Error::other("a run row has no run_id"))?;
        let attempt =
            value.get("attempt").and_then(Value::as_u64).ok_or_else(|| io::Error::other("a run row has no attempt"))?;
        let attempt = u32::try_from(attempt).map_err(|_| io::Error::other("a run attempt exceeds u32"))?;
        let state = value
            .get("state")
            .cloned()
            .ok_or_else(|| io::Error::other("a run row has no state"))
            .and_then(|state| serde_json::from_value(state).map_err(io::Error::other))?;
        let handover = value.get("handover").is_some_and(|handover| !handover.is_null());
        let outcome = value
            .get("outcome")
            .filter(|outcome| !outcome.is_null())
            .cloned()
            .map(serde_json::from_value)
            .transpose()
            .map_err(io::Error::other)?;
        let body = serde_json::to_vec(value).map_err(io::Error::other)?;
        records.push(Encoded { key: (run_id.to_string(), attempt), state, handover, outcome, body });
    }
    Ok(records)
}

/// Encode typed records into the v2 file. Used by the table writer and tests.
pub fn encode_file(records: &[Run]) -> io::Result<Vec<u8>> {
    let mut encoded = Vec::with_capacity(records.len());
    for record in records {
        encoded.push(Encoded {
            key: (record.run_id.clone(), record.attempt),
            state: record.state,
            handover: record.handover.is_some(),
            outcome: record.outcome,
            body: serde_json::to_vec(record).map_err(io::Error::other)?,
        });
    }
    encoded.sort_by(|a, b| a.key.cmp(&b.key));
    encode_records(encoded)
}

/// Encode raw run rows into the v2 file. A test fixture may carry a row that
/// `Run` would reject; the loader still rejects it when it parses the body.
#[doc(hidden)]
pub fn encode_values(values: &[Value]) -> io::Result<Vec<u8>> {
    let mut encoded = encoded_from_values(values)?;
    encoded.sort_by(|a, b| a.key.cmp(&b.key));
    encode_records(encoded)
}

fn validate_record(at: &str, record: &Run) -> Result<(), String> {
    let invalid = match record.claim.as_ref() {
        None => Some(format!("{at} has no claim snapshot")),
        Some(claim) => claim.validate().err().map(|why| format!("{at} carries an invalid claim: {why}")),
    }
    .or_else(|| record.work_role.is_none().then(|| format!("{at} has no work_role")))
    .or_else(|| {
        record.handover_claim_change.as_ref().and_then(|change| {
            change.claim.validate().err().map(|why| format!("{at} carries an invalid handover claim: {why}"))
        })
    })
    .or_else(|| record_park_inconsistency(record).map(|why| format!("{at} {why}")))
    .or_else(|| super::chain::record_chain_inconsistency(record).map(|why| format!("{at} {why}")));
    invalid.map_or(Ok(()), Err)
}

fn validate_bindings<'a>(records: impl IntoIterator<Item = &'a Run>) -> Result<(), String> {
    let mut bindings: BTreeMap<(Option<String>, String), (String, u32)> = BTreeMap::new();
    for record in records {
        if record.state.is_terminal() {
            continue;
        }
        let Some(terminal) = record.terminal.as_deref() else { continue };
        let binding = (record.machine.clone(), terminal.to_string());
        if let Some((other_id, other_attempt)) = bindings.get(&binding) {
            return Err(format!(
                "run {} attempt {} binds terminal {} already bound to live run {other_id} attempt {other_attempt}",
                record.run_id, record.attempt, terminal
            ));
        }
        bindings.insert(binding, (record.run_id.clone(), record.attempt));
    }
    Ok(())
}

fn parse_body(source: &Source, entry: &IndexEntry) -> Result<Run, String> {
    let at = format!("{}: run {} attempt {}", source.path.display(), entry.run_id, entry.attempt);
    let body = entry.body(&source.bytes)?;
    let mut record: Run = serde_json::from_slice(body).map_err(|e| format!("{at}: {e}"))?;
    if record.run_id != entry.run_id || record.attempt != entry.attempt {
        return Err(format!("{at}: the body names a different key"));
    }
    if record.state != entry.state {
        return Err(format!("{at}: the body state disagrees with the index"));
    }
    if record.handover.is_some() != entry.handover {
        return Err(format!("{at}: the body handover fact disagrees with the index"));
    }
    if record.outcome != entry.outcome {
        return Err(format!("{at}: the body outcome disagrees with the index"));
    }
    validate_record(&at, &record)?;
    trim_history(&mut record.history);
    trim_rounds(&mut record.rounds);
    Ok(record)
}

pub(crate) fn hydrate_pending(
    source: &Source,
    runs: &mut BTreeMap<Key, Run>,
    pending: &mut BTreeSet<Key>,
) -> Result<(), String> {
    let mut parsed = Vec::new();
    for key in pending.iter() {
        let entry =
            source.entries.get(key).ok_or_else(|| format!("{}: no index entry for {key:?}", source.path.display()))?;
        parsed.push(parse_body(source, entry)?);
    }
    for record in parsed {
        runs.insert((record.run_id.clone(), record.attempt), record);
    }
    pending.clear();
    validate_bindings(runs.values())
}

pub(crate) fn hydrate_one(source: &Source, key: &Key) -> Result<Run, String> {
    let entry = source
        .entries
        .get(key)
        .ok_or_else(|| format!("{}: no index entry for run {} attempt {}", source.path.display(), key.0, key.1))?;
    parse_body(source, entry)
}

fn parse_index(path: &Path, bytes: &[u8]) -> Result<(Manifest, usize), String> {
    let marker = bytes
        .windows(RUNS_MARKER.len())
        .position(|window| window == RUNS_MARKER)
        .ok_or_else(|| format!("{} is not a {FORMAT} file", path.display()))?;
    let mut header = bytes[..marker].to_vec();
    header.push(b'}');
    let manifest: Manifest = serde_json::from_slice(&header).map_err(|e| format!("{}: {e}", path.display()))?;
    if manifest.format != FORMAT {
        return Err(format!("{} names format {:?}, not {FORMAT}", path.display(), manifest.format));
    }
    let mut keys = BTreeSet::new();
    let mut expected = marker + RUNS_MARKER.len();
    for (index, entry) in manifest.index.iter().enumerate() {
        if !keys.insert(entry.key()) {
            return Err(format!("{}: duplicate run {} attempt {}", path.display(), entry.run_id, entry.attempt));
        }
        let (start, end) = entry.range(bytes).map_err(|why| format!("{}: {why}", path.display()))?;
        if start != expected {
            return Err(format!(
                "{}: record {} attempt {} starts at {start}, expected {expected}",
                path.display(),
                entry.run_id,
                entry.attempt
            ));
        }
        if hash(&bytes[start..end]) != entry.sha256 {
            return Err(format!(
                "{}: record {} attempt {} does not match its SHA-256",
                path.display(),
                entry.run_id,
                entry.attempt
            ));
        }
        if index + 1 < manifest.index.len() {
            if bytes.get(end) != Some(&b',') {
                return Err(format!(
                    "{}: record {} attempt {} has no separator",
                    path.display(),
                    entry.run_id,
                    entry.attempt
                ));
            }
            expected = end + 1;
        } else {
            expected = end;
        }
    }
    if &bytes[expected..] != b"]}" {
        return Err(format!("{}: record array is truncated or has trailing bytes", path.display()));
    }
    Ok((manifest, marker + RUNS_MARKER.len()))
}

pub(crate) fn load(path: &Path, hydrate_all: bool) -> Loaded {
    let bytes: Arc<[u8]> = match std::fs::read(path) {
        Ok(bytes) => Arc::from(bytes),
        Err(e) if e.kind() == io::ErrorKind::NotFound => return Loaded::default(),
        Err(e) => return Loaded { unreadable: Some(format!("{}: {e}", path.display())), ..Default::default() },
    };
    let (manifest, _) = match parse_index(path, &bytes) {
        Ok(index) => index,
        Err(why) => return Loaded { unreadable: Some(why), ..Default::default() },
    };
    let mut source = Source { path: path.to_path_buf(), bytes, entries: BTreeMap::new() };
    for entry in manifest.index {
        source.entries.insert(entry.key(), entry);
    }
    let mut runs = BTreeMap::new();
    let mut pending = BTreeSet::new();
    for (key, entry) in &source.entries {
        let needed_at_startup =
            !entry.state.is_terminal() || entry.handover || entry.outcome == Some(Outcome::Orphaned);
        if needed_at_startup {
            match parse_body(&source, entry) {
                Ok(record) => {
                    runs.insert(key.clone(), record);
                }
                Err(why) => return Loaded { unreadable: Some(why), ..Default::default() },
            }
        } else {
            pending.insert(key.clone());
        }
    }
    if let Err(why) = validate_bindings(runs.values()) {
        return Loaded { unreadable: Some(format!("{}: {why}", path.display())), ..Default::default() };
    }
    if hydrate_all && let Err(why) = hydrate_pending(&source, &mut runs, &mut pending) {
        return Loaded { unreadable: Some(why), ..Default::default() };
    }
    let source = if pending.is_empty() { None } else { Some(source) };
    Loaded { runs, pending, source, unreadable: None }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::orchestration::run::{KIND_UNREADABLE, Table, sample_record};
    use serde_json::json;

    fn scratch(name: &str) -> PathBuf {
        let dir = std::env::temp_dir().join(format!("hc-run-file-{name}-{}", crate::platform::random_hex()));
        std::fs::create_dir_all(&dir).expect("scratch");
        dir
    }

    fn row(record: &Run) -> Value {
        serde_json::to_value(record).expect("record serializes")
    }

    #[test]
    fn lazy_load_leaves_deferred_bodies_unparsed_until_accessed() {
        let dir = scratch("lazy");
        let path = dir.join("runs.json");
        let active = sample_record(State::Executing);
        let deferred = sample_record(State::Terminated);
        let mut invalid = row(&deferred);
        invalid["run_id"] = json!("deferred0000000000000001");
        invalid.as_object_mut().expect("object").remove("claim");
        invalid.as_object_mut().expect("object").remove("work_role");
        std::fs::write(&path, encode_values(&[row(&active), invalid]).expect("v2 bytes")).expect("write");

        let mut table = Table::load_lazy(&path);
        assert!(table.unreadable.is_none(), "deferred body was not parsed: {:?}", table.unreadable);
        assert!(table.get(&active.run_id, 1).is_some(), "active record loads at startup");
        assert!(table.get("deferred0000000000000001", 1).is_none(), "deferred body stays unparsed");
        assert!(table.has_records(), "deferred history still counts as records");

        table.hydrate_one(&active.run_id, 1).expect("active record is already loaded");
        assert!(table.get("deferred0000000000000001", 1).is_none(), "other key stays unparsed");

        let err = table.hydrate_one("deferred0000000000000001", 1).expect_err("invalid body fails when read");
        assert_eq!(err.kind, KIND_UNREADABLE, "{}", err.message);
        assert!(table.unreadable.is_some(), "the table fails closed");
        assert!(table.runs.is_empty() && table.pending.is_empty(), "no record remains trusted");
        assert!(table.put(sample_record(State::Admitted)).is_err(), "no write over failed hydration");
        std::fs::remove_dir_all(dir).expect("clean up");
    }

    #[test]
    fn full_load_refuses_a_record_a_deferred_load_skipped() {
        let dir = scratch("full");
        let path = dir.join("runs.json");
        let mut invalid = row(&sample_record(State::Terminated));
        invalid.as_object_mut().expect("object").remove("claim");
        std::fs::write(&path, encode_values(&[invalid]).expect("v2 bytes")).expect("write");
        let table = Table::load(&path);
        assert!(table.unreadable.as_deref().is_some_and(|why| why.contains("claim")), "{:?}", table.unreadable);
        assert!(table.runs.is_empty());
        std::fs::remove_dir_all(dir).expect("clean up");
    }

    #[test]
    fn truncation_and_corruption_are_reported_and_left_untouched() {
        let dir = scratch("corrupt");
        let path = dir.join("runs.json");
        let first = sample_record(State::Executing);
        let mut terminal = sample_record(State::Terminated);
        terminal.run_id = "terminal0000000000000001".into();
        let valid = encode_file(&[first, terminal]).expect("v2 bytes");

        let mut flipped = valid.clone();
        let at = flipped.len() - 8;
        flipped[at] ^= b'x' ^ b'X';
        let mut wrong_format = valid.clone();
        let format_at = wrong_format.windows(10).position(|window| window == b"hc-runs-v2").expect("format marker");
        wrong_format[format_at + 9] = b'9';
        let cases: Vec<(&str, Vec<u8>)> = vec![
            ("truncated", valid[..valid.len() - 12].to_vec()),
            ("sha mismatch", flipped),
            ("format mismatch", wrong_format),
        ];
        for (label, bytes) in cases {
            std::fs::write(&path, &bytes).expect("write");
            let table = Table::load_lazy(&path);
            let why = table.unreadable.clone().unwrap_or_else(|| panic!("{label} must be unreadable"));
            assert!(why.contains("runs.json"), "{label} names the file: {why}");
            if label == "sha mismatch" {
                assert!(why.contains("SHA-256"), "{label} names the integrity check: {why}");
            }
            if label == "truncated" {
                assert!(why.contains("truncated") || why.contains("exceeds"), "{label} names the shape failure: {why}");
            }
            assert!(table.runs.is_empty() && table.pending.is_empty(), "{label} trusts nothing");
            assert_eq!(std::fs::read(&path).expect("bytes"), bytes, "{label} is not rewritten");
        }
        std::fs::remove_dir_all(dir).expect("clean up");
    }

    #[test]
    fn saving_preserves_unparsed_bodies_and_same_content_does_not_mark_dirty() {
        let dir = scratch("incremental");
        let path = dir.join("runs.json");
        let active = sample_record(State::Executing);
        let mut terminal = sample_record(State::Terminated);
        terminal.run_id = "terminal0000000000000001".into();
        terminal.terminal = Some("t9".into());
        terminal.outcome = Some(Outcome::Completed);
        let raw_terminal = serde_json::to_vec_pretty(&row(&terminal)).expect("pretty body");
        assert_ne!(raw_terminal, serde_json::to_vec(&terminal).expect("compact body"), "fixture body is non-canonical");
        let initial = encode_records(vec![
            Encoded {
                key: (active.run_id.clone(), active.attempt),
                state: active.state,
                handover: active.handover.is_some(),
                outcome: active.outcome,
                body: serde_json::to_vec(&active).expect("active body"),
            },
            Encoded {
                key: (terminal.run_id.clone(), terminal.attempt),
                state: terminal.state,
                handover: terminal.handover.is_some(),
                outcome: terminal.outcome,
                body: raw_terminal.clone(),
            },
        ])
        .expect("v2 bytes");
        std::fs::write(&path, initial).expect("write");

        let mut table = Table::load_lazy(&path);
        assert!(table.unreadable.is_none(), "{:?}", table.unreadable);
        assert!(table.pending.contains(&(terminal.run_id.clone(), terminal.attempt)));
        assert!(!table.take_dirty(), "load marks nothing dirty");

        let mut updated = active;
        updated.updated_ms = 5000;
        table.put(updated.clone()).expect("update active record");
        assert!(table.take_dirty(), "a changed record marks dirty");
        assert!(!table.take_dirty());
        let updated_run_id = updated.run_id.clone();
        table.put(updated.clone()).expect("identical put");
        assert!(!table.take_dirty(), "same content does not mark dirty");

        let saved = table.file_snapshot().to_bytes().expect("snapshot bytes");
        assert!(
            saved.windows(raw_terminal.len()).any(|window| window == raw_terminal.as_slice()),
            "deferred body copied byte-for-byte"
        );
        std::fs::write(&path, saved).expect("write saved");

        let mut reloaded = Table::load_lazy(&path);
        assert!(reloaded.unreadable.is_none(), "{:?}", reloaded.unreadable);
        assert_eq!(reloaded.get(&updated_run_id, 1), Some(&updated), "changed record persisted");
        assert!(
            reloaded.pending.contains(&(terminal.run_id.clone(), terminal.attempt)),
            "deferred record still deferred"
        );
        let entry = reloaded
            .source
            .as_ref()
            .expect("source")
            .entries
            .get(&(terminal.run_id.clone(), terminal.attempt))
            .cloned()
            .expect("entry");
        assert_eq!(
            entry.body(&reloaded.source.as_ref().expect("source").bytes).expect("body"),
            raw_terminal.as_slice()
        );
        reloaded.hydrate_one(&terminal.run_id, terminal.attempt).expect("valid deferred record loads");
        assert_eq!(reloaded.get(&terminal.run_id, terminal.attempt), Some(&terminal));
        reloaded.put(terminal).expect("identical hydrated put");
        assert!(!reloaded.take_dirty(), "same hydrated content does not mark dirty");
        std::fs::remove_dir_all(dir).expect("clean up");
    }

    #[test]
    fn old_format_is_rejected_without_fallback_and_a_rebuilt_file_recovers() {
        let dir = scratch("migration");
        let path = dir.join("runs.json");
        let old = json!({"runs": [row(&sample_record(State::Executing))]}).to_string();
        std::fs::write(&path, &old).expect("write old");
        let table = Table::load_lazy(&path);
        let why = table.unreadable.clone().expect("old format is unreadable");
        assert!(why.contains("hc-runs-v2"), "names the required format: {why}");
        assert!(table.runs.is_empty() && table.pending.is_empty());
        assert_eq!(std::fs::read(&path).expect("bytes"), old.as_bytes(), "old file preserved");

        std::fs::remove_file(&path).expect("operator sets old file aside");
        let mut rebuilt = Table::load_lazy(&path);
        assert!(rebuilt.unreadable.is_none(), "a missing file starts empty");
        let record = sample_record(State::Admitted);
        rebuilt.put(record.clone()).expect("admit into rebuilt store");
        std::fs::write(&path, rebuilt.file_snapshot().to_bytes().expect("bytes")).expect("write rebuilt");
        let reloaded = Table::load_lazy(&path);
        assert!(reloaded.unreadable.is_none(), "{:?}", reloaded.unreadable);
        assert_eq!(reloaded.get(&record.run_id, record.attempt), Some(&record));
        std::fs::remove_dir_all(dir).expect("clean up");
    }

    #[test]
    fn a_snapshot_without_source_bytes_cannot_persist_a_pending_record() {
        let snapshot =
            Snapshot { loaded: BTreeMap::new(), pending: BTreeSet::from([("pending".to_string(), 1)]), source: None };
        let err = snapshot.to_bytes().expect_err("missing source is an error");
        assert!(err.to_string().contains("no source for pending run"), "{err}");
    }
}
