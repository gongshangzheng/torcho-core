//! The write-domain pattern language: a repository-relative glob whose `**`
//! matches zero or more segments and whose `*` and `?` match within one. Two
//! patterns conflict when the languages they accept share a path, and one
//! pattern covers another when every path it accepts lies under the first's
//! path prefix; both are decided here rather than approximated.

use std::collections::{BTreeSet, VecDeque};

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

    /// Whether every path `other` accepts lies under this pattern's path prefix:
    /// some segment-boundary prefix of the path is accepted by `self`. `**`
    /// covers every path, and a literal directory covers everything beneath it.
    pub fn covers(&self, other: &Pattern) -> bool {
        let mut prefix = self.segments.clone();
        prefix.push(Segment::AnyDepth);
        covers_segments(&prefix, &other.segments)
    }
}

/// A character class a segment glob can distinguish: each literal character it
/// names, plus one class for every other character.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum Sym {
    Lit(char),
    Other,
}

impl Sym {
    fn accepts(self, part: &Part) -> bool {
        match part {
            Part::Char(c) => matches!(self, Sym::Lit(lit) if lit == *c),
            Part::One | Part::Star => true,
        }
    }
}

fn parts_closure(parts: &[Part], positions: &BTreeSet<usize>) -> BTreeSet<usize> {
    let mut closed = positions.clone();
    let mut stack: Vec<usize> = positions.iter().copied().collect();
    while let Some(index) = stack.pop() {
        if matches!(parts.get(index), Some(Part::Star)) && closed.insert(index + 1) {
            stack.push(index + 1);
        }
    }
    closed
}

fn parts_step(parts: &[Part], state: &BTreeSet<usize>, sym: Sym) -> BTreeSet<usize> {
    let mut next = BTreeSet::new();
    for &index in state {
        let Some(part) = parts.get(index) else { continue };
        if !sym.accepts(part) {
            continue;
        }
        next.insert(if matches!(part, Part::Star) { index } else { index + 1 });
    }
    parts_closure(parts, &next)
}

/// Every match profile a non-empty single-segment name can have over `globs`:
/// each profile says which globs accept some concrete name.
fn realizable_profiles(globs: &[&[Part]]) -> Vec<Vec<bool>> {
    if globs.is_empty() {
        return vec![Vec::new()];
    }
    let mut literals = BTreeSet::new();
    for glob in globs {
        for part in *glob {
            if let Part::Char(c) = part {
                literals.insert(*c);
            }
        }
    }
    let symbols: Vec<Sym> = literals.into_iter().map(Sym::Lit).chain([Sym::Other]).collect();
    let start: Vec<BTreeSet<usize>> = globs.iter().map(|glob| parts_closure(glob, &BTreeSet::from([0]))).collect();
    let advance = |state: &[BTreeSet<usize>], sym: Sym| -> Vec<BTreeSet<usize>> {
        globs.iter().zip(state).map(|(glob, positions)| parts_step(glob, positions, sym)).collect()
    };
    let mut seen: BTreeSet<Vec<BTreeSet<usize>>> = BTreeSet::new();
    let mut queue: VecDeque<Vec<BTreeSet<usize>>> = VecDeque::new();
    for sym in &symbols {
        let next = advance(&start, *sym);
        if seen.insert(next.clone()) {
            queue.push_back(next);
        }
    }
    let mut profiles = BTreeSet::new();
    while let Some(state) = queue.pop_front() {
        profiles.insert(
            state.iter().zip(globs).map(|(positions, glob)| positions.contains(&glob.len())).collect::<Vec<bool>>(),
        );
        for sym in &symbols {
            let next = advance(&state, *sym);
            if seen.insert(next.clone()) {
                queue.push_back(next);
            }
        }
    }
    profiles.into_iter().collect()
}

fn segments_closure(segments: &[Segment], positions: &BTreeSet<usize>) -> BTreeSet<usize> {
    let mut closed = positions.clone();
    let mut stack: Vec<usize> = positions.iter().copied().collect();
    while let Some(index) = stack.pop() {
        if matches!(segments.get(index), Some(Segment::AnyDepth)) && closed.insert(index + 1) {
            stack.push(index + 1);
        }
    }
    closed
}

fn segments_step(
    segments: &[Segment],
    state: &BTreeSet<usize>,
    part_index: &[Option<usize>],
    profile: &[bool],
) -> BTreeSet<usize> {
    let mut next = BTreeSet::new();
    for &index in state {
        match segments.get(index) {
            Some(Segment::AnyDepth) => {
                next.insert(index);
            }
            Some(Segment::Part(_)) => {
                if part_index[index].is_some_and(|glob| profile[glob]) {
                    next.insert(index + 1);
                }
            }
            None => {}
        }
    }
    segments_closure(segments, &next)
}

/// Decides `other`'s names are accepted by `prefix` by exploring the product of
/// their segment automata over every realizable name profile.
fn covers_segments(prefix: &[Segment], other: &[Segment]) -> bool {
    let mut globs: Vec<&[Part]> = Vec::new();
    let mut prefix_part = Vec::with_capacity(prefix.len());
    for segment in prefix {
        prefix_part.push(match segment {
            Segment::Part(parts) => {
                globs.push(parts);
                Some(globs.len() - 1)
            }
            Segment::AnyDepth => None,
        });
    }
    let mut other_part = Vec::with_capacity(other.len());
    for segment in other {
        other_part.push(match segment {
            Segment::Part(parts) => {
                globs.push(parts);
                Some(globs.len() - 1)
            }
            Segment::AnyDepth => None,
        });
    }
    let profiles = realizable_profiles(&globs);
    let prefix_accept = prefix.len();
    let other_accept = other.len();
    let start = (segments_closure(prefix, &BTreeSet::from([0])), segments_closure(other, &BTreeSet::from([0])));
    let mut seen = BTreeSet::new();
    let mut queue = VecDeque::from([start.clone()]);
    seen.insert(start);
    while let Some((prefix_states, other_states)) = queue.pop_front() {
        if other_states.contains(&other_accept) && !prefix_states.contains(&prefix_accept) {
            return false;
        }
        for profile in &profiles {
            let next = (
                segments_step(prefix, &prefix_states, &prefix_part, profile),
                segments_step(other, &other_states, &other_part, profile),
            );
            if seen.insert(next.clone()) {
                queue.push_back(next);
            }
        }
    }
    true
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

#[cfg(test)]
mod tests {
    use super::*;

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

    #[test]
    fn prefix_covers_decides_containment() {
        let cases = [
            ("crates/**", "crates/x/y.rs", true),
            ("crates/herdr-core/**", "crates/herdr-core/src/lib.rs", true),
            ("crates/herdr-core/**", "docs/a.md", false),
            ("crates/**", "docs/**", false),
            ("**", "anything/at/all", true),
            ("crates/herdr-core", "crates/herdr-core/src/lib.rs", true),
            ("crates/herdr-core", "crates/herdr", false),
            ("crates/x/*.rs", "crates/x/a.rs", true),
            ("crates/x/*.rs", "crates/x/deep/a.rs", false),
            ("crates/x/*.rs", "crates/x/**", false),
            ("crates/*", "crates/**", false),
            ("crates/*/**", "crates/x/a.rs", true),
            ("crates/x/**", "crates/x", true),
            ("a/**/c", "a/b/c", true),
            ("a/**/c", "a/**/c", true),
            ("a/**/c", "a/b/d", false),
            ("crates/a?c.rs", "crates/abc.rs", true),
            ("crates/abc.rs", "crates/a?c.rs", false),
            ("crates/x/a.rs", "crates/x/a.rs", true),
            ("crates/x/a.rs", "crates/x/b.rs", false),
        ];
        for (prefix, other, expected) in cases {
            let left = Pattern::parse(prefix).expect(prefix);
            let right = Pattern::parse(other).expect(other);
            assert_eq!(left.covers(&right), expected, "{prefix} covers {other}");
        }
    }
}
