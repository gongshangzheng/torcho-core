//! The write-domain pattern language: a repository-relative glob whose `**`
//! matches zero or more segments and whose `*` and `?` match within one. Two
//! patterns conflict when the languages they accept share a path, which is
//! decided here rather than approximated.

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
}
