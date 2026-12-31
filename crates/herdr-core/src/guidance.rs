//! Product-built-in default guidance registry and build-time length check.
//!
//! Only guidance delivered by default belongs here. User content, run data,
//! `--help` text, and on-demand detail (`torcho --skill`, `hc --skill`,
//! `references/*`) are excluded. Budgets are unfrozen candidates from
//! `cli-instruction-registry`; exceeding one only warns and never
//! truncates guidance or fails the build.

pub const DEFAULT_GUIDANCE_WORD_BUDGET: usize = 30;
pub const TORCHO_STUB_WORD_BUDGET: usize = 390;

const REPORT_CONTRACT_LINE: u32 = line!() + 1;
pub const REPORT_CONTRACT: &str = "\
## Report contract

Final reply, in order (trailing output: report):

Conclusion: <one-sentence conclusion>
Evidence: <commands run and observed results, or report path>
Uncovered: <what was not covered; none when complete>";

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct GuidanceSource<'a> {
    pub key: &'static str,
    pub description: &'static str,
    pub path: &'static str,
    pub line: u32,
    pub cargo_input: &'static str,
    pub text: &'a str,
    pub budget_words: usize,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct GuidanceMeasurement {
    pub key: &'static str,
    pub path: &'static str,
    pub line: u32,
    pub words: usize,
    pub bytes: usize,
    pub budget_words: usize,
}

impl GuidanceMeasurement {
    pub fn exceeds_budget(&self) -> bool {
        self.words > self.budget_words
    }

    pub fn warning_message(&self) -> String {
        format!(
            "default guidance {} exceeds budget: {} words ({} bytes) > budget {} words at {}:{}; move detail to on-demand guidance",
            self.key, self.words, self.bytes, self.budget_words, self.path, self.line
        )
    }
}

pub fn word_count(text: &str) -> usize {
    text.split_whitespace().count()
}

pub fn measure(source: &GuidanceSource<'_>) -> GuidanceMeasurement {
    GuidanceMeasurement {
        key: source.key,
        path: source.path,
        line: source.line,
        words: word_count(source.text),
        bytes: source.text.len(),
        budget_words: source.budget_words,
    }
}

pub fn default_guidance_sources() -> Vec<GuidanceSource<'static>> {
    vec![
        GuidanceSource {
            key: "role.report_contract",
            description: "Final reply sections for supervised run reports.",
            path: file!(),
            line: REPORT_CONTRACT_LINE,
            cargo_input: "src/guidance.rs",
            text: REPORT_CONTRACT,
            budget_words: DEFAULT_GUIDANCE_WORD_BUDGET,
        },
        GuidanceSource {
            key: "skill.torcho_stub",
            description: "Installable torcho skill stub pointing to the supervision manual.",
            path: "skills/torcho/SKILL.md",
            line: 1,
            cargo_input: "../../skills/torcho/SKILL.md",
            text: include_str!("../../../skills/torcho/SKILL.md"),
            budget_words: TORCHO_STUB_WORD_BUDGET,
        },
    ]
}

pub fn default_guidance_measurements() -> Vec<GuidanceMeasurement> {
    default_guidance_sources().iter().map(measure).collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn over_budget_sample_measures_whole_text_not_individual_lines() {
        let text = "word\n".repeat(31);
        let source = GuidanceSource {
            key: "test.multiline",
            description: "multiline sample",
            path: "test/guidance.md",
            line: 7,
            cargo_input: "test/guidance.md",
            text: &text,
            budget_words: 30,
        };
        let m = measure(&source);
        assert_eq!((m.words, m.bytes, m.budget_words), (31, 155, 30));
        assert!(m.exceeds_budget(), "31 lines of one word must exceed the 30-word budget: {m:?}");
        let warning = m.warning_message();
        for part in ["test.multiline", "test/guidance.md:7", "31 words", "155 bytes", "budget 30 words"] {
            assert!(warning.contains(part), "warning {warning:?} misses {part:?}");
        }

        let line = "word ".repeat(31);
        let one_line = GuidanceSource { text: line.trim_end(), ..source };
        assert_eq!(measure(&one_line).words, 31, "one long line is measured the same way");
    }

    #[test]
    fn at_budget_sample_stays_silent() {
        let text = "word ".repeat(30);
        let source = GuidanceSource {
            key: "test.at_budget",
            description: "at-budget sample",
            path: "test/guidance.md",
            line: 1,
            cargo_input: "test/guidance.md",
            text: &text,
            budget_words: 30,
        };
        let m = measure(&source);
        assert_eq!(m.words, 30);
        assert!(!m.exceeds_budget());
    }

    #[test]
    fn default_sources_are_real_untruncated_guidance_and_consistent_with_role_defaults() {
        assert_eq!(crate::orchestration::role_defaults::REPORT_CONTRACT, REPORT_CONTRACT);
        let sources = default_guidance_sources();
        let keys: Vec<&str> = sources.iter().map(|source| source.key).collect();
        assert_eq!(keys, ["role.report_contract", "skill.torcho_stub"]);
        let measurements = default_guidance_measurements();
        assert_eq!(measurements.len(), sources.len());
        for (source, m) in sources.iter().zip(&measurements) {
            assert!(!source.text.is_empty());
            assert!(!source.description.is_empty());
            assert_eq!(m.key, source.key);
            assert_eq!(m.words, source.text.split_whitespace().count());
            assert_eq!(m.bytes, source.text.len());
            assert!(m.words <= m.budget_words);
            if m.exceeds_budget() {
                let warning = m.warning_message();
                assert!(warning.contains(source.key) && warning.contains(source.path));
                assert!(
                    warning.contains(&format!("{} words", m.words))
                        && warning.contains(&format!("budget {} words", m.budget_words))
                );
            }
        }
        let stub = &measurements[1];
        assert!(sources[1].text.contains("torcho dispatch"));
        assert!(!sources[1].text.contains("torcho report"));
        assert_eq!(stub.bytes, include_str!("../../../skills/torcho/SKILL.md").len());
    }
}
