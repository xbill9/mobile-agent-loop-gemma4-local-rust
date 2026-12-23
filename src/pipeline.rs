//! The orchestrator's pure logic: verdicts, the messages it sends each agent,
//! and the course scoring the smoke test uses. No I/O, so it is unit tested.

use serde::{Deserialize, Serialize};
use serde_json::Value;

/// The judge's structured output.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Verdict {
    pub status: String,
    pub feedback: String,
}

impl Verdict {
    pub fn passed(&self) -> bool {
        self.status == "pass"
    }
}

/// The verdict a forced first round returns (`JUDGE_FAIL_FIRST=1`).
pub fn forced_fail() -> Verdict {
    Verdict {
        status: "fail".into(),
        feedback:
            "Too general. Add specific dates, the key people involved, and figures with numbers."
                .into(),
    }
}

/// JSON schema the judge's response is constrained to.
pub fn verdict_schema() -> Value {
    serde_json::json!({
        "type": "object",
        "properties": {
            "status": {"type": "string", "enum": ["pass", "fail"],
                       "description": "Whether the research is sufficient ('pass') or needs more work ('fail')."},
            "feedback": {"type": "string",
                         "description": "Detailed feedback on what is missing or needs clarification if status is 'fail'. If 'pass', a brief confirmation."}
        },
        "required": ["status", "feedback"]
    })
}

/// Parse a verdict from model text: bare JSON, or JSON inside a ``` fence.
pub fn parse_verdict(text: &str) -> Option<Verdict> {
    let t = text.trim();
    let t = t
        .strip_prefix("```json")
        .or_else(|| t.strip_prefix("```"))
        .map(|s| s.trim_end().trim_end_matches("```").trim())
        .unwrap_or(t);
    let v: Verdict = serde_json::from_str(t).ok()?;
    matches!(v.status.as_str(), "pass" | "fail").then_some(v)
}

/// One research round as the orchestrator records it.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Round {
    pub findings: String,
    pub wiki_calls: u64,
    /// `None` when the judge's reply was not a valid verdict.
    pub verdict: Option<Verdict>,
    pub forced: bool,
}

/// What the researcher is sent: the request, then on later rounds its last
/// findings and the judge's feedback on them.
pub fn researcher_message(request: &str, rounds: &[Round]) -> String {
    match rounds.last() {
        None => request.to_string(),
        Some(last) => {
            let feedback = last
                .verdict
                .as_ref()
                .map(|v| v.feedback.as_str())
                .unwrap_or(
                    "The judge's reply could not be read; research the topic more thoroughly.",
                );
            format!(
                "{request}\n\nYour previous research_findings:\n{}\n\nThe judge found them insufficient. Feedback: {feedback}\n\nSearch again to address the feedback, then give your improved research.",
                last.findings
            )
        }
    }
}

/// What the judge is sent.
pub fn judge_message(request: &str, findings: &str) -> String {
    format!("User request: {request}\n\nresearch_findings:\n{findings}")
}

/// How much of the run the content builder reads (`BUILDER_CONTEXT`).
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum BuilderContext {
    /// Every round's research and verdict, as the ADK edition forwards the whole session.
    Full,
    /// The request, the last research and a one-line verdict.
    Final,
    /// As `Final`, plus every round's verdict and feedback, one line each.
    FinalFeedback,
}

impl BuilderContext {
    pub fn parse(s: &str) -> Option<Self> {
        match s {
            "" | "full" => Some(Self::Full),
            "final" => Some(Self::Final),
            "final_feedback" => Some(Self::FinalFeedback),
            _ => None,
        }
    }

    pub fn name(self) -> &'static str {
        match self {
            Self::Full => "full",
            Self::Final => "final",
            Self::FinalFeedback => "final_feedback",
        }
    }
}

fn status_of(r: &Round) -> &str {
    r.verdict
        .as_ref()
        .map(|v| v.status.as_str())
        .unwrap_or("unknown")
}

/// What the content builder is sent.
pub fn builder_message(mode: BuilderContext, request: &str, rounds: &[Round]) -> String {
    let findings = rounds.last().map(|r| r.findings.as_str()).unwrap_or("");
    match mode {
        BuilderContext::Full => {
            let mut s = format!("User request: {request}\n");
            for (i, r) in rounds.iter().enumerate() {
                let verdict = r
                    .verdict
                    .as_ref()
                    .and_then(|v| serde_json::to_string(v).ok())
                    .unwrap_or_else(|| "(unreadable)".into());
                s.push_str(&format!(
                    "\nResearch round {}:\n{}\n\nJudge verdict, round {}: {verdict}\n",
                    i + 1,
                    r.findings,
                    i + 1
                ));
            }
            s
        }
        BuilderContext::Final => {
            let status = rounds.last().map(status_of).unwrap_or("unknown");
            format!(
                "User request: {request}\n\nJudge verdict on the research below: {status}.\n\nresearch_findings:\n{findings}"
            )
        }
        BuilderContext::FinalFeedback => {
            let lines: Vec<String> = rounds
                .iter()
                .enumerate()
                .map(|(i, r)| {
                    let fb = r
                        .verdict
                        .as_ref()
                        .map(|v| v.feedback.as_str())
                        .unwrap_or("");
                    format!("Round {}: {}. {fb}", i + 1, status_of(r))
                })
                .collect();
            format!(
                "User request: {request}\n\nJudge feedback on each research round (the research below is the last round):\n{}\n\nresearch_findings:\n{findings}",
                lines.join("\n")
            )
        }
    }
}

/// Structure of a course, counted by code: H1 present, H2 count, and how
/// many numbers (`\b\d[\d,.]*\b`) the text carries.
#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct CourseStats {
    pub chars: usize,
    pub h1: bool,
    pub h2: usize,
    pub numbers: usize,
}

pub fn course_stats(course: &str) -> CourseStats {
    let numbers = regex::Regex::new(r"\b\d[\d,.]*\b")
        .expect("static regex")
        .find_iter(course)
        .count();
    CourseStats {
        chars: course.chars().count(),
        h1: course.lines().any(|l| l.starts_with("# ")),
        h2: course.lines().filter(|l| l.starts_with("## ")).count(),
        numbers,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn round(findings: &str, status: &str, feedback: &str) -> Round {
        Round {
            findings: findings.into(),
            wiki_calls: 1,
            verdict: Some(Verdict {
                status: status.into(),
                feedback: feedback.into(),
            }),
            forced: false,
        }
    }

    #[test]
    fn verdicts_bare_fenced_and_invalid() {
        let v = parse_verdict(r#"{"status":"pass","feedback":"ok"}"#).unwrap();
        assert!(v.passed());
        let v = parse_verdict("```json\n{\"status\":\"fail\",\"feedback\":\"more\"}\n```").unwrap();
        assert_eq!(v.status, "fail");
        assert!(parse_verdict(r#"{"status":"maybe","feedback":""}"#).is_none());
        assert!(parse_verdict("looks good").is_none());
    }

    #[test]
    fn researcher_gets_feedback_on_later_rounds() {
        assert_eq!(researcher_message("canals", &[]), "canals");
        let m = researcher_message("canals", &[round("draft one", "fail", "add dates")]);
        assert!(m.contains("draft one") && m.contains("add dates"));
    }

    #[test]
    fn builder_context_modes() {
        let rounds = [
            round("first", "fail", "add dates"),
            round("second", "pass", "good"),
        ];
        let full = builder_message(BuilderContext::Full, "canals", &rounds);
        assert!(full.contains("first") && full.contains("second"));
        let fin = builder_message(BuilderContext::Final, "canals", &rounds);
        assert!(!fin.contains("first") && fin.contains("second"));
        assert!(fin.contains("Judge verdict on the research below: pass."));
        let ff = builder_message(BuilderContext::FinalFeedback, "canals", &rounds);
        assert!(!ff.contains("\nfirst"));
        assert!(ff.contains("Round 1: fail. add dates") && ff.contains("Round 2: pass. good"));
        assert!(full.len() > ff.len() && ff.len() > fin.len());
        assert_eq!(BuilderContext::parse("bogus"), None);
    }

    #[test]
    fn stats_count_headings_and_numbers() {
        let s = course_stats("# Canal\n\n## History\nBuilt 1817-1825, 363 miles.\n## Today\n");
        assert!(s.h1);
        assert_eq!(s.h2, 2);
        assert_eq!(s.numbers, 3);
    }
}
