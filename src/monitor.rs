//! A resident management agent: it travels to a host, checks one thing there
//! every `poll` seconds, and acts when the check is satisfied. The design is
//! the extensible management agent of W. C. McLean, "Distributed Application
//! Management with Extensible Agents" (M.Sc., University of Western Ontario,
//! 1999): an agent command, an agent action, and fields that can be updated
//! while it runs.
//!
//! A command is `subject.pattern`. Subjects: `file` (a path), `process` (a
//! name), `snmp` (`HOST:PORT/OID`). Patterns: `exist`, `absent`, `maxmin`
//! (outside parm1..parm2), `rate` (changed by more than parm1 percent since the
//! last check), `string` (contains parm1).
//!
//! It acts when a check becomes satisfied, not on every poll while it stays so.

use anyhow::{Context, bail, ensure};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

use crate::aglet::{Action, Services, go};

/// Alerts the agent itself keeps; the home registry keeps its own list.
const MAX_ALERTS: usize = 20;

/// The updatable fields, as they travel.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Spec {
    pub command: String,
    pub attrib: String,
    #[serde(default)]
    pub parm1: String,
    #[serde(default)]
    pub parm2: String,
    /// A command line to run when satisfied; empty means only notify home.
    #[serde(default)]
    pub action: String,
    /// Seconds between checks. A string, like every other field, so that one
    /// update format covers them all.
    pub poll: String,
}

#[derive(Debug, Clone, Copy, PartialEq)]
pub enum Subject {
    File,
    Process,
    Snmp,
}

#[derive(Debug, Clone, PartialEq)]
pub enum Pattern {
    Exist,
    Absent,
    MaxMin(f64, f64),
    Rate(f64),
    Contains(String),
}

/// What a host sees when it looks at a subject.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct Reading {
    pub exists: bool,
    /// File size, process count, or a numeric SNMP value.
    pub number: Option<f64>,
    /// An SNMP value, or a file's last line containing the text looked for.
    pub text: Option<String>,
    /// Tells one matching line from the next: its offset in the file.
    pub offset: Option<u64>,
}

impl Spec {
    /// The check these fields describe, or why they describe none.
    pub fn parse(&self) -> anyhow::Result<(Subject, Pattern, u64)> {
        let (subject, pattern) = self
            .command
            .split_once('.')
            .context("command must be SUBJECT.PATTERN, e.g. file.exist")?;
        let subject = match subject {
            "file" => Subject::File,
            "process" => Subject::Process,
            "snmp" => Subject::Snmp,
            s => bail!("unknown subject '{s}': use file, process or snmp"),
        };
        let number = |name: &str, s: &str| -> anyhow::Result<f64> {
            let n: f64 = s
                .parse()
                .with_context(|| format!("{name} must be a number, not '{s}'"))?;
            ensure!(n.is_finite(), "{name} must be finite");
            Ok(n)
        };
        let pattern = match pattern {
            "exist" => Pattern::Exist,
            "absent" => Pattern::Absent,
            "maxmin" => {
                let (min, max) = (number("parm1", &self.parm1)?, number("parm2", &self.parm2)?);
                ensure!(min <= max, "parm1 (min) is above parm2 (max)");
                Pattern::MaxMin(min, max)
            }
            "rate" => {
                let percent = number("parm1", &self.parm1)?;
                ensure!(percent >= 0.0, "parm1 (percent) is negative");
                Pattern::Rate(percent)
            }
            "string" => {
                ensure!(!self.parm1.is_empty(), "parm1 must be the text to look for");
                ensure!(
                    subject != Subject::Process,
                    "a process has no text to search"
                );
                Pattern::Contains(self.parm1.clone())
            }
            p => bail!("unknown pattern '{p}': use exist, absent, maxmin, rate or string"),
        };
        ensure!(!self.attrib.is_empty(), "attrib is empty");
        let poll: u64 = self
            .poll
            .parse()
            .with_context(|| format!("poll must be whole seconds, not '{}'", self.poll))?;
        ensure!(
            (1..=86_400).contains(&poll),
            "poll must be 1 to 86400 seconds"
        );
        Ok((subject, pattern, poll))
    }

    /// These fields with the ones named in `changes` replaced.
    fn merged(&self, changes: &Value) -> anyhow::Result<Self> {
        let changes = changes.as_object().context("changes must be an object")?;
        ensure!(!changes.is_empty(), "nothing to change");
        let mut spec = self.clone();
        for (k, v) in changes {
            let v = v
                .as_str()
                .with_context(|| format!("'{k}' must be a string"))?;
            let field = match k.as_str() {
                "command" => &mut spec.command,
                "attrib" => &mut spec.attrib,
                "parm1" => &mut spec.parm1,
                "parm2" => &mut spec.parm2,
                "action" => &mut spec.action,
                "poll" => &mut spec.poll,
                _ => bail!("no field '{k}'"),
            };
            *field = v.to_string();
        }
        spec.parse()?;
        Ok(spec)
    }
}

/// Why the pattern is satisfied, or `None`. The first string identifies the
/// occurrence: while it stays the same, the agent has already acted on it.
fn judge(
    pattern: &Pattern,
    r: &Reading,
    last: Option<f64>,
) -> anyhow::Result<Option<(String, String)>> {
    // No processes is a count of 0; a missing file has no size.
    let number = || match r.number {
        Some(n) => Ok(n),
        None if r.exists => bail!("the value is not a number"),
        None => bail!("not found"),
    };
    let steady = |why: String| Some(("satisfied".to_string(), why));
    Ok(match pattern {
        Pattern::Exist => r.exists.then(|| match &r.text {
            Some(t) => ("satisfied".into(), format!("exists: {t}")),
            None => ("satisfied".into(), "exists".into()),
        }),
        Pattern::Absent => (!r.exists).then(|| ("satisfied".into(), "is absent".into())),
        Pattern::MaxMin(min, max) => {
            let n = number()?;
            (n < *min || n > *max)
                .then(|| steady(format!("{n} is outside {min} to {max}")))
                .flatten()
        }
        Pattern::Rate(percent) => {
            let n = number()?;
            let Some(was) = last else { return Ok(None) };
            // From zero, any change is beyond every percentage.
            let change = if n == was {
                0.0
            } else if was == 0.0 {
                f64::INFINITY
            } else {
                ((n - was) / was * 100.0).abs()
            };
            (change > *percent).then(|| (format!("{was} {n}"), format!("went from {was} to {n}")))
        }
        Pattern::Contains(needle) => {
            ensure!(r.exists, "not found");
            r.text.as_ref().filter(|t| t.contains(needle)).map(|t| {
                (
                    format!("{} {t}", r.offset.unwrap_or(0)),
                    format!("contains '{needle}': {t}"),
                )
            })
        }
    })
}

/// `satisfied`, `cleared` (it no longer is) or `error` (the check cannot run).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Alert {
    pub at: String,
    pub host: String,
    pub kind: String,
    pub message: String,
    /// What the action's command returned.
    pub action: Option<Value>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Monitor {
    pub home: String,
    /// The host it watches from.
    pub post: String,
    pub spec: Spec,
    /// Raised by every update.
    pub version: u64,
    /// Go home after this many checks; `None` means until told to stop.
    pub limit: Option<u64>,
    pub checks: u64,
    pub last_check: Option<String>,
    pub last_number: Option<f64>,
    /// The occurrence it last acted on; `None` when all is well.
    pub standing: Option<String>,
    pub alerts: Vec<Alert>,
    /// It has just alerted, and still has to wait out the poll interval.
    pub resting: bool,
}

impl Monitor {
    pub fn new(home: &str, post: &str, spec: Spec, limit: Option<u64>) -> anyhow::Result<Self> {
        spec.parse()?;
        Ok(Self {
            home: home.to_string(),
            post: post.trim_end_matches('/').to_string(),
            spec,
            version: 1,
            limit,
            checks: 0,
            last_check: None,
            last_number: None,
            standing: None,
            alerts: Vec::new(),
            resting: false,
        })
    }

    /// Change fields while it runs. All or nothing: a bad change is refused
    /// and the agent goes on as it was.
    pub fn update(&mut self, changes: &Value) -> anyhow::Result<()> {
        let spec = self.spec.merged(changes)?;
        if (&spec.command, &spec.attrib) != (&self.spec.command, &self.spec.attrib) {
            self.last_number = None;
        }
        if (&spec.command, &spec.attrib, &spec.parm1, &spec.parm2)
            != (
                &self.spec.command,
                &self.spec.attrib,
                &self.spec.parm1,
                &self.spec.parm2,
            )
        {
            self.standing = None;
        }
        self.spec = spec;
        self.version += 1;
        self.resting = false;
        Ok(())
    }

    /// One check. Returns the alert it raises, if any.
    async fn check<S: Services>(
        &mut self,
        subject: Subject,
        pattern: &Pattern,
        s: &S,
    ) -> Option<Alert> {
        let needle = match pattern {
            Pattern::Contains(n) => Some(n.as_str()),
            _ => None,
        };
        let found = s
            .observe(subject, &self.spec.attrib, needle)
            .await
            .and_then(|r| {
                let found = judge(pattern, &r, self.last_number)?;
                self.last_number = r.number;
                Ok(found)
            });
        self.checks += 1;
        self.last_check = Some(crate::envelope::now());
        let (kind, key, message) = match found {
            Ok(Some((key, why))) => ("satisfied", Some(key), why),
            Ok(None) => ("cleared", None, "no longer satisfied".to_string()),
            Err(e) => {
                let e = format!("{e:#}");
                ("error", Some(format!("error {e}")), e)
            }
        };
        if key == self.standing {
            return None;
        }
        self.standing = key;
        // Each change in a rate is an event of its own, with nothing to clear.
        if kind == "cleared" && matches!(pattern, Pattern::Rate(_)) {
            return None;
        }
        let action = if kind == "satisfied" && !self.spec.action.is_empty() {
            let ran = if s.has("exec") {
                s.exec(&self.spec.action).await
            } else {
                Err(anyhow::anyhow!("{} does not offer 'exec'", s.host_name()))
            };
            Some(ran.unwrap_or_else(|e| json!({"error": format!("{e:#}")})))
        } else {
            None
        };
        Some(Alert {
            at: crate::envelope::now(),
            host: s.host_name().to_string(),
            kind: kind.into(),
            message: format!("{} {}: {message}", self.spec.command, self.spec.attrib),
            action,
        })
    }

    /// The message `stop` sends it home.
    pub async fn step<S: Services>(
        &mut self,
        mail: &mut Vec<String>,
        s: &S,
    ) -> anyhow::Result<Action> {
        if mail
            .drain(..)
            .any(|m| m.trim().eq_ignore_ascii_case("stop"))
        {
            self.limit = Some(self.checks);
        }
        if self.limit.is_some_and(|l| self.checks >= l) {
            return Ok(if s.base_url() == self.home {
                Action::Finish
            } else {
                go(&self.home, "return home")
            });
        }
        if s.base_url() != self.post {
            return Ok(go(&self.post, "monitor"));
        }
        let (subject, pattern, poll) = self.spec.parse()?;
        if std::mem::take(&mut self.resting) {
            return Ok(Action::Wait(poll));
        }
        let Some(alert) = self.check(subject, &pattern, s).await else {
            return Ok(if self.limit.is_some_and(|l| self.checks >= l) {
                Action::Continue
            } else {
                Action::Wait(poll)
            });
        };
        let detail = json!(alert);
        if self.alerts.len() == MAX_ALERTS {
            self.alerts.remove(0);
        }
        self.alerts.push(alert);
        self.resting = true;
        Ok(Action::Alert(detail))
    }

    pub fn status_line(&self) -> String {
        let state = match &self.standing {
            None if self.checks == 0 => "not checked yet",
            None => "ok",
            Some(k) if k.starts_with("error ") => "error",
            Some(_) => "satisfied",
        };
        format!("{} {}: {state}", self.spec.command, self.spec.attrib)
    }

    pub fn result(&self) -> Value {
        json!({"spec": self.spec, "version": self.version, "checks": self.checks, "alerts": self.alerts})
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn spec(command: &str, parm1: &str, parm2: &str) -> Spec {
        Spec {
            command: command.into(),
            attrib: "x".into(),
            parm1: parm1.into(),
            parm2: parm2.into(),
            action: String::new(),
            poll: "300".into(),
        }
    }

    fn number(n: f64) -> Reading {
        Reading {
            exists: true,
            number: Some(n),
            ..Default::default()
        }
    }

    #[test]
    fn bad_specs_are_refused() {
        for (c, a, b) in [
            ("file", "", ""),
            ("disk.exist", "", ""),
            ("file.size", "", ""),
            ("file.maxmin", "5", "1"),
            ("file.maxmin", "1", ""),
            ("file.maxmin", "NaN", "2"),
            ("file.string", "", ""),
            ("process.string", "x", ""),
            ("file.rate", "-1", ""),
        ] {
            assert!(spec(c, a, b).parse().is_err(), "{c} {a} {b}");
        }
        assert!(spec("process.maxmin", "1", "5").parse().is_ok());
    }

    #[test]
    fn maxmin_allows_its_bounds() {
        let p = Pattern::MaxMin(1.0, 5.0);
        for (n, out) in [(0.0, true), (1.0, false), (5.0, false), (6.0, true)] {
            assert_eq!(judge(&p, &number(n), None).unwrap().is_some(), out, "{n}");
        }
        assert!(judge(&p, &Reading::default(), None).is_err());
        let none_running = Reading {
            number: Some(0.0),
            ..Default::default()
        };
        assert!(judge(&p, &none_running, None).unwrap().is_some());
    }

    #[test]
    fn rate_needs_a_previous_value_and_a_big_enough_change() {
        let p = Pattern::Rate(10.0);
        let fires = |n, last| judge(&p, &number(n), last).unwrap().is_some();
        assert!(!fires(100.0, None));
        assert!(!fires(110.0, Some(100.0)));
        assert!(fires(111.0, Some(100.0)));
        assert!(fires(80.0, Some(100.0)));
        assert!(fires(1.0, Some(0.0)));
        assert!(!fires(0.0, Some(0.0)));
    }

    #[test]
    fn update_merges_named_fields_or_changes_nothing() {
        let mut m = Monitor::new("h", "p/", spec("file.string", "[error]", ""), None).unwrap();
        assert_eq!(m.post, "p");
        m.standing = Some("old".into());
        m.update(&json!({"parm1": "[warning]", "poll": "600"}))
            .unwrap();
        assert_eq!(
            (m.spec.parm1.as_str(), m.spec.poll.as_str()),
            ("[warning]", "600")
        );
        assert_eq!((m.spec.command.as_str(), m.version), ("file.string", 2));
        assert_eq!(m.standing, None);
        let before = m.clone();
        for bad in [
            json!({}),
            json!({"poll": "0"}),
            json!({"colour": "red"}),
            json!({"poll": 5}),
            json!({"parm1": "x", "command": "file.nope"}),
        ] {
            assert!(m.update(&bad).is_err(), "{bad}");
            assert_eq!(m, before);
        }
    }
}
