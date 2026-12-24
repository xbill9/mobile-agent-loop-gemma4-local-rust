//! Small model-free sample agents: visit each stop, do one task there, carry
//! the outcomes home. One agent type, four tasks: say hello, read the weather,
//! collect system specs, run a command the host allows.
//!
//! A task that fails at a host is an outcome too, so one refusal does not end
//! the trip.

use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

use crate::aglet::{Action, Services, go};

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "do", rename_all = "snake_case")]
pub enum Task {
    /// Needs no service.
    Hello { name: String },
    /// Needs `weather`.
    Weather { city: String },
    /// Needs `specs`.
    Specs,
    /// Which cloud the host is in, and what the machine has.
    Cloud,
    /// Needs `exec`, and the command on the host's allow list.
    Exec { command: String },
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Outcome {
    pub host: String,
    pub url: String,
    pub at: String,
    pub value: Option<Value>,
    pub error: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Errand {
    pub home: String,
    pub stops: Vec<String>,
    pub next: usize,
    pub task: Task,
    pub outcomes: Vec<Outcome>,
}

impl Errand {
    pub fn new(home: &str, stops: Vec<String>, task: Task) -> Self {
        Self {
            home: home.to_string(),
            // Hosts know themselves without a trailing slash.
            stops: stops
                .iter()
                .map(|s| s.trim_end_matches('/').to_string())
                .collect(),
            next: 0,
            task,
            outcomes: Vec::new(),
        }
    }

    async fn perform<S: Services>(&self, s: &S) -> anyhow::Result<Value> {
        let need = |service: &str| {
            anyhow::ensure!(
                s.has(service),
                "{} does not offer '{service}'",
                s.host_name()
            );
            Ok(())
        };
        match &self.task {
            Task::Hello { name } => Ok(json!(format!("Hello, {name}! From {}.", s.host_name()))),
            Task::Weather { city } => {
                need("weather")?;
                s.weather(city).await
            }
            Task::Specs => {
                need("specs")?;
                s.specs()
            }
            Task::Cloud => {
                let specs = s.specs()?;
                let n = |k| crate::specs::number(&specs, k);
                Ok(
                    json!({"cloud": s.cloud(), "cpus": n("cpus"), "load1": n("load1"),
                    "mem_total_kb": n("hrMemorySize"), "mem_available_kb": n("memAvailableKB")}),
                )
            }
            Task::Exec { command } => {
                need("exec")?;
                s.exec(command).await
            }
        }
    }

    /// The message `stop` sends it home with what it has.
    pub async fn step<S: Services>(&mut self, mail: &mut Vec<String>, s: &S) -> Action {
        if mail
            .drain(..)
            .any(|m| m.trim().eq_ignore_ascii_case("stop"))
        {
            self.next = self.stops.len();
        }
        match self.stops.get(self.next) {
            Some(stop) if stop == s.base_url() => {
                let (value, error) = match self.perform(s).await {
                    Ok(v) => (Some(v), None),
                    Err(e) => (None, Some(format!("{e:#}"))),
                };
                self.outcomes.push(Outcome {
                    host: s.host_name().to_string(),
                    url: s.base_url().to_string(),
                    at: crate::envelope::now(),
                    value,
                    error,
                });
                self.next += 1;
                Action::Continue
            }
            Some(stop) => go(stop, "errand"),
            None if s.base_url() == self.home => Action::Finish,
            None => go(&self.home, "return home"),
        }
    }

    /// A stop that cannot be reached is an outcome too.
    pub fn undeliverable(&mut self, to: &str, why: &str) -> bool {
        if self.stops.get(self.next).map(String::as_str) != Some(to) {
            return false;
        }
        self.outcomes.push(Outcome {
            host: to.to_string(),
            url: to.to_string(),
            at: crate::envelope::now(),
            value: None,
            error: Some(format!("could not get there: {why}")),
        });
        self.next += 1;
        true
    }

    pub fn status_line(&self) -> String {
        let task = match &self.task {
            Task::Hello { .. } => "hello",
            Task::Weather { .. } => "weather",
            Task::Specs => "specs",
            Task::Cloud => "cloud",
            Task::Exec { .. } => "exec",
        };
        if self.next < self.stops.len() {
            format!("{task}, stop {} of {}", self.next + 1, self.stops.len())
        } else {
            format!("{task} done, going home")
        }
    }

    pub fn result(&self) -> Value {
        let mut r = json!({"task": self.task, "outcomes": self.outcomes});
        if self.task == Task::Specs {
            r["summary"] = crate::specs::summary(
                self.outcomes
                    .iter()
                    .filter_map(|o| o.value.as_ref().map(|v| (o.host.as_str(), v))),
            );
        }
        r
    }
}
