//! Mobile agents, in the manner of IBM's Java Aglets: an agent runs at a host,
//! and when it needs something another host has, it asks to be dispatched
//! there. Its host serialises it at the step boundary, sends it over A2A, and
//! the destination host deserialises it and calls `step` again.
//!
//! An agent is a state machine. Each `step` does one unit of work with the
//! services of the host it is on and returns an [`Action`]. Between steps the
//! agent is plain data, which is the only point at which it is serialised:
//! dispatch, retraction, cloning and deactivation all happen there.
//!
//! The Aglets callbacks map onto this as follows: `onArrival` is the first
//! `step` at a new host; `run` is every later one; `dispatch(url)` is
//! [`Action::Dispatch`]; `onDisposing` is [`Action::Finish`].

use std::future::Future;

use anyhow::Context;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

use crate::cloud::Cloud;
use crate::errand::Errand;
use crate::gemma::{self, Turn};
use crate::monitor::{Monitor, Reading, Subject};
use crate::pipeline::{
    BuilderContext, Round, Verdict, builder_message, judge_message, researcher_message,
};
use crate::wiki;
use crate::worker::{HostStatus, Worker};

/// What a host offers the agent running on it. The services a host lists
/// (`has`) are the reason an agent travels there.
pub trait Services: Sync {
    fn base_url(&self) -> &str;
    fn host_name(&self) -> &str;
    fn has(&self, service: &str) -> bool;
    fn search(&self, query: &str) -> impl Future<Output = Value> + Send;
    fn chat(
        &self,
        messages: &[Value],
        extra: Value,
    ) -> impl Future<Output = anyhow::Result<Turn>> + Send;
    /// The host's review policy: a verdict on research, `None` if unreadable.
    fn judge(&self, message: &str) -> impl Future<Output = anyhow::Result<Option<Verdict>>> + Send;
    /// Store a finished course at this host; returns where.
    fn publish(
        &self,
        id: &str,
        course: &str,
    ) -> impl Future<Output = anyhow::Result<String>> + Send;
    /// Current weather in a city.
    fn weather(&self, city: &str) -> impl Future<Output = anyhow::Result<Value>> + Send;
    /// Specs of the machine this host runs on.
    fn specs(&self) -> anyhow::Result<Value>;
    /// The cloud this host runs in.
    fn cloud(&self) -> Cloud;
    /// This host and every other it knows that answers.
    fn survey(&self) -> impl Future<Output = Vec<HostStatus>> + Send;
    /// Run a command line this host allows.
    fn exec(&self, command: &str) -> impl Future<Output = anyhow::Result<Value>> + Send;
    /// Look at a file, a process or an SNMP object. With a needle, a file's
    /// reading carries its last line containing it.
    fn observe(
        &self,
        subject: Subject,
        attrib: &str,
        needle: Option<&str>,
    ) -> impl Future<Output = anyhow::Result<Reading>> + Send;
}

/// What the agent asks its host to do after a step.
#[derive(Debug, Clone, PartialEq)]
pub enum Action {
    /// Step again here.
    Continue,
    /// Stay here this many seconds, then step again. A control request
    /// (retract, clone, deactivate) or a message ends the wait early.
    Wait(u64),
    /// Tell my home this, then step again here.
    Alert(Value),
    /// Serialise me and send me to the host at `to`.
    Dispatch { to: String, reason: String },
    /// Done: report the result home and dispose of me.
    Finish,
}

pub(crate) fn go(to: &str, reason: &str) -> Action {
    Action::Dispatch {
        to: to.to_string(),
        reason: reason.to_string(),
    }
}

/// Every agent type a host can run. Code does not travel, so a host can only
/// receive kinds compiled into it; the `kind` tag picks the behaviour.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum Aglet {
    Course(CourseAglet),
    Tourist(Tourist),
    Errand(Errand),
    Monitor(Monitor),
    Worker(Worker),
}

impl Aglet {
    pub fn kind(&self) -> &'static str {
        match self {
            Aglet::Course(_) => "course",
            Aglet::Tourist(_) => "tourist",
            Aglet::Errand(_) => "errand",
            Aglet::Monitor(_) => "monitor",
            Aglet::Worker(_) => "worker",
        }
    }

    /// One unit of work at the current host. `mail` holds messages delivered
    /// since the last step; the agent consumes what it understands.
    pub async fn step<S: Services>(
        &mut self,
        id: &str,
        mail: &mut Vec<String>,
        s: &S,
    ) -> anyhow::Result<Action> {
        match self {
            Aglet::Course(c) => c.step(id, mail, s).await,
            Aglet::Tourist(t) => Ok(t.step(mail, s)),
            Aglet::Errand(e) => Ok(e.step(mail, s).await),
            Aglet::Monitor(m) => m.step(mail, s).await,
            Aglet::Worker(w) => w.step(mail, s).await,
        }
    }

    /// The host at `to` did not take the agent. True if it can go on here;
    /// false holds it here until it is activated.
    pub fn undeliverable(&mut self, to: &str, why: &str) -> bool {
        match self {
            Aglet::Errand(e) => e.undeliverable(to, why),
            Aglet::Worker(w) => w.undeliverable(to),
            _ => false,
        }
    }

    /// The host at `from` is closing and the agent is moved to `to`: an agent
    /// that belongs at `from` now belongs at `to`.
    pub fn relocate(&mut self, from: &str, to: &str) {
        if let Aglet::Monitor(m) = self
            && m.post == from
        {
            m.post = to.to_string();
        }
    }

    /// Change named fields of a running agent.
    pub fn update(&mut self, changes: &Value) -> anyhow::Result<()> {
        match self {
            Aglet::Monitor(m) => m.update(changes),
            a => anyhow::bail!("a {} agent has no fields to update", a.kind()),
        }
    }

    /// One line on what the agent is doing, for progress reports.
    pub fn status_line(&self) -> String {
        match self {
            Aglet::Course(c) => c.status_line(),
            Aglet::Tourist(t) => t.status_line(),
            Aglet::Errand(e) => e.status_line(),
            Aglet::Monitor(m) => m.status_line(),
            Aglet::Worker(w) => w.status_line(),
        }
    }

    /// What it reports home when it finishes.
    pub fn result(&self) -> Value {
        match self {
            Aglet::Course(c) => c.result(),
            Aglet::Tourist(t) => json!({ "visits": t.visits, "postcards": t.postcards }),
            Aglet::Errand(e) => e.result(),
            Aglet::Monitor(m) => m.result(),
            Aglet::Worker(w) => w.result(),
        }
    }
}

// ---------------------------------------------------------------- course

/// Where the course agent's work is done. Carried by the agent, as an
/// Aglets itinerary is.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Itinerary {
    pub home: String,
    pub library: String,
    pub review: String,
    pub press: String,
}

#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Phase {
    Research,
    Judge,
    Build,
    Home,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Pending {
    pub findings: String,
    pub wiki_calls: u64,
}

/// The course builder as one travelling agent: it researches at the library,
/// is judged at the review host, goes back to the library while the judge
/// fails it (at most `max_rounds` rounds), writes and publishes the course at
/// the press, then returns home with it. It carries every round with it.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct CourseAglet {
    pub request: String,
    pub itinerary: Itinerary,
    pub max_rounds: usize,
    pub phase: Phase,
    pub rounds: Vec<Round>,
    pub pending: Option<Pending>,
    /// Messages it was sent that are not commands; added to its research brief.
    pub notes: Vec<String>,
    pub stopped_early: bool,
    pub course: Option<String>,
    pub published: Option<String>,
    pub builder_prompt_tokens: Option<u64>,
}

const RESEARCHER: &str = "You are an expert researcher. Your goal is to find comprehensive and accurate information on the user's topic.
Always call the search_wikipedia tool first, even when you already know the topic, then summarize what it returned clearly.
If you receive feedback that your research is insufficient, use the feedback to refine your next search.
After searching, provide your research directly as text.";

const BUILDER: &str = "You are an expert course creator.
Take the approved 'research_findings' and transform them into a well-structured, engaging course module.

**Formatting Rules:**
1. Start with a main title using a single `#` (H1).
2. Use `##` (H2) for main section headings. These will be used for the Table of Contents.
3. Use bullet points and clear paragraphs.
4. Maintain a professional but engaging tone.

Ensure the content directly addresses the user's original request.";

/// Searches allowed per research round before the model must answer.
const MAX_SEARCHES: usize = 3;

/// Research with the host's model and Wikipedia. The first call must use the
/// tool (`tool_choice: "required"`): asked in words alone, Gemma 4 E2B
/// sometimes answers from its own knowledge.
async fn research<S: Services>(s: &S, brief: &str) -> anyhow::Result<Pending> {
    let mut messages = vec![gemma::system(RESEARCHER), gemma::user(brief)];
    let mut searches = 0usize;
    for _ in 0..(MAX_SEARCHES + 2) {
        let after_tool = messages.last().and_then(|m| m.get("role")) == Some(&json!("tool"));
        let choice = if searches >= MAX_SEARCHES {
            "none"
        } else if after_tool {
            "auto"
        } else {
            "required"
        };
        let turn = s
            .chat(
                &messages,
                json!({"tools": [wiki::tool_spec()], "tool_choice": choice}),
            )
            .await?;
        if turn.tool_calls.is_empty() {
            return Ok(Pending {
                findings: turn.text,
                wiki_calls: searches as u64,
            });
        }
        messages.push(turn.message.clone());
        for call in &turn.tool_calls {
            let q = call
                .arguments
                .get("query")
                .and_then(Value::as_str)
                .unwrap_or("");
            let result = if call.name == "search_wikipedia" {
                searches += 1;
                s.search(q).await
            } else {
                json!({"status": "error", "error_message": format!("unknown tool {}", call.name)})
            };
            messages.push(gemma::tool_result(&call.id, &result));
        }
    }
    anyhow::bail!("no answer after {searches} searches")
}

impl CourseAglet {
    pub fn new(request: &str, itinerary: Itinerary, max_rounds: usize) -> Self {
        Self {
            request: request.to_string(),
            itinerary,
            max_rounds: max_rounds.max(1),
            phase: Phase::Research,
            rounds: Vec::new(),
            pending: None,
            notes: Vec::new(),
            stopped_early: false,
            course: None,
            published: None,
            builder_prompt_tokens: None,
        }
    }

    fn brief(&self) -> String {
        let mut r = self.request.clone();
        for n in &self.notes {
            r.push_str(&format!("\nNote from the user: {n}"));
        }
        r
    }

    /// `stop`: build from what it has now (or go home if it has nothing).
    /// Anything else becomes a note in its research brief.
    fn read_mail(&mut self, mail: &mut Vec<String>) {
        for m in mail.drain(..) {
            if m.trim().eq_ignore_ascii_case("stop") {
                if matches!(self.phase, Phase::Research | Phase::Judge) {
                    if let Some(p) = self.pending.take() {
                        self.rounds.push(Round {
                            findings: p.findings,
                            wiki_calls: p.wiki_calls,
                            verdict: None,
                            forced: false,
                        });
                    }
                    self.stopped_early = true;
                    self.phase = if self.rounds.is_empty() {
                        Phase::Home
                    } else {
                        Phase::Build
                    };
                }
            } else {
                self.notes.push(m);
            }
        }
    }

    async fn step<S: Services>(
        &mut self,
        id: &str,
        mail: &mut Vec<String>,
        s: &S,
    ) -> anyhow::Result<Action> {
        self.read_mail(mail);
        match self.phase {
            Phase::Research => {
                if !s.has("wikipedia") {
                    return Ok(go(&self.itinerary.library, "research"));
                }
                let brief = researcher_message(&self.brief(), &self.rounds);
                self.pending = Some(research(s, &brief).await?);
                self.phase = Phase::Judge;
                Ok(Action::Continue)
            }
            Phase::Judge => {
                if !s.has("judge") {
                    return Ok(go(&self.itinerary.review, "judge"));
                }
                let p = self
                    .pending
                    .take()
                    .context("judge phase with no findings")?;
                let verdict = s.judge(&judge_message(&self.request, &p.findings)).await?;
                let passed = verdict.as_ref().is_some_and(|v| v.passed());
                self.rounds.push(Round {
                    findings: p.findings,
                    wiki_calls: p.wiki_calls,
                    verdict,
                    forced: false,
                });
                self.phase = if passed || self.rounds.len() >= self.max_rounds {
                    Phase::Build
                } else {
                    Phase::Research
                };
                Ok(Action::Continue)
            }
            Phase::Build => {
                if !s.has("publish") {
                    return Ok(go(&self.itinerary.press, "build"));
                }
                let msg = builder_message(BuilderContext::Full, &self.request, &self.rounds);
                let turn = s
                    .chat(&[gemma::system(BUILDER), gemma::user(&msg)], json!({}))
                    .await?;
                self.builder_prompt_tokens = turn.prompt_tokens;
                self.published = Some(s.publish(id, &turn.text).await?);
                self.course = Some(turn.text);
                self.phase = Phase::Home;
                Ok(Action::Continue)
            }
            Phase::Home => {
                if s.base_url() == self.itinerary.home {
                    Ok(Action::Finish)
                } else {
                    Ok(go(&self.itinerary.home, "return home"))
                }
            }
        }
    }

    fn status_line(&self) -> String {
        let round = self.rounds.len() + 1;
        match self.phase {
            Phase::Research => format!("research round {round}"),
            Phase::Judge => format!("judge evaluating round {round}"),
            Phase::Build => "writing the course".into(),
            Phase::Home if self.course.is_some() => "carrying the course home".into(),
            Phase::Home => "going home".into(),
        }
    }

    fn result(&self) -> Value {
        json!({
            "course": self.course,
            "rounds": self.rounds.len(),
            "wiki_calls": self.rounds.iter().map(|r| r.wiki_calls).collect::<Vec<_>>(),
            "verdicts": self.rounds.iter().map(|r| json!({
                "status": r.verdict.as_ref().map(|v| v.status.clone()),
                "feedback": r.verdict.as_ref().map(|v| v.feedback.clone()),
                "valid_json": r.verdict.is_some(),
            })).collect::<Vec<_>>(),
            "stopped_early": self.stopped_early,
            "published": self.published,
            "builder_prompt_tokens": self.builder_prompt_tokens,
        })
    }
}

// ---------------------------------------------------------------- tourist

/// A model-free agent that visits each stop in order, records what it found
/// there, optionally lingers, and goes home. It exercises dispatch, retract,
/// clone, deactivate and messaging in seconds.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Tourist {
    pub home: String,
    pub stops: Vec<String>,
    pub next: usize,
    pub linger_secs: u64,
    pub lingered: bool,
    pub visits: Vec<Visit>,
    pub postcards: Vec<String>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Visit {
    pub host: String,
    pub url: String,
    pub at: String,
}

impl Tourist {
    pub fn new(home: &str, stops: Vec<String>, linger_secs: u64) -> Self {
        Self {
            home: home.to_string(),
            stops,
            next: 0,
            linger_secs,
            lingered: false,
            visits: Vec::new(),
            postcards: Vec::new(),
        }
    }

    fn step<S: Services>(&mut self, mail: &mut Vec<String>, s: &S) -> Action {
        for m in mail.drain(..) {
            if m.trim().eq_ignore_ascii_case("stop") {
                self.next = self.stops.len();
            } else {
                self.postcards.push(m);
            }
        }
        while let Some(stop) = self.stops.get(self.next) {
            if s.base_url() != stop {
                return go(stop, "tour");
            }
            if !self.lingered {
                self.visits.push(Visit {
                    host: s.host_name().to_string(),
                    url: s.base_url().to_string(),
                    at: crate::envelope::now(),
                });
                self.lingered = true;
                if self.linger_secs > 0 {
                    return Action::Wait(self.linger_secs);
                }
            }
            self.next += 1;
            self.lingered = false;
        }
        if s.base_url() == self.home {
            Action::Finish
        } else {
            go(&self.home, "return home")
        }
    }

    fn status_line(&self) -> String {
        match self.stops.get(self.next) {
            Some(_) => format!("touring, stop {} of {}", self.next + 1, self.stops.len()),
            None => "tour done, going home".into(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::envelope::{Envelope, unpack};
    use crate::errand::Task;

    /// A host that offers the given services and canned model replies.
    struct Fake {
        url: &'static str,
        services: &'static [&'static str],
        verdicts: std::sync::Mutex<Vec<&'static str>>,
        looks: std::sync::Mutex<u32>,
    }

    impl Services for Fake {
        fn base_url(&self) -> &str {
            self.url
        }
        fn host_name(&self) -> &str {
            self.url.trim_start_matches("http://")
        }
        fn has(&self, service: &str) -> bool {
            self.services.contains(&service)
        }
        async fn search(&self, _q: &str) -> Value {
            json!({"status": "success", "articles": [{"title": "T", "text": "facts"}]})
        }
        async fn chat(&self, messages: &[Value], extra: Value) -> anyhow::Result<Turn> {
            let tool_first = extra["tool_choice"] == "required";
            let last_is_tool = messages.last().unwrap()["role"] == "tool";
            let raw = if tool_first && !last_is_tool {
                json!({"choices":[{"message":{"role":"assistant","content":null,"tool_calls":[
                    {"id":"c","type":"function","function":{"name":"search_wikipedia","arguments":"{\"query\":\"q\"}"}}]}}]})
            } else {
                json!({"choices":[{"message":{"role":"assistant","content":"# Course\n## One\ntext"}}],
                       "usage":{"prompt_tokens":100,"completion_tokens":10}})
            };
            gemma::parse_turn(&raw)
        }
        async fn judge(&self, _m: &str) -> anyhow::Result<Option<Verdict>> {
            let v = self.verdicts.lock().unwrap().remove(0);
            Ok(Some(Verdict {
                status: v.into(),
                feedback: "fb".into(),
            }))
        }
        async fn publish(&self, id: &str, _c: &str) -> anyhow::Result<String> {
            Ok(format!("published/{id}.md"))
        }
        async fn weather(&self, city: &str) -> anyhow::Result<Value> {
            Ok(json!({"place": city}))
        }
        fn specs(&self) -> anyhow::Result<Value> {
            Ok(json!([{"name": "sysName", "value": self.host_name()}]))
        }
        fn cloud(&self) -> Cloud {
            Cloud::declared("test")
        }
        /// Every fake host, the last one idle and the others busy.
        async fn survey(&self) -> Vec<HostStatus> {
            ["home", "library", "review", "press"]
                .map(|name| HostStatus {
                    name: name.into(),
                    url: format!("http://{name}"),
                    provider: "test".into(),
                    load1: if name == "press" { 0.0 } else { 4.0 },
                    cpus: 2.0,
                    mem_available_kb: 1.0,
                    services: vec!["compute".into()],
                    draining: false,
                })
                .to_vec()
        }
        async fn exec(&self, _c: &str) -> anyhow::Result<Value> {
            anyhow::bail!("not allowed here")
        }
        /// Counts up by one on every look, from 1.
        async fn observe(
            &self,
            _s: Subject,
            _a: &str,
            _n: Option<&str>,
        ) -> anyhow::Result<Reading> {
            let mut looks = self.looks.lock().unwrap();
            *looks += 1;
            Ok(Reading {
                exists: true,
                number: Some(f64::from(*looks)),
                ..Default::default()
            })
        }
    }

    fn hosts(verdicts: Vec<&'static str>) -> Vec<Fake> {
        let mk = |url, services| Fake {
            url,
            services,
            verdicts: std::sync::Mutex::new(verdicts.clone()),
            looks: std::sync::Mutex::new(0),
        };
        vec![
            mk("http://home", &[]),
            mk("http://library", &["wikipedia", "compute"]),
            mk("http://review", &["judge"]),
            mk("http://press", &["publish", "compute"]),
        ]
    }

    /// Run an envelope across fake hosts, serialising and checking it at
    /// every dispatch, as real hosts do. Returns the route and the final envelope.
    async fn travel(mut env: Envelope, hosts: &[Fake]) -> (Vec<&'static str>, Envelope) {
        let mut at = &hosts[0];
        let mut route = vec![at.url];
        for _ in 0..100 {
            let id = env.id.clone();
            let mut mail = std::mem::take(&mut env.mailbox);
            match env.agent.step(&id, &mut mail, at).await.unwrap() {
                Action::Continue | Action::Wait(_) | Action::Alert(_) => {}
                Action::Finish => return (route, env),
                Action::Dispatch { to, .. } => {
                    let p = env.pack().unwrap();
                    env = unpack(&p.json, &p.sha256).unwrap();
                    at = hosts.iter().find(|h| h.url == to).unwrap();
                    route.push(at.url);
                }
            }
        }
        panic!("did not finish");
    }

    fn itinerary() -> Itinerary {
        Itinerary {
            home: "http://home".into(),
            library: "http://library".into(),
            review: "http://review".into(),
            press: "http://press".into(),
        }
    }

    #[tokio::test]
    async fn course_goes_library_review_press_home() {
        let env = Envelope::new(
            "http://home",
            Aglet::Course(CourseAglet::new("canals", itinerary(), 3)),
        );
        let (route, env) = travel(env, &hosts(vec!["pass"])).await;
        assert_eq!(
            route,
            [
                "http://home",
                "http://library",
                "http://review",
                "http://press",
                "http://home"
            ]
        );
        let r = env.agent.result();
        assert_eq!(r["rounds"], 1);
        assert_eq!(r["wiki_calls"], json!([1]));
        assert_eq!(r["builder_prompt_tokens"], 100);
        assert!(r["course"].as_str().unwrap().starts_with("# Course"));
    }

    #[tokio::test]
    async fn failed_verdict_sends_it_back_to_the_library() {
        let env = Envelope::new(
            "http://home",
            Aglet::Course(CourseAglet::new("canals", itinerary(), 3)),
        );
        let (route, env) = travel(env, &hosts(vec!["fail", "pass"])).await;
        assert_eq!(route.len(), 7);
        assert_eq!(route[3], "http://library");
        assert_eq!(env.agent.result()["rounds"], 2);
    }

    #[tokio::test]
    async fn stop_message_builds_from_what_it_has() {
        let mut c = CourseAglet::new("canals", itinerary(), 3);
        c.phase = Phase::Judge;
        c.pending = Some(Pending {
            findings: "f".into(),
            wiki_calls: 2,
        });
        let mut env = Envelope::new("http://home", Aglet::Course(c));
        env.mailbox.push("stop".into());
        let (route, env) = travel(env, &hosts(vec![])).await;
        assert_eq!(route, ["http://home", "http://press", "http://home"]);
        assert_eq!(env.agent.result()["stopped_early"], true);
    }

    #[tokio::test]
    async fn tourist_visits_in_order_and_keeps_postcards() {
        let mut env = Envelope::new(
            "http://home",
            Aglet::Tourist(Tourist::new(
                "http://home",
                vec!["http://review".into(), "http://library".into()],
                0,
            )),
        );
        env.mailbox.push("hello".into());
        let (route, env) = travel(env, &hosts(vec![])).await;
        assert_eq!(
            route,
            [
                "http://home",
                "http://review",
                "http://library",
                "http://home"
            ]
        );
        let Aglet::Tourist(t) = &env.agent else {
            panic!()
        };
        assert_eq!(t.visits.len(), 2);
        assert_eq!(t.postcards, ["hello"]);
    }

    fn errand(stops: &[&str], task: Task) -> Envelope {
        let stops = stops.iter().map(|s| s.to_string()).collect();
        Envelope::new(
            "http://home",
            Aglet::Errand(Errand::new("http://home", stops, task)),
        )
    }

    #[tokio::test]
    async fn hello_greets_at_every_stop_and_returns() {
        let task = Task::Hello {
            name: "World".into(),
        };
        // The trailing slash must not send it in circles.
        let env = errand(&["http://library/", "http://press"], task);
        let (route, env) = travel(env, &hosts(vec![])).await;
        assert_eq!(
            route,
            [
                "http://home",
                "http://library",
                "http://press",
                "http://home"
            ]
        );
        let r = env.agent.result();
        assert_eq!(r["outcomes"][0]["value"], "Hello, World! From library.");
        assert_eq!(r["outcomes"][1]["value"], "Hello, World! From press.");
    }

    #[tokio::test]
    async fn a_host_without_the_service_is_an_outcome_not_a_dead_end() {
        let mut fleet = hosts(vec![]);
        fleet[1].services = &["specs"];
        let env = errand(&["http://library", "http://press"], Task::Specs);
        let (route, env) = travel(env, &fleet).await;
        assert_eq!(route.len(), 4);
        let r = env.agent.result();
        assert_eq!(r["summary"]["machines"], json!(["library"]));
        assert_eq!(r["outcomes"][1]["error"], "press does not offer 'specs'");
    }

    #[tokio::test]
    async fn monitor_alerts_once_per_occurrence_and_comes_home() {
        let spec = serde_json::from_value(json!({
            "command": "process.maxmin", "attrib": "httpd", "parm1": "1", "parm2": "2", "poll": "1"
        }))
        .unwrap();
        let m = Monitor::new("http://home", "http://press", spec, Some(5)).unwrap();
        let env = Envelope::new("http://home", Aglet::Monitor(m));
        let (route, env) = travel(env, &hosts(vec![])).await;
        assert_eq!(route, ["http://home", "http://press", "http://home"]);
        // Readings 1 to 5 against 1..2: out of range from the third on.
        let r = env.agent.result();
        assert_eq!(r["checks"], 5);
        assert_eq!(r["alerts"].as_array().unwrap().len(), 1);
        assert_eq!(r["alerts"][0]["kind"], "satisfied");
    }

    #[tokio::test]
    async fn worker_moves_to_the_idle_host_and_counts_everything_once() {
        let mut w = Worker::new(
            "http://home",
            Some("http://library"),
            1000,
            100,
            Some(crate::worker::Roam::Load),
        );
        w.look_every = 0;
        let env = Envelope::new("http://home", Aglet::Worker(w));
        let (route, env) = travel(env, &hosts(vec![])).await;
        assert_eq!(
            route,
            [
                "http://home",
                "http://library",
                "http://press",
                "http://home"
            ]
        );
        let r = env.agent.result();
        assert_eq!(
            (&r["primes"], &r["shares_add_up"]),
            (&json!(168), &json!(true))
        );
    }
}
