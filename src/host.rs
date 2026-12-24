//! A host: what Aglets calls an `AgletContext`. It runs the agents resident
//! on it, offers them its services, moves them between hosts over A2A, and
//! for the agents it launched, keeps the registry of where each one is.
//!
//! A host is an A2A agent. Every operation is one message whose data part
//! names it: `{"op": "arrive" | "retract" | "deactivate" | "activate" |
//! "clone" | "message" | "update" | "launch" | "list" | "where" | "snapshot" | "report"}`.
//! A travelling agent rides in `arrive` as a JSON string with its SHA-256.
//!
//! Control requests (retract, deactivate, clone) and messages are queued and
//! served at the agent's next step boundary, the only point at which it is
//! plain data. An agent in the middle of a model call finishes that call first.
//!
//! Requests for an agent that is not resident here are forwarded by its home
//! host to wherever the registry last saw it. An agent in transit can miss a
//! request; the reply says it was not found, and the caller can retry.

use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use anyhow::{Context, bail};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use tokio::sync::{broadcast, mpsc};

use crate::a2a_util::{Remote, Reply};
use crate::aglet::{Action, Aglet, CourseAglet, Itinerary, Services, Tourist};
use crate::envelope::{Envelope, Hop, Packed, now, unpack};
use crate::errand::{Errand, Task};
use crate::gemma::{self, Gemma, Turn};
use crate::monitor::{Monitor, Reading, Spec, Subject};
use crate::pipeline::{Verdict, parse_verdict, verdict_schema};
use crate::wiki;

pub struct Config {
    pub name: String,
    /// Base URL other hosts reach this one at.
    pub base: String,
    /// What this host offers visiting agents: `wikipedia`, `judge`, `publish`,
    /// `weather`, `specs`, `exec`.
    pub services: Vec<String>,
    /// Where deactivated agents and published courses are written.
    pub store: PathBuf,
    /// The course agent's itinerary when launched here (`home` is `base`).
    pub itinerary: Itinerary,
    pub max_rounds: usize,
    /// The exact command lines `exec` runs for a visiting agent.
    pub allow: Vec<String>,
    /// The files and SNMP agents (`HOST:PORT`) a visiting monitor may look at.
    pub allow_file: Vec<String>,
    pub allow_snmp: Vec<String>,
    /// For SNMPv2c. Kept by the host, so it never travels with an agent.
    pub snmp_community: String,
}

#[derive(Debug, Clone, PartialEq)]
enum Control {
    Retract(String),
    Deactivate(Option<u64>),
    Clone,
    /// Fields to change in the agent.
    Update(Value),
}

struct Resident {
    kind: String,
    status: String,
    status_line: String,
    controls: Vec<Control>,
    inbox: Vec<String>,
    snapshot: Envelope,
}

/// A lifecycle event, reported to the agent's home host.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Event {
    pub id: String,
    pub kind: String,
    pub parent: Option<String>,
    pub event: String,
    pub host: String,
    pub url: String,
    pub status_line: String,
    pub hops: usize,
    pub detail: Value,
    pub at: String,
}

/// One handoff as the sending host measured it: departure to acceptance.
#[derive(Debug, Clone, Serialize)]
pub struct Handoff {
    pub from: String,
    pub to: String,
    pub reason: String,
    pub bytes: usize,
    pub ms: f64,
}

/// What the home host knows about an agent it launched.
#[derive(Debug, Clone, Serialize)]
pub struct Location {
    pub id: String,
    pub kind: String,
    pub parent: Option<String>,
    pub host: String,
    pub url: String,
    pub last_event: String,
    pub status_line: String,
    pub hops: usize,
    pub at: String,
    pub handoffs: Vec<Handoff>,
    pub result: Option<Value>,
    /// The latest alerts, oldest first.
    pub alerts: Vec<Value>,
}

/// Alerts the registry keeps per agent.
const MAX_ALERTS: usize = 50;

pub struct Host {
    pub cfg: Config,
    started: Instant,
    gemma: Gemma,
    http: reqwest::Client,
    residents: Mutex<HashMap<String, Resident>>,
    registry: Mutex<HashMap<String, Location>>,
    /// Highest hop number accepted per agent: a replayed arrival is refused.
    seen: Mutex<HashMap<String, usize>>,
    events: broadcast::Sender<Event>,
    spawn_tx: mpsc::UnboundedSender<Envelope>,
    remotes: tokio::sync::Mutex<HashMap<String, Arc<Remote>>>,
}

fn data_str<'a>(d: &'a Value, k: &str) -> anyhow::Result<&'a str> {
    d.get(k)
        .and_then(Value::as_str)
        .with_context(|| format!("missing string field '{k}'"))
}

/// Seconds from a data part; numbers arrive as floats (protobuf `Struct`).
fn data_secs(d: &Value, k: &str) -> Option<u64> {
    d.get(k).and_then(Value::as_f64).map(|n| n.max(0.0) as u64)
}

fn reply(text: impl Into<String>, data: Value) -> Reply {
    Reply {
        text: text.into(),
        data: Some(data),
    }
}

const JUDGE: &str = "You are a strict editor and fact-checker.
Evaluate the 'research_findings' against the user's original request.
Determine if the findings are sufficient to create a high-quality course.
If they are good enough, output status='pass'.
If they are missing key information, are too vague, or likely inaccurate, output status='fail' and provide specific, constructive 'feedback' on what to research next.";

impl Host {
    /// Create the host, load agents deactivated on an earlier run, and start
    /// the task that runs arriving agents.
    pub fn start(cfg: Config) -> anyhow::Result<Arc<Self>> {
        std::fs::create_dir_all(cfg.store.join("published"))?;
        let (spawn_tx, mut spawn_rx) = mpsc::unbounded_channel::<Envelope>();
        let host = Arc::new(Self {
            cfg,
            started: Instant::now(),
            gemma: Gemma::from_env(),
            http: reqwest::Client::new(),
            residents: Mutex::new(HashMap::new()),
            registry: Mutex::new(HashMap::new()),
            seen: Mutex::new(HashMap::new()),
            events: broadcast::channel(1024).0,
            spawn_tx,
            remotes: tokio::sync::Mutex::new(HashMap::new()),
        });
        for entry in std::fs::read_dir(&host.cfg.store)? {
            let path = entry?.path();
            if path.extension().is_some_and(|e| e == "json") {
                match host.read_stored(&path) {
                    Ok(env) => {
                        tracing::info!(id = env.short_id(), "deactivated agent found in store");
                        host.insert(&env, "deactivated");
                    }
                    Err(e) => tracing::warn!("{}: {e:#}", path.display()),
                }
            }
        }
        let runner = host.clone();
        tokio::spawn(async move {
            while let Some(env) = spawn_rx.recv().await {
                tokio::spawn(runner.clone().run(env));
            }
        });
        Ok(host)
    }

    pub fn subscribe(&self) -> broadcast::Receiver<Event> {
        self.events.subscribe()
    }

    fn stored_path(&self, id: &str) -> PathBuf {
        self.cfg.store.join(format!("{id}.json"))
    }

    fn read_stored(&self, path: &std::path::Path) -> anyhow::Result<Envelope> {
        let v: Value = serde_json::from_slice(&std::fs::read(path)?)?;
        unpack(data_str(&v, "json")?, data_str(&v, "sha256")?)
    }

    async fn remote(&self, url: &str) -> anyhow::Result<Arc<Remote>> {
        let mut cache = self.remotes.lock().await;
        if let Some(r) = cache.get(url) {
            return Ok(r.clone());
        }
        let r = Arc::new(Remote::connect(url).await?);
        cache.insert(url.to_string(), r.clone());
        Ok(r)
    }

    fn insert(&self, env: &Envelope, status: &str) {
        self.residents.lock().unwrap().insert(
            env.id.clone(),
            Resident {
                kind: env.agent.kind().into(),
                status: status.into(),
                status_line: env.agent.status_line(),
                controls: Vec::new(),
                inbox: Vec::new(),
                snapshot: env.clone(),
            },
        );
    }

    /// Take an agent in and start running it.
    fn admit(&self, env: Envelope) {
        self.insert(&env, "running");
        let _ = self.spawn_tx.send(env);
    }

    fn event(&self, env: &Envelope, event: &str, detail: Value) -> Event {
        Event {
            id: env.id.clone(),
            kind: env.agent.kind().into(),
            parent: env.parent.clone(),
            event: event.into(),
            host: self.cfg.name.clone(),
            url: self.cfg.base.clone(),
            status_line: env.agent.status_line(),
            hops: env.hops.len(),
            detail,
            at: now(),
        }
    }

    /// Log the event and send it to the agent's home host.
    async fn report(&self, env: &Envelope, event: &str, detail: Value) {
        let ev = self.event(env, event, detail);
        tracing::info!(id = env.short_id(), event, status = %ev.status_line, "{}", ev.detail);
        if env.home == self.cfg.base {
            self.apply(ev);
            return;
        }
        let data = json!({"op": "report", "event": serde_json::to_string(&ev).unwrap_or_default()});
        let sent = match self.remote(&env.home).await {
            Ok(r) => r.ask_data("report", Some(data)).await.map(|_| ()),
            Err(e) => Err(e),
        };
        if let Err(e) = sent {
            tracing::warn!("report to home {} failed: {e:#}", env.home);
        }
    }

    /// Home side: update the registry and tell local subscribers.
    fn apply(&self, ev: Event) {
        {
            let mut reg = self.registry.lock().unwrap();
            let loc = reg.entry(ev.id.clone()).or_insert_with(|| Location {
                id: ev.id.clone(),
                kind: ev.kind.clone(),
                parent: ev.parent.clone(),
                host: String::new(),
                url: String::new(),
                last_event: String::new(),
                status_line: String::new(),
                hops: 0,
                at: String::new(),
                handoffs: Vec::new(),
                result: None,
                alerts: Vec::new(),
            });
            // Reports from different hosts race: the sender learns the
            // destination accepted only after the destination may already
            // have reported its arrival. So a handoff report only adds to the
            // trail, and an event carrying fewer hops than already seen is
            // from an earlier stop and does not move the agent.
            if ev.event == "dispatched" {
                loc.handoffs.push(Handoff {
                    from: ev.host.clone(),
                    to: ev.detail["to"].as_str().unwrap_or("").into(),
                    reason: ev.detail["reason"].as_str().unwrap_or("").into(),
                    bytes: ev.detail["bytes"].as_u64().unwrap_or(0) as usize,
                    ms: ev.detail["handoff_ms"].as_f64().unwrap_or(0.0),
                });
            } else if ev.hops >= loc.hops {
                loc.host = ev.host.clone();
                loc.url = ev.url.clone();
                loc.last_event = ev.event.clone();
                loc.status_line = ev.status_line.clone();
                loc.hops = ev.hops;
                loc.at = ev.at.clone();
            }
            if ev.event == "alert" {
                if loc.alerts.len() == MAX_ALERTS {
                    loc.alerts.remove(0);
                }
                loc.alerts.push(ev.detail.clone());
            }
            if ev.event == "finished" {
                loc.result = Some(ev.detail.clone());
            }
        }
        let _ = self.events.send(ev);
    }

    fn set_status(&self, env: &Envelope, status: &str) {
        if let Some(r) = self.residents.lock().unwrap().get_mut(&env.id) {
            r.status = status.into();
            r.status_line = env.agent.status_line();
            r.snapshot = env.clone();
        }
    }

    /// Controls and messages queued for an agent since its last step.
    fn take_queued(&self, env: &Envelope, status: &str) -> (Vec<Control>, Vec<String>) {
        self.set_status(env, status);
        match self.residents.lock().unwrap().get_mut(&env.id) {
            Some(r) => (
                std::mem::take(&mut r.controls),
                std::mem::take(&mut r.inbox),
            ),
            None => (Vec::new(), Vec::new()),
        }
    }

    /// Whether a control request or a message is waiting for the agent.
    fn has_queued(&self, id: &str) -> bool {
        self.residents
            .lock()
            .unwrap()
            .get(id)
            .is_some_and(|r| !r.controls.is_empty() || !r.inbox.is_empty())
    }

    fn remove(&self, id: &str) {
        self.residents.lock().unwrap().remove(id);
    }

    /// The agent's life at this host: step until it leaves, finishes or is
    /// deactivated. Control requests are served between steps.
    async fn run(self: Arc<Self>, mut env: Envelope) {
        let mut last_status = env.agent.status_line();
        loop {
            let (controls, inbox) = self.take_queued(&env, "running");
            env.mailbox.extend(inbox);
            for c in controls {
                match c {
                    Control::Clone => {
                        let child = env.clone_child();
                        self.report(&env, "cloned", json!({"child": child.id}))
                            .await;
                        self.report(&child, "created", json!({"parent": env.id}))
                            .await;
                        self.admit(child);
                    }
                    Control::Update(changes) => match env.agent.update(&changes) {
                        Ok(()) => self.report(&env, "updated", changes).await,
                        Err(e) => tracing::warn!(id = env.short_id(), "update refused: {e:#}"),
                    },
                    Control::Retract(to) => {
                        self.dispatch(env, &to, "retracted").await;
                        return;
                    }
                    Control::Deactivate(secs) => {
                        self.deactivate(env, secs).await;
                        return;
                    }
                }
            }
            let id = env.id.clone();
            let mut mail = std::mem::take(&mut env.mailbox);
            let action = env.agent.step(&id, &mut mail, &*self).await;
            env.mailbox = mail;
            let status = env.agent.status_line();
            if status != last_status {
                self.report(&env, "progress", json!({})).await;
                last_status = status;
            }
            match action {
                Err(e) => {
                    self.report(&env, "error", json!({"error": format!("{e:#}")}))
                        .await;
                    self.deactivate(env, None).await;
                    return;
                }
                Ok(Action::Continue) => {}
                Ok(Action::Wait(secs)) => {
                    // What was queued during the step stays queued and ends the wait.
                    self.set_status(&env, "waiting");
                    let until = Instant::now() + Duration::from_secs(secs);
                    while Instant::now() < until && !self.has_queued(&id) {
                        tokio::time::sleep(Duration::from_millis(200)).await;
                    }
                }
                Ok(Action::Alert(detail)) => self.report(&env, "alert", detail).await,
                Ok(Action::Dispatch { to, reason }) => {
                    if to == self.cfg.base {
                        continue;
                    }
                    self.dispatch(env, &to, &reason).await;
                    return;
                }
                Ok(Action::Finish) => {
                    let detail = json!({"result": env.agent.result(), "hops": env.hops});
                    self.report(&env, "finished", detail).await;
                    self.remove(&id);
                    return;
                }
            }
        }
    }

    /// Serialise the agent and hand it to `to`. It leaves this host only when
    /// the destination accepts it; if the handoff fails it is deactivated
    /// here instead, so it is never lost and never in two places.
    async fn dispatch(&self, mut env: Envelope, to: &str, reason: &str) {
        env.hops.push(Hop {
            seq: env.hops.len() + 1,
            from: self.cfg.base.clone(),
            to: to.to_string(),
            reason: reason.to_string(),
            departed_at: now(),
            bytes: 0,
        });
        let t0 = Instant::now();
        let sent = async {
            let Packed { json, sha256 } = env.pack()?;
            let bytes = json.len();
            let r = self.remote(to).await?;
            let ack = r
                .ask_data(
                    "arrive",
                    Some(json!({"op": "arrive", "aglet_json": json, "sha256": sha256})),
                )
                .await?;
            let accepted = ack.data.as_ref().and_then(|d| d.get("accepted"));
            if accepted.and_then(Value::as_str) != Some(env.id.as_str()) {
                bail!("not accepted: {}", ack.text);
            }
            anyhow::Ok(bytes)
        }
        .await;
        match sent {
            Ok(bytes) => {
                let ms = t0.elapsed().as_secs_f64() * 1000.0;
                self.remove(&env.id);
                self.report(
                    &env,
                    "dispatched",
                    json!({"to": to, "reason": reason, "bytes": bytes, "handoff_ms": ms}),
                )
                .await;
            }
            Err(e) => {
                env.hops.pop();
                self.report(
                    &env,
                    "dispatch_failed",
                    json!({"to": to, "error": format!("{e:#}")}),
                )
                .await;
                self.deactivate(env, None).await;
            }
        }
    }

    /// Write the agent to disk and stop running it. With `secs`, it is
    /// activated again after that long; otherwise it waits for `activate`.
    /// Stored agents survive a restart of the host.
    async fn deactivate(&self, env: Envelope, secs: Option<u64>) {
        let written = env.pack().and_then(|p| {
            std::fs::write(
                self.stored_path(&env.id),
                serde_json::to_vec(&json!({"json": p.json, "sha256": p.sha256}))?,
            )?;
            Ok(())
        });
        if let Err(e) = written {
            tracing::error!(id = env.short_id(), "could not store agent: {e:#}");
            return;
        }
        self.insert(&env, "deactivated");
        self.report(&env, "deactivated", json!({"wake_after_secs": secs}))
            .await;
        if let Some(secs) = secs {
            let path = self.stored_path(&env.id);
            let tx = self.spawn_tx.clone();
            tokio::spawn(async move {
                tokio::time::sleep(Duration::from_secs(secs)).await;
                if let Ok(env) = Self::take_stored(&path) {
                    let _ = tx.send(env);
                }
            });
        }
    }

    fn take_stored(path: &std::path::Path) -> anyhow::Result<Envelope> {
        let v: Value = serde_json::from_slice(&std::fs::read(path)?)?;
        let env = unpack(data_str(&v, "json")?, data_str(&v, "sha256")?)?;
        std::fs::remove_file(path)?;
        Ok(env)
    }

    /// Load a deactivated agent from disk and run it again.
    async fn activate(&self, id: &str) -> anyhow::Result<Envelope> {
        let env = Self::take_stored(&self.stored_path(id))
            .with_context(|| format!("no deactivated agent {id} here"))?;
        self.report(&env, "activated", json!({})).await;
        self.admit(env.clone());
        Ok(env)
    }

    /// Start a new agent with this host as its home.
    pub async fn launch(&self, agent: Aglet) -> Envelope {
        let env = Envelope::new(&self.cfg.base, agent);
        self.report(&env, "launched", json!({})).await;
        self.admit(env.clone());
        env
    }

    pub fn course(&self, request: &str) -> Aglet {
        Aglet::Course(CourseAglet::new(
            request,
            self.cfg.itinerary.clone(),
            self.cfg.max_rounds,
        ))
    }

    pub fn tourist(&self, stops: Vec<String>, linger_secs: u64) -> Aglet {
        Aglet::Tourist(Tourist::new(&self.cfg.base, stops, linger_secs))
    }

    /// With no stops given, a weather errand goes to the library host and any
    /// other visits library, review and press.
    pub fn errand(&self, mut stops: Vec<String>, task: Task) -> Aglet {
        if stops.is_empty() {
            let i = &self.cfg.itinerary;
            stops.push(i.library.clone());
            if !matches!(task, Task::Weather { .. }) {
                stops.extend([i.review.clone(), i.press.clone()]);
            }
        }
        Aglet::Errand(Errand::new(&self.cfg.base, stops, task))
    }

    /// Accept a unique prefix of an id known here (resident, stored or in
    /// the registry), so ids can be typed short.
    fn resolve(&self, id: &str) -> String {
        let mut known: Vec<String> = self.residents.lock().unwrap().keys().cloned().collect();
        known.extend(self.registry.lock().unwrap().keys().cloned());
        if known.iter().any(|k| k == id) {
            return id.to_string();
        }
        known.sort();
        known.dedup();
        let matches: Vec<&String> = known.iter().filter(|k| k.starts_with(id)).collect();
        match matches.as_slice() {
            [one] => (*one).clone(),
            _ => id.to_string(),
        }
    }

    fn is_resident(&self, id: &str) -> Option<String> {
        self.residents
            .lock()
            .unwrap()
            .get(id)
            .map(|r| r.status.clone())
    }

    /// Where the registry last saw `id`, if it is somewhere else.
    fn elsewhere(&self, id: &str) -> Option<String> {
        self.registry
            .lock()
            .unwrap()
            .get(id)
            .map(|l| l.url.clone())
            .filter(|u| !u.is_empty() && u != &self.cfg.base)
    }

    fn queue(&self, id: &str, control: Option<Control>, message: Option<String>) -> bool {
        let mut residents = self.residents.lock().unwrap();
        let Some(r) = residents.get_mut(id) else {
            return false;
        };
        if let Some(c) = control {
            r.controls.push(c);
        }
        if let Some(m) = message {
            r.inbox.push(m);
        }
        true
    }

    /// Send an operation for `id` on to the host the registry last saw it at.
    async fn forward(&self, id: &str, data: &Value) -> anyhow::Result<Reply> {
        if data.get("forwarded").is_some() {
            bail!("agent {id} is not at {}", self.cfg.name);
        }
        let url = self.elsewhere(id).with_context(|| {
            format!(
                "agent {id} is not at {} and its location is unknown here",
                self.cfg.name
            )
        })?;
        let mut d = data.clone();
        d["forwarded"] = json!(true);
        let op = d["op"].as_str().unwrap_or("").to_string();
        self.remote(&url).await?.ask_data(&op, Some(d)).await
    }

    /// One host operation, from the data part of an A2A message.
    pub async fn handle(self: Arc<Self>, req: Reply) -> anyhow::Result<Reply> {
        let d = req.data.unwrap_or_else(|| json!({"op": req.text.trim()}));
        let op = d
            .get("op")
            .and_then(Value::as_str)
            .unwrap_or("")
            .to_string();
        match op.as_str() {
            "arrive" => {
                let json_text = data_str(&d, "aglet_json")?;
                let mut env = unpack(json_text, data_str(&d, "sha256")?)?;
                let seq = env.hops.len();
                {
                    let mut seen = self.seen.lock().unwrap();
                    let last = seen.entry(env.id.clone()).or_insert(0);
                    if seq <= *last {
                        bail!("hop {seq} of {} already received", env.id);
                    }
                    *last = seq;
                }
                if let Some(h) = env.hops.last_mut() {
                    h.bytes = json_text.len();
                }
                let retracted = env.hops.last().is_some_and(|h| h.reason == "retracted");
                let id = env.id.clone();
                let host = self.clone();
                self.insert(&env, "arriving");
                if retracted {
                    // A retracted agent is held here until someone activates it.
                    tokio::spawn(async move {
                        host.report(&env, "arrived", json!({"retracted": true}))
                            .await;
                        host.deactivate(env, None).await;
                    });
                } else {
                    tokio::spawn(async move {
                        host.report(&env, "arrived", json!({})).await;
                        host.admit(env);
                    });
                }
                Ok(reply(format!("accepted {id}"), json!({"accepted": id})))
            }
            "report" => {
                let ev: Event = serde_json::from_str(data_str(&d, "event")?)?;
                self.apply(ev);
                Ok(reply("ok", json!({"ok": true})))
            }
            "launch" => {
                let stops: Vec<String> = d
                    .get("stops")
                    .and_then(Value::as_array)
                    .map(|a| {
                        a.iter()
                            .filter_map(|s| s.as_str().map(String::from))
                            .collect()
                    })
                    .unwrap_or_default();
                let agent = match d.get("kind").and_then(Value::as_str).unwrap_or("course") {
                    "course" => self.course(data_str(&d, "request")?),
                    "tourist" => self.tourist(stops, data_secs(&d, "linger_secs").unwrap_or(0)),
                    "errand" => {
                        let task = d.get("task").cloned().unwrap_or_default();
                        self.errand(stops, serde_json::from_value(task).context("bad task")?)
                    }
                    "monitor" => {
                        let spec = d.get("spec").cloned().unwrap_or_default();
                        let spec: Spec = serde_json::from_value(spec).context("bad spec")?;
                        let at = d.get("at").and_then(Value::as_str);
                        Aglet::Monitor(Monitor::new(
                            &self.cfg.base,
                            at.unwrap_or(&self.cfg.itinerary.library),
                            spec,
                            data_secs(&d, "checks"),
                        )?)
                    }
                    k => bail!("unknown agent kind '{k}'"),
                };
                let env = self.launch(agent).await;
                Ok(reply(format!("launched {}", env.id), json!({"id": env.id})))
            }
            "retract" | "deactivate" | "clone" | "message" | "update" => {
                let id = &self.resolve(data_str(&d, "id")?);
                let mut d = d.clone();
                d["id"] = json!(id);
                let (control, message) = match op.as_str() {
                    "retract" => {
                        // Back to the agent's home unless the caller names a
                        // host. The default must come from the agent: this
                        // request may have been forwarded here by its home.
                        let home = self.snapshot(id).map(|e| e.home);
                        let to = d
                            .get("to")
                            .and_then(Value::as_str)
                            .map(String::from)
                            .or(home)
                            .unwrap_or_else(|| self.cfg.base.clone());
                        (Some(Control::Retract(to)), None)
                    }
                    "deactivate" => (Some(Control::Deactivate(data_secs(&d, "secs"))), None),
                    "clone" => (Some(Control::Clone), None),
                    "update" => {
                        let changes = d.get("changes").cloned().unwrap_or_default();
                        // Try it on a copy, so the caller hears of a bad change.
                        if let Some(mut env) = self.snapshot(id) {
                            env.agent.update(&changes)?;
                        }
                        (Some(Control::Update(changes)), None)
                    }
                    _ => (None, Some(data_str(&d, "text")?.to_string())),
                };
                match self.is_resident(id).as_deref() {
                    Some("deactivated") if op == "retract" => {
                        // Stored here: send it straight to the requester.
                        let env = Self::take_stored(&self.stored_path(id))?;
                        self.remove(id);
                        let Some(Control::Retract(to)) = control else {
                            unreachable!()
                        };
                        self.dispatch(env, &to, "retracted").await;
                        Ok(reply(
                            format!("retracted {id}"),
                            json!({"queued": true, "host": self.cfg.name}),
                        ))
                    }
                    Some("deactivated") => bail!(
                        "agent {id} is deactivated at {}; activate it first",
                        self.cfg.name
                    ),
                    Some(_) => {
                        self.queue(id, control, message);
                        Ok(reply(
                            format!("{op} queued for {id} at {}", self.cfg.name),
                            json!({"queued": true, "host": self.cfg.name}),
                        ))
                    }
                    None => self.forward(id, &d).await,
                }
            }
            "activate" => {
                let id = &self.resolve(data_str(&d, "id")?);
                let mut d = d.clone();
                d["id"] = json!(id);
                if self.stored_path(id).exists() {
                    self.activate(id).await?;
                    Ok(reply(
                        format!("activated {id} at {}", self.cfg.name),
                        json!({"host": self.cfg.name}),
                    ))
                } else {
                    self.forward(id, &d).await
                }
            }
            "list" => Ok(reply("agents", self.listing())),
            "where" => {
                let id = &self.resolve(data_str(&d, "id")?);
                let loc = self.registry.lock().unwrap().get(id).cloned();
                Ok(reply(id.to_string(), json!(loc)))
            }
            "snapshot" => {
                let id = &self.resolve(data_str(&d, "id")?);
                let mut d = d.clone();
                d["id"] = json!(id);
                match self.snapshot(id) {
                    Some(env) => Ok(reply(
                        id.to_string(),
                        json!({"envelope": serde_json::to_string(&env)?}),
                    )),
                    None => self.forward(id, &d).await,
                }
            }
            "" => bail!("no op: send a data part with an 'op' field"),
            other => bail!("unknown op '{other}'"),
        }
    }

    pub fn snapshot(&self, id: &str) -> Option<Envelope> {
        self.residents
            .lock()
            .unwrap()
            .get(id)
            .map(|r| r.snapshot.clone())
    }

    pub fn location(&self, id: &str) -> Option<Location> {
        self.registry.lock().unwrap().get(id).cloned()
    }

    pub fn listing(&self) -> Value {
        let residents: Vec<Value> = self
            .residents
            .lock()
            .unwrap()
            .iter()
            .map(|(id, r)| json!({"id": id, "kind": r.kind, "status": r.status, "status_line": r.status_line}))
            .collect();
        let registry: Vec<Location> = self.registry.lock().unwrap().values().cloned().collect();
        json!({"host": self.cfg.name, "url": self.cfg.base, "services": self.cfg.services,
               "residents": residents, "registry": registry})
    }
}

impl Services for Host {
    fn base_url(&self) -> &str {
        &self.cfg.base
    }

    fn host_name(&self) -> &str {
        &self.cfg.name
    }

    fn has(&self, service: &str) -> bool {
        self.cfg.services.iter().any(|s| s == service)
    }

    async fn search(&self, query: &str) -> Value {
        tracing::info!(query, "search_wikipedia");
        wiki::search_wikipedia(&self.http, query).await
    }

    async fn chat(&self, messages: &[Value], extra: Value) -> anyhow::Result<Turn> {
        self.gemma.chat(messages, extra).await
    }

    async fn judge(&self, message: &str) -> anyhow::Result<Option<Verdict>> {
        let turn = self
            .gemma
            .chat(
                &[gemma::system(JUDGE), gemma::user(message)],
                json!({"response_format": {"type": "json_schema", "json_schema": {
                    "name": "JudgeFeedback", "strict": true, "schema": verdict_schema()}}}),
            )
            .await?;
        Ok(parse_verdict(&turn.text))
    }

    async fn publish(&self, id: &str, course: &str) -> anyhow::Result<String> {
        let path = self.cfg.store.join("published").join(format!("{id}.md"));
        std::fs::write(&path, course)?;
        Ok(format!("{}:{}", self.cfg.name, path.display()))
    }

    async fn weather(&self, city: &str) -> anyhow::Result<Value> {
        crate::weather::current(&self.http, city).await
    }

    fn specs(&self) -> anyhow::Result<Value> {
        crate::specs::collect(self.started.elapsed())
    }

    async fn exec(&self, command: &str) -> anyhow::Result<Value> {
        tracing::info!(command, "exec");
        crate::exec::run(&self.cfg.allow, command).await
    }

    async fn observe(
        &self,
        subject: Subject,
        attrib: &str,
        needle: Option<&str>,
    ) -> anyhow::Result<Reading> {
        match subject {
            Subject::File => crate::observe::file(&self.cfg.allow_file, attrib, needle),
            Subject::Process if self.has("specs") => crate::observe::process(attrib),
            Subject::Process => bail!("{} does not offer 'specs'", self.cfg.name),
            Subject::Snmp => {
                crate::observe::snmp(&self.cfg.allow_snmp, &self.cfg.snmp_community, attrib).await
            }
        }
    }
}
