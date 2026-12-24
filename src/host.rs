//! A host: what Aglets calls an `AgletContext`. It runs the agents resident
//! on it, offers them its services, moves them between hosts over A2A, and
//! for the agents it launched, keeps the registry of where each one is.
//!
//! A host is an A2A agent. Every operation is one message whose data part
//! names it: `{"op": "arrive" | "retract" | "deactivate" | "activate" |
//! "clone" | "message" | "update" | "abandon" | "status" | "drain" | "undrain" | "launch" | "list" | "where" | "snapshot" | "report"}`.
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
use std::sync::{Arc, Mutex, Weak};
use std::time::{Duration, Instant};

use anyhow::{Context, bail};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use tokio::sync::{broadcast, mpsc};

use crate::a2a_util::{Refused, Remote, Reply};
use crate::aglet::{Action, Aglet, CourseAglet, Itinerary, Services, Tourist};
use crate::cloud::Cloud;
use crate::envelope::{Envelope, Hop, Packed, now, unpack};
use crate::errand::{Errand, Task};
use crate::gemma::{self, Gemma, Turn};
use crate::identity::{self, Identity};
use crate::monitor::{Monitor, Reading, Spec, Subject};
use crate::pipeline::{Verdict, parse_verdict, verdict_schema};
use crate::store::{Arrival, Moving, Record, Store};
use crate::wiki;
use crate::worker::{HostStatus, Roam, Worker};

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
    pub cloud: Cloud,
    /// Who may talk to this host. `None`: anyone, so only for one machine.
    pub identity: Option<Identity>,
    /// Other hosts an agent can survey, when there is no identity to name them.
    pub peers: Vec<String>,
}

#[derive(Debug, Clone, PartialEq)]
enum Control {
    Retract(String),
    Deactivate(Option<u64>),
    Clone,
    /// Fields to change in the agent.
    Update(Value),
    /// This host is closing: go on at that one.
    Evacuate(String),
    /// Stop trying to finish a move whose outcome is unknown, and hold the
    /// agent here. If the other host did accept it, there are now two.
    Abandon,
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
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Handoff {
    pub from: String,
    pub to: String,
    pub reason: String,
    pub bytes: usize,
    pub ms: f64,
}

/// What the home host knows about an agent it launched.
#[derive(Debug, Clone, Serialize, Deserialize)]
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
    me: Weak<Self>,
    pub cfg: Config,
    started: Instant,
    gemma: Gemma,
    http: reqwest::Client,
    residents: Mutex<HashMap<String, Resident>>,
    registry: Mutex<HashMap<String, Location>>,
    store: Store,
    /// Set while this host is being emptied: where its agents go.
    draining: Mutex<Option<String>>,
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

/// How long to wait for a connection and for an answer.
const CONNECT: Duration = Duration::from_secs(5);
const ANSWER: Duration = Duration::from_secs(15);

async fn timeout<T>(
    limit: Duration,
    f: impl Future<Output = anyhow::Result<T>>,
) -> anyhow::Result<T> {
    tokio::time::timeout(limit, f)
        .await
        .unwrap_or_else(|_| bail!("no answer in {limit:?}"))
}

/// An agent sent for one of these stays at the destination until activated.
const HELD: [&str; 2] = ["retracted", "evacuated (held)"];

impl Host {
    /// Create the host, load agents deactivated on an earlier run, and start
    /// the task that runs arriving agents.
    pub fn start(cfg: Config) -> anyhow::Result<Arc<Self>> {
        std::fs::create_dir_all(cfg.store.join("published"))?;
        let (store, held, running) = Store::open(&cfg.store)?;
        let registry = match std::fs::read(cfg.store.join("registry")) {
            Ok(b) => serde_json::from_slice(&b).unwrap_or_else(|e| {
                tracing::warn!("registry unreadable, starting empty: {e}");
                HashMap::new()
            }),
            Err(_) => HashMap::new(),
        };
        let (spawn_tx, mut spawn_rx) = mpsc::unbounded_channel::<Envelope>();
        let host = Arc::new_cyclic(|me| Self {
            me: me.clone(),
            cfg,
            started: Instant::now(),
            gemma: Gemma::from_env(),
            http: reqwest::Client::new(),
            residents: Mutex::new(HashMap::new()),
            registry: Mutex::new(registry),
            store,
            draining: Mutex::new(None),
            events: broadcast::channel(1024).0,
            spawn_tx,
            remotes: tokio::sync::Mutex::new(HashMap::new()),
        });
        for env in held {
            tracing::info!(id = env.short_id(), "deactivated agent found in store");
            host.insert(&env, "deactivated");
        }
        for (env, record) in running {
            tracing::info!(id = env.short_id(), moving = ?record.moving, "resuming agent");
            host.insert(&env, "running");
            let h = host.clone();
            tokio::spawn(async move {
                h.report(&env, "resumed", json!({"after": "host restart"}))
                    .await;
                match record.moving.clone() {
                    Some(m) => {
                        if let Some(env) = h.deliver(env, record, m, true).await {
                            h.run(env).await;
                        }
                    }
                    None => h.run(env).await,
                }
            });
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

    /// A connection to `url`, reused unless `fresh`.
    async fn remote(&self, url: &str, fresh: bool) -> anyhow::Result<Arc<Remote>> {
        if !fresh && let Some(r) = self.remotes.lock().await.get(url) {
            return Ok(r.clone());
        }
        let r = Arc::new(timeout(CONNECT, Remote::connect(url)).await?);
        self.remotes.lock().await.insert(url.to_string(), r.clone());
        Ok(r)
    }

    /// Send an operation to another host.
    async fn ask(&self, url: &str, data: Value) -> anyhow::Result<Reply> {
        let remote = self.remote(url, false).await?;
        let asked = identity::ask(&remote, self.cfg.identity.as_ref(), url, data);
        timeout(ANSWER, asked).await
    }

    fn is_draining(&self) -> bool {
        self.draining.lock().unwrap().is_some()
    }

    fn insert(&self, env: &Envelope, status: &str) {
        let mut residents = self.residents.lock().unwrap();
        // One that gets in as the host starts draining leaves with the rest.
        let drain = self.draining.lock().unwrap().clone();
        let controls = drain
            .filter(|_| status != "deactivated")
            .map(Control::Evacuate);
        residents.insert(
            env.id.clone(),
            Resident {
                kind: env.agent.kind().into(),
                status: status.into(),
                status_line: env.agent.status_line(),
                controls: controls.into_iter().collect(),
                inbox: Vec::new(),
                snapshot: env.clone(),
            },
        );
    }

    /// Take a new agent in and start running it.
    fn admit(&self, env: Envelope) {
        self.insert(&env, "running");
        self.checkpoint(&env);
        let _ = self.spawn_tx.send(env);
    }

    /// Record a running agent, so that a crash goes back no further than here.
    fn checkpoint(&self, env: &Envelope) {
        let saved = env
            .pack()
            .and_then(|p| self.store.run(&env.id, &Record::new(p)));
        if let Err(e) = saved {
            tracing::error!(id = env.short_id(), "could not save agent: {e:#}");
        }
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
        if let Err(e) = self.ask(&env.home, data).await {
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
            let saved = serde_json::to_vec(&*reg)
                .map_err(anyhow::Error::from)
                .and_then(|b| crate::store::replace(&self.cfg.store.join("registry"), &b));
            if let Err(e) = saved {
                tracing::error!("could not save the registry: {e:#}");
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

    fn has_controls(&self, id: &str) -> bool {
        let residents = self.residents.lock().unwrap();
        residents.get(id).is_some_and(|r| !r.controls.is_empty())
    }

    /// Whether the operator gave up on the move in progress.
    fn abandoned(&self, id: &str) -> bool {
        self.residents
            .lock()
            .unwrap()
            .get(id)
            .is_some_and(|r| r.controls.iter().any(|c| matches!(c, Control::Abandon)))
    }

    fn remove(&self, id: &str) {
        self.residents.lock().unwrap().remove(id);
    }

    /// The agent's life at this host: step until it leaves, finishes or is
    /// deactivated. Control requests are served between steps.
    async fn run(self: Arc<Self>, mut env: Envelope) {
        let mut last_status = env.agent.status_line();
        let mut last_saved = String::new();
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
                        self.dispatch(env, &to, HELD[0]).await;
                        return;
                    }
                    Control::Evacuate(to) => {
                        env.agent.relocate(&self.cfg.base, &to);
                        self.dispatch(env, &to, "evacuated").await;
                        return;
                    }
                    Control::Abandon => {}
                    Control::Deactivate(secs) => {
                        self.deactivate(env, secs).await;
                        return;
                    }
                }
            }
            // Once per change, before the step: a step cut short by a crash is
            // done again.
            if let Ok(p) = env.pack()
                && p.sha256 != last_saved
            {
                last_saved = p.sha256;
                self.checkpoint(&env);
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
                    // An order that came in during the step goes first; the
                    // agent will ask to leave again.
                    if self.has_controls(&id) {
                        continue;
                    }
                    match self.dispatch(env, &to, &reason).await {
                        Some(back) => env = back,
                        None => return,
                    }
                }
                Ok(Action::Finish) => {
                    let detail = json!({"result": env.agent.result(), "hops": env.hops});
                    self.report(&env, "finished", detail).await;
                    self.store.forget(&id);
                    self.remove(&id);
                    return;
                }
            }
        }
    }

    /// Serialise the agent and hand it to `to`. Returns it if `to` did not
    /// take it and it can go on here.
    async fn dispatch(&self, mut env: Envelope, to: &str, reason: &str) -> Option<Envelope> {
        // From here on nothing more is queued for it; its mail goes along.
        if let Some(r) = self.residents.lock().unwrap().get_mut(&env.id) {
            r.status = "moving".into();
            env.mailbox.append(&mut r.inbox);
            r.controls.clear();
        }
        env.hops.push(Hop {
            seq: env.hops.len() + 1,
            from: self.cfg.base.clone(),
            to: to.to_string(),
            reason: reason.to_string(),
            departed_at: now(),
            bytes: 0,
        });
        let moving = Moving {
            to: to.to_string(),
            reason: reason.to_string(),
        };
        let saved = env.pack().and_then(|p| {
            let mut r = Record::new(p);
            r.moving = Some(moving.clone());
            self.store.run(&env.id, &r)?;
            Ok(r)
        });
        match saved {
            Ok(r) => self.deliver(env, r, moving, false).await,
            Err(e) => self.not_taken(env, to, &format!("{e:#}")).await,
        }
    }

    /// Send a recorded move until the outcome is known. The bytes never change,
    /// so the destination can tell a repeat from a second agent. `maybe_sent`:
    /// it may already have been delivered.
    async fn deliver(
        &self,
        env: Envelope,
        record: Record,
        moving: Moving,
        mut maybe_sent: bool,
    ) -> Option<Envelope> {
        let Moving { to, reason } = &moving;
        let t0 = Instant::now();
        let mut pause = Duration::from_millis(250);
        let mut told = false;
        loop {
            let outcome = async {
                // A connection first: if there is none, nothing was sent.
                let remote = self.remote(to, true).await?;
                maybe_sent = true;
                let data =
                    json!({"op": "arrive", "aglet_json": record.json, "sha256": record.sha256});
                let asked = identity::ask(&remote, self.cfg.identity.as_ref(), to, data);
                let ack = timeout(ANSWER, asked).await?;
                let accepted = ack.data.as_ref().and_then(|d| d["accepted"].as_str());
                if accepted != Some(env.id.as_str()) {
                    bail!("unclear answer: {}", ack.text);
                }
                anyhow::Ok(())
            }
            .await;
            let e = match outcome {
                Ok(()) => {
                    self.store.forget(&env.id);
                    self.remove(&env.id);
                    let ms = t0.elapsed().as_secs_f64() * 1000.0;
                    let detail = json!({"to": to, "reason": reason, "handoff_ms": ms,
                                        "bytes": record.json.len()});
                    self.report(&env, "dispatched", detail).await;
                    return None;
                }
                Err(e) => e,
            };
            if e.is::<Refused>() || !maybe_sent {
                return self.not_taken(env, to, &format!("{e:#}")).await;
            }
            if self.abandoned(&env.id) {
                return self.not_taken(env, to, "abandoned by the operator").await;
            }
            if !told {
                told = true;
                self.report(
                    &env,
                    "in_doubt",
                    json!({"to": to, "error": format!("{e:#}")}),
                )
                .await;
            }
            tokio::time::sleep(pause).await;
            pause = (pause * 2).min(Duration::from_secs(30));
        }
    }

    /// The destination did not take the agent, so it is still here.
    async fn not_taken(&self, mut env: Envelope, to: &str, why: &str) -> Option<Envelope> {
        env.hops.pop();
        self.report(&env, "dispatch_failed", json!({"to": to, "error": why}))
            .await;
        if env.agent.undeliverable(to, why) {
            self.checkpoint(&env);
            self.set_status(&env, "running");
            return Some(env);
        }
        self.deactivate(env, None).await;
        None
    }

    /// Write the agent to disk and stop running it. With `secs`, it is
    /// activated again after that long; otherwise it waits for `activate`.
    async fn deactivate(&self, env: Envelope, secs: Option<u64>) {
        let written = env
            .pack()
            .and_then(|p| self.store.hold(&env.id, &Record::new(p)));
        if let Err(e) = written {
            tracing::error!(id = env.short_id(), "could not store agent: {e:#}");
        }
        self.insert(&env, "deactivated");
        self.report(&env, "deactivated", json!({"wake_after_secs": secs}))
            .await;
        if let Some(secs) = secs {
            let me = self.me.clone();
            tokio::spawn(async move {
                tokio::time::sleep(Duration::from_secs(secs)).await;
                if let Some(host) = me.upgrade() {
                    let _ = host.activate(&env.id).await;
                }
            });
        }
    }

    /// Take a deactivated agent out of its rest; only one caller gets it.
    fn wake(&self, id: &str, status: &str) -> anyhow::Result<Envelope> {
        let mut residents = self.residents.lock().unwrap();
        let r = residents
            .get_mut(id)
            .filter(|r| r.status == "deactivated")
            .with_context(|| format!("no deactivated agent {id} here"))?;
        let env = self.store.read_held(id)?;
        r.status = status.into();
        Ok(env)
    }

    /// Load a deactivated agent from disk and run it again.
    async fn activate(&self, id: &str) -> anyhow::Result<Envelope> {
        if self.is_draining() {
            bail!("{} is draining", self.cfg.name);
        }
        let env = self.wake(id, "running")?;
        self.report(&env, "activated", json!({})).await;
        self.admit(env.clone());
        Ok(env)
    }

    /// Stop taking agents and send every one here to `to`. They leave at their
    /// next step; those deactivated here will be deactivated there.
    async fn drain(self: Arc<Self>, to: &str) -> anyhow::Result<usize> {
        if to == self.cfg.base {
            bail!("cannot drain a host to itself");
        }
        let there: HostStatus = self.ask(to, json!({"op": "status"})).await.and_then(|r| {
            let status = r.data.unwrap_or_default();
            serde_json::from_value(status).context("unclear status")
        })?;
        if there.draining {
            bail!("{} is draining too", there.name);
        }
        *self.draining.lock().unwrap() = Some(to.to_string());
        let mut resting = Vec::new();
        let count = {
            let mut residents = self.residents.lock().unwrap();
            for (id, r) in residents.iter_mut() {
                match r.status.as_str() {
                    "deactivated" => resting.push(id.clone()),
                    "moving" => {}
                    _ => r.controls.push(Control::Evacuate(to.to_string())),
                }
            }
            residents.len()
        };
        for id in resting {
            let (host, to) = (self.clone(), to.to_string());
            tokio::spawn(async move {
                if let Ok(mut env) = host.wake(&id, "moving") {
                    env.agent.relocate(&host.cfg.base, &to);
                    host.dispatch(env, &to, HELD[1]).await;
                }
            });
        }
        tracing::info!(count, to, "draining");
        Ok(count)
    }

    pub fn status(&self) -> HostStatus {
        let specs = crate::specs::collect(self.started.elapsed()).unwrap_or_default();
        let n = |k| crate::specs::number(&specs, k);
        HostStatus {
            name: self.cfg.name.clone(),
            url: self.cfg.base.clone(),
            provider: self.cfg.cloud.provider.clone(),
            load1: n("load1"),
            cpus: n("cpus"),
            mem_available_kb: n("memAvailableKB"),
            services: self.cfg.services.clone(),
            draining: self.is_draining(),
        }
    }

    /// The other hosts this one knows of.
    fn peers(&self) -> Vec<String> {
        let mut urls = match &self.cfg.identity {
            Some(i) => i.hosts(),
            None => self.cfg.peers.clone(),
        };
        urls.retain(|u| u != &self.cfg.base);
        urls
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

    /// With no stops given, a cloud errand visits every known host, a weather errand goes to the library host and any
    /// other visits library, review and press.
    pub fn errand(&self, mut stops: Vec<String>, task: Task) -> Aglet {
        if stops.is_empty() && task == Task::Cloud {
            stops = self.peers();
        }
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
        self.ask(&url, d).await
    }

    /// One A2A request. With an identity it must be signed by a peer and
    /// meant for this host, and the answer is signed too.
    pub async fn serve(self: Arc<Self>, req: Reply) -> anyhow::Result<Reply> {
        if self.cfg.identity.is_none() {
            return self.handle(req).await;
        }
        let host = self.clone();
        let id = host.cfg.identity.as_ref().context("no identity")?;
        let signed = req.data.unwrap_or_default();
        let (peer, data, nonce) = id
            .open(&self.cfg.base, &signed)
            .inspect_err(|e| tracing::warn!("request refused: {e:#}"))?;
        tracing::debug!(peer, op = %data["op"], "request");
        let done = self
            .handle(Reply {
                text: String::new(),
                data: Some(data),
            })
            .await;
        Ok(reply("signed", id.seal_reply(&nonce, &done)))
    }

    /// One host operation, from the data part of an A2A message.
    async fn handle(self: Arc<Self>, req: Reply) -> anyhow::Result<Reply> {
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
                let sent = Packed {
                    json: json_text.to_string(),
                    sha256: data_str(&d, "sha256")?.to_string(),
                };
                if let Some(h) = env.hops.last_mut() {
                    h.bytes = json_text.len();
                }
                let held = env
                    .hops
                    .last()
                    .is_some_and(|h| HELD.contains(&h.reason.as_str()));
                let id = env.id.clone();
                let draining = self.is_draining();
                let refuse = draining.then(|| format!("{} is draining", self.cfg.name));
                match self.store.arrive(&env, sent, held, refuse.as_deref())? {
                    Arrival::New => {}
                    Arrival::Again => {
                        return Ok(reply(
                            format!("accepted {id} before"),
                            json!({"accepted": id}),
                        ));
                    }
                }
                let host = self.clone();
                self.insert(&env, "arriving");
                if held {
                    // A retracted agent is held here until someone activates it.
                    tokio::spawn(async move {
                        host.report(&env, "arrived", json!({"held": true})).await;
                        host.deactivate(env, None).await;
                    });
                } else {
                    tokio::spawn(async move {
                        host.report(&env, "arrived", json!({})).await;
                        // Already stored, and orders may be waiting for it.
                        let _ = host.spawn_tx.send(env);
                    });
                }
                Ok(reply(format!("accepted {id}"), json!({"accepted": id})))
            }
            "report" => {
                let ev: Event = serde_json::from_str(data_str(&d, "event")?)?;
                self.apply(ev);
                Ok(reply("ok", json!({"ok": true})))
            }
            "status" => Ok(reply(self.cfg.name.clone(), json!(self.status()))),
            "survey" => Ok(reply("hosts", json!({"hosts": self.survey().await}))),
            "drain" => {
                let to = data_str(&d, "to")?.trim_end_matches('/').to_string();
                let count = self.clone().drain(&to).await?;
                Ok(reply(
                    format!("draining {} to {to}", self.cfg.name),
                    json!({"host": self.cfg.name, "agents": count}),
                ))
            }
            "undrain" => {
                *self.draining.lock().unwrap() = None;
                Ok(reply("open", json!({"host": self.cfg.name})))
            }
            "launch" => {
                if self.is_draining() {
                    bail!("{} is draining", self.cfg.name);
                }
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
                    "worker" => {
                        let limit = data_secs(&d, "limit").context("no limit")?;
                        if !(1..=1_000_000_000).contains(&limit) {
                            bail!("limit must be 1 to 1000000000");
                        }
                        let roam: Option<Roam> =
                            serde_json::from_value(d.get("roam").cloned().unwrap_or_default())
                                .context("roam must be load or memory")?;
                        let at = d.get("at").and_then(Value::as_str);
                        let chunk = data_secs(&d, "chunk").unwrap_or(100_000);
                        Aglet::Worker(Worker::new(&self.cfg.base, at, limit, chunk, roam))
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
            "retract" | "deactivate" | "clone" | "message" | "update" | "abandon" => {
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
                    "abandon" => (Some(Control::Abandon), None),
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
                        let env = self.wake(id, "moving")?;
                        let Some(Control::Retract(to)) = control else {
                            unreachable!()
                        };
                        self.dispatch(env, &to, HELD[0]).await;
                        Ok(reply(
                            format!("retracted {id}"),
                            json!({"queued": true, "host": self.cfg.name}),
                        ))
                    }
                    Some("deactivated") => bail!(
                        "agent {id} is deactivated at {}; activate it first",
                        self.cfg.name
                    ),
                    Some("moving") if op != "abandon" => {
                        bail!("agent {id} is leaving {}; try again", self.cfg.name)
                    }
                    Some(s) if s != "moving" && op == "abandon" => {
                        bail!("agent {id} is not in the middle of a move")
                    }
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
                if self.store.is_held(id) {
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

    fn cloud(&self) -> Cloud {
        self.cfg.cloud.clone()
    }

    async fn survey(&self) -> Vec<HostStatus> {
        let urls = self.peers();
        let asked = urls.iter().map(|u| async move {
            let r = tokio::time::timeout(CONNECT, self.ask(u, json!({"op": "status"})));
            serde_json::from_value(r.await.ok()?.ok()?.data?).ok()
        });
        let mut all = vec![self.status()];
        all.extend(futures::future::join_all(asked).await.into_iter().flatten());
        all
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
