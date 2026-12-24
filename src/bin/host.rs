//! A mobile-agent host. Run several, each offering different services:
//!
//!     host --name home    --port 8000 --web
//!     host --name library --port 8001 --services wikipedia
//!     host --name review  --port 8002 --services judge
//!     host --name press   --port 8003 --services publish
//!
//! Besides A2A (`/jsonrpc`, `/rest`, `/.well-known/agent-card.json`) every host
//! serves `GET /aglets` (residents, and the registry of agents it launched) and
//! `GET /aglets/{id}` (the agent's serialised envelope while it is here, else
//! its registry entry). With `--web` it also serves the course frontend and
//! `POST /api/chat_stream`, which launches a course agent and streams its
//! journey as NDJSON.

use std::convert::Infallible;
use std::path::PathBuf;
use std::sync::Arc;

use axum::extract::{Path, State};
use axum::http::{StatusCode, header};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Json, Router, body::Body};
use clap::Parser;
use mobile_agent_loop::a2a_util::{self, AgentInfo};
use mobile_agent_loop::aglet::Itinerary;
use mobile_agent_loop::cloud::{self, Cloud};
use mobile_agent_loop::host::{Config, Event, Host};
use mobile_agent_loop::identity::Identity;
use serde::Deserialize;
use serde_json::{Value, json};
use tokio::sync::broadcast::error::RecvError;
use tower_http::services::ServeDir;

#[derive(Parser)]
struct Args {
    #[arg(long)]
    name: String,
    #[arg(long)]
    port: u16,
    #[arg(long, default_value = "127.0.0.1")]
    bind: String,
    /// Base URL other hosts use (default http://localhost:PORT).
    #[arg(long)]
    advertise: Option<String>,
    /// Comma-separated: wikipedia, judge, publish, weather, specs, compute.
    #[arg(long, value_delimiter = ',')]
    services: Vec<String>,
    /// An exact command line visiting agents may run here, e.g. "df -h"; repeat
    /// for more. Any adds the `exec` service. Hosts do not authenticate callers.
    #[arg(long)]
    allow: Vec<String>,
    /// A file visiting monitors may look at; repeat for more.
    #[arg(long)]
    allow_file: Vec<String>,
    /// An SNMP agent (HOST:PORT) visiting monitors may query; repeat for more.
    #[arg(long)]
    allow_snmp: Vec<String>,
    #[arg(
        long,
        env = "SNMP_COMMUNITY",
        default_value = "public",
        hide_env_values = true
    )]
    snmp_community: String,
    /// Secret key file (`aglet keygen`). With --peers: only listed peers are
    /// heard, and everything is signed. Needed to bind beyond this machine.
    #[arg(long, requires = "peers")]
    key: Option<PathBuf>,
    /// JSON list of {name, url, key}, this host and all others.
    #[arg(long, requires = "key")]
    peers: Option<PathBuf>,
    /// Without --peers: another host agents can survey; repeat for more.
    #[arg(long)]
    peer: Vec<String>,
    /// PROVIDER:REGION:MACHINE, instead of asking the cloud's metadata service.
    #[arg(long)]
    cloud: Option<String>,
    /// Default: store/NAME beside Cargo.toml.
    #[arg(long)]
    store: Option<PathBuf>,
    #[arg(long, env = "LIBRARY_URL", default_value = "http://localhost:8001")]
    library: String,
    #[arg(long, env = "REVIEW_URL", default_value = "http://localhost:8002")]
    review: String,
    #[arg(long, env = "PRESS_URL", default_value = "http://localhost:8003")]
    press: String,
    #[arg(long, env = "MAX_ROUNDS", default_value_t = 3)]
    max_rounds: usize,
    /// Serve the course frontend and /api/chat_stream.
    #[arg(long)]
    web: bool,
}

async fn list(State(host): State<Arc<Host>>) -> Json<Value> {
    Json(host.listing())
}

async fn one(State(host): State<Arc<Host>>, Path(id): Path<String>) -> Response {
    if let Some(env) = host.snapshot(&id) {
        return Json(json!(env)).into_response();
    }
    match host.location(&id) {
        Some(loc) => Json(json!(loc)).into_response(),
        None => (StatusCode::NOT_FOUND, "unknown agent").into_response(),
    }
}

#[derive(Deserialize)]
struct ChatRequest {
    message: String,
}

fn emoji(status: &str) -> &'static str {
    if status.contains("research") {
        "🔍"
    } else if status.contains("judge") {
        "⚖️"
    } else if status.contains("writing") {
        "✍️"
    } else {
        "🧳"
    }
}

/// One NDJSON line for an event of the launched agent, and whether it is the last.
fn line(ev: &Event) -> Option<(String, bool)> {
    let s = &ev.status_line;
    let progress =
        |text: String| Some((json!({"type": "progress", "text": text}).to_string(), false));
    let last = |v: Value| Some((v.to_string(), true));
    match ev.event.as_str() {
        "launched" => progress(format!("🧳 Agent launched at {}: {s}", ev.host)),
        "arrived" => progress(format!(
            "{} Agent arrived at {} (hop {}): {s}",
            emoji(s),
            ev.host,
            ev.hops
        )),
        "progress" => progress(format!("{} At {}: {s}", emoji(s), ev.host)),
        "dispatched" => progress(format!(
            "🧳 Leaving {} for {} ({} bytes)",
            ev.host,
            ev.detail["to"].as_str().unwrap_or("?"),
            ev.detail["bytes"]
        )),
        "deactivated" => progress(format!("💤 Deactivated at {}", ev.host)),
        "activated" => progress(format!("{} Activated at {}: {s}", emoji(s), ev.host)),
        "finished" => last(json!({
            "type": "result",
            "text": ev.detail["result"]["course"].as_str().unwrap_or("").trim(),
            "id": ev.id,
            "run": ev.detail,
        })),
        "error" | "dispatch_failed" => last(json!({
            "type": "result",
            "text": format!("Error at {}: {}", ev.host, ev.detail["error"].as_str().unwrap_or("")),
            "id": ev.id,
        })),
        _ => None,
    }
}

async fn chat_stream(State(host): State<Arc<Host>>, Json(req): Json<ChatRequest>) -> Response {
    let rx = host.subscribe();
    let env = host.launch(host.course(&req.message)).await;
    let lines = futures::stream::unfold((rx, env.id, false), |(mut rx, id, done)| async move {
        if done {
            return None;
        }
        loop {
            match rx.recv().await {
                Ok(ev) if ev.id == id => {
                    if let Some((l, end)) = line(&ev) {
                        return Some((Ok::<_, Infallible>(format!("{l}\n")), (rx, id, end)));
                    }
                }
                Ok(_) | Err(RecvError::Lagged(_)) => {}
                Err(RecvError::Closed) => return None,
            }
        }
    });
    Response::builder()
        .header(header::CONTENT_TYPE, "application/x-ndjson")
        .body(Body::from_stream(lines))
        .expect("static response parts")
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    mobile_agent_loop::init_tracing();
    let a = Args::parse();
    let base = a
        .advertise
        .unwrap_or_else(|| format!("http://localhost:{}", a.port))
        .trim_end_matches('/')
        .to_string();
    let identity = match (&a.key, &a.peers) {
        (Some(k), Some(p)) => Some(Identity::load(k, p)?),
        _ => None,
    };
    let local = a.bind == "localhost"
        || a.bind
            .parse()
            .is_ok_and(|ip: std::net::IpAddr| ip.is_loopback());
    anyhow::ensure!(
        local || identity.is_some(),
        "--bind {} is open to other machines: give --key and --peers",
        a.bind
    );
    anyhow::ensure!(
        !(a.web && identity.is_some()),
        "--web takes requests from anyone, so it cannot be used with --peers"
    );
    let secured = identity.is_some();
    let cloud = match &a.cloud {
        Some(c) => Cloud::declared(c),
        None => cloud::detect(cloud::METADATA).await,
    };
    tracing::info!(?cloud, secured, "starting");
    let mut services: Vec<String> = a.services.into_iter().filter(|s| !s.is_empty()).collect();
    services.retain(|s| s != "exec");
    if !a.allow.is_empty() {
        services.push("exec".into());
    }
    let store = a.store.unwrap_or_else(|| {
        PathBuf::from(env!("CARGO_MANIFEST_DIR"))
            .join("store")
            .join(&a.name)
    });
    let host = Host::start(Config {
        name: a.name.clone(),
        base: base.clone(),
        services: services.clone(),
        store,
        itinerary: Itinerary {
            home: base.clone(),
            library: a.library,
            review: a.review,
            press: a.press,
        },
        max_rounds: a.max_rounds,
        allow: a.allow,
        allow_file: a.allow_file,
        allow_snmp: a.allow_snmp,
        snmp_community: a.snmp_community,
        cloud,
        identity,
        peers: a.peer,
    })?;

    let mut routes = Router::new();
    if !secured {
        routes = routes
            .route("/aglets", get(list))
            .route("/aglets/{id}", get(one));
    }
    if a.web {
        routes = routes
            .route("/api/chat_stream", post(chat_stream))
            .fallback_service(
                ServeDir::new(concat!(env!("CARGO_MANIFEST_DIR"), "/frontend"))
                    .append_index_html_on_directories(true),
            );
    }
    let routes = routes.with_state(host.clone());

    let h = host.clone();
    let handler: a2a_util::Handler = Arc::new(move |req, _progress| Box::pin(h.clone().serve(req)));
    let offers = if services.is_empty() {
        "no services".to_string()
    } else {
        services.join(", ")
    };
    a2a_util::serve(
        AgentInfo {
            name: format!("aglet-host-{}", a.name),
            description: format!(
                "Mobile-agent host '{}' ({offers}). Receives serialised agents (op 'arrive') and runs them; \
                 retract, clone, deactivate, activate and message agents; tracks agents it launched.",
                a.name
            ),
            skill_id: "aglet-host".into(),
            skill_name: "Host mobile agents".into(),
            skill_description: "Send a data part {\"op\": ...}: arrive, launch, retract, deactivate, \
                                activate, clone, message, update, status, survey, drain, undrain, list, where, snapshot, report."
                .into(),
        },
        &format!("{}:{}", a.bind, a.port),
        &base,
        handler,
        routes,
    )
    .await
}
