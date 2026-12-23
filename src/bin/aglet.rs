//! Command line for the mobile-agent hosts. Every command is one A2A message
//! to a host (the home host by default), which forwards it to wherever the
//! agent is. Ids may be given as a unique prefix.
//!
//!     aglet launch "Create a short course about the Erie Canal."
//!     aglet tour http://localhost:8001 http://localhost:8002 --linger 10
//!     aglet list | where ID | snapshot ID | wait ID
//!     aglet retract ID | clone ID | deactivate ID [--secs N] | activate ID [--host URL]
//!     aglet message ID "text"          (a course agent reads "stop" as: build from what you have)

use std::time::{Duration, Instant};

use anyhow::bail;
use clap::{Parser, Subcommand};
use mobile_agent_loop::a2a_util::Remote;
use serde_json::{Value, json};

#[derive(Parser)]
struct Args {
    /// Host to send the command to.
    #[arg(
        long,
        env = "AGLET_HOME",
        default_value = "http://localhost:8000",
        global = true
    )]
    home: String,
    #[command(subcommand)]
    cmd: Cmd,
}

#[derive(Subcommand)]
enum Cmd {
    /// Launch a course agent.
    Launch {
        request: String,
    },
    /// Launch a tourist: visits each URL in order, then returns home.
    Tour {
        stops: Vec<String>,
        #[arg(long, default_value_t = 0)]
        linger: u64,
    },
    List,
    Where {
        id: String,
    },
    /// The agent's serialised envelope, from the host it is on.
    Snapshot {
        id: String,
    },
    /// Bring the agent back to the home host and hold it there.
    Retract {
        id: String,
    },
    Clone {
        id: String,
    },
    Deactivate {
        id: String,
        #[arg(long)]
        secs: Option<u64>,
    },
    Activate {
        id: String,
        /// Host the agent is stored at (default: the home host, which forwards).
        #[arg(long)]
        host: Option<String>,
    },
    Message {
        id: String,
        text: String,
    },
    /// Wait until the agent finishes; print its registry entry.
    Wait {
        id: String,
        #[arg(long, default_value_t = 900)]
        timeout: u64,
    },
}

async fn op(url: &str, data: Value) -> anyhow::Result<Value> {
    let remote = Remote::connect(url).await?;
    let opname = data["op"].as_str().unwrap_or("").to_string();
    let r = remote.ask_data(&opname, Some(data)).await?;
    Ok(r.data.unwrap_or(json!({"text": r.text})))
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let a = Args::parse();
    let home = a.home.trim_end_matches('/').to_string();
    let out =
        match a.cmd {
            Cmd::Launch { request } => {
                op(
                    &home,
                    json!({"op": "launch", "kind": "course", "request": request}),
                )
                .await?
            }
            Cmd::Tour { stops, linger } => op(
                &home,
                json!({"op": "launch", "kind": "tourist", "stops": stops, "linger_secs": linger}),
            )
            .await?,
            Cmd::List => op(&home, json!({"op": "list"})).await?,
            Cmd::Where { id } => op(&home, json!({"op": "where", "id": id})).await?,
            Cmd::Snapshot { id } => {
                let v = op(&home, json!({"op": "snapshot", "id": id})).await?;
                match v["envelope"].as_str() {
                    Some(s) => serde_json::from_str(s)?,
                    None => v,
                }
            }
            Cmd::Retract { id } => op(&home, json!({"op": "retract", "id": id})).await?,
            Cmd::Clone { id } => op(&home, json!({"op": "clone", "id": id})).await?,
            Cmd::Deactivate { id, secs } => {
                let mut d = json!({"op": "deactivate", "id": id});
                if let Some(s) = secs {
                    d["secs"] = json!(s);
                }
                op(&home, d).await?
            }
            Cmd::Activate { id, host } => {
                op(
                    host.as_deref().unwrap_or(&home),
                    json!({"op": "activate", "id": id}),
                )
                .await?
            }
            Cmd::Message { id, text } => {
                op(&home, json!({"op": "message", "id": id, "text": text})).await?
            }
            Cmd::Wait { id, timeout } => {
                let until = Instant::now() + Duration::from_secs(timeout);
                loop {
                    let v = op(&home, json!({"op": "where", "id": id})).await?;
                    if v["last_event"] == "finished" {
                        break v;
                    }
                    if Instant::now() > until {
                        bail!("timed out; last seen: {v}");
                    }
                    tokio::time::sleep(Duration::from_millis(500)).await;
                }
            }
        };
    println!("{}", serde_json::to_string_pretty(&out)?);
    Ok(())
}
