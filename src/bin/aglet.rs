//! Command line for the mobile-agent hosts. Every command is one A2A message
//! to a host (the home host by default), which forwards it to wherever the
//! agent is. Ids may be given as a unique prefix.
//!
//!     aglet launch "Create a short course about the Erie Canal."
//!     aglet tour http://localhost:8001 http://localhost:8002 --linger 10
//!     aglet hello [--name X] [URL...]   aglet weather CITY   aglet specs [URL...]
//!     aglet exec "df -h" [URL...]       (only command lines the host allows)
//!     aglet monitor file.string /var/log/app.log "[error]" --poll 300 [--at URL] [--exec "uptime"]
//!     aglet update ID --parm1 "[warning]" --poll 600     aglet alerts ID [--follow]
//!     aglet cloud | hosts              which cloud each host is in; its load and memory
//!     aglet count 20000000 --at URL [--roam load|memory]     a long job that can be moved
//!     aglet drain URL --to URL | undrain URL     empty a host; its agents go on elsewhere
//!     aglet keygen NAME FILE [--url URL]         a key, and its entry for the peers file
//!     aglet list | where ID | snapshot ID | wait ID
//!     aglet retract ID | clone ID | deactivate ID [--secs N] | activate ID [--host URL]
//!     aglet message ID "text"          (a course agent reads "stop" as: build from what you have)

use std::path::PathBuf;
use std::sync::OnceLock;
use std::time::{Duration, Instant};

use anyhow::bail;
use clap::{Parser, Subcommand};
use mobile_agent_loop::a2a_util::Remote;
use mobile_agent_loop::errand::Task;
use mobile_agent_loop::identity::{self, Identity, Peer};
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
    /// Secret key and peers file, for hosts that ask for signed requests.
    #[arg(long, env = "AGLET_KEY", global = true, requires = "peers")]
    key: Option<PathBuf>,
    #[arg(long, env = "AGLET_PEERS", global = true)]
    peers: Option<PathBuf>,
    /// hello, weather, specs, cloud, exec: print the registry entry as JSON.
    #[arg(long, global = true)]
    json: bool,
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
    /// Greet from each host (default: library, review, press).
    Hello {
        stops: Vec<String>,
        #[arg(long, default_value = "World")]
        name: String,
    },
    /// Fetch a city's current weather from the library host.
    Weather {
        city: String,
        /// Host that offers `weather`.
        #[arg(long)]
        at: Option<String>,
    },
    /// Collect each host's system specs, under their SNMP object names.
    Specs {
        stops: Vec<String>,
    },
    /// Run a command line on each host that allows it.
    Exec {
        command: String,
        stops: Vec<String>,
    },
    /// Post an agent at a host to check something every --poll seconds and
    /// alert home. CHECK is SUBJECT.PATTERN: file, process or snmp, with exist,
    /// absent, maxmin (MIN MAX), rate (PERCENT) or string (TEXT).
    Monitor {
        check: String,
        /// A path, a process name, or HOST:PORT/OID.
        attrib: String,
        #[arg(allow_hyphen_values = true)]
        parm1: Option<String>,
        #[arg(allow_hyphen_values = true)]
        parm2: Option<String>,
        /// Host to watch from (default: the library host).
        #[arg(long)]
        at: Option<String>,
        #[arg(long, default_value_t = 300)]
        poll: u64,
        /// Come home after this many checks (default: when sent "stop").
        #[arg(long)]
        checks: Option<u64>,
        /// Also run this command line, which the host must allow.
        #[arg(long)]
        exec: Option<String>,
    },
    /// Change a running monitor; fields not named stay as they are.
    Update {
        id: String,
        #[arg(long)]
        check: Option<String>,
        #[arg(long)]
        attrib: Option<String>,
        #[arg(long, allow_hyphen_values = true)]
        parm1: Option<String>,
        #[arg(long, allow_hyphen_values = true)]
        parm2: Option<String>,
        #[arg(long)]
        poll: Option<u64>,
        /// Command line to run on an alert; "" for none.
        #[arg(long)]
        exec: Option<String>,
    },
    /// Print a monitor's alerts.
    Alerts {
        id: String,
        /// Keep printing new ones until the agent finishes.
        #[arg(long)]
        follow: bool,
    },
    /// Visit every known host: its cloud, region and machine, and each hop's time.
    Cloud {
        stops: Vec<String>,
    },
    /// Ask each host for its load and memory, without sending an agent.
    Hosts,
    /// Count the primes below LIMIT with an agent that can be moved mid-job.
    Count {
        limit: u64,
        /// Host to start at (default: here).
        #[arg(long)]
        at: Option<String>,
        /// Numbers per step.
        #[arg(long, default_value_t = 100_000)]
        chunk: u64,
        /// Move to a host with clearly more room: load or memory.
        #[arg(long)]
        roam: Option<String>,
    },
    /// Empty a host: its agents move to another and carry on. Waits for it.
    Drain {
        host: String,
        #[arg(long)]
        to: String,
    },
    /// Let a drained host take agents again.
    Undrain {
        host: String,
    },
    /// Give up on a move whose outcome is unknown and hold the agent where it
    /// was. Only if the destination is gone for good: otherwise there may be two.
    Abandon {
        id: String,
    },
    /// Make a secret key file; print the public entry for the peers file.
    Keygen {
        name: String,
        file: PathBuf,
        /// Base URL, for a host.
        #[arg(long)]
        url: Option<String>,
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

static IDENTITY: OnceLock<Identity> = OnceLock::new();

async fn op(url: &str, data: Value) -> anyhow::Result<Value> {
    let url = url.trim_end_matches('/');
    let remote = Remote::connect(url).await?;
    let r = identity::ask(&remote, IDENTITY.get(), url, data).await?;
    Ok(r.data.unwrap_or(json!({"text": r.text})))
}

/// Poll the home registry until the agent finishes. With `held_is_error`, an
/// agent that was put to disk on the way (a host was unreachable) ends the wait.
async fn wait(home: &str, id: &str, secs: u64, held_is_error: bool) -> anyhow::Result<Value> {
    let until = Instant::now() + Duration::from_secs(secs);
    loop {
        let v = op(home, json!({"op": "where", "id": id})).await?;
        if v["last_event"] == "finished" {
            return Ok(v);
        }
        if held_is_error && v["last_event"] == "deactivated" {
            bail!(
                "agent {id} is held at {}; that host's log says why",
                v["host"]
            );
        }
        if Instant::now() > until {
            bail!("timed out; last seen: {v}");
        }
        tokio::time::sleep(Duration::from_millis(if held_is_error { 50 } else { 500 })).await;
    }
}

/// A JSON value as plain text; strings without their quotes.
fn plain(v: &Value) -> String {
    match v {
        Value::String(s) => s.clone(),
        Value::Number(n) => n.as_f64().unwrap_or_default().to_string(),
        Value::Null => "-".into(),
        v => v.to_string(),
    }
}

fn show(task: &Task, v: &Value) {
    match task {
        Task::Hello { .. } => println!("{}", plain(v)),
        Task::Weather { .. } => println!(
            "{}, {}: {}, {} °C, humidity {}%, wind {} km/h ({} local)",
            plain(&v["place"]),
            plain(&v["country"]),
            plain(&v["sky"]),
            plain(&v["temperature_c"]),
            plain(&v["humidity_pct"]),
            plain(&v["wind_kmh"]),
            plain(&v["local_time"]),
        ),
        Task::Specs => {
            for b in v.as_array().into_iter().flatten() {
                println!(
                    "  {:<22} {:<18} {}",
                    plain(&b["oid"]),
                    plain(&b["name"]),
                    plain(&b["value"])
                );
            }
        }
        Task::Cloud => {
            let c = &v["cloud"];
            println!(
                "{} {} {} ({})  {} cpus, load {}, {:.1} of {:.1} GiB free",
                plain(&c["provider"]),
                plain(&c["region"]),
                plain(&c["machine"]),
                plain(&c["source"]),
                plain(&v["cpus"]),
                plain(&v["load1"]),
                v["mem_available_kb"].as_f64().unwrap_or(0.0) / 1048576.0,
                v["mem_total_kb"].as_f64().unwrap_or(0.0) / 1048576.0,
            );
        }
        Task::Exec { .. } => {
            print!("{}{}", plain(&v["stdout"]), plain(&v["stderr"]));
            if v["exit"].as_f64() != Some(0.0) {
                println!("(exit {})", plain(&v["exit"]));
            }
        }
    }
}

async fn drain(host: &str, to: &str) -> anyhow::Result<()> {
    let t0 = Instant::now();
    let r = op(host, json!({"op": "drain", "to": to})).await?;
    println!(
        "draining {}: {} agents",
        plain(&r["host"]),
        plain(&r["agents"])
    );
    let mut left = Vec::new();
    while t0.elapsed() < Duration::from_secs(120) {
        let v = op(host, json!({"op": "list"})).await?;
        left = v["residents"].as_array().cloned().unwrap_or_default();
        if left.is_empty() {
            println!("empty after {:.1} s", t0.elapsed().as_secs_f64());
            return Ok(());
        }
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
    bail!("still there: {}", json!(left))
}

async fn alerts(home: &str, id: &str, follow: bool) -> anyhow::Result<()> {
    let mut seen = String::new();
    loop {
        let v = op(home, json!({"op": "where", "id": id})).await?;
        if v["id"].is_null() {
            bail!("no agent {id} in the registry");
        }
        for a in v["alerts"].as_array().into_iter().flatten() {
            // RFC 3339 in UTC sorts as text.
            let at = plain(&a["at"]);
            if at <= seen {
                continue;
            }
            println!(
                "{at} {} {} {}",
                plain(&a["host"]),
                plain(&a["kind"]),
                plain(&a["message"])
            );
            match a["action"]["error"].as_str() {
                Some(e) => println!("  action failed: {e}"),
                None if a["action"].is_object() => {
                    show(&Task::Exec { command: "".into() }, &a["action"]);
                }
                None => {}
            }
            seen = at;
        }
        if !follow || v["last_event"] == "finished" {
            return Ok(());
        }
        tokio::time::sleep(Duration::from_secs(1)).await;
    }
}

/// Launch an errand, wait for it to come home and print what it brought.
/// Fails if any stop did.
async fn errand(home: &str, stops: Vec<String>, task: Task, raw: bool) -> anyhow::Result<()> {
    let launched = op(
        home,
        json!({"op": "launch", "kind": "errand", "stops": stops, "task": task}),
    )
    .await?;
    let id = plain(&launched["id"]);
    let done = wait(home, &id, 120, true).await?;
    let result = &done["result"]["result"];
    let outcomes = result["outcomes"].as_array().cloned().unwrap_or_default();
    if raw {
        println!("{}", serde_json::to_string_pretty(&done)?);
    } else {
        for o in &outcomes {
            if matches!(task, Task::Specs | Task::Cloud | Task::Exec { .. }) {
                println!("== {} ({})", plain(&o["host"]), plain(&o["url"]));
            }
            match o["error"].as_str() {
                Some(e) => println!("error: {e}"),
                None => show(&task, &o["value"]),
            }
        }
        if let Some(s) = result.get("summary") {
            println!(
                "== {} hosts read, on machines {}",
                plain(&s["hosts_read"]),
                plain(&s["machines"])
            );
            for k in ["highest_load1", "lowest_mem_available_kb"] {
                println!(
                    "  {k}: {} at {}",
                    plain(&s[k]["value"]),
                    plain(&s[k]["host"])
                );
            }
        }
    }
    if task == Task::Cloud && !raw {
        for h in done["handoffs"].as_array().into_iter().flatten() {
            println!(
                "{} -> {}: {} bytes in {:.0} ms",
                plain(&h["from"]),
                plain(&h["to"]),
                plain(&h["bytes"]),
                h["ms"].as_f64().unwrap_or(0.0)
            );
        }
    }
    let failed = outcomes.iter().filter(|o| o["error"].is_string()).count();
    if failed > 0 {
        bail!("{failed} of {} stops failed", outcomes.len());
    }
    Ok(())
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let a = Args::parse();
    let home = a.home.trim_end_matches('/').to_string();
    if let (Some(k), Some(p)) = (&a.key, &a.peers) {
        let _ = IDENTITY.set(Identity::load(k, p)?);
    }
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
            Cmd::Hello { stops, name } => {
                return errand(&home, stops, Task::Hello { name }, a.json).await;
            }
            Cmd::Weather { city, at } => {
                let stops = at.into_iter().collect();
                return errand(&home, stops, Task::Weather { city }, a.json).await;
            }
            Cmd::Specs { stops } => return errand(&home, stops, Task::Specs, a.json).await,
            Cmd::Exec { command, stops } => {
                return errand(&home, stops, Task::Exec { command }, a.json).await;
            }
            Cmd::Monitor {
                check,
                attrib,
                parm1,
                parm2,
                at,
                poll,
                checks,
                exec,
            } => {
                let mut d = json!({"op": "launch", "kind": "monitor", "spec": {
                    "command": check, "attrib": attrib, "poll": poll.to_string(),
                    "parm1": parm1.unwrap_or_default(), "parm2": parm2.unwrap_or_default(),
                    "action": exec.unwrap_or_default()}});
                if let Some(at) = at {
                    d["at"] = json!(at);
                }
                if let Some(n) = checks {
                    d["checks"] = json!(n);
                }
                op(&home, d).await?
            }
            Cmd::Update {
                id,
                check,
                attrib,
                parm1,
                parm2,
                poll,
                exec,
            } => {
                let changes: serde_json::Map<String, Value> = [
                    ("command", check),
                    ("attrib", attrib),
                    ("parm1", parm1),
                    ("parm2", parm2),
                    ("poll", poll.map(|p| p.to_string())),
                    ("action", exec),
                ]
                .into_iter()
                .filter_map(|(k, v)| Some((k.to_string(), json!(v?))))
                .collect();
                op(&home, json!({"op": "update", "id": id, "changes": changes})).await?
            }
            Cmd::Alerts { id, follow } => return alerts(&home, &id, follow).await,
            Cmd::Cloud { stops } => return errand(&home, stops, Task::Cloud, a.json).await,
            Cmd::Hosts => op(&home, json!({"op": "survey"})).await?,
            Cmd::Count {
                limit,
                at,
                chunk,
                roam,
            } => {
                op(
                    &home,
                    json!({"op": "launch", "kind": "worker", "limit": limit, "at": at,
                           "chunk": chunk, "roam": roam}),
                )
                .await?
            }
            Cmd::Drain { host, to } => return drain(&host, &to).await,
            Cmd::Undrain { host } => op(&host, json!({"op": "undrain"})).await?,
            Cmd::Abandon { id } => op(&home, json!({"op": "abandon", "id": id})).await?,
            Cmd::Keygen { name, file, url } => json!(Peer {
                name,
                url,
                key: identity::keygen(&file)?,
            }),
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
            Cmd::Wait { id, timeout } => wait(&home, &id, timeout, false).await?,
        };
    println!("{}", serde_json::to_string_pretty(&out)?);
    Ok(())
}
