//! End-to-end check of the running hosts (`make run`): one course per topic
//! through the web app, scored by code. Hops, bytes and handoff times come
//! from the home host's registry; course structure is counted here.
//!
//!     smoke ["topic" ...]
//!     SMOKE_OUT=results/x.jsonl SMOKE_REPS=2 smoke     (also keeps each course)
//!
//! Exit 0 when every topic produced a course with an H1 and an H2, came home,
//! and the agent searched Wikipedia in every round.

use std::io::Write;
use std::time::Instant;

use futures::StreamExt;
use mobile_agent_loop::env_or;
use mobile_agent_loop::pipeline::course_stats;
use serde_json::{Value, json};

const DEFAULT_TOPICS: [&str; 3] = [
    "the history of the Erie Canal",
    "how vaccines train the immune system",
    "the basics of photosynthesis",
];

async fn run(http: &reqwest::Client, app: &str, topic: &str) -> anyhow::Result<Value> {
    let t0 = Instant::now();
    let resp = http
        .post(format!("{app}/api/chat_stream"))
        .json(&json!({"message": format!("Create a short course about {topic}.")}))
        .send()
        .await?
        .error_for_status()?;
    let mut body = resp.bytes_stream();
    let (mut buf, mut result) = (Vec::new(), Value::Null);
    while let Some(chunk) = body.next().await {
        buf.extend_from_slice(&chunk?);
        while let Some(i) = buf.iter().position(|&b| b == b'\n') {
            let line: Vec<u8> = buf.drain(..=i).collect();
            if let Ok(v) = serde_json::from_slice::<Value>(&line)
                && v["type"] == "result"
            {
                result = v;
            }
        }
    }
    let secs = (t0.elapsed().as_secs_f64() * 10.0).round() / 10.0;
    let id = result["id"].as_str().unwrap_or("").to_string();
    // The last handoff report can land just after the agent finishes at home.
    tokio::time::sleep(std::time::Duration::from_millis(500)).await;
    let loc: Value = http
        .get(format!("{app}/aglets/{id}"))
        .send()
        .await?
        .json()
        .await
        .unwrap_or(Value::Null);
    let r = &result["run"]["result"];
    let course = result["text"].as_str().unwrap_or("").to_string();
    let stats = course_stats(&course);
    let handoffs = loc["handoffs"].as_array().cloned().unwrap_or_default();
    let bytes: Vec<u64> = handoffs
        .iter()
        .filter_map(|h| h["bytes"].as_u64())
        .collect();
    let ms: Vec<f64> = handoffs.iter().filter_map(|h| h["ms"].as_f64()).collect();
    let route: Vec<String> = handoffs
        .iter()
        .map(|h| {
            h["to"]
                .as_str()
                .unwrap_or("")
                .replace("http://localhost:", ":")
        })
        .collect();
    Ok(json!({
        "topic": topic,
        "id": id,
        "seconds": secs,
        "came_home": result["run"]["result"].is_object(),
        "rounds": r["rounds"],
        "wiki_calls": r["wiki_calls"],
        "judge": r["verdicts"].as_array().and_then(|a| a.last()).and_then(|v| v["status"].as_str()).unwrap_or("not-json"),
        "builder_prompt_tokens": r["builder_prompt_tokens"],
        "hops": handoffs.len(),
        "route": route,
        "bytes_per_hop": bytes,
        "max_hop_bytes": bytes.iter().max(),
        "handoff_ms_total": (ms.iter().sum::<f64>() * 10.0).round() / 10.0,
        "handoff_ms_max": ms.iter().cloned().fold(0.0_f64, f64::max),
        "course_chars": stats.chars,
        "h1": stats.h1,
        "h2": stats.h2,
        "numbers": stats.numbers,
        "course": course,
    }))
}

fn ok(row: &Value) -> bool {
    let searched = row["wiki_calls"]
        .as_array()
        .is_some_and(|a| !a.is_empty() && a.iter().all(|n| n.as_u64() > Some(0)));
    row["came_home"] == true && row["h1"] == true && row["h2"].as_u64() > Some(0) && searched
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let topics: Vec<String> = if args.is_empty() {
        DEFAULT_TOPICS.iter().map(|s| s.to_string()).collect()
    } else {
        args
    };
    let app = env_or("APP_URL", "http://localhost:8000");
    let reps: usize = env_or("SMOKE_REPS", "1").parse()?;
    let out = std::env::var("SMOKE_OUT").ok();
    let http = reqwest::Client::new();
    let (mut total, mut good) = (0, 0);
    for _ in 0..reps {
        for t in &topics {
            let row = run(&http, &app, t).await?;
            total += 1;
            if ok(&row) {
                good += 1;
            }
            let mut brief = row.clone();
            brief.as_object_mut().map(|o| o.remove("course"));
            println!("{brief}");
            if let Some(path) = &out {
                let mut f = std::fs::OpenOptions::new()
                    .create(true)
                    .append(true)
                    .open(path)?;
                writeln!(f, "{row}")?;
            }
        }
    }
    println!(
        "{good} of {total} topics: course with H1 and H2, came home, searched Wikipedia every round"
    );
    std::process::exit(if good == total { 0 } else { 1 })
}
