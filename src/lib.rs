//! Mobile agents in the manner of IBM's Java Aglets, in Rust over A2A.
//!
//! Hosts (`host`) are A2A agents that run visiting agents and offer them local
//! services. An agent ([`aglet::Aglet`]) is a serialisable state machine: at a
//! step boundary its host can dispatch it to another host, retract it home,
//! clone it, or deactivate it to disk. The course agent researches, is judged
//! and writes its course by travelling to the hosts that offer each service;
//! every model call goes to Gemma 4 on llama.cpp.

pub mod a2a_util;
pub mod aglet;
pub mod cloud;
pub mod envelope;
pub mod errand;
pub mod exec;
pub mod gemma;
pub mod host;
pub mod identity;
pub mod monitor;
pub mod observe;
pub mod pipeline;
pub mod specs;
pub mod store;
pub mod weather;
pub mod wiki;
pub mod worker;

/// Env var with a default; an empty value counts as unset.
pub fn env_or(key: &str, default: &str) -> String {
    std::env::var(key)
        .ok()
        .filter(|v| !v.is_empty())
        .unwrap_or_else(|| default.to_string())
}

/// Logging to stderr, `RUST_LOG` filter, `info` by default.
pub fn init_tracing() {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env().unwrap_or_else(|_| "info".into()),
        )
        .init();
}
