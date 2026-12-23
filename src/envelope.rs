//! The travelling form of an agent: everything that moves from host to host.
//!
//! An [`Envelope`] is the agent's state plus the bookkeeping a mobile-agent
//! system needs: a stable id, the home host that tracks it, the trail of hops
//! it has made and a mailbox. It is serialised to JSON with serde and sent with
//! a SHA-256 digest; the receiving host rejects anything that does not match,
//! exceeds the size or hop limits, or has an unknown wire version.
//!
//! Code does not travel. Every host carries the same agent types (the
//! [`Aglet`] enum), so this is weak mobility: state and the point to resume
//! from move, behaviour is looked up by the `kind` tag on arrival.

use anyhow::{Context, bail, ensure};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use crate::aglet::Aglet;

pub const WIRE_VERSION: u32 = 1;
/// Largest serialised envelope a host accepts.
pub const MAX_BYTES: usize = 1 << 20;
/// Most hops an agent may make before hosts refuse it.
pub const MAX_HOPS: usize = 64;

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Envelope {
    pub version: u32,
    pub id: String,
    /// Set on a clone: the id it was copied from.
    pub parent: Option<String>,
    /// Base URL of the home host, which tracks where the agent is.
    pub home: String,
    pub created_at: String,
    pub hops: Vec<Hop>,
    /// Messages delivered while it travelled, read at its next step.
    pub mailbox: Vec<String>,
    pub agent: Aglet,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Hop {
    pub seq: usize,
    pub from: String,
    pub to: String,
    pub reason: String,
    pub departed_at: String,
    /// Size of the serialised envelope as the destination received it.
    pub bytes: usize,
}

/// An envelope ready to send: its JSON and the digest of that JSON.
#[derive(Debug, Clone)]
pub struct Packed {
    pub json: String,
    pub sha256: String,
}

pub fn now() -> String {
    chrono::Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Millis, true)
}

pub fn sha256_hex(bytes: &[u8]) -> String {
    Sha256::digest(bytes)
        .iter()
        .map(|b| format!("{b:02x}"))
        .collect()
}

impl Envelope {
    pub fn new(home: &str, agent: Aglet) -> Self {
        Self {
            version: WIRE_VERSION,
            id: uuid::Uuid::new_v4().to_string(),
            parent: None,
            home: home.to_string(),
            created_at: now(),
            hops: Vec::new(),
            mailbox: Vec::new(),
            agent,
        }
    }

    /// First eight characters of the id, for logs and the UI.
    pub fn short_id(&self) -> &str {
        &self.id[..self.id.len().min(8)]
    }

    /// A copy with a new id that remembers its parent. The trail so far is
    /// kept: the clone has been everywhere its parent has.
    pub fn clone_child(&self) -> Self {
        let mut c = self.clone();
        c.id = uuid::Uuid::new_v4().to_string();
        c.parent = Some(self.id.clone());
        c.mailbox.clear();
        c
    }

    pub fn pack(&self) -> anyhow::Result<Packed> {
        let json = serde_json::to_string(self)?;
        ensure!(
            json.len() <= MAX_BYTES,
            "envelope is {} bytes, limit {MAX_BYTES}",
            json.len()
        );
        let sha256 = sha256_hex(json.as_bytes());
        Ok(Packed { json, sha256 })
    }
}

/// Check and deserialise a received envelope.
pub fn unpack(json: &str, sha256: &str) -> anyhow::Result<Envelope> {
    ensure!(
        json.len() <= MAX_BYTES,
        "envelope is {} bytes, limit {MAX_BYTES}",
        json.len()
    );
    let got = sha256_hex(json.as_bytes());
    if got != sha256 {
        bail!("digest mismatch: sent {sha256}, received {got}");
    }
    let env: Envelope = serde_json::from_str(json).context("envelope does not deserialise")?;
    ensure!(
        env.version == WIRE_VERSION,
        "wire version {} (this host speaks {WIRE_VERSION})",
        env.version
    );
    ensure!(
        env.hops.len() <= MAX_HOPS,
        "{} hops, limit {MAX_HOPS}",
        env.hops.len()
    );
    Ok(env)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::aglet::{Aglet, Tourist};

    fn tourist() -> Envelope {
        Envelope::new(
            "http://home",
            Aglet::Tourist(Tourist::new("http://home", vec!["http://a".into()], 0)),
        )
    }

    #[test]
    fn round_trip_is_exact() {
        let e = tourist();
        let p = e.pack().unwrap();
        assert_eq!(unpack(&p.json, &p.sha256).unwrap(), e);
    }

    #[test]
    fn tampered_envelope_is_rejected() {
        let p = tourist().pack().unwrap();
        let bad = p.json.replace("http://a", "http://evil");
        assert!(unpack(&bad, &p.sha256).is_err());
    }

    #[test]
    fn unknown_version_is_rejected() {
        let mut e = tourist();
        e.version = 99;
        let p = e.pack().unwrap();
        assert!(unpack(&p.json, &p.sha256).is_err());
    }

    #[test]
    fn clone_gets_new_id_and_parent() {
        let e = tourist();
        let c = e.clone_child();
        assert_ne!(c.id, e.id);
        assert_eq!(c.parent.as_deref(), Some(e.id.as_str()));
        assert_eq!(c.agent, e.agent);
    }
}
