//! Agents on a host's disk, so that a crash loses none and a move leaves one.
//!
//! - `ID.json`: deactivated; it stays until someone activates it.
//! - `running/ID.json`: running here, as of its last step. If `moving` is set
//!   it has been sent to that host and the answer is not known.
//! - `receipts`: a line per arrival accepted. A sender that lost the answer
//!   sends the same bytes again and is told they were accepted.

use std::collections::HashMap;
use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::Mutex;

use anyhow::{Context, bail};
use serde::{Deserialize, Serialize};

use crate::envelope::{Envelope, Packed, unpack};

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Moving {
    pub to: String,
    pub reason: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Record {
    pub json: String,
    pub sha256: String,
    #[serde(default)]
    pub moving: Option<Moving>,
    /// Set on arrival, until the receipt is written: the hop and its digest.
    #[serde(default)]
    pub receipt: Option<(usize, String)>,
}

impl Record {
    pub fn new(p: Packed) -> Self {
        Self {
            json: p.json,
            sha256: p.sha256,
            moving: None,
            receipt: None,
        }
    }

    pub fn envelope(&self) -> anyhow::Result<Envelope> {
        unpack(&self.json, &self.sha256)
    }
}

pub enum Arrival {
    New,
    /// These bytes were accepted before.
    Again,
}

pub struct Store {
    dir: PathBuf,
    /// Accepted arrivals: agent id to hop number to digest.
    receipts: Mutex<HashMap<String, HashMap<usize, String>>>,
}

/// Replace a file so that a crash leaves the old content or the new.
pub fn replace(path: &Path, bytes: &[u8]) -> anyhow::Result<()> {
    let tmp = path.with_extension("tmp");
    let mut f = std::fs::File::create(&tmp)?;
    f.write_all(bytes)?;
    f.sync_all()?;
    std::fs::rename(&tmp, path)?;
    if let Some(d) = path.parent() {
        std::fs::File::open(d)?.sync_all()?;
    }
    Ok(())
}

fn remove(path: &Path) {
    if let Err(e) = std::fs::remove_file(path)
        && e.kind() != std::io::ErrorKind::NotFound
    {
        tracing::error!("removing {}: {e}", path.display());
    }
}

fn read(path: &Path) -> anyhow::Result<Record> {
    serde_json::from_slice(&std::fs::read(path)?).with_context(|| path.display().to_string())
}

fn records(dir: &Path) -> anyhow::Result<Vec<(Envelope, Record)>> {
    let mut out = Vec::new();
    for entry in std::fs::read_dir(dir)? {
        let path = entry?.path();
        if path.extension().is_some_and(|e| e == "json") {
            match read(&path).and_then(|r| Ok((r.envelope()?, r))) {
                Ok(r) => out.push(r),
                Err(e) => tracing::warn!("{}: {e:#}", path.display()),
            }
        }
    }
    Ok(out)
}

impl Store {
    /// Open the store: deactivated agents, then those that were running.
    #[allow(clippy::type_complexity)]
    pub fn open(dir: &Path) -> anyhow::Result<(Self, Vec<Envelope>, Vec<(Envelope, Record)>)> {
        std::fs::create_dir_all(dir.join("running"))?;
        let mut receipts: HashMap<String, HashMap<usize, String>> = HashMap::new();
        for line in std::fs::read_to_string(dir.join("receipts"))
            .unwrap_or_default()
            .lines()
        {
            let mut w = line.split(' ');
            // A line cut short by a crash has no digest of full length.
            if let (Some(id), Some(Ok(seq)), Some(sha)) =
                (w.next(), w.next().map(str::parse), w.next())
                && sha.len() == 64
            {
                receipts
                    .entry(id.into())
                    .or_default()
                    .insert(seq, sha.into());
            }
        }
        let store = Self {
            dir: dir.to_path_buf(),
            receipts: Mutex::new(receipts),
        };
        let mut held = records(dir)?;
        let mut running = records(&dir.join("running"))?;
        for (env, r) in held.iter().chain(&running) {
            if let Some((seq, sha)) = &r.receipt {
                store.write_receipt(&mut store.receipts.lock().unwrap(), &env.id, *seq, sha)?;
            }
        }
        // A crash while it changed between running and held left both files.
        // If it was being sent, only the running one says so.
        running.retain(|(env, r)| {
            let both = held.iter().any(|(h, _)| h.id == env.id);
            if both && r.moving.is_none() {
                remove(&store.running(&env.id));
            }
            !both || r.moving.is_some()
        });
        held.retain(|(env, _)| {
            let moving = running.iter().any(|(r, _)| r.id == env.id);
            if moving {
                remove(&store.held(&env.id));
            }
            !moving
        });
        Ok((store, held.into_iter().map(|(e, _)| e).collect(), running))
    }

    fn held(&self, id: &str) -> PathBuf {
        self.dir.join(format!("{id}.json"))
    }

    fn running(&self, id: &str) -> PathBuf {
        self.dir.join("running").join(format!("{id}.json"))
    }

    pub fn is_held(&self, id: &str) -> bool {
        uuid::Uuid::parse_str(id).is_ok() && self.held(id).exists()
    }

    pub fn read_held(&self, id: &str) -> anyhow::Result<Envelope> {
        read(&self.held(id))?.envelope()
    }

    /// It is held here, and no longer running.
    pub fn hold(&self, id: &str, r: &Record) -> anyhow::Result<()> {
        replace(&self.held(id), &serde_json::to_vec(r)?)?;
        remove(&self.running(id));
        Ok(())
    }

    /// It is running (or moving), and no longer held.
    pub fn run(&self, id: &str, r: &Record) -> anyhow::Result<()> {
        replace(&self.running(id), &serde_json::to_vec(r)?)?;
        remove(&self.held(id));
        Ok(())
    }

    /// It is gone: finished, or accepted by another host.
    pub fn forget(&self, id: &str) {
        remove(&self.running(id));
        remove(&self.held(id));
    }

    fn write_receipt(
        &self,
        all: &mut HashMap<String, HashMap<usize, String>>,
        id: &str,
        seq: usize,
        sha: &str,
    ) -> anyhow::Result<()> {
        if all.get(id).is_some_and(|m| m.contains_key(&seq)) {
            return Ok(());
        }
        let mut f = std::fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(self.dir.join("receipts"))?;
        // The leading newline ends a line that a crash cut short.
        write!(f, "\n{id} {seq} {sha}")?;
        f.sync_all()?;
        all.entry(id.into()).or_default().insert(seq, sha.into());
        Ok(())
    }

    /// Accept an arriving agent: on disk, with a receipt, before the sender is
    /// told. `refuse` gives a reason not to take new ones.
    pub fn arrive(
        &self,
        env: &Envelope,
        sent: Packed,
        hold: bool,
        refuse: Option<&str>,
    ) -> anyhow::Result<Arrival> {
        anyhow::ensure!(uuid::Uuid::parse_str(&env.id).is_ok(), "bad agent id");
        let mut all = self.receipts.lock().unwrap();
        let seq = env.hops.len();
        let known = all.get(&env.id);
        if known.and_then(|m| m.get(&seq)) == Some(&sent.sha256) {
            return Ok(Arrival::Again);
        }
        if known.is_some_and(|m| m.keys().any(|s| *s >= seq)) {
            bail!("hop {seq} of {} already received", env.id);
        }
        if let Some(why) = refuse {
            bail!("{why}");
        }
        let mut r = Record::new(env.pack()?);
        r.receipt = Some((seq, sent.sha256.clone()));
        if hold {
            self.hold(&env.id, &r)?;
        } else {
            self.run(&env.id, &r)?;
        }
        self.write_receipt(&mut all, &env.id, seq, &sent.sha256)?;
        Ok(Arrival::New)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::aglet::{Aglet, Tourist};
    use crate::envelope::Hop;

    struct Dir(PathBuf);
    impl Drop for Dir {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.0);
        }
    }

    fn dir() -> Dir {
        Dir(std::env::temp_dir().join(format!("store-{}", uuid::Uuid::new_v4())))
    }

    fn traveller(hops: usize) -> Envelope {
        let mut e = Envelope::new("h", Aglet::Tourist(Tourist::new("h", vec![], 0)));
        for seq in 1..=hops {
            e.hops.push(Hop {
                seq,
                from: "a".into(),
                to: "b".into(),
                reason: String::new(),
                departed_at: String::new(),
                bytes: 0,
            });
        }
        e
    }

    #[test]
    fn the_same_arrival_twice_is_one_agent_even_after_a_restart() {
        let d = dir();
        let e = traveller(1);
        let p = e.pack().unwrap();
        let (s, ..) = Store::open(&d.0).unwrap();
        assert!(matches!(
            s.arrive(&e, p.clone(), false, None).unwrap(),
            Arrival::New
        ));
        assert!(matches!(
            s.arrive(&e, p.clone(), false, Some("full")).unwrap(),
            Arrival::Again
        ));
        // It moves on; the first sender still asks.
        s.forget(&e.id);
        let (s, held, running) = Store::open(&d.0).unwrap();
        assert!(held.is_empty() && running.is_empty());
        assert!(matches!(
            s.arrive(&e, p, false, None).unwrap(),
            Arrival::Again
        ));
        // Other bytes for the same hop are another copy.
        let mut other = e.clone();
        other.mailbox.push("x".into());
        assert!(
            s.arrive(&other, other.pack().unwrap(), false, None)
                .is_err()
        );
        assert!(
            s.arrive(&traveller(1), e.pack().unwrap(), false, Some("full"))
                .is_err()
        );
    }

    #[test]
    fn crash_before_the_receipt_is_written() {
        let d = dir();
        let e = traveller(2);
        let p = e.pack().unwrap();
        let (s, ..) = Store::open(&d.0).unwrap();
        s.arrive(&e, p.clone(), false, None).unwrap();
        std::fs::write(d.0.join("receipts"), format!("{} 2 abc", e.id)).unwrap();
        let (s, _, running) = Store::open(&d.0).unwrap();
        assert_eq!(running.len(), 1);
        assert!(matches!(
            s.arrive(&e, p, false, None).unwrap(),
            Arrival::Again
        ));
    }

    #[test]
    fn crash_between_two_files_leaves_one_agent() {
        for moving in [false, true] {
            let d = dir();
            let e = traveller(0);
            let mut r = Record::new(e.pack().unwrap());
            let (s, ..) = Store::open(&d.0).unwrap();
            s.hold(&e.id, &r).unwrap();
            r.moving = moving.then(|| Moving {
                to: "b".into(),
                reason: "r".into(),
            });
            replace(&s.running(&e.id), &serde_json::to_vec(&r).unwrap()).unwrap();
            for _ in 0..2 {
                let (_, held, running) = Store::open(&d.0).unwrap();
                assert_eq!(
                    (held.len(), running.len()),
                    if moving { (0, 1) } else { (1, 0) }
                );
            }
        }
    }
}
