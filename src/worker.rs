//! An agent with a long job that it carries from host to host: count the
//! primes below a limit, a chunk per step. Where it is when a chunk is done
//! does not matter, but every chunk must be counted once, so a wrong total
//! would show work lost or repeated in a move. It can be moved (evacuated,
//! retracted), and with `roam` it moves itself to a host with more room.

use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

use crate::aglet::{Action, Services, go};

/// Below the envelope's hop limit, so that it can still get home.
const MAX_MOVES: usize = 40;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Roam {
    /// To the lowest load average per CPU.
    Load,
    /// To the most available memory.
    Memory,
}

/// What a host says about itself.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct HostStatus {
    pub name: String,
    pub url: String,
    pub provider: String,
    pub load1: f64,
    pub cpus: f64,
    pub mem_available_kb: f64,
    pub services: Vec<String>,
    pub draining: bool,
}

/// A run of chunks done at one host.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Share {
    pub host: String,
    pub provider: String,
    pub from: u64,
    /// Exclusive.
    pub to: u64,
    pub primes: u64,
    pub ms: u64,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Worker {
    pub home: String,
    pub limit: u64,
    pub chunk: u64,
    pub next: u64,
    pub primes: u64,
    pub shares: Vec<Share>,
    pub roam: Option<Roam>,
    /// Seconds between looks at the other hosts.
    pub look_every: u64,
    pub looked_at_ms: i64,
    /// Where it has decided to go.
    pub target: Option<String>,
    pub moves: usize,
    pub stopped: bool,
}

fn is_prime(n: u64) -> bool {
    if n < 4 {
        return n > 1;
    }
    if n.is_multiple_of(2) {
        return false;
    }
    let mut d = 3;
    while d * d <= n {
        if n.is_multiple_of(d) {
            return false;
        }
        d += 2;
    }
    true
}

/// The host clearly better than `here`, if there is one. `here` counts this
/// agent's own load, which it would take along, so one busy CPU is taken off.
fn better(by: Roam, here: &str, all: &[HostStatus]) -> Option<String> {
    let me = all.iter().find(|h| h.url == here)?;
    let others = all
        .iter()
        .filter(|h| h.url != here && !h.draining && h.services.iter().any(|s| s == "compute"));
    match by {
        Roam::Load => {
            let per_cpu = |h: &HostStatus, own: f64| (h.load1 - own).max(0.0) / h.cpus.max(1.0);
            let best = others.min_by(|a, b| per_cpu(a, 0.0).total_cmp(&per_cpu(b, 0.0)))?;
            (per_cpu(me, 1.0) - per_cpu(best, 0.0) > 0.25).then(|| best.url.clone())
        }
        Roam::Memory => {
            let best = others.max_by(|a, b| a.mem_available_kb.total_cmp(&b.mem_available_kb))?;
            (best.mem_available_kb > 1.5 * me.mem_available_kb).then(|| best.url.clone())
        }
    }
}

impl Worker {
    pub fn new(home: &str, at: Option<&str>, limit: u64, chunk: u64, roam: Option<Roam>) -> Self {
        Self {
            home: home.to_string(),
            limit,
            chunk: chunk.max(1),
            next: 0,
            primes: 0,
            shares: Vec::new(),
            roam,
            look_every: 30,
            looked_at_ms: chrono::Utc::now().timestamp_millis(),
            target: at.map(|u| u.trim_end_matches('/').to_string()),
            moves: 0,
            stopped: false,
        }
    }

    /// The message `stop` sends it home with what it has.
    pub async fn step<S: Services>(
        &mut self,
        mail: &mut Vec<String>,
        s: &S,
    ) -> anyhow::Result<Action> {
        if mail
            .drain(..)
            .any(|m| m.trim().eq_ignore_ascii_case("stop"))
        {
            self.stopped = true;
        }
        if self.stopped || self.next >= self.limit {
            return Ok(if s.base_url() == self.home {
                Action::Finish
            } else {
                go(&self.home, "return home")
            });
        }
        let now = chrono::Utc::now().timestamp_millis();
        if let Some(by) = self.roam
            && self.target.is_none()
            && self.moves < MAX_MOVES
            && now - self.looked_at_ms >= 1000 * self.look_every as i64
        {
            self.looked_at_ms = now;
            self.target = better(by, s.base_url(), &s.survey().await);
            self.moves += usize::from(self.target.is_some());
        }
        if self.target.as_deref() == Some(s.base_url()) {
            self.target = None;
        }
        if let Some(t) = &self.target {
            return Ok(go(t, if self.moves == 0 { "work" } else { "more room" }));
        }
        anyhow::ensure!(
            s.has("compute"),
            "{} does not offer 'compute'",
            s.host_name()
        );
        let (from, to) = (self.next, (self.next + self.chunk).min(self.limit));
        let t0 = std::time::Instant::now();
        let primes =
            tokio::task::spawn_blocking(move || (from..to).filter(|n| is_prime(*n)).count() as u64)
                .await?;
        let ms = t0.elapsed().as_millis() as u64;
        self.next = to;
        self.primes += primes;
        match self.shares.last_mut() {
            Some(l) if l.host == s.host_name() => {
                l.to = to;
                l.primes += primes;
                l.ms += ms;
            }
            _ => self.shares.push(Share {
                host: s.host_name().to_string(),
                provider: s.cloud().provider,
                from,
                to,
                primes,
                ms,
            }),
        }
        Ok(Action::Continue)
    }

    /// `to` did not take it: carry on here, unless it has nowhere else to be.
    pub fn undeliverable(&mut self, to: &str) -> bool {
        // Before its first move it is at a host that may not offer `compute`.
        if self.moves > 0 && self.target.as_deref() == Some(to) {
            self.target = None;
            return true;
        }
        false
    }

    /// Reported at every tenth of the job, so that home is not told each chunk.
    pub fn status_line(&self) -> String {
        let tenths = self.next * 10 / self.limit.max(1);
        format!("primes below {}: {}0% done", self.limit, tenths)
    }

    pub fn result(&self) -> Value {
        // Every number from 0 to `next` counted in exactly one share.
        let whole = self
            .shares
            .iter()
            .try_fold(0, |at, s| (s.from == at).then_some(s.to))
            == Some(self.next)
            && self.shares.iter().map(|s| s.primes).sum::<u64>() == self.primes;
        json!({
            "limit": self.limit, "counted_to": self.next, "primes": self.primes,
            "finished": self.next >= self.limit, "shares_add_up": whole, "shares": self.shares,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn host(url: &str, load1: f64, mem: f64) -> HostStatus {
        HostStatus {
            name: url.into(),
            url: url.into(),
            provider: "p".into(),
            load1,
            cpus: 2.0,
            mem_available_kb: mem,
            services: vec!["compute".into()],
            draining: false,
        }
    }

    #[test]
    fn counts_known_primes() {
        for (n, primes) in [(2, 0), (3, 1), (10, 4), (100, 25), (100_000, 9592)] {
            assert_eq!((0..n).filter(|n| is_prime(*n)).count(), primes, "{n}");
        }
    }

    #[test]
    fn moves_only_for_clearly_more_room() {
        let load = |here, there| {
            better(
                Roam::Load,
                "a",
                &[host("a", here, 1.0), host("b", there, 1.0)],
            )
        };
        assert_eq!(load(3.0, 0.0), Some("b".into()));
        // Its own work is not a reason to leave.
        assert_eq!(load(1.0, 0.0), None);
        assert_eq!(load(1.4, 0.0), None);
        let mem = |here, there| {
            better(
                Roam::Memory,
                "a",
                &[host("a", 0.0, here), host("b", 0.0, there)],
            )
        };
        assert_eq!(mem(100.0, 200.0), Some("b".into()));
        assert_eq!(mem(100.0, 140.0), None);
        let mut b = host("b", 0.0, 9.0);
        b.draining = true;
        assert_eq!(
            better(Roam::Memory, "a", &[host("a", 0.0, 1.0), b.clone()]),
            None
        );
        b.draining = false;
        b.services.clear();
        assert_eq!(better(Roam::Memory, "a", &[host("a", 0.0, 1.0), b]), None);
    }
}
