//! Who may talk to a host. With a key and a peers file, every request and
//! every reply is signed (Ed25519) and only listed peers are heard. A request
//! names the host it is for, the time and a random nonce, so it cannot be
//! replayed or passed on to another host; a reply names the nonce it answers.
//!
//! This authenticates; it does not encrypt. Across machines, run the hosts
//! over TLS or a private network. A peer is fully trusted: it may send agents
//! and give any order the hosts accept.

use std::collections::HashMap;
use std::path::Path;
use std::sync::Mutex;

use anyhow::{Context, bail, ensure};
use ed25519_dalek::{Signature, Signer, SigningKey, VerifyingKey};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

use crate::a2a_util::{Refused, Remote, Reply};

/// How far a request's clock may be from ours, either way.
const WINDOW_MS: i64 = 60_000;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Peer {
    pub name: String,
    /// Base URL, for a host. An operator's command line has none.
    #[serde(default)]
    pub url: Option<String>,
    /// Public key, hex.
    pub key: String,
}

pub struct Identity {
    key: SigningKey,
    peers: Vec<(Peer, VerifyingKey)>,
    /// Requests from before this are refused: their nonces are forgotten.
    since: i64,
    nonces: Mutex<HashMap<String, i64>>,
}

fn hex(b: &[u8]) -> String {
    b.iter().map(|b| format!("{b:02x}")).collect()
}

fn unhex<const N: usize>(s: &str) -> anyhow::Result<[u8; N]> {
    let s = s.trim();
    ensure!(
        s.len() == 2 * N && s.is_ascii(),
        "expected {} hex digits",
        2 * N
    );
    let mut out = [0; N];
    for (i, b) in out.iter_mut().enumerate() {
        *b = u8::from_str_radix(&s[2 * i..2 * i + 2], 16)?;
    }
    Ok(out)
}

fn random<const N: usize>() -> anyhow::Result<[u8; N]> {
    let mut b = [0; N];
    getrandom::fill(&mut b).map_err(|e| anyhow::anyhow!("no randomness: {e}"))?;
    Ok(b)
}

fn now_ms() -> i64 {
    chrono::Utc::now().timestamp_millis()
}

/// Write a new secret key to `path`, readable by its owner only, and return
/// the public key. Never overwrites.
pub fn keygen(path: &Path) -> anyhow::Result<String> {
    use std::io::Write;
    use std::os::unix::fs::OpenOptionsExt;
    let secret = random::<32>()?;
    std::fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .open(path)
        .and_then(|mut f| writeln!(f, "{}", hex(&secret)))
        .with_context(|| format!("writing {}", path.display()))?;
    Ok(hex(SigningKey::from_bytes(&secret)
        .verifying_key()
        .as_bytes()))
}

impl Identity {
    pub fn load(key: &Path, peers: &Path) -> anyhow::Result<Self> {
        let secret = std::fs::read_to_string(key)
            .with_context(|| format!("reading key {}", key.display()))?;
        let list = std::fs::read(peers).with_context(|| format!("reading {}", peers.display()))?;
        Self::new(unhex(&secret)?, serde_json::from_slice(&list)?)
    }

    pub fn new(secret: [u8; 32], peers: Vec<Peer>) -> anyhow::Result<Self> {
        let peers = peers
            .into_iter()
            .map(|mut p| {
                let k = VerifyingKey::from_bytes(&unhex(&p.key)?)
                    .with_context(|| format!("key of peer {}", p.name))?;
                p.url = p.url.map(|u| u.trim_end_matches('/').to_string());
                Ok((p, k))
            })
            .collect::<anyhow::Result<_>>()?;
        Ok(Self {
            key: SigningKey::from_bytes(&secret),
            peers,
            since: now_ms(),
            nonces: Mutex::new(HashMap::new()),
        })
    }

    /// The peers that are hosts, by base URL.
    pub fn hosts(&self) -> Vec<String> {
        self.peers
            .iter()
            .filter_map(|(p, _)| p.url.clone())
            .collect()
    }

    fn sign(&self, purpose: &str, body: String) -> Value {
        let sig = self.key.sign(format!("{purpose}\n{body}").as_bytes());
        json!({
            "from": hex(self.key.verifying_key().as_bytes()),
            "body": body,
            "sig": hex(&sig.to_bytes()),
        })
    }

    fn verify(&self, purpose: &str, v: &Value) -> anyhow::Result<(&Peer, Value)> {
        let field = |k: &str| v[k].as_str().context("not a signed message");
        let (from, body, sig) = (field("from")?, field("body")?, field("sig")?);
        let (peer, key) = self
            .peers
            .iter()
            .find(|(p, _)| p.key == from)
            .context("signed by an unknown key")?;
        key.verify_strict(
            format!("{purpose}\n{body}").as_bytes(),
            &Signature::from_bytes(&unhex(sig)?),
        )
        .context("bad signature")?;
        Ok((peer, serde_json::from_str(body)?))
    }

    /// Sign a request to `to`. Returns it with the nonce its reply must name.
    pub fn seal(&self, to: &str, data: &Value) -> anyhow::Result<(Value, String)> {
        let nonce = hex(&random::<16>()?);
        let body = json!({"to": to, "ts": now_ms(), "nonce": nonce, "data": data});
        Ok((self.sign("aglet-request", body.to_string()), nonce))
    }

    /// Check a request to `me`. Returns the peer's name, the data and the nonce.
    pub fn open(&self, me: &str, v: &Value) -> anyhow::Result<(String, Value, String)> {
        let (peer, mut body) = self.verify("aglet-request", v)?;
        ensure!(body["to"] == me, "addressed to another host");
        let ts = body["ts"].as_i64().context("no time")?;
        let now = now_ms();
        ensure!(
            (now - ts).abs() <= WINDOW_MS,
            "sent {} ms from this host's clock",
            now - ts
        );
        ensure!(
            ts >= self.since,
            "sent before this host started; send again"
        );
        let nonce = body["nonce"].as_str().context("no nonce")?.to_string();
        let mut nonces = self.nonces.lock().unwrap();
        // Kept until the time check alone would refuse them.
        nonces.retain(|_, t| now - *t <= WINDOW_MS);
        ensure!(nonces.insert(nonce.clone(), ts).is_none(), "replayed");
        Ok((peer.name.clone(), body["data"].take(), nonce))
    }

    /// Sign the outcome of the request with this nonce.
    pub fn seal_reply(&self, nonce: &str, r: &anyhow::Result<Reply>) -> Value {
        let body = match r {
            Ok(r) => json!({"re": nonce, "text": r.text, "data": r.data}),
            Err(e) => json!({"re": nonce, "error": format!("{e:#}")}),
        };
        self.sign("aglet-reply", body.to_string())
    }

    fn open_reply(&self, from: &str, nonce: &str, v: &Value) -> anyhow::Result<Reply> {
        let (peer, mut body) = self.verify("aglet-reply", v)?;
        ensure!(peer.url.as_deref() == Some(from), "reply from another host");
        ensure!(body["re"] == nonce, "reply to another request");
        if let Some(e) = body["error"].as_str() {
            bail!(Refused(e.to_string()));
        }
        let data = body["data"].take();
        Ok(Reply {
            text: body["text"].as_str().unwrap_or("").to_string(),
            data: (!data.is_null()).then_some(data),
        })
    }
}

/// Send an operation to the host at `url`, signed if there is an identity. An
/// error that is a [`Refused`] is the host's own answer; any other leaves open
/// whether the host acted.
pub async fn ask(
    remote: &Remote,
    identity: Option<&Identity>,
    url: &str,
    data: Value,
) -> anyhow::Result<Reply> {
    let op = data["op"].as_str().unwrap_or("").to_string();
    let Some(id) = identity else {
        return remote.ask_data(&op, Some(data)).await;
    };
    let (sealed, nonce) = id.seal(url, &data)?;
    // An unsigned failure proves nothing, so it must not pass as a refusal.
    let r = remote
        .ask_data(&op, Some(sealed))
        .await
        .map_err(|e| anyhow::anyhow!("{e:#}"))?;
    id.open_reply(url, &nonce, r.data.as_ref().unwrap_or(&Value::Null))
}

#[cfg(test)]
mod tests {
    use super::*;

    const A: &str = "http://a";
    const B: &str = "http://b";

    fn peer(name: &str, secret: u8, url: &str) -> Peer {
        Peer {
            name: name.into(),
            url: Some(url.into()),
            key: hex(SigningKey::from_bytes(&[secret; 32])
                .verifying_key()
                .as_bytes()),
        }
    }

    fn pair() -> (Identity, Identity) {
        let peers = vec![peer("a", 1, A), peer("b", 2, B)];
        let b = Identity::new([2; 32], peers.clone()).unwrap();
        (Identity::new([1; 32], peers).unwrap(), b)
    }

    #[test]
    fn signed_request_is_heard_once_by_its_addressee() {
        let (a, b) = pair();
        let (v, _) = a.seal(B, &json!({"op": "list", "n": 7})).unwrap();
        assert!(
            a.open(A, &v)
                .unwrap_err()
                .to_string()
                .contains("another host")
        );
        let (who, data, _) = b.open(B, &v).unwrap();
        assert_eq!((who.as_str(), &data["n"]), ("a", &json!(7)));
        assert!(b.open(B, &v).unwrap_err().to_string().contains("replayed"));
    }

    #[test]
    fn tampering_strangers_and_unsigned_data_are_refused() {
        let (a, b) = pair();
        let (mut v, _) = a.seal(B, &json!({"op": "list"})).unwrap();
        v["body"] = json!(v["body"].as_str().unwrap().replace("list", "exec"));
        assert!(b.open(B, &v).is_err());
        let stranger = Identity::new([9; 32], vec![]).unwrap();
        let (v, _) = stranger.seal(B, &json!({"op": "list"})).unwrap();
        assert!(
            b.open(B, &v)
                .unwrap_err()
                .to_string()
                .contains("unknown key")
        );
        assert!(b.open(B, &json!({"op": "list"})).is_err());
    }

    #[test]
    fn old_requests_are_refused() {
        let (a, b) = pair();
        for ts in [
            now_ms() - WINDOW_MS - 1000,
            now_ms() + WINDOW_MS + 1000,
            b.since - 1,
        ] {
            let body = json!({"to": B, "ts": ts, "nonce": ts.to_string(), "data": {}});
            assert!(
                b.open(B, &a.sign("aglet-request", body.to_string()))
                    .is_err()
            );
        }
    }

    #[test]
    fn a_reply_answers_one_request_from_one_host() {
        let (a, b) = pair();
        let r = b.seal_reply(
            "n1",
            &Ok(Reply {
                text: "ok".into(),
                data: Some(json!(1)),
            }),
        );
        assert_eq!(a.open_reply(B, "n1", &r).unwrap().text, "ok");
        assert!(a.open_reply(B, "n2", &r).is_err());
        assert!(a.open_reply(A, "n1", &r).is_err());
        let e = a
            .open_reply(B, "n1", &b.seal_reply("n1", &Err(anyhow::anyhow!("no"))))
            .unwrap_err();
        assert!(e.is::<Refused>());
        // A request is not a reply, whoever signed it.
        let (v, n) = b.seal(A, &json!({})).unwrap();
        assert!(!a.open_reply(B, &n, &v).unwrap_err().is::<Refused>());
    }
}
