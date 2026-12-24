//! What a host looks at for a visiting monitor. The hosts have no
//! authentication, so a visitor sees only the files and SNMP agents the host
//! was started with (`--allow-file`, `--allow-snmp`).

use std::io::{BufRead, BufReader, Seek, SeekFrom};
use std::net::SocketAddr;
use std::time::Duration;

use anyhow::{Context, ensure};
use snmp2::{AsyncSession, Oid, Value};

use crate::monitor::Reading;

/// How much of the end of a file a string search reads.
const MAX_TAIL: u64 = 1 << 20;
const MAX_TEXT: usize = 300;
const SNMP_TIMEOUT: Duration = Duration::from_secs(3);

fn clip(s: &str) -> String {
    s.trim_end().chars().take(MAX_TEXT).collect()
}

fn allowed(allow: &[String], what: &str) -> anyhow::Result<()> {
    ensure!(
        allow.iter().any(|a| a == what),
        "'{what}' is not open to visitors here; open: {}",
        if allow.is_empty() {
            "nothing".into()
        } else {
            allow.join(", ")
        }
    );
    Ok(())
}

/// A file's size and, given a needle, its last line containing it.
pub fn file(allow: &[String], path: &str, needle: Option<&str>) -> anyhow::Result<Reading> {
    allowed(allow, path)?;
    let meta = match std::fs::metadata(path) {
        Ok(m) => m,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(Reading::default()),
        Err(e) => return Err(e).with_context(|| format!("reading {path}")),
    };
    let mut r = Reading {
        exists: true,
        number: Some(meta.len() as f64),
        ..Default::default()
    };
    if let Some(needle) = needle {
        ensure!(meta.is_file(), "{path} is not a regular file");
        let mut f = std::fs::File::open(path)?;
        let mut at = f.seek(SeekFrom::Start(meta.len().saturating_sub(MAX_TAIL)))?;
        let mut lines = BufReader::new(f);
        let mut line = Vec::new();
        while lines.read_until(b'\n', &mut line)? > 0 {
            let text = String::from_utf8_lossy(&line);
            if let Some(i) = text.find(needle) {
                // A long line is shown from the match, so the match is in it.
                let shown = clip(&text);
                r.text = Some(if shown.contains(needle) {
                    shown
                } else {
                    text[i..]
                        .chars()
                        .take(MAX_TEXT.max(needle.chars().count()))
                        .collect()
                });
                r.offset = Some(at);
            }
            at += line.len() as u64;
            line.clear();
        }
    }
    Ok(r)
}

/// How many processes have this name. Linux keeps the first 15 bytes of it.
pub fn process(name: &str) -> anyhow::Result<Reading> {
    let name = &name.as_bytes()[..name.len().min(15)];
    let count = std::fs::read_dir("/proc")?
        .flatten()
        .filter(|e| e.file_name().as_encoded_bytes()[0].is_ascii_digit())
        .filter_map(|e| std::fs::read(e.path().join("comm")).ok())
        .filter(|comm| comm.trim_ascii_end() == name)
        .count();
    Ok(Reading {
        exists: count > 0,
        number: Some(count as f64),
        ..Default::default()
    })
}

/// SNMPv2c GET of `HOST:PORT/OID`.
pub async fn snmp(allow: &[String], community: &str, attrib: &str) -> anyhow::Result<Reading> {
    let (target, oid) = attrib
        .split_once('/')
        .context("an snmp attrib is HOST:PORT/OID")?;
    allowed(allow, target)?;
    let parts = oid
        .trim_start_matches('.')
        .split('.')
        .map(str::parse)
        .collect::<Result<Vec<u64>, _>>()
        .with_context(|| format!("'{oid}' is not a numeric OID"))?;
    let oid = Oid::from(&parts).map_err(|e| anyhow::anyhow!("bad OID {oid}: {e:?}"))?;
    // A name can have several addresses (localhost: ::1 and 127.0.0.1) and the
    // agent may listen on only one of them.
    let mut last = anyhow::anyhow!("{target} has no address");
    for addr in tokio::net::lookup_host(target).await? {
        match tokio::time::timeout(SNMP_TIMEOUT, get(addr, community, &oid)).await {
            Ok(Ok(r)) => return Ok(r),
            Ok(Err(e)) => last = e,
            Err(_) => last = anyhow::anyhow!("no answer in {SNMP_TIMEOUT:?}"),
        }
    }
    Err(last).with_context(|| format!("SNMP GET from {target}"))
}

async fn get(addr: SocketAddr, community: &str, oid: &Oid<'_>) -> anyhow::Result<Reading> {
    let mut session = AsyncSession::new_v2c(addr, community.as_bytes(), 0).await?;
    let pdu = session
        .get(oid)
        .await
        .map_err(|e| anyhow::anyhow!("{e:?}"))?;
    ensure!(
        pdu.error_status == 0,
        "the agent answered with error status {}",
        pdu.error_status
    );
    let (_, value) = pdu.varbinds.clone().next().context("an empty answer")?;
    Ok(reading(&value))
}

fn reading(v: &Value) -> Reading {
    let (number, text) = match v {
        Value::NoSuchObject | Value::NoSuchInstance | Value::EndOfMibView => {
            return Reading::default();
        }
        Value::Integer(n) => (Some(*n as f64), n.to_string()),
        Value::Counter32(n) | Value::Unsigned32(n) | Value::Timeticks(n) => {
            (Some(f64::from(*n)), n.to_string())
        }
        Value::Counter64(n) => (Some(*n as f64), n.to_string()),
        Value::OctetString(b) => {
            let s = String::from_utf8_lossy(b);
            (s.trim().parse().ok(), clip(&s))
        }
        Value::ObjectIdentifier(o) => (None, o.to_string()),
        Value::IpAddress(a) => (None, std::net::Ipv4Addr::from(*a).to_string()),
        other => (None, clip(&format!("{other:?}"))),
    };
    Reading {
        exists: true,
        number,
        text: Some(text),
        offset: None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn file_finds_the_last_match_and_tells_repeats_apart() {
        let path = std::env::temp_dir().join(format!("observe-{}", std::process::id()));
        let p = path.to_str().unwrap().to_string();
        let allow = [p.clone()];
        assert!(!file(&allow, &p, None).unwrap().exists);
        std::fs::write(&path, "[error] a\nfine\n[error] a\nfine\n").unwrap();
        let r = file(&allow, &p, Some("[error]")).unwrap();
        assert_eq!((r.text.as_deref(), r.offset), (Some("[error] a"), Some(15)));
        assert_eq!(file(&allow, &p, Some("[warning]")).unwrap().text, None);
        let long = format!("{}[error]\n", "x".repeat(1000));
        std::fs::write(&path, long).unwrap();
        let r = file(&allow, &p, Some("[error]")).unwrap();
        assert!(r.text.unwrap().contains("[error]"));
        std::fs::remove_file(&path).unwrap();
    }

    #[tokio::test]
    async fn only_what_the_host_opened() {
        assert!(file(&["/a".into()], "/etc/passwd", None).is_err());
        assert!(file(&["/a".into()], "/a/../etc/passwd", None).is_err());
        let r = snmp(&["h:161".into()], "public", "other:161/1.3.6.1").await;
        assert!(r.unwrap_err().to_string().contains("not open"));
    }

    #[test]
    fn missing_snmp_objects_do_not_exist() {
        assert!(!reading(&Value::NoSuchInstance).exists);
        assert_eq!(reading(&Value::Counter32(7)).number, Some(7.0));
        assert_eq!(reading(&Value::OctetString(b"0.52")).number, Some(0.52));
    }
}
