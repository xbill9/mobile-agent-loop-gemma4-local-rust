//! Specs of the machine a host runs on, read from Linux `/proc` and named
//! after the SNMP objects they correspond to: SNMPv2-MIB (RFC 3418), MIB-II
//! (RFC 1213) and HOST-RESOURCES-MIB (RFC 2790). No SNMP is spoken. Values
//! with no object in those MIBs have a null `oid`.

use std::collections::BTreeSet;
use std::fs;
use std::time::Duration;

use anyhow::Context;
use serde_json::{Value, json};

fn read(path: &str) -> anyhow::Result<String> {
    Ok(fs::read_to_string(path)
        .with_context(|| format!("reading {path}"))?
        .trim()
        .to_string())
}

fn first_number(text: &str) -> anyhow::Result<f64> {
    text.split_whitespace()
        .next()
        .and_then(|w| w.parse().ok())
        .with_context(|| format!("no number in '{text}'"))
}

/// A `/proc/meminfo` field, in kB.
fn meminfo(text: &str, key: &str) -> anyhow::Result<u64> {
    let line = text
        .lines()
        .find_map(|l| l.strip_prefix(key)?.strip_prefix(':'))
        .with_context(|| format!("no {key} in /proc/meminfo"))?;
    Ok(first_number(line)? as u64)
}

/// Interfaces in `/proc/net/dev`, which has two header lines.
fn interfaces(text: &str) -> usize {
    text.lines().skip(2).filter(|l| l.contains(':')).count()
}

/// One reading: a list of `{oid, name, value}`. `up` is how long this host
/// process has run, which is what sysUpTime means; hrSystemUptime is the
/// machine's. Both are in hundredths of a second.
pub fn collect(up: Duration) -> anyhow::Result<Value> {
    let mem = read("/proc/meminfo")?;
    let processes = fs::read_dir("/proc")?
        .flatten()
        .filter(|e| {
            e.file_name()
                .to_string_lossy()
                .bytes()
                .all(|b| b.is_ascii_digit())
        })
        .count();
    let uptime = (first_number(&read("/proc/uptime")?)? * 100.0) as u64;
    let v = |oid: Option<&str>, name: &str, value: Value| json!({"oid": oid, "name": name, "value": value});
    Ok(json!([
        v(
            Some("1.3.6.1.2.1.1.1.0"),
            "sysDescr",
            json!(read("/proc/version")?)
        ),
        v(
            Some("1.3.6.1.2.1.1.3.0"),
            "sysUpTime",
            json!((up.as_millis() / 10) as u64)
        ),
        v(
            Some("1.3.6.1.2.1.1.5.0"),
            "sysName",
            json!(read("/proc/sys/kernel/hostname")?)
        ),
        v(
            Some("1.3.6.1.2.1.2.1.0"),
            "ifNumber",
            json!(interfaces(&read("/proc/net/dev")?))
        ),
        v(
            Some("1.3.6.1.2.1.25.1.1.0"),
            "hrSystemUptime",
            json!(uptime)
        ),
        v(
            Some("1.3.6.1.2.1.25.1.6.0"),
            "hrSystemProcesses",
            json!(processes)
        ),
        v(
            Some("1.3.6.1.2.1.25.2.2.0"),
            "hrMemorySize",
            json!(meminfo(&mem, "MemTotal")?)
        ),
        v(
            None,
            "memAvailableKB",
            json!(meminfo(&mem, "MemAvailable")?)
        ),
        v(
            None,
            "cpus",
            json!(std::thread::available_parallelism()?.get())
        ),
        v(None, "load1", json!(first_number(&read("/proc/loadavg")?)?)),
    ]))
}

/// A numeric reading, or 0.
pub fn number(reading: &Value, name: &str) -> f64 {
    get(reading, name).and_then(Value::as_f64).unwrap_or(0.0)
}

pub fn get<'a>(reading: &'a Value, name: &str) -> Option<&'a Value> {
    reading
        .as_array()?
        .iter()
        .find(|b| b["name"] == name)
        .map(|b| &b["value"])
}

/// What the agent concludes from its readings, computed here and not by the
/// reader: how many machines the hosts run on, and the two worth looking at.
pub fn summary<'a>(readings: impl Iterator<Item = (&'a str, &'a Value)>) -> Value {
    let readings: Vec<_> = readings.collect();
    let machines: BTreeSet<&str> = readings
        .iter()
        .filter_map(|(_, r)| get(r, "sysName")?.as_str())
        .collect();
    let ranked = |name: &str| {
        let mut all: Vec<(&str, f64)> = readings
            .iter()
            .filter_map(|(h, r)| Some((*h, get(r, name)?.as_f64()?)))
            .collect();
        all.sort_by(|a, b| a.1.total_cmp(&b.1));
        all
    };
    let entry = |e: Option<&(&str, f64)>| e.map(|(h, v)| json!({"host": h, "value": v}));
    json!({
        "hosts_read": readings.len(),
        "machines": machines,
        "highest_load1": entry(ranked("load1").last()),
        "lowest_mem_available_kb": entry(ranked("memAvailableKB").first()),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_proc_text() {
        let mem = "MemTotal:       16110968 kB\nMemAvailable:    9298884 kB";
        assert_eq!(meminfo(mem, "MemTotal").unwrap(), 16110968);
        assert!(meminfo(mem, "Mem").is_err());
        assert_eq!(interfaces("Inter-| x\n face |y\n lo: 1 2\n eth0: 3 4"), 2);
    }

    #[test]
    fn summary_picks_the_extremes() {
        let r = |n: &str, load: f64, mem: u64| {
            json!([{"name": "sysName", "value": n}, {"name": "load1", "value": load},
                   {"name": "memAvailableKB", "value": mem}])
        };
        let (a, b, c) = (r("m1", 0.5, 900), r("m1", 2.5, 800), r("m2", 1.0, 100));
        let s = summary([("a", &a), ("b", &b), ("c", &c)].into_iter());
        assert_eq!(s["hosts_read"], 3);
        assert_eq!(s["machines"], json!(["m1", "m2"]));
        assert_eq!(s["highest_load1"], json!({"host": "b", "value": 2.5}));
        assert_eq!(s["lowest_mem_available_kb"]["host"], "c");
    }
}
