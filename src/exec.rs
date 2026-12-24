//! Run a command for a visiting agent. The hosts have no authentication, so a
//! host runs only the exact command lines it was started with (`--allow`),
//! directly and without a shell.

use std::process::Stdio;
use std::time::Duration;

use anyhow::{Context, ensure};
use serde_json::{Value, json};

const TIMEOUT: Duration = Duration::from_secs(10);
/// Most of each output stream an agent carries away.
const MAX_OUTPUT: usize = 16 << 10;

fn clip(b: &[u8]) -> String {
    String::from_utf8_lossy(&b[..b.len().min(MAX_OUTPUT)]).into_owned()
}

pub async fn run(allow: &[String], command: &str) -> anyhow::Result<Value> {
    ensure!(
        allow.iter().any(|a| a == command),
        "'{command}' is not allowed here; allowed: {}",
        allow.join(", ")
    );
    let mut words = command.split_whitespace();
    let program = words.next().context("empty command")?;
    let child = tokio::process::Command::new(program)
        .args(words)
        .stdin(Stdio::null())
        .kill_on_drop(true)
        .output();
    let out = tokio::time::timeout(TIMEOUT, child)
        .await
        .with_context(|| format!("'{command}' ran longer than {TIMEOUT:?}"))?
        .with_context(|| format!("could not start '{program}'"))?;
    Ok(json!({
        "exit": out.status.code(),
        "stdout": clip(&out.stdout),
        "stderr": clip(&out.stderr),
        "truncated": out.stdout.len().max(out.stderr.len()) > MAX_OUTPUT,
    }))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn allow() -> Vec<String> {
        vec!["echo hi".into(), "echo a;id".into()]
    }

    #[tokio::test]
    async fn runs_an_allowed_line() {
        let r = run(&allow(), "echo hi").await.unwrap();
        assert_eq!(r["exit"], 0);
        assert_eq!(r["stdout"], "hi\n");
    }

    #[tokio::test]
    async fn refuses_anything_but_the_exact_line() {
        for c in ["echo", "echo hi there", "echo hi; id", "id", ""] {
            assert!(run(&allow(), c).await.is_err(), "{c}");
        }
    }

    #[tokio::test]
    async fn no_shell_interprets_the_line() {
        let r = run(&allow(), "echo a;id").await.unwrap();
        assert_eq!(r["stdout"], "a;id\n");
    }
}
