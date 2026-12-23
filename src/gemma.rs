//! Chat completions against llama-server's OpenAI-compatible API.
//!
//! Env: `GEMMA_API` (default `http://127.0.0.1:8080/v1`), `GEMMA_MODEL`
//! (default `gemma-4-e2b`), `GEMMA_RETRY_EMPTY` (default 2: asks again when a
//! turn has no text and no tool call; 0 turns it off).

use anyhow::{Context, Result, bail};
use serde_json::{Value, json};

#[derive(Clone)]
pub struct Gemma {
    http: reqwest::Client,
    pub api: String,
    pub model: String,
    retry_empty: u32,
}

/// One assistant turn.
#[derive(Debug, Clone, Default)]
pub struct Turn {
    /// The assistant message as the server returned it, ready to append to the history.
    pub message: Value,
    pub text: String,
    pub tool_calls: Vec<ToolCall>,
    pub prompt_tokens: Option<u64>,
    pub completion_tokens: Option<u64>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct ToolCall {
    pub id: String,
    pub name: String,
    pub arguments: Value,
}

impl Gemma {
    pub fn from_env() -> Self {
        Self {
            http: reqwest::Client::new(),
            api: crate::env_or("GEMMA_API", "http://127.0.0.1:8080/v1")
                .trim_end_matches('/')
                .to_string(),
            model: crate::env_or("GEMMA_MODEL", "gemma-4-e2b"),
            retry_empty: crate::env_or("GEMMA_RETRY_EMPTY", "2").parse().unwrap_or(2),
        }
    }

    /// One completion. `extra` is merged into the request body (`tools`,
    /// `tool_choice`, `response_format`). Empty turns are retried.
    pub async fn chat(&self, messages: &[Value], extra: Value) -> Result<Turn> {
        let mut body = json!({ "model": self.model, "messages": messages });
        if let (Some(b), Value::Object(e)) = (body.as_object_mut(), extra) {
            b.extend(e);
        }
        let mut attempt = 0;
        loop {
            let resp = self
                .http
                .post(format!("{}/chat/completions", self.api))
                .json(&body)
                .send()
                .await
                .with_context(|| format!("POST {}/chat/completions", self.api))?;
            let status = resp.status();
            let v: Value = resp.json().await.context("chat completion body")?;
            if !status.is_success() {
                bail!("llama-server {status}: {v}");
            }
            let turn = parse_turn(&v)?;
            if (turn.text.trim().is_empty() && turn.tool_calls.is_empty())
                && attempt < self.retry_empty
            {
                attempt += 1;
                tracing::warn!(attempt, "empty turn from the model, asking again");
                continue;
            }
            return Ok(turn);
        }
    }
}

pub fn system(text: &str) -> Value {
    json!({ "role": "system", "content": text })
}

pub fn user(text: &str) -> Value {
    json!({ "role": "user", "content": text })
}

pub fn tool_result(call_id: &str, content: &Value) -> Value {
    json!({ "role": "tool", "tool_call_id": call_id, "content": content.to_string() })
}

/// Parse an OpenAI chat completion into a [`Turn`].
pub fn parse_turn(v: &Value) -> Result<Turn> {
    let message = v
        .pointer("/choices/0/message")
        .cloned()
        .with_context(|| format!("no choices[0].message in {v}"))?;
    let text = message
        .get("content")
        .and_then(Value::as_str)
        .unwrap_or("")
        .to_string();
    let tool_calls = message
        .get("tool_calls")
        .and_then(Value::as_array)
        .map(|calls| {
            calls
                .iter()
                .filter_map(|c| {
                    let f = c.get("function")?;
                    let raw = f.get("arguments");
                    // OpenAI sends arguments as a JSON string; accept an object too.
                    let arguments = match raw {
                        Some(Value::String(s)) => serde_json::from_str(s).unwrap_or(json!({})),
                        Some(o) => o.clone(),
                        None => json!({}),
                    };
                    Some(ToolCall {
                        id: c.get("id").and_then(Value::as_str).unwrap_or("").into(),
                        name: f.get("name")?.as_str()?.into(),
                        arguments,
                    })
                })
                .collect()
        })
        .unwrap_or_default();
    Ok(Turn {
        message,
        text,
        tool_calls,
        prompt_tokens: v.pointer("/usage/prompt_tokens").and_then(Value::as_u64),
        completion_tokens: v
            .pointer("/usage/completion_tokens")
            .and_then(Value::as_u64),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_text_turn_and_usage() {
        let v = json!({"choices":[{"message":{"role":"assistant","content":"hi"}}],
                       "usage":{"prompt_tokens":12,"completion_tokens":3}});
        let t = parse_turn(&v).unwrap();
        assert_eq!(t.text, "hi");
        assert!(t.tool_calls.is_empty());
        assert_eq!(t.prompt_tokens, Some(12));
    }

    #[test]
    fn parses_tool_call_with_string_arguments() {
        let v = json!({"choices":[{"message":{"role":"assistant","content":null,
            "tool_calls":[{"id":"c1","type":"function",
              "function":{"name":"search_wikipedia","arguments":"{\"query\":\"Erie Canal\"}"}}]}}]});
        let t = parse_turn(&v).unwrap();
        assert_eq!(t.text, "");
        assert_eq!(
            t.tool_calls,
            vec![ToolCall {
                id: "c1".into(),
                name: "search_wikipedia".into(),
                arguments: json!({"query":"Erie Canal"})
            }]
        );
    }

    #[test]
    fn missing_choices_is_an_error() {
        assert!(parse_turn(&json!({"error":"x"})).is_err());
    }
}
