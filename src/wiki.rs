//! The researcher's one tool: English Wikipedia search, introductions of the
//! top three articles. Same request as the Python edition's `search_wikipedia`.

use serde_json::{Value, json};

const WIKI_API: &str = "https://en.wikipedia.org/w/api.php";
const USER_AGENT: &str = "mobile-agent-loop-gemma4-local-rust/1.0 (A2A demo)";

/// The tool definition sent to the model.
pub fn tool_spec() -> Value {
    json!({
        "type": "function",
        "function": {
            "name": "search_wikipedia",
            "description": "Searches English Wikipedia and returns the introductions of the top articles: up to three, each with its title, URL and introduction text.",
            "parameters": {
                "type": "object",
                "properties": {
                    "query": {"type": "string", "description": "What to search for, in a few words."}
                },
                "required": ["query"]
            }
        }
    })
}

/// Run the search. Errors come back as `{"status": "error", ...}` for the model to read.
pub async fn search_wikipedia(http: &reqwest::Client, query: &str) -> Value {
    let resp = http
        .get(WIKI_API)
        .header("User-Agent", USER_AGENT)
        .timeout(std::time::Duration::from_secs(20))
        .query(&[
            ("action", "query"),
            ("format", "json"),
            ("formatversion", "2"),
            ("generator", "search"),
            ("gsrsearch", query),
            ("gsrlimit", "3"),
            ("prop", "extracts|info"),
            ("exintro", "1"),
            ("explaintext", "1"),
            ("exchars", "2500"),
            ("inprop", "url"),
        ])
        .send()
        .await
        .and_then(|r| r.error_for_status());
    let body: Value = match resp {
        Ok(r) => match r.json().await {
            Ok(v) => v,
            Err(e) => return error(format!("Wikipedia search failed: {e}")),
        },
        Err(e) => return error(format!("Wikipedia search failed: {e}")),
    };
    articles(&body, query)
}

fn error(msg: String) -> Value {
    json!({"status": "error", "error_message": msg})
}

/// Shape a search response into the tool result, in search-rank order.
pub fn articles(body: &Value, query: &str) -> Value {
    let mut pages: Vec<&Value> = body
        .pointer("/query/pages")
        .and_then(Value::as_array)
        .map(|a| a.iter().collect())
        .unwrap_or_default();
    if pages.is_empty() {
        return error(format!("No Wikipedia articles found for '{query}'."));
    }
    pages.sort_by_key(|p| p.get("index").and_then(Value::as_i64).unwrap_or(0));
    json!({
        "status": "success",
        "articles": pages.iter().map(|p| json!({
            "title": p.get("title").and_then(Value::as_str).unwrap_or(""),
            "url": p.get("fullurl").and_then(Value::as_str).unwrap_or(""),
            "text": p.get("extract").and_then(Value::as_str).unwrap_or(""),
        })).collect::<Vec<_>>()
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sorts_by_search_index() {
        let body = json!({"query":{"pages":[
            {"title":"B","index":2,"extract":"b","fullurl":"u2"},
            {"title":"A","index":1,"extract":"a","fullurl":"u1"}]}});
        let r = articles(&body, "x");
        assert_eq!(r["status"], "success");
        assert_eq!(r["articles"][0]["title"], "A");
        assert_eq!(r["articles"][1]["url"], "u2");
    }

    #[test]
    fn no_pages_is_an_error_result() {
        let r = articles(&json!({"batchcomplete":true}), "zzzz");
        assert_eq!(r["status"], "error");
    }
}
