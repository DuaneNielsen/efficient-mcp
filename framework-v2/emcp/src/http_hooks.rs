//! Claude Code HTTP lifecycle hooks (`POST /v1/hooks/{event}`).
//!
//! Unlike post-commit database hooks ([`crate::CommitHook`]), HTTP lifecycle hooks are
//! synchronous HTTP endpoints invoked directly by a client harness such as Claude Code on session
//! lifecycle events (`SessionStart`, `Stop`, `UserPromptSubmit`, `PreToolUse`, etc.).
//!
//! Responses are serialized directly to Claude Code's wire JSON contract (no REST envelope):
//! - silent / `None`: `{}`
//! - `context`: `{"hookSpecificOutput": {"hookEventName": event, "additionalContext": ...}}`
//! - `show`: `{"systemMessage": ...}`
//! - `block` (when `!async_mode`): `{"decision": "block", "reason": ...}`

use crate::context::RequestContext;
use crate::error::AppResult;
use futures::future::BoxFuture;
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value, json};
use std::collections::BTreeMap;
use std::future::Future;
use std::sync::Arc;

/// Request handed to a server-side HTTP lifecycle hook handler (`POST /v1/hooks/{event}`).
#[derive(Debug, Clone)]
pub struct HttpHookRequest {
    /// Lifecycle event name from the URL path (e.g. `"SessionStart"`, `"Stop"`).
    pub event: String,
    /// Lowercased HTTP request headers.
    pub headers: BTreeMap<String, String>,
    /// Parsed JSON request body (or `{}` when the body is empty).
    pub payload: Value,
}

impl HttpHookRequest {
    /// Reads a caller-supplied environment variable from the hook request without ever touching
    /// the server process's own `std::env::var`.
    ///
    /// Lookup order:
    /// 1. JSON payload `env.<key>` (string value)
    /// 2. HTTP header `X-Env-<kebab-key>` (e.g. `MY_KEY` -> `x-env-my-key`)
    /// 3. HTTP header `X-<kebab-key>` (e.g. `MY_KEY` -> `x-my-key`)
    ///
    /// Returns `None` when absent or not a string.
    pub fn env(&self, key: &str) -> Option<&str> {
        if let Some(val) = self
            .payload
            .get("env")
            .and_then(|e| e.get(key))
            .and_then(Value::as_str)
        {
            return Some(val);
        }
        let kebab = key.to_ascii_lowercase().replace('_', "-");
        if let Some(val) = self.headers.get(&format!("x-env-{kebab}")) {
            return Some(val.as_str());
        }
        self.headers.get(&format!("x-{kebab}")).map(String::as_str)
    }

    /// Reads an HTTP request header case-insensitively.
    pub fn header(&self, name: &str) -> Option<&str> {
        self.headers.get(&name.to_ascii_lowercase()).map(String::as_str)
    }
}

/// Structured response returned by an HTTP lifecycle hook handler, serialized to Claude Code's
/// HTTP hook wire JSON contract via [`HttpHookResponse::to_wire_json`].
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct HttpHookResponse {
    /// Additional context injected into the agent's prompt (`hookSpecificOutput.additionalContext`).
    pub context: Option<String>,
    /// User-visible system message (`systemMessage`).
    pub show: Option<String>,
    /// Blocking reason (`decision: "block"`, e.g. for `Stop` or `PreToolUse`). Ignored when `async_mode` is true.
    pub block: Option<String>,
}

impl HttpHookResponse {
    /// A silent response that serializes to `{}`.
    pub fn quiet() -> Self {
        Self::default()
    }

    /// A response injecting `additionalContext` for the agent.
    pub fn context(text: impl Into<String>) -> Self {
        Self { context: Some(text.into()), ..Self::default() }
    }

    /// A response showing a `systemMessage` to the user.
    pub fn show(text: impl Into<String>) -> Self {
        Self { show: Some(text.into()), ..Self::default() }
    }

    /// A response blocking the event (`{"decision": "block", "reason": ...}`).
    pub fn block(reason: impl Into<String>) -> Self {
        Self { block: Some(reason.into()), ..Self::default() }
    }

    /// Sets `context` (`hookSpecificOutput.additionalContext`).
    pub fn with_context(mut self, text: impl Into<String>) -> Self {
        self.context = Some(text.into());
        self
    }

    /// Sets `show` (`systemMessage`).
    pub fn with_show(mut self, text: impl Into<String>) -> Self {
        self.show = Some(text.into());
        self
    }

    /// Sets `block` (`decision: "block"`, `reason`).
    pub fn with_block(mut self, reason: impl Into<String>) -> Self {
        self.block = Some(reason.into());
        self
    }

    /// Encode into Claude Code's HTTP hook JSON response shape.
    pub fn to_wire_json(&self, event: &str, async_mode: bool) -> Value {
        let mut obj = Map::new();
        if !async_mode {
            if let Some(reason) = &self.block {
                obj.insert("decision".into(), json!("block"));
                obj.insert("reason".into(), json!(reason));
            }
        }
        if let Some(show) = &self.show {
            obj.insert("systemMessage".into(), json!(show));
        }
        if let Some(ctx) = &self.context {
            obj.insert(
                "hookSpecificOutput".into(),
                json!({ "hookEventName": event, "additionalContext": ctx }),
            );
        }
        Value::Object(obj)
    }
}

pub(crate) type HttpHookFn = Arc<
    dyn Fn(RequestContext, HttpHookRequest) -> BoxFuture<'static, AppResult<Option<HttpHookResponse>>>
        + Send
        + Sync,
>;

#[derive(Clone)]
pub(crate) struct HttpHookEntry {
    pub(crate) event: String,
    pub(crate) async_mode: bool,
    pub(crate) handler: HttpHookFn,
}

impl HttpHookEntry {
    pub(crate) fn new<F, Fut>(event: String, async_mode: bool, handler: F) -> Self
    where
        F: Fn(RequestContext, HttpHookRequest) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = AppResult<Option<HttpHookResponse>>> + Send + 'static,
    {
        Self {
            event,
            async_mode,
            handler: Arc::new(move |ctx, req| Box::pin(handler(ctx, req))),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn quiet_serializes_to_empty_object() {
        assert_eq!(HttpHookResponse::quiet().to_wire_json("SessionStart", false), json!({}));
        assert_eq!(HttpHookResponse::default().to_wire_json("Stop", true), json!({}));
    }

    #[test]
    fn session_start_context_and_show_wire_json() {
        let resp = HttpHookResponse::context("Notes VIEWER: 0 new.").with_show("Notes VIEWER: 0 new.");
        let wire = resp.to_wire_json("SessionStart", false);
        assert_eq!(
            wire,
            json!({
                "systemMessage": "Notes VIEWER: 0 new.",
                "hookSpecificOutput": {
                    "hookEventName": "SessionStart",
                    "additionalContext": "Notes VIEWER: 0 new."
                }
            })
        );
        assert!(wire.get("context").is_none());
        assert!(wire.get("show").is_none());
    }

    #[test]
    fn stop_block_and_show_wire_json() {
        let resp = HttpHookResponse::block("VIEWER: 1 new, 0 unread, 1 total")
            .with_show("VIEWER: 1 new, 0 unread, 1 total");
        let wire = resp.to_wire_json("Stop", false);
        assert_eq!(
            wire,
            json!({
                "decision": "block",
                "reason": "VIEWER: 1 new, 0 unread, 1 total",
                "systemMessage": "VIEWER: 1 new, 0 unread, 1 total"
            })
        );
        assert!(wire.get("block").is_none());
        assert!(wire.get("hookSpecificOutput").is_none());
    }

    #[test]
    fn async_mode_suppresses_block_but_keeps_show_and_context() {
        let resp = HttpHookResponse::block("cannot stop")
            .with_show("heads up")
            .with_context("extra info");
        let wire = resp.to_wire_json("Stop", true);
        assert_eq!(
            wire,
            json!({
                "systemMessage": "heads up",
                "hookSpecificOutput": {
                    "hookEventName": "Stop",
                    "additionalContext": "extra info"
                }
            })
        );
        assert!(wire.get("decision").is_none());
        assert!(wire.get("reason").is_none());
    }

    #[test]
    fn hook_request_env_reads_payload_and_header_fallbacks() {
        let mut headers = BTreeMap::new();
        headers.insert("x-env-task-role".to_string(), "hdr-env-role".to_string());
        headers.insert("x-task-role".to_string(), "hdr-plain-role".to_string());
        headers.insert("x-only-plain".to_string(), "plain-val".to_string());

        // Payload env takes highest precedence over headers.
        let req_payload = HttpHookRequest {
            event: "SessionStart".to_string(),
            headers: headers.clone(),
            payload: json!({
                "env": {
                    "TASK_ROLE": "payload-role",
                    "NON_STRING": 42
                }
            }),
        };
        assert_eq!(req_payload.env("TASK_ROLE"), Some("payload-role"));
        assert_eq!(req_payload.env("ONLY_PLAIN"), Some("plain-val"));
        assert_eq!(req_payload.env("NON_STRING"), None);
        assert_eq!(req_payload.env("MISSING_KEY"), None);

        // Without payload env, X-Env-<kebab> wins over X-<kebab>.
        let req_hdr = HttpHookRequest {
            event: "SessionStart".to_string(),
            headers,
            payload: json!({}),
        };
        assert_eq!(req_hdr.env("TASK_ROLE"), Some("hdr-env-role"));
        assert_eq!(req_hdr.env("ONLY_PLAIN"), Some("plain-val"));
        assert_eq!(req_hdr.env("MISSING_KEY"), None);
    }
}
