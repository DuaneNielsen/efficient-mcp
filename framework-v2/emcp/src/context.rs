//! Request context.
//!
//! Memory: a `RequestContext` is created per inbound request and dropped at response. It holds an
//! `Arc` to the shared runtime services, so cloning it into composed calls, hooks and tasks is
//! cheap and releases nothing early.

use crate::error::{AppError, AppResult};
use crate::handler::{Handler, SessionUse};
use crate::hooks::CommitCause;
use crate::metrics::Metrics;
use crate::notify::{Notifier, Webhooks};
use crate::runtime::Runtime;
use crate::sessions::Sessions;
use crate::store::Store;
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::fmt;
use std::sync::Arc;
use tracing::Instrument;

/// A caller-supplied session string: 1..=256 bytes of UTF-8 with no control characters. Opaque;
/// no login, secret or proof.
#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(try_from = "String", into = "String")]
pub struct SessionId(String);

impl SessionId {
    pub fn new(s: impl Into<String>) -> AppResult<SessionId> {
        let s = s.into();
        if s.is_empty() || s.len() > 256 || s.chars().any(char::is_control) {
            return Err(AppError::invalid_input("malformed session id: 1..=256 bytes, no control characters")
                .with_details(serde_json::json!({"field": "session", "max_bytes": 256})));
        }
        Ok(SessionId(s))
    }
    pub fn as_str(&self) -> &str {
        &self.0
    }
}
impl TryFrom<String> for SessionId {
    type Error = AppError;
    fn try_from(s: String) -> AppResult<Self> {
        SessionId::new(s)
    }
}
impl From<SessionId> for String {
    fn from(s: SessionId) -> String {
        s.0
    }
}
impl fmt::Display for SessionId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

/// The request id: the caller's `X-Request-Id`/`emcp/request_id`, or a generated UUIDv7 marked
/// `generated`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RequestId {
    pub id: String,
    pub generated: bool,
}
impl RequestId {
    pub fn supplied(s: impl Into<String>) -> RequestId {
        RequestId { id: s.into(), generated: false }
    }
    pub fn generate() -> RequestId {
        RequestId { id: uuid::Uuid::now_v7().to_string(), generated: true }
    }
    pub fn as_str(&self) -> &str {
        &self.id
    }
}
impl fmt::Display for RequestId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.id)
    }
}

/// A W3C `traceparent` supplied by the caller. Never fabricated.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TraceParent {
    pub trace_id: String,
    pub parent_id: String,
    pub flags: u8,
}
impl TraceParent {
    /// Parses `00-<32 hex>-<16 hex>-<2 hex>`; anything else is `None` (ignored, not an error).
    pub fn parse(s: &str) -> Option<TraceParent> {
        let parts: Vec<&str> = s.trim().split('-').collect();
        if parts.len() != 4 || parts[0] != "00" {
            return None;
        }
        let hex = |p: &str, n: usize| p.len() == n && p.bytes().all(|b| b.is_ascii_hexdigit() && !b.is_ascii_uppercase());
        if !hex(parts[1], 32) || !hex(parts[2], 16) || !hex(parts[3], 2) {
            return None;
        }
        if parts[1].bytes().all(|b| b == b'0') || parts[2].bytes().all(|b| b == b'0') {
            return None;
        }
        Some(TraceParent {
            trace_id: parts[1].to_string(),
            parent_id: parts[2].to_string(),
            flags: u8::from_str_radix(parts[3], 16).ok()?,
        })
    }
    pub fn to_header(&self) -> String {
        format!("00-{}-{}-{:02x}", self.trace_id, self.parent_id, self.flags)
    }
}

/// Which entry produced the context.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum Protocol {
    Rest,
    Mcp,
    Direct,
    Hook,
}
impl Protocol {
    pub fn as_str(&self) -> &'static str {
        match self {
            Protocol::Rest => "rest",
            Protocol::Mcp => "mcp",
            Protocol::Direct => "direct",
            Protocol::Hook => "hook",
        }
    }
}

/// The standard request context every handler, hook and `deliver` receives. Framework-built;
/// there is no public constructor (the test kit and `StartContext::context` build one).
#[derive(Clone)]
pub struct RequestContext {
    pub session: Option<SessionId>,
    pub request_id: RequestId,
    pub correlation_id: Option<String>,
    pub trace: Option<TraceParent>,
    pub metadata: BTreeMap<String, String>,
    pub protocol: Protocol,
    pub(crate) principal: Arc<crate::Principal>,
    pub(crate) mcp_session_id: Option<String>,
    pub(crate) rt: Arc<Runtime>,
    /// Set on contexts built for a commit hook: writes made with it carry this cause.
    pub(crate) hook_origin: Option<CommitCause>,
}

impl fmt::Debug for RequestContext {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("RequestContext")
            .field("session", &self.session)
            .field("request_id", &self.request_id)
            .field("correlation_id", &self.correlation_id)
            .field("trace", &self.trace)
            .field("protocol", &self.protocol)
            .finish_non_exhaustive()
    }
}

impl RequestContext {
    /// The verified bearer identity, or the configured local user.
    pub fn principal(&self) -> &crate::Principal { &self.principal }

    pub fn user_key(&self, key: &str) -> String {
        let subject = &self.principal.subject;
        format!("user:{}:{subject}:{key}", subject.len())
    }

    pub(crate) fn new(rt: Arc<Runtime>, protocol: Protocol) -> RequestContext {
        RequestContext {
            session: None,
            request_id: RequestId::generate(),
            correlation_id: None,
            trace: None,
            metadata: BTreeMap::new(),
            protocol,
            principal: if matches!(protocol, Protocol::Rest | Protocol::Hook | Protocol::Direct) {
                crate::auth::HTTP_PRINCIPAL.try_with(Arc::clone).ok()
            } else { None }.unwrap_or_else(|| Arc::new(crate::Principal::local(&rt.config.framework.auth.default_user))),
            mcp_session_id: None,
            rt,
            hook_origin: None,
        }
    }

    /// Calls another registered handler in memory: no HTTP loopback, no JSON. Same context,
    /// protocol `Direct`, child span `emcp.handler`. A `LongRunning` handler runs inline.
    pub async fn call<H: Handler>(&self, input: H::Input) -> AppResult<H::Output> {
        let entry = self.rt.registry.by_type::<H>().ok_or_else(|| {
            AppError::internal_msg(format!("ctx.call to unregistered handler type {}", std::any::type_name::<H>()))
        })?;
        if matches!(H::SESSION, SessionUse::Required) && self.session.is_none() {
            return Err(AppError::session_required());
        }
        let mut child = self.clone();
        child.protocol = Protocol::Direct;
        let span = tracing::info_span!("emcp.handler", name = H::NAME, protocol = "direct");
        if let Some(over) = entry.typed_override::<H>() {
            return over(&child, input);
        }
        let h = entry.typed::<H>();
        h.call(&child, input).instrument(span).await
    }

    /// Looks up a portable database opened with StartContext::open_db.
    pub fn db(&self, name: &str) -> Option<crate::Db> {
        self.rt.app_dbs.lock().unwrap().get(name).cloned()
    }


    /// The event stream (publish, subscribe, SSE).
    pub fn events(&self) -> crate::EventStream {
        self.rt.events.for_subject(&self.principal.subject)
    }
    pub fn store(&self) -> &Store {
        &self.rt.store
    }
    pub fn sessions(&self) -> &Sessions {
        &self.rt.sessions
    }
    pub fn notifier(&self) -> &Notifier {
        &self.rt.notifier
    }
    pub fn webhooks(&self) -> &Webhooks {
        &self.rt.webhooks
    }
    pub fn metrics(&self) -> &Metrics {
        &self.rt.metrics
    }
    /// Returns the configured `tasks.spill.dir` path from [`crate::FrameworkConfig`].
    pub fn spill_dir(&self) -> &std::path::Path {
        &self.rt.config.spill_dir
    }
    /// Atomically writes `bytes` to `spill_dir().join(filename)` via a unique temporary file +
    /// `sync_all` + rename, creating `spill_dir()` if needed and rejecting path traversal.
    pub fn write_spill_file(&self, filename: &str, bytes: &[u8]) -> Result<std::path::PathBuf, AppError> {
        crate::tasks::write_spill_file(self.spill_dir(), filename, bytes)
    }
    /// The validated `app` configuration section. Panics if `C` is not the declared type.
    pub fn app_config<C: 'static>(&self) -> &C {
        self.rt.app_config::<C>()
    }
    /// The session, or `SESSION_REQUIRED`.
    pub fn require_session(&self) -> AppResult<&SessionId> {
        self.session.as_ref().ok_or_else(AppError::session_required)
    }
    /// The caller session ID as `&str` (logical session if present, else `Mcp-Session-Id`).
    pub fn session_id(&self) -> Option<&str> {
        self.session.as_ref().map(SessionId::as_str).or(self.mcp_session_id.as_deref())
    }
    /// Set when this context belongs to a commit hook (see `CommitCause`).
    pub fn hook_cause(&self) -> Option<&CommitCause> {
        self.hook_origin.as_ref()
    }
    /// The `Mcp-Session-Id` transport session header when this request arrived over MCP.
    pub fn mcp_session_id(&self) -> Option<&str> {
        self.mcp_session_id.as_deref()
    }
    /// Explicitly associates a logical caller session with an MCP transport `Mcp-Session-Id`
    /// so subsequent MCP SSE event deliveries addressed to `logical_session` route to that MCP
    /// stream. (MCP calls carrying both headers/meta bind automatically.)
    pub fn bind_mcp_session(&self, logical_session: &str, mcp_session_id: &str) {
        self.rt.mcp_push.bind_session(logical_session, mcp_session_id);
    }
    /// Returns the MCP transport `Mcp-Session-Id`s currently bound to `logical_session`.
    pub fn mcp_sessions_for(&self, logical_session: &str) -> Vec<String> {
        self.rt.mcp_push.sessions_for(logical_session)
    }
    /// Internal single-session push helper; applications should use [`Self::emit_event`] so topic
    /// SSE subscribers and durable webhooks both receive the event.
    #[allow(dead_code)]
    pub(crate) fn push_mcp_notification(&self, session_id: &str, method: &str, params: serde_json::Value) -> usize {
        self.rt.mcp_push.push(session_id, method, params)
    }
    /// Pushes one JSON-RPC 2.0 notification to all open `GET /mcp` SSE streams matching any of
    /// `session_ids` (deduplicated per stream). Returns the number of active streams delivered to.
    pub fn push_mcp_to_sessions<S: AsRef<str>>(&self, session_ids: &[S], method: &str, params: serde_json::Value) -> usize {
        self.rt.mcp_push.push_to_sessions(session_ids, method, params)
    }
    /// Subscribes the current request's session (`ctx.session_id()`) to `topic` for MCP SSE
    /// event fan-out. Returns `SESSION_REQUIRED` if no session is present, or `INVALID_INPUT`
    /// if `topic` is empty.
    pub fn subscribe_topic(&self, topic: &str) -> AppResult<()> {
        let sid = self.session_id().ok_or_else(AppError::session_required)?;
        let topic = topic.trim();
        if topic.is_empty() {
            return Err(AppError::invalid_input("topic is required"));
        }
        self.rt.mcp_push.subscribe_topic(sid, topic);
        Ok(())
    }
    /// Unsubscribes the current request's session (`ctx.session_id()`) from `topic`.
    pub fn unsubscribe_topic(&self, topic: &str) -> AppResult<()> {
        let sid = self.session_id().ok_or_else(AppError::session_required)?;
        let topic = topic.trim();
        if topic.is_empty() {
            return Err(AppError::invalid_input("topic is required"));
        }
        self.rt.mcp_push.unsubscribe_topic(sid, topic);
        Ok(())
    }
    /// Subscribes an explicit `session_id` (logical session or `Mcp-Session-Id`) to `topic`.
    pub fn subscribe_session_to_topic(&self, session_id: &str, topic: &str) {
        self.rt.mcp_push.subscribe_topic(session_id, topic);
    }
    /// Unsubscribes an explicit `session_id` from `topic`.
    pub fn unsubscribe_session_from_topic(&self, session_id: &str, topic: &str) {
        self.rt.mcp_push.unsubscribe_topic(session_id, topic);
    }
    /// Returns the sorted list of session IDs currently subscribed to `topic`.
    pub fn topic_subscribers(&self, topic: &str) -> Vec<String> {
        self.rt.mcp_push.topic_subscribers(topic)
    }
    /// Returns the sorted list of topics `session_id` is currently subscribed to.
    pub fn session_topics(&self, session_id: &str) -> Vec<String> {
        self.rt.mcp_push.session_topics(session_id)
    }
    /// Registers a durable outbound webhook subscription in SQLite.
    pub async fn register_webhook(&self, input: crate::events::RegisterWebhookInput) -> AppResult<crate::events::WebhookSubscription> {
        crate::events::register_webhook(&self.rt, input).await
    }
    /// Lists durable outbound webhook subscriptions (optionally filtered to those matching `topic`).
    pub async fn list_webhooks(&self, topic: Option<&str>) -> AppResult<Vec<crate::events::WebhookSubscription>> {
        crate::events::list_webhooks(&self.rt, topic).await
    }
    /// Deletes a durable outbound webhook subscription by id.
    pub async fn delete_webhook(&self, id: &str) -> AppResult<bool> {
        crate::events::delete_webhook(&self.rt, id).await
    }
    /// Emits a domain event on `topic` with `event_type` and JSON `payload`:
    /// 1. Pushes an MCP `notifications/message` JSON-RPC notification to every active `GET /mcp`
    ///    SSE stream subscribed to `topic` (or `"*"`), deduplicated per stream.
    /// 2. Dispatches non-blocking async HTTP POST deliveries (with HMAC-SHA256 signing and bounded
    ///    retry/backoff on transient 5xx/network errors) to every durable webhook subscription
    ///    matching `topic` and `event_type`.
    pub async fn emit_event(
        &self,
        topic: &str,
        event_type: &str,
        payload: serde_json::Value,
    ) -> AppResult<crate::events::EmitOutcome> {
        let tp = crate::telemetry::current_traceparent(&tracing::Span::current())
            .or_else(|| self.trace.as_ref().map(|t| t.to_header()));
        crate::events::emit_event(
            &self.rt,
            self.request_id.as_str(),
            self.correlation_id.as_deref(),
            tp,
            topic,
            event_type,
            payload,
        )
        .await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn session_ids_are_validated() {
        assert!(SessionId::new("a/b c").is_ok());
        assert!(SessionId::new("").is_err());
        assert!(SessionId::new("x\n").is_err());
        assert!(SessionId::new("x".repeat(257)).is_err());
        assert!(SessionId::new("x".repeat(256)).is_ok());
    }
    #[test]
    fn traceparent_parses_and_rejects() {
        let t = TraceParent::parse("00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01").unwrap();
        assert_eq!(t.trace_id, "4bf92f3577b34da6a3ce929d0e0e4736");
        assert_eq!(t.to_header(), "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01");
        assert!(TraceParent::parse("00-00000000000000000000000000000000-00f067aa0ba902b7-01").is_none());
        assert!(TraceParent::parse("garbage").is_none());
    }
}
