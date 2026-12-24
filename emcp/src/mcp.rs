//! MCP adapter on rmcp 3.6.0 streamable HTTP: tools from the handler registry, long-running
//! tools as MCP Tasks (SEP-2663), skills as resources `skill://<name>/SKILL.md`, and
//! server-initiated JSON-RPC notifications pushed over `GET /mcp` SSE streams.
//!
//! The caller session is resolved with precedence `_meta["emcp/session"]` > `X-EMCP-Session` >
//! standard Streamable HTTP `Mcp-Session-Id`. When an explicit logical session (`_meta["emcp/session"]`
//! or `X-EMCP-Session`) differs from `Mcp-Session-Id` on an MCP request (or `GET /mcp`), the
//! framework binds them so applications can push notifications by either logical session id or raw
//! `Mcp-Session-Id`.
//!
//! Memory: transport sessions are in memory (rmcp `LocalSessionManager`) and end with the
//! connection; each open `GET /mcp` SSE stream owns one bounded channel (`STREAM_CHANNEL_CAPACITY`)
//! dropped immediately on disconnect or `DELETE /mcp`, and the logical-to-transport binding table
//! is cleaned on `DELETE /mcp` and bounded by `MAX_SESSION_BINDINGS`.

use crate::context::{Protocol, RequestContext, RequestId, SessionId, TraceParent};
use crate::error::AppError;
use crate::handler::{Completion, Entry};
use crate::runtime::Runtime;
use crate::tasks::{TaskOutcome, TaskState};
use axum::body::Body;
use axum::extract::Request;
use axum::http::{HeaderValue, StatusCode, header};
use axum::response::sse::{Event, Sse};
use axum::response::{IntoResponse, Response};
use axum::routing::MethodRouter;
use futures::Stream;
use rmcp::model::*;
use rmcp::service::RequestContext as McpContext;
use rmcp::transport::streamable_http_server::session::SessionManager;
use rmcp::transport::streamable_http_server::session::local::LocalSessionManager;
use rmcp::transport::streamable_http_server::{StreamableHttpServerConfig, StreamableHttpService};
use rmcp::{ErrorData as McpError, RoleServer, ServerHandler};
use serde_json::{Map, Value, json};
use std::collections::{HashMap, HashSet};
use std::convert::Infallible;
use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::Ordering;
use std::sync::{Arc, Mutex};
use std::task::{Context as TaskContext, Poll};
use std::time::Duration;
use tokio::sync::mpsc;
use tokio_util::sync::{CancellationToken, WaitForCancellationFutureOwned};
use tracing::Instrument;

const STREAM_CHANNEL_CAPACITY: usize = 64;
const MAX_SESSION_BINDINGS: usize = 16_384;
const MAX_TOPIC_SUBSCRIPTIONS: usize = 65_536;

pub(crate) type McpService = StreamableHttpService<McpServer, LocalSessionManager>;

struct ActiveStream {
    conn_id: u64,
    tx: mpsc::Sender<String>,
}

#[derive(Default)]
struct HubInner {
    next_conn_id: u64,
    streams: HashMap<String, ActiveStream>,
    logical_to_mcp: HashMap<String, HashSet<String>>,
    mcp_to_logical: HashMap<String, String>,
    topic_to_sessions: HashMap<String, HashSet<String>>,
    session_to_topics: HashMap<String, HashSet<String>>,
    topic_sub_count: usize,
}

/// In-memory hub for server-initiated JSON-RPC notifications pushed over `GET /mcp` SSE streams.
///
/// Streams are keyed by `Mcp-Session-Id` (or logical session when no `Mcp-Session-Id` is used).
/// Reconnecting `GET /mcp` with the same key replaces the active stream without replaying events
/// sent while disconnected; `DELETE /mcp` tears down both the stream and session binding.
#[derive(Clone, Default)]
pub(crate) struct McpPushHub {
    inner: Arc<Mutex<HubInner>>,
}

impl McpPushHub {
    pub(crate) fn bind_session(&self, logical_session: &str, mcp_session_id: &str) {
        if logical_session.is_empty() || mcp_session_id.is_empty() {
            return;
        }
        let mut inner = self.inner.lock().unwrap();
        if let Some(prev) = inner.mcp_to_logical.get(mcp_session_id).cloned() {
            if prev == logical_session {
                return;
            }
            if let Some(set) = inner.logical_to_mcp.get_mut(&prev) {
                set.remove(mcp_session_id);
                if set.is_empty() {
                    inner.logical_to_mcp.remove(&prev);
                }
            }
        } else if inner.mcp_to_logical.len() >= MAX_SESSION_BINDINGS {
            // Evict inactive bindings (no open SSE stream) so memory stays bounded even if
            // clients disconnect without sending DELETE /mcp.
            let stale: Vec<String> = inner
                .mcp_to_logical
                .keys()
                .filter(|k| !inner.streams.contains_key(k.as_str()))
                .take(1024)
                .cloned()
                .collect();
            for sid in stale {
                if let Some(logical) = inner.mcp_to_logical.remove(&sid) {
                    if let Some(set) = inner.logical_to_mcp.get_mut(&logical) {
                        set.remove(&sid);
                        if set.is_empty() {
                            inner.logical_to_mcp.remove(&logical);
                        }
                    }
                }
            }
        }
        inner.mcp_to_logical.insert(mcp_session_id.to_string(), logical_session.to_string());
        inner
            .logical_to_mcp
            .entry(logical_session.to_string())
            .or_default()
            .insert(mcp_session_id.to_string());
    }

    pub(crate) fn sessions_for(&self, logical_session: &str) -> Vec<String> {
        let inner = self.inner.lock().unwrap();
        let mut out: Vec<String> = inner
            .logical_to_mcp
            .get(logical_session)
            .map(|s| s.iter().cloned().collect())
            .unwrap_or_default();
        out.sort();
        out
    }

    fn open_stream(&self, stream_key: String) -> (u64, mpsc::Receiver<String>) {
        let (tx, rx) = mpsc::channel(STREAM_CHANNEL_CAPACITY);
        let mut inner = self.inner.lock().unwrap();
        inner.next_conn_id = inner.next_conn_id.wrapping_add(1);
        let conn_id = inner.next_conn_id;
        // Replacing any existing stream drops its Sender, closing the old SSE stream cleanly.
        inner.streams.insert(stream_key, ActiveStream { conn_id, tx });
        (conn_id, rx)
    }

    fn close_stream(&self, stream_key: &str, conn_id: u64) {
        let mut inner = self.inner.lock().unwrap();
        if inner.streams.get(stream_key).is_some_and(|s| s.conn_id == conn_id) {
            inner.streams.remove(stream_key);
        }
    }

    pub(crate) fn remove_session(&self, mcp_session_id: &str) {
        let mut inner = self.inner.lock().unwrap();
        inner.streams.remove(mcp_session_id);
        if let Some(logical) = inner.mcp_to_logical.remove(mcp_session_id) {
            if let Some(set) = inner.logical_to_mcp.get_mut(&logical) {
                set.remove(mcp_session_id);
                if set.is_empty() {
                    inner.logical_to_mcp.remove(&logical);
                }
            }
        }
        Self::remove_session_topics_locked(&mut inner, mcp_session_id);
    }

    fn remove_session_topics_locked(inner: &mut HubInner, session_id: &str) {
        if let Some(topics) = inner.session_to_topics.remove(session_id) {
            for topic in topics {
                let mut removed = false;
                let mut empty = false;
                if let Some(subs) = inner.topic_to_sessions.get_mut(&topic) {
                    removed = subs.remove(session_id);
                    empty = subs.is_empty();
                }
                if removed {
                    inner.topic_sub_count = inner.topic_sub_count.saturating_sub(1);
                }
                if empty {
                    inner.topic_to_sessions.remove(&topic);
                }
            }
        }
    }

    pub(crate) fn subscribe_topic(&self, session_id: &str, topic: &str) {
        let session_id = session_id.trim();
        let topic = topic.trim();
        if session_id.is_empty() || topic.is_empty() {
            return;
        }
        let mut inner = self.inner.lock().unwrap();
        if inner
            .topic_to_sessions
            .get(topic)
            .is_some_and(|s| s.contains(session_id))
        {
            return;
        }
        if inner.topic_sub_count >= MAX_TOPIC_SUBSCRIPTIONS {
            // Evict subscriptions for sessions without any active SSE stream to keep memory bounded.
            let stale: Vec<String> = inner
                .session_to_topics
                .keys()
                .filter(|sid| {
                    !inner.streams.contains_key(sid.as_str())
                        && inner
                            .logical_to_mcp
                            .get(sid.as_str())
                            .is_none_or(|m| m.iter().all(|id| !inner.streams.contains_key(id)))
                })
                .take(1024)
                .cloned()
                .collect();
            for sid in stale {
                Self::remove_session_topics_locked(&mut inner, &sid);
            }
            if inner.topic_sub_count >= MAX_TOPIC_SUBSCRIPTIONS {
                return;
            }
        }
        inner
            .topic_to_sessions
            .entry(topic.to_string())
            .or_default()
            .insert(session_id.to_string());
        inner
            .session_to_topics
            .entry(session_id.to_string())
            .or_default()
            .insert(topic.to_string());
        inner.topic_sub_count += 1;
    }

    pub(crate) fn unsubscribe_topic(&self, session_id: &str, topic: &str) {
        let session_id = session_id.trim();
        let topic = topic.trim();
        if session_id.is_empty() || topic.is_empty() {
            return;
        }
        let mut inner = self.inner.lock().unwrap();
        let mut removed = false;
        let mut empty = false;
        if let Some(subs) = inner.topic_to_sessions.get_mut(topic) {
            removed = subs.remove(session_id);
            empty = subs.is_empty();
        }
        if removed {
            inner.topic_sub_count = inner.topic_sub_count.saturating_sub(1);
        }
        if empty {
            inner.topic_to_sessions.remove(topic);
        }
        if let Some(topics) = inner.session_to_topics.get_mut(session_id) {
            topics.remove(topic);
            if topics.is_empty() {
                inner.session_to_topics.remove(session_id);
            }
        }
    }

    pub(crate) fn topic_subscribers(&self, topic: &str) -> Vec<String> {
        let inner = self.inner.lock().unwrap();
        let mut out: Vec<String> = inner
            .topic_to_sessions
            .get(topic)
            .map(|s| s.iter().cloned().collect())
            .unwrap_or_default();
        out.sort();
        out
    }

    pub(crate) fn session_topics(&self, session_id: &str) -> Vec<String> {
        let inner = self.inner.lock().unwrap();
        let mut out: Vec<String> = inner
            .session_to_topics
            .get(session_id)
            .map(|s| s.iter().cloned().collect())
            .unwrap_or_default();
        out.sort();
        out
    }

    pub(crate) fn push_to_topic(&self, topic: &str, method: &str, params: Value) -> usize {
        let sessions: Vec<String> = {
            let inner = self.inner.lock().unwrap();
            let mut set: HashSet<String> = HashSet::new();
            if let Some(subs) = inner.topic_to_sessions.get(topic) {
                set.extend(subs.iter().cloned());
            }
            if topic != "*" {
                if let Some(wild) = inner.topic_to_sessions.get("*") {
                    set.extend(wild.iter().cloned());
                }
            }
            set.into_iter().collect()
        };
        self.push_to_sessions(&sessions, method, params)
    }

    pub(crate) fn push(&self, session_id: &str, method: &str, params: Value) -> usize {
        self.push_to_sessions(&[session_id], method, params)
    }

    pub(crate) fn push_to_sessions<S: AsRef<str>>(&self, session_ids: &[S], method: &str, params: Value) -> usize {
        if session_ids.is_empty() {
            return 0;
        }
        let payload = json!({
            "jsonrpc": "2.0",
            "method": method,
            "params": params,
        })
        .to_string();
        let mut inner = self.inner.lock().unwrap();
        let mut target_keys: HashSet<String> = HashSet::new();
        for sid in session_ids {
            let s = sid.as_ref();
            if inner.streams.contains_key(s) {
                target_keys.insert(s.to_string());
            }
            if let Some(mcp_ids) = inner.logical_to_mcp.get(s) {
                for mcp_id in mcp_ids {
                    if inner.streams.contains_key(mcp_id) {
                        target_keys.insert(mcp_id.clone());
                    }
                }
            }
        }
        let mut delivered = 0;
        let mut closed = Vec::new();
        for key in target_keys {
            if let Some(stream) = inner.streams.get(&key) {
                match stream.tx.try_send(payload.clone()) {
                    Ok(()) => delivered += 1,
                    Err(mpsc::error::TrySendError::Closed(_)) => closed.push((key, stream.conn_id)),
                    Err(mpsc::error::TrySendError::Full(_)) => {
                        // Bounded channel full: drop rather than grow unbounded.
                    }
                }
            }
        }
        for (key, conn_id) in closed {
            if inner.streams.get(&key).is_some_and(|s| s.conn_id == conn_id) {
                inner.streams.remove(&key);
            }
        }
        delivered
    }
}

struct SseNotificationStream {
    hub: McpPushHub,
    key: String,
    conn_id: u64,
    rx: mpsc::Receiver<String>,
    cancelled: Pin<Box<WaitForCancellationFutureOwned>>,
}

impl Stream for SseNotificationStream {
    type Item = Result<Event, Infallible>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut TaskContext<'_>) -> Poll<Option<Self::Item>> {
        if self.cancelled.as_mut().poll(cx).is_ready() {
            return Poll::Ready(None);
        }
        match self.rx.poll_recv(cx) {
            Poll::Ready(Some(payload)) => Poll::Ready(Some(Ok(Event::default().data(payload)))),
            Poll::Ready(None) => Poll::Ready(None),
            Poll::Pending => Poll::Pending,
        }
    }
}

impl Drop for SseNotificationStream {
    fn drop(&mut self) {
        self.hub.close_stream(&self.key, self.conn_id);
    }
}

async fn handle_mcp_get(
    rt: Arc<Runtime>,
    sessions: Arc<LocalSessionManager>,
    stop: CancellationToken,
    req: Request,
) -> Response {
    let accept_sse = req
        .headers()
        .get(header::ACCEPT)
        .and_then(|v| v.to_str().ok())
        .is_some_and(|v| v.contains("text/event-stream"));
    if !accept_sse {
        return (StatusCode::NOT_ACCEPTABLE, "Not Acceptable: Client must accept text/event-stream").into_response();
    }
    let mcp_sid = req
        .headers()
        .get("mcp-session-id")
        .and_then(|v| v.to_str().ok())
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string);
    let logical_sid = req
        .headers()
        .get("x-emcp-session")
        .and_then(|v| v.to_str().ok())
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string);
    let stream_key = match (mcp_sid, logical_sid) {
        (Some(sid), logical) => {
            let exists = sessions.has_session(&Arc::<str>::from(sid.as_str())).await.unwrap_or(false);
            if !exists {
                return (StatusCode::NOT_FOUND, "Not Found: Session not found").into_response();
            }
            if let Some(l) = logical {
                rt.mcp_push.bind_session(&l, &sid);
            }
            sid
        }
        (None, Some(logical)) => logical,
        (None, None) => {
            return (StatusCode::BAD_REQUEST, "Bad Request: Mcp-Session-Id header is required").into_response();
        }
    };
    let (conn_id, rx) = rt.mcp_push.open_stream(stream_key.clone());
    let stream = SseNotificationStream {
        hub: rt.mcp_push.clone(),
        key: stream_key,
        conn_id,
        rx,
        cancelled: Box::pin(stop.cancelled_owned()),
    };
    let mut resp = Sse::new(stream).into_response();
    resp.headers_mut().insert(header::CACHE_CONTROL, HeaderValue::from_static("no-cache"));
    resp
}

async fn handle_mcp_delete(rt: Arc<Runtime>, svc: McpService, req: Request) -> Response {
    if let Some(sid) = req
        .headers()
        .get("mcp-session-id")
        .and_then(|v| v.to_str().ok())
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        rt.mcp_push.remove_session(sid);
    }
    svc.handle(req).await.map(Body::new)
}

// rmcp owns the HTTP response once dispatched. Inspect anonymous calls at the HTTP
// boundary using the same wire type and size limit as the transport.
async fn handle_mcp_post(rt: Arc<Runtime>, svc: McpService, req: Request, has_private_tools: bool) -> Response {
    let anonymous = crate::auth::anonymous_request(&req);
    let token_management = rt.config.framework.auth.api_tokens.enabled &&
        req.extensions().get::<Arc<crate::Principal>>().is_none_or(|p| !p.authenticated || p.api_token.is_some());
    if !(has_private_tools && anonymous || token_management) {
        return svc.handle(req).await.map(Body::new);
    }
    let (parts, body) = req.into_parts();
    let limit = rt.config.framework.server.max_body_bytes as usize;
    let Ok(bytes) = axum::body::to_bytes(body, limit).await else {
        return StatusCode::PAYLOAD_TOO_LARGE.into_response();
    };
    if let Ok(ClientJsonRpcMessage::Request(message)) = serde_json::from_slice(&bytes)
        && let ClientRequest::CallToolRequest(call) = message.request
    {
        if token_management && crate::api_tokens::jwt_only(&call.params.name) {
            return crate::rest::error_response(&rt,&crate::api_tokens::forbidden(), crate::RequestId::generate().as_str(),None);
        }
        if anonymous && rt.registry.by_tool(&call.params.name).is_some_and(|e| e.requires_auth) {
            return crate::auth::handler_challenge(&rt, &parts.headers, &call.params.name);
        }
    }
    svc.handle(Request::from_parts(parts, Body::from(bytes))).await.map(Body::new)
}

#[derive(Clone)]
pub(crate) struct McpServer {
    rt: Arc<Runtime>,
}

pub(crate) fn router(rt: Arc<Runtime>, stop: CancellationToken) -> MethodRouter {
    let session_manager = Arc::new(LocalSessionManager::default());
    let access = rt.config.framework.server.mcp.clone();
    let config = StreamableHttpServerConfig::default()
        .with_allowed_hosts(access.allowed_hosts.clone())
        .with_allowed_origins(access.allowed_origins.clone())
        .with_legacy_session_mode(rt.config.framework.server.mcp.session_mode != "stateless")
        .with_json_response(true)
        .with_sse_keep_alive(None)
        .with_cancellation_token(stop.clone())
        .with_max_request_body_bytes(rt.config.framework.server.max_body_bytes as usize);
    let server = McpServer { rt: rt.clone() };
    let svc = StreamableHttpService::new(move || Ok(server.clone()), session_manager.clone(), config);

    let (rt_get, sm_get, stop_get) = (rt.clone(), session_manager, stop);
    let has_private_tools = rt.registry.entries.iter().any(|e| e.requires_auth && e.tool_name.is_some());
    let (rt_del, svc_del) = (rt.clone(), svc.clone());
    let svc_post = svc.clone();

    MethodRouter::new()
        .get(move |req: Request| handle_mcp_get(rt_get.clone(), sm_get.clone(), stop_get.clone(), req))
        .delete(move |req: Request| handle_mcp_delete(rt_del.clone(), svc_del.clone(), req))
        .post(move |req: Request| handle_mcp_post(rt.clone(), svc_post.clone(), req, has_private_tools))
        .fallback(move |req: Request| {
            let svc = svc.clone();
            async move { svc.handle(req).await.map(Body::new) }
        })
        .layer(axum::middleware::from_fn(move |req: Request, next: axum::middleware::Next| {
            let result = crate::mcp_access::check(&access, req.uri(), req.headers());
            async move {
                match result {
                    Ok(()) => next.run(req).await,
                    Err(reason) => (StatusCode::FORBIDDEN, reason).into_response(),
                }
            }
        }))
}

fn object(v: &Value) -> Arc<Map<String, Value>> {
    Arc::new(match v {
        Value::Object(m) if m.get("type") == Some(&json!("object")) => m.clone(),
        _ => Map::from_iter([("type".to_string(), json!("object"))]),
    })
}

/// Builds a successful MCP `CallToolResult` per MCP 2025-11-25:
/// - JSON objects emit both `structuredContent` and text content via `CallToolResult::structured`.
/// - Non-object values (arrays, primitives) emit clean JSON text without `structuredContent`
///   (never wrapping in `{"value": ...}`).
fn tool_result(v: Value) -> CallToolResult {
    if v.is_object() {
        CallToolResult::structured(v)
    } else {
        let text = serde_json::to_string(&v).unwrap_or_else(|_| "null".to_string());
        CallToolResult::success(vec![ContentBlock::text(text)])
    }
}

/// Resolves `(caller_session, mcp_session_id)` for an MCP request.
///
/// Precedence for `caller_session`:
/// 1. `_meta["emcp/session"]`
/// 2. `X-EMCP-Session` HTTP header
/// 3. `Mcp-Session-Id` HTTP header (standard Streamable HTTP fallback)
fn resolve_mcp_session(
    meta: &Map<String, Value>,
    headers: Option<&axum::http::HeaderMap>,
) -> (Option<String>, Option<String>) {
    let mcp_session_id = headers
        .and_then(|h| h.get("mcp-session-id"))
        .and_then(|v| v.to_str().ok())
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string);
    let mut session = meta.get("emcp/session").and_then(|v| v.as_str()).map(str::to_string);
    if session.is_none() {
        session = headers
            .and_then(|h| h.get("x-emcp-session"))
            .and_then(|v| v.to_str().ok())
            .map(str::to_string);
    }
    if session.is_none() {
        session = mcp_session_id.clone();
    }
    (session, mcp_session_id)
}

fn spill_chunk_uri(ticket: &str, offset: u64) -> String {
    format!("emcp-task://chunk/{ticket}/{offset}")
}

impl McpServer {
    fn tools(&self) -> Vec<Tool> {
        let mut out = vec![];
        if self.rt.enable_api_discovery {
            out.push(Tool::new(
                "api_spec",
                "Discover this application's JSON API. Start with the operation index; pass operation_id for one operation's schemas, or include_openapi=true for the full OpenAPI 3.1 document.",
                object(&json!({
                    "type": "object",
                    "properties": {
                        "operation_id": {"type": "string", "description": "Return details for one operation"},
                        "include_openapi": {"type": "boolean", "description": "Include the full OpenAPI document"}
                    },
                    "additionalProperties": false
                })),
            ));
        }
        for e in &self.rt.registry.entries {
            let Some(name) = &e.tool_name else { continue };
            let mut t = Tool::new(name.clone(), e.description, object(&e.input_schema));
            let out_obj = e.output_schema.get("type") == Some(&json!("object"));
            if e.completion == Completion::LongRunning {
                if out_obj {
                    let mut o = e.output_schema.clone();
                    let defs = o.as_object_mut().and_then(|m| m.remove("$defs"));
                    if let Some(m) = o.as_object_mut() {
                        m.remove("$schema");
                    }
                    let mut spill_inner = crate::handler::schema_of::<crate::tasks::Spill>();
                    if let Some(m) = spill_inner.as_object_mut() {
                        m.remove("$schema");
                    }
                    let spill = json!({"type": "object", "properties": {"spill": spill_inner}, "required": ["spill"]});
                    // A task-unaware caller can also receive a working ticket. An application
                    // is free to return an object matching either framework shape.
                    let mut ticket = crate::handler::schema_of::<crate::TaskTicket>();
                    if let Some(m) = ticket.as_object_mut() {
                        m.remove("$schema");
                    }
                    let mut s = json!({"type": "object", "anyOf": [o, spill, ticket]});
                    if let Some(d) = defs {
                        s["$defs"] = d;
                    }
                    t.output_schema = Some(object(&s));
                }
                let mut meta = Map::new();
                meta.insert("io.modelcontextprotocol/tasks".into(), json!({"taskSupport": "required"}));
                meta.insert("emcp/long_running".into(), json!(true));
                t.meta = Some(MetaObject(meta));
            } else if out_obj {
                t.output_schema = Some(object(&e.output_schema));
            }
            out.push(t);
        }
        out
    }

    fn context(&self, meta: &Map<String, Value>, ctx: &McpContext<RoleServer>) -> Result<RequestContext, AppError> {
        let mut c = RequestContext::new(self.rt.clone(), Protocol::Mcp);
        let s = |k: &str| meta.get(k).and_then(|v| v.as_str()).map(str::to_string);
        if let Some(r) = s("emcp/request_id").filter(|r| !r.is_empty()) {
            c.request_id = RequestId::supplied(r);
        }
        c.correlation_id = s("emcp/correlation_id");
        c.trace = s("traceparent").and_then(|t| TraceParent::parse(&t));
        let parts = ctx.extensions.get::<axum::http::request::Parts>();
        let (session, mcp_session_id) = resolve_mcp_session(meta, parts.map(|p| &p.headers));
        c.mcp_session_id = mcp_session_id;
        if let Some(parts) = parts {
            if let Some(p) = parts.extensions.get::<Arc<crate::Principal>>() { c.principal = p.clone(); }
            if c.trace.is_none() {
                c.trace = parts.headers.get("traceparent").and_then(|v| v.to_str().ok()).and_then(TraceParent::parse);
            }
            for name in &self.rt.config.framework.server.context.metadata_headers {
                if let Some(v) = parts.headers.get(name.as_str()).and_then(|v| v.to_str().ok()) {
                    c.metadata.insert(name.to_ascii_lowercase(), v.to_string());
                }
            }
        }
        if let Some(sid) = session {
            let s = SessionId::new(sid)?;
            if let Some(mcp_sid) = &c.mcp_session_id {
                if s.as_str() != mcp_sid {
                    self.rt.mcp_push.bind_session(s.as_str(), mcp_sid);
                }
            }
            c.session = Some(s);
        }
        Ok(c)
    }

    fn error_result(&self, e: &AppError, rid: &str, tid: Option<&str>) -> CallToolResult {
        self.rt.count_error(crate::telemetry::RequestOutcome::from_status(e.http_status()), e.code.as_str());
        CallToolResult::structured_error(serde_json::to_value(e.envelope(rid, tid)).unwrap_or_default())
    }

    /// The CallToolResult for a finished task.
    fn task_call_result(ticket: &str, outcome: Option<TaskOutcome>) -> CallToolResult {
        match outcome {
            Some(TaskOutcome::Output(v)) => tool_result(v),
            Some(TaskOutcome::Spilled(sp)) => {
                let summary = format!("result spilled to {} ({} bytes, sha256 {}); summary: {}", sp.path.display(), sp.bytes, sp.sha256, sp.summary);
                let mut r = CallToolResult::structured(json!({"spill": sp}));
                r.meta = Some(MetaObject(Map::from_iter([("emcp/spilled".into(), json!(true))])));
                let mut link = Resource::new(format!("file://{}", sp.path.display()), "spilled-result");
                link.mime_type = Some("application/json".into());
                let chunk_uri = spill_chunk_uri(ticket, 0);
                let mut chunk = Resource::new(chunk_uri, "task-result-chunk");
                chunk.mime_type = Some("application/json".into());
                r.content = vec![ContentBlock::resource_link(link), ContentBlock::text(summary), ContentBlock::resource_link(chunk)];
                r
            }
            Some(TaskOutcome::Error(env)) => CallToolResult::structured_error(serde_json::to_value(env).unwrap_or_default()),
            None => CallToolResult::structured_error(json!({"error": {"code": "UNAVAILABLE", "message": "task was cancelled", "kind": "Unavailable", "details": {}, "request_id": "", "trace_id": null}})),
        }
    }

    async fn call(&self, entry: Arc<Entry>, ctx: RequestContext, args: Value, tasks_ok: bool) -> Result<CallToolResponse, McpError> {
        let rt = &self.rt;
        let span = tracing::info_span!("emcp.request", protocol = "mcp", subject = ctx.principal().subject.as_str(), handler = entry.name,
            session = ctx.session.as_ref().map(|s| s.as_str()).unwrap_or(""), request_id = %ctx.request_id,
            outcome = tracing::field::Empty, correlation_id = ctx.correlation_id.as_deref().unwrap_or(""), trace_id = tracing::field::Empty);
        crate::telemetry::set_parent(&span, ctx.trace.as_ref());
        let tid = crate::telemetry::trace_id(&span, ctx.trace.as_ref());
        if let Some(t) = &tid {
            span.record("trace_id", t.as_str());
        }
        rt.counters.requests.fetch_add(1, Ordering::Relaxed);
        let started = std::time::Instant::now();
        let mut rec = RecordOnDrop {
            hist: rt.request_duration.clone(),
            started,
            handler: entry.name,
            outcome: crate::telemetry::RequestOutcome::Failed,
        };
        let rid = ctx.request_id.id.clone();
        let corr = ctx.correlation_id.clone();
        let session = ctx.session.as_ref().map(|s| s.as_str().to_string());
        let principal = ctx.principal.clone();
        let mut outcome = crate::telemetry::RequestOutcome::Ok;
        let mut err_code: Option<String> = None;
        let mut protocol_error = None;
        let resp: CallToolResponse = if let Some(e) = crate::auth::authorize(rt, ctx.principal(), &entry, &args) {
            outcome = crate::telemetry::record_error(&span, &e);
            err_code = Some(e.code.as_str().to_string());
            self.error_result(&e, &rid, tid.as_deref()).into()
        } else if entry.completion == Completion::LongRunning {
            if entry.session == crate::SessionUse::Required && ctx.session.is_none() {
                let e = AppError::session_required();
                outcome = crate::telemetry::record_error(&span, &e);
                err_code = Some(e.code.as_str().to_string());
                self.error_result(&e, &rid, tid.as_deref()).into()
            } else {
                let session = ctx.session.clone();
                let subject = ctx.principal().subject.clone();
                match rt.tasks.submit(entry.clone(), ctx, args).await {
                    Err(e) => {
                        outcome = crate::telemetry::record_error(&span, &e);
                        err_code = Some(e.code.as_str().to_string());
                        self.error_result(&e, &rid, tid.as_deref()).into()
                    }
                    Ok(ticket) => {
                        if tasks_ok {
                            let st = rt.tasks.status(&ticket.ticket, &subject, session.as_ref()).ok();
                            let now = st.as_ref().map(|s| s.created_at.clone()).unwrap_or_default();
                            let task = Task::new(ticket.ticket.clone(), rmcp::model::TaskStatus::Working, now.clone(), now)
                                .with_poll_interval_ms(ticket.poll_after_ms as u64)
                                .with_ttl_ms(rt.config.framework.tasks.retention);
                            CallToolResponse::Task(CreateTaskResult::new(task))
                        } else {
                            // Clients without the MCP tasks extension: wait up to tasks.wait.max, else hand back
                            // the ticket with links for MCP and REST callers.
                            match rt.tasks.result(&ticket.ticket, &subject, session.as_ref(), rt.tasks.inner.wait_max).await {
                                Ok(Ok(r)) => {
                                    if let Some((class, code, message)) = match &r.result {
                                        Some(TaskOutcome::Error(env)) => Some((crate::telemetry::RequestOutcome::from_error_kind(&env.error.kind),
                                            env.error.code.as_str(), env.error.message.as_str())),
                                        None => Some((crate::telemetry::RequestOutcome::Failed, "UNAVAILABLE", "task was cancelled")),
                                        _ => None,
                                    } {
                                        outcome = class;
                                        outcome.record(&span, message);
                                        rt.count_error(outcome, code);
                                        err_code = Some(code.to_owned());
                                    }
                                    Self::task_call_result(&r.ticket, r.result).into()
                                },
                                Ok(Err(_)) => {
                                    let mut r = CallToolResult::structured(serde_json::to_value(&ticket).unwrap_or_default());
                                    let uri = format!("emcp-task://result/{}", ticket.ticket);
                                    let rest = format!("/_emcp/tasks/{}/result", ticket.ticket);
                                    let links = json!({"result_uri": uri, "result_path": rest});
                                    r.meta = Some(MetaObject(Map::from_iter([("emcp/task".into(), links)])));
                                    let mut link = Resource::new(&uri, "task-result");
                                    link.mime_type = Some("application/json".into());
                                    r.content = vec![
                                        ContentBlock::text(format!("Still working. Read {uri} over MCP or GET {rest} over REST with the same session.")),
                                        ContentBlock::resource_link(link),
                                    ];
                                    r.into()
                                }
                                Err(e) => {
                                    outcome = crate::telemetry::record_error(&span, &e);
                                    err_code = Some(e.code.as_str().to_string());
                                    self.error_result(&e, &rid, tid.as_deref()).into()
                                }
                            }
                        }
                    }
                }
            }
        } else {
            let input = args.clone();
            match entry.invoke(ctx, args).instrument(span.clone()).await {
                Ok(out) => entry.erased.mcp_result(&input, tool_result(out.value)).into(),
                Err(e) => {
                    outcome = crate::telemetry::record_error(&span, &e);
                    err_code = Some(e.code.as_str().to_string());
                    protocol_error=entry.erased.mcp_protocol_error(&input,&e);
                    let result=self.error_result(&e,&rid,tid.as_deref());
                    if protocol_error.is_some(){result.into()}else{entry.erased.mcp_result(&input,result).into()}
                }
            }
        };
        let elapsed_ms = started.elapsed().as_millis() as u64;
        crate::telemetry::RequestLog {
            protocol: "mcp",
            handler: entry.name,
            session: session.as_deref(),
            status: None,
            request_id: &rid,
            correlation_id: corr.as_deref(),
            trace_id: tid.as_deref(),
            duration_ms: elapsed_ms,
        }
        .emit(&span, outcome, err_code.as_deref());
        rec.outcome = outcome;
        if outcome == crate::telemetry::RequestOutcome::Ok
            && let Some(obs) = &rt.mcp_observer
        {
            obs(principal, "tools/call").await;
        }
        match protocol_error {Some(error)=>Err(error),None=>Ok(resp)}
    }
}

fn meta_of(ctx: &McpContext<RoleServer>, extra: Option<&Map<String, Value>>) -> Map<String, Value> {
    let mut m: Map<String, Value> = extra.cloned().unwrap_or_default();
    m.extend((ctx.meta.0).0.clone());
    m
}

impl ServerHandler for McpServer {
    fn get_info(&self) -> ServerConfig {
        let mut caps = ServerCapabilities::builder().enable_tools().enable_resources().enable_tasks().build();
        if self.rt.skill_catalog.is_some() {
            caps.extensions.get_or_insert_with(Default::default).insert(crate::skills::EXT.into(), Map::new());
        }
        let mut config = ServerConfig::new(caps).with_server_info(Implementation::new(self.rt.identity.name, self.rt.identity.version));
        config.instructions = self.rt.instructions.clone();
        config
    }

    async fn list_tools(&self, _r: Option<PaginatedRequestParams>, c: McpContext<RoleServer>) -> Result<ListToolsResult, McpError> {
        let mut r = ListToolsResult::default();
        r.tools = self.tools();
        if let Some(obs) = &self.rt.mcp_observer {
            let principal = c
                .extensions
                .get::<axum::http::request::Parts>()
                .and_then(|p| p.extensions.get::<Arc<crate::Principal>>())
                .cloned()
                .unwrap_or_else(|| Arc::new(crate::Principal::local(&self.rt.config.framework.auth.default_user)));
            obs(principal, "tools/list").await;
        }
        Ok(r)
    }

    async fn call_tool(&self, request: CallToolRequestParams, context: McpContext<RoleServer>) -> Result<CallToolResponse, McpError> {
        if self.rt.enable_api_discovery && request.name == "api_spec" {
            let args = request.arguments.unwrap_or_default();
            let operation_id = args.get("operation_id").and_then(Value::as_str);
            let include_openapi = args.get("include_openapi").and_then(Value::as_bool).unwrap_or(false);
            let operations = self.rt.registry.entries.iter().filter_map(|entry| {
                let (method, path) = entry.rest_route.as_ref()?;
                if operation_id.is_some_and(|id| id != entry.name) { return None; }
                Some(json!({
                    "operation_id": entry.name,
                    "method": method.as_str(),
                    "path": path,
                    "summary": entry.description,
                    "mcp_tool": entry.tool_name,
                    "requires_auth": entry.requires_auth
                }))
            }).collect::<Vec<_>>();
            if operation_id.is_some() && operations.is_empty() {
                return Err(McpError::invalid_params(format!("unknown REST operation_id {}", operation_id.unwrap()), None));
            }
            let mut response = json!({"operations": operations, "openapi_uri": "emcp://openapi"});
            if let Some(id) = operation_id {
                let entry = self.rt.registry.entries.iter().find(|entry| entry.name == id && entry.rest_route.is_some()).unwrap();
                let (method, path) = entry.rest_route.as_ref().unwrap();
                response["operation"] = json!({
                    "operation_id": entry.name,
                    "method": method.as_str(),
                    "path": path,
                    "summary": entry.description,
                    "mcp_tool": entry.tool_name,
                    "requires_auth": entry.requires_auth,
                    "success_status": entry.success_status.as_u16(),
                    "input_schema": entry.input_schema,
                    "output_schema": entry.output_schema
                });
            }
            if include_openapi { response["openapi"] = self.rt.openapi_document(); }
            return Ok(tool_result(response).into());
        }
        let Some(entry) = self.rt.registry.by_tool(&request.name).cloned() else {
            return Err(McpError::invalid_params(format!("unknown tool {}", request.name), None));
        };
        let tasks_ok = context.client_capabilities().is_some_and(|c| c.supports_tasks());
        let req_meta = request.meta.as_ref().map(|m| (m.0).0.clone());
        let meta = meta_of(&context, req_meta.as_ref());
        let ctx = match self.context(&meta, &context) {
            Ok(c) => c,
            Err(e) => {
                let rid = RequestId::generate();
                return Ok(self.error_result(&e, rid.as_str(), None).into());
            }
        };
        let args = Value::Object(request.arguments.clone().unwrap_or_default());
        self.call(entry, ctx, args, tasks_ok).await
    }

    async fn get_task(&self, request: GetTaskParams, context: McpContext<RoleServer>) -> Result<GetTaskResult, McpError> {
        let meta = meta_of(&context, None);
        let ctx = self.context(&meta, &context).map_err(|e| McpError::invalid_params(e.message, None))?;
        let ticket = request.task_id.clone();
        let st = self.rt.tasks.status_any(&ticket, &ctx.principal().subject, ctx.session.as_ref()).await.map_err(|e| McpError::invalid_params(e.message, Some(json!({"code": e.code.as_str()}))))?;
        let mut task = Task::new(ticket.clone(), rmcp::model::TaskStatus::Working, st.created_at.clone(), st.updated_at.clone())
            .with_poll_interval_ms(250)
            .with_ttl_ms(self.rt.config.framework.tasks.retention);
        task.status_message = None;
        let payload = match st.status {
            TaskState::Working => TaskPayload::Working,
            TaskState::Cancelled => TaskPayload::Cancelled,
            TaskState::Completed | TaskState::Failed => {
                let r = self.rt.tasks.result(&ticket, &ctx.principal().subject, ctx.session.as_ref(), Duration::ZERO).await.map_err(|e| McpError::invalid_params(e.message, None))?;
                let res = match r {
                    Ok(r) => Self::task_call_result(&r.ticket, r.result),
                    Err(_) => return Ok(GetTaskResult::new(DetailedTask::new(task, TaskPayload::Working))),
                };
                let obj = serde_json::to_value(res).ok().and_then(|v| v.as_object().cloned()).unwrap_or_default();
                TaskPayload::Completed { result: obj }
            }
        };
        Ok(GetTaskResult::new(DetailedTask::new(task, payload)))
    }

    async fn cancel_task(&self, request: CancelTaskParams, context: McpContext<RoleServer>) -> Result<(), McpError> {
        let meta = meta_of(&context, None);
        let ctx = self.context(&meta, &context).map_err(|e| McpError::invalid_params(e.message, None))?;
        self.rt.tasks.cancel_any(&request.task_id, &ctx.principal().subject, ctx.session.as_ref()).await.map_err(|e| McpError::invalid_params(e.message, None))?;
        Ok(())
    }

    async fn on_custom_request(&self, request: CustomRequest, _: McpContext<RoleServer>) -> Result<CustomResult, McpError> {
        let Some(catalog) = &self.rt.skill_catalog else {
            return Err(McpError::new(ErrorCode::METHOD_NOT_FOUND, request.method, None));
        };
        catalog.request(request, self.rt.auth.is_some())
    }

    async fn list_resources(&self, _r: Option<PaginatedRequestParams>, _c: McpContext<RoleServer>) -> Result<ListResourcesResult, McpError> {
        let mut out = ListResourcesResult::default();
        let skills = if let Some(catalog) = &self.rt.skill_catalog {
            catalog.resources().collect::<Vec<_>>()
        } else {
            self.rt.skills.iter().map(|s| {
                let mut r = Resource::new(format!("skill://{}/SKILL.md", s.name), s.name);
                r.description = Some(s.summary.to_string());
                r.mime_type = Some("text/markdown".into());
                r
            }).collect()
        };
        out.resources = skills.into_iter()
            .chain((self.rt.enable_api_discovery && !self.rt.resources.iter().any(|x| x.uri == "emcp://openapi")).then(|| {
                let mut r = Resource::new("emcp://openapi", "openapi");
                r.description = Some("OpenAPI 3.1 document for this application's registered REST operations".into());
                r.mime_type = Some("application/json".into());
                r
            }))
            .chain(self.rt.resources.iter().map(|x| {
                let mut r = Resource::new(x.uri, x.name);
                r.description = Some(x.description.to_string());
                r.mime_type = Some(x.mime.to_string());
                r
            }))
            .collect();
        Ok(out)
    }

    async fn read_resource(&self, request: ReadResourceRequestParams, context: McpContext<RoleServer>) -> Result<ReadResourceResponse, McpError> {
        let uri = request.uri.as_str();
        if self.rt.enable_api_discovery && uri == "emcp://openapi" && !self.rt.resources.iter().any(|x| x.uri == uri) {
            return Ok(ReadResourceResult::new(vec![ResourceContents::text(self.rt.openapi_document().to_string(), uri).with_mime_type("application/json")]).into());
        }
        if let Some(content) = self.rt.skill_catalog.as_ref().and_then(|cat| cat.read(uri)) {
            let scope = if self.rt.auth.is_some() { CacheScope::Private } else { CacheScope::Public };
            return Ok(ReadResourceResult::new(vec![content]).with_ttl_ms(0).with_cache_scope(scope).into());
        }
        if let Some(name) = uri.strip_prefix("skill://").and_then(|s| s.strip_suffix("/SKILL.md")) {
            if let Some(s) = self.rt.skills.iter().find(|s| s.name == name) {
                return Ok(ReadResourceResult::new(vec![ResourceContents::text(crate::skills::skill_md(s), uri).with_mime_type("text/markdown")]).into());
            }
        }
        if let Some(chunk) = uri.strip_prefix("emcp-task://chunk/") {
            use base64::{Engine, engine::general_purpose::STANDARD};
            let (ticket, offset) = chunk.split_once('/').ok_or_else(|| McpError::invalid_params("expected a ticket and byte offset", None))?;
            let offset = offset.parse::<u64>().map_err(|_| McpError::invalid_params("invalid byte offset", None))?;
            let ctx = self.context(&meta_of(&context, None), &context).map_err(|e| McpError::invalid_params(e.message, None))?;
            let (bytes, total) = self.rt.tasks.spill_chunk(ticket, &ctx.principal().subject, ctx.session.as_ref(), offset).await
                .map_err(|e| match e.code.as_str() {
                    "NOT_FOUND" => McpError::resource_not_found(e.message, None),
                    "INVALID_INPUT" => McpError::invalid_params(e.message, None),
                    _ => McpError::internal_error("task result read failed", None),
                })?;
            let end = offset + bytes.len() as u64;
            let next_uri = (end < total).then(|| spill_chunk_uri(ticket, end));
            let body = json!({"offset": offset, "total_bytes": total, "data": STANDARD.encode(bytes), "next_uri": next_uri});
            return Ok(ReadResourceResult::new(vec![ResourceContents::text(body.to_string(), uri).with_mime_type("application/json")]).into());
        }
        if let Some(x) = self.rt.resources.iter().find(|x| x.uri == uri) {
            return Ok(ReadResourceResult::new(vec![ResourceContents::text((x.read)(), uri).with_mime_type(x.mime)]).into());
        }
        if let Some(ticket) = uri.strip_prefix("emcp-task://result/") {
            let ctx = self.context(&meta_of(&context, None), &context)
                .map_err(|e| McpError::invalid_params(e.message, None))?;
            let result = self.rt.tasks.result(ticket, &ctx.principal().subject, ctx.session.as_ref(), Duration::ZERO)
                .await.map_err(|e| {
                    if e.code.as_str() == "NOT_FOUND" {
                        McpError::resource_not_found(e.message, None)
                    } else {
                        McpError::internal_error(e.message, Some(json!({"code": e.code.as_str()})))
                    }
                })?;
            let body = match result {
                Ok(done) => {
                    let mut body = serde_json::to_value(&done).map_err(|e| McpError::internal_error(e.to_string(), None))?;
                    if matches!(done.result, Some(TaskOutcome::Spilled(_))) {
                        body["chunk_uri"] = json!(spill_chunk_uri(ticket, 0));
                    }
                    serde_json::to_string(&body)
                },
                Err(working) => serde_json::to_string(&working),
            }.map_err(|e| McpError::internal_error(e.to_string(), None))?;
            return Ok(ReadResourceResult::new(vec![ResourceContents::text(body, uri).with_mime_type("application/json")]).into());
        }
        Err(McpError::resource_not_found(format!("unknown resource {uri}"), None))
    }
}

/// Records `emcp.request.duration` for an MCP call when the call future completes.
struct RecordOnDrop {
    hist: opentelemetry::metrics::Histogram<f64>,
    started: std::time::Instant,
    handler: &'static str,
    outcome: crate::telemetry::RequestOutcome,
}
impl Drop for RecordOnDrop {
    fn drop(&mut self) {
        self.hist.record(
            self.started.elapsed().as_secs_f64() * 1000.0,
            &[
                opentelemetry::KeyValue::new("protocol", "mcp"),
                opentelemetry::KeyValue::new("handler", self.handler),
                opentelemetry::KeyValue::new("outcome", self.outcome.metric_label()),
            ],
        );
    }
}

#[cfg(test)]
mod tests {
    use super::resolve_mcp_session;
    use axum::http::{HeaderMap, HeaderValue};
    use serde_json::{Map, json};

    #[test]
    fn scalar_and_null_tool_results_round_trip_as_json_text() {
        for value in [json!(null), json!(false), json!(2), json!("two")] {
            let result = serde_json::to_value(super::tool_result(value.clone())).unwrap();
            assert!(result.get("structuredContent").is_none());
            let decoded: serde_json::Value = serde_json::from_str(result["content"][0]["text"].as_str().unwrap()).unwrap();
            assert_eq!(decoded, value);
        }
    }

    #[test]
    fn resolve_mcp_session_precedence_and_missing() {
        // Missing all three -> None (triggers SESSION_REQUIRED on stateful handlers).
        let empty_meta = Map::new();
        let empty_headers = HeaderMap::new();
        assert_eq!(resolve_mcp_session(&empty_meta, Some(&empty_headers)), (None, None));
        assert_eq!(resolve_mcp_session(&empty_meta, None), (None, None));

        // Blank Mcp-Session-Id is ignored -> None.
        let mut blank_headers = HeaderMap::new();
        blank_headers.insert("mcp-session-id", HeaderValue::from_static("   "));
        assert_eq!(resolve_mcp_session(&empty_meta, Some(&blank_headers)), (None, None));

        // Standard Streamable HTTP fallback: only Mcp-Session-Id.
        let mut h_mcp = HeaderMap::new();
        h_mcp.insert("Mcp-Session-Id", HeaderValue::from_static("mcp-abc"));
        assert_eq!(
            resolve_mcp_session(&empty_meta, Some(&h_mcp)),
            (Some("mcp-abc".into()), Some("mcp-abc".into()))
        );

        // X-EMCP-Session overrides Mcp-Session-Id.
        let mut h_both = h_mcp.clone();
        h_both.insert("X-EMCP-Session", HeaderValue::from_static("hdr-sess"));
        assert_eq!(
            resolve_mcp_session(&empty_meta, Some(&h_both)),
            (Some("hdr-sess".into()), Some("mcp-abc".into()))
        );

        // _meta["emcp/session"] overrides both X-EMCP-Session and Mcp-Session-Id.
        let mut meta = Map::new();
        meta.insert("emcp/session".into(), json!("meta-sess"));
        assert_eq!(
            resolve_mcp_session(&meta, Some(&h_both)),
            (Some("meta-sess".into()), Some("mcp-abc".into()))
        );
    }
}
