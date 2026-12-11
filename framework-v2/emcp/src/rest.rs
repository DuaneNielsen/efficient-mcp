//! REST adapter on axum: application routes and the `/_emcp` framework routes.
//!
//! Memory: a request body is read up to `server.max_body_bytes` and dropped at response.

use crate::context::{Protocol, RequestContext, RequestId, SessionId, TraceParent};
use crate::error::{AppError, ErrorCode, ErrorKind};
use crate::handler::{Completion, Entry};
use crate::http_hooks::HttpHookRequest;
use crate::runtime::Runtime;
use axum::Router;
use axum::body::{Body, HttpBody};
use http_body_util::BodyExt;
use axum::extract::{Path, Query, Request, State};
use axum::http::{HeaderMap, Method, StatusCode, header};
use axum::response::{IntoResponse, Response};
use axum::routing::{MethodFilter, MethodRouter, get, post};
use serde_json::{Map, Value, json};
use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::{Duration, Instant};
use tracing::Instrument;

/// Exact-size bodies can be measured immediately. For a streaming custom route, count
/// data frames as they pass through and publish the final count when its body closes.
fn measure_response(resp: Response, span: tracing::Span, is_head: bool) -> Response {
    if span.is_disabled() {
        return resp;
    }
    if is_head || resp.status().is_informational() || matches!(resp.status(), StatusCode::NO_CONTENT | StatusCode::NOT_MODIFIED) {
        span.record("response_bytes", 0_i64);
        return resp;
    }
    if let Some(bytes) = resp.body().size_hint().exact() {
        span.record("response_bytes", i64::try_from(bytes).unwrap_or(i64::MAX));
        return resp;
    }
    struct Count {
        span: tracing::Span,
        bytes: i64,
    }
    impl Count {
        fn add(&mut self, bytes: usize) { self.bytes = self.bytes.saturating_add(bytes as i64); }
    }
    impl Drop for Count {
        fn drop(&mut self) {
            self.span.record("response_bytes", self.bytes);
        }
    }
    let mut count = Count { span, bytes: 0 };
    resp.map(|body| Body::new(body.map_frame(move |frame| {
        if let Some(data) = frame.data_ref() {
            count.add(data.len());
        }
        frame
    })))
}

fn json_response(status: StatusCode, v: &Value) -> Response {
    (status, [(header::CONTENT_TYPE, "application/json")], v.to_string()).into_response()
}

pub(crate) fn error_response(rt: &Runtime, e: &AppError, request_id: &str, trace_id: Option<&str>) -> Response {
    rt.counters.error(e.code.as_str());
    rt.request_errors.add(1, &[opentelemetry::KeyValue::new("code", e.code.as_str().to_string())]);
    let env = serde_json::to_value(e.envelope(request_id, trace_id)).unwrap_or(Value::Null);
    json_response(e.http_status(), &env)
}

/// Builds the request context from REST headers.
pub(crate) fn context_from_headers(rt: &Arc<Runtime>, headers: &HeaderMap, protocol: Protocol) -> Result<RequestContext, (AppError, RequestId)> {
    let mut ctx = RequestContext::new(rt.clone(), protocol);
    let h = |n: &str| headers.get(n).and_then(|v| v.to_str().ok()).map(str::to_string);
    if let Some(r) = h("x-request-id").filter(|r| !r.is_empty() && r.len() <= 256) {
        ctx.request_id = RequestId::supplied(r);
    }
    ctx.correlation_id = h("x-correlation-id").filter(|c| !c.is_empty() && c.len() <= 256);
    ctx.trace = h("traceparent").and_then(|t| TraceParent::parse(&t));
    for name in &rt.config.framework.server.context.metadata_headers {
        if let Some(v) = h(&name.to_ascii_lowercase()) {
            ctx.metadata.insert(name.to_ascii_lowercase(), v);
        }
    }
    if let Some(raw) = headers.get("x-emcp-session") {
        let s = raw.to_str().map_err(|_| (AppError::invalid_input("malformed session id"), ctx.request_id.clone()))?;
        ctx.session = Some(SessionId::new(s).map_err(|e| (e, ctx.request_id.clone()))?);
    }
    Ok(ctx)
}

/// Turns a flat query string into a JSON object, typing each value by the input schema.
fn query_to_json(entry: &Entry, query: &str) -> Value {
    typed_pairs(entry, url::form_urlencoded::parse(query.as_bytes()).map(|(k, v)| (k.to_string(), v.to_string())))
}

/// Builds a JSON object from string pairs (query string or path parameters), typing each value by the input schema.
fn typed_pairs(entry: &Entry, pairs: impl Iterator<Item = (String, String)>) -> Value {
    let props = entry.input_schema.get("properties").and_then(|p| p.as_object()).cloned().unwrap_or_default();
    let mut out = Map::new();
    for (k, v) in pairs {
        let (k, v) = (k.as_str(), v.as_str());
        let ty = props.get(k).map(|p| type_of(&entry.input_schema, p)).unwrap_or_default();
        let val = if ty.contains(&"integer") {
            v.parse::<i64>().map(Value::from).unwrap_or(Value::String(v.to_string()))
        } else if ty.contains(&"number") {
            v.parse::<f64>().ok().and_then(|f| serde_json::Number::from_f64(f).map(Value::Number)).unwrap_or(Value::String(v.to_string()))
        } else if ty.contains(&"boolean") {
            v.parse::<bool>().map(Value::Bool).unwrap_or(Value::String(v.to_string()))
        } else {
            Value::String(v.to_string())
        };
        out.insert(k.to_string(), val);
    }
    Value::Object(out)
}

fn type_of<'a>(root: &'a Value, p: &'a Value) -> Vec<&'a str> {
    if let Some(r) = p.get("$ref").and_then(|r| r.as_str()) {
        if let Some(d) = root.get("$defs").and_then(|d| d.get(r.trim_start_matches("#/$defs/"))) {
            return type_of(root, d);
        }
    }
    match p.get("type") {
        Some(Value::String(t)) => vec![t.as_str()],
        Some(Value::Array(a)) => a.iter().filter_map(|t| t.as_str()).collect(),
        _ => p
            .get("anyOf")
            .or_else(|| p.get("oneOf"))
            .and_then(|a| a.as_array())
            .map(|a| a.iter().flat_map(|x| type_of(root, x)).collect())
            .unwrap_or_default(),
    }
}

/// Runs one entry for an inbound request with the request span, metrics and error mapping.
pub(crate) async fn serve_entry(rt: Arc<Runtime>, entry: Arc<Entry>, ctx: RequestContext, input: Value, is_head: bool) -> Response {
    let span = tracing::info_span!("emcp.request", protocol = ctx.protocol.as_str(), subject = ctx.principal().subject.as_str(), handler = entry.name,
        session = ctx.session.as_ref().map(|s| s.as_str()).unwrap_or(""), request_id = %ctx.request_id,
        correlation_id = ctx.correlation_id.as_deref().unwrap_or(""), trace_id = tracing::field::Empty, response_bytes = tracing::field::Empty);
    crate::telemetry::set_parent(&span, ctx.trace.as_ref());
    let tid = crate::telemetry::trace_id(&span, ctx.trace.as_ref());
    if let Some(t) = &tid {
        span.record("trace_id", t.as_str());
    }
    let started = Instant::now();
    rt.counters.requests.fetch_add(1, Ordering::Relaxed);
    let rid = ctx.request_id.id.clone();
    let corr = ctx.correlation_id.clone();
    let session = ctx.session.as_ref().map(|s| s.as_str().to_string());
    let proto = ctx.protocol.as_str();
    let mut err_code: Option<String> = None;
    let resp = if let Some(e) = crate::auth::authorize(&rt, ctx.principal(), &entry, &input) {
        crate::telemetry::record_error(&span, &e);
        err_code = Some(e.code.as_str().to_string());
        error_response(&rt, &e, &rid, tid.as_deref())
    } else if entry.completion == Completion::LongRunning {
        if entry.session == crate::SessionUse::Required && ctx.session.is_none() {
            let e = AppError::session_required();
            crate::telemetry::record_error(&span, &e);
            err_code = Some(e.code.as_str().to_string());
            error_response(&rt, &e, &rid, tid.as_deref())
        } else {
            match rt.tasks.submit(entry.clone(), ctx, input).await {
                Ok(t) => {
                    let mut r = json_response(StatusCode::ACCEPTED, &serde_json::to_value(&t).unwrap_or_default());
                    if let Ok(v) = format!("/_emcp/tasks/{}", t.ticket).parse() {
                        r.headers_mut().insert(header::LOCATION, v);
                    }
                    r
                }
                Err(e) => {
                    crate::telemetry::record_error(&span, &e);
                    err_code = Some(e.code.as_str().to_string());
                    error_response(&rt, &e, &rid, tid.as_deref())
                }
            }
        }
    } else {
        match entry.invoke(ctx, input).instrument(span.clone()).await {
            Ok(out) => json_response(out.status.unwrap_or(entry.success_status), &out.value),
            Err(e) => {
                crate::telemetry::record_error(&span, &e);
                err_code = Some(e.code.as_str().to_string());
                error_response(&rt, &e, &rid, tid.as_deref())
            }
        }
    };
    let elapsed_ms = started.elapsed().as_millis() as u64;
    if let Some(code) = err_code {
        tracing::warn!(
            target: "emcp",
            parent: &span,
            event = "request",
            protocol = proto,
            handler = entry.name,
            session = session.as_deref().unwrap_or(""),
            status = resp.status().as_u16(),
            outcome = "error",
            error_code = %code,
            request_id = %rid,
            correlation_id = corr.as_deref().unwrap_or(""),
            trace_id = tid.as_deref().unwrap_or(""),
            duration_ms = elapsed_ms,
            "request"
        );
    } else {
        tracing::info!(
            target: "emcp",
            parent: &span,
            event = "request",
            protocol = proto,
            handler = entry.name,
            session = session.as_deref().unwrap_or(""),
            status = resp.status().as_u16(),
            outcome = "ok",
            request_id = %rid,
            correlation_id = corr.as_deref().unwrap_or(""),
            trace_id = tid.as_deref().unwrap_or(""),
            duration_ms = elapsed_ms,
            "request"
        );
    }
    rt.counters.request_duration_ms_sum.fetch_add(elapsed_ms, Ordering::Relaxed);
    rt.request_duration.record(started.elapsed().as_secs_f64() * 1000.0, &[opentelemetry::KeyValue::new("protocol", "rest"), opentelemetry::KeyValue::new("handler", entry.name)]);
    measure_response(resp, span, is_head)
}

async fn app_route(rt: Arc<Runtime>, entry: Arc<Entry>, req: Request) -> Response {
    if entry.requires_auth && crate::auth::anonymous_request(&req) {
        return crate::auth::handler_challenge(&rt, req.headers(), entry.name);
    }
    let (parts, body) = req.into_parts();
    let ctx = match context_from_headers(&rt, &parts.headers, Protocol::Rest) {
        Ok(c) => c,
        Err((e, rid)) => return error_response(&rt, &e, rid.as_str(), None),
    };
    let limit = rt.config.framework.server.max_body_bytes as usize;
    let input = if parts.method == Method::GET || parts.method == Method::DELETE {
        query_to_json(&entry, parts.uri.query().unwrap_or(""))
    } else {
        let bytes = match axum::body::to_bytes(body, limit).await {
            Ok(b) => b,
            Err(_) => {
                let e = AppError::new(ErrorKind::InvalidInput, ErrorCode::PAYLOAD_TOO_LARGE, "request body too large")
                    .with_details(json!({"max_body_bytes": limit}));
                return error_response(&rt, &e, ctx.request_id.as_str(), None);
            }
        };
        if bytes.is_empty() {
            Value::Object(Map::new())
        } else {
            match serde_json::from_slice(&bytes) {
                Ok(v) => v,
                Err(_) => return error_response(&rt, &AppError::invalid_input("request body is not valid JSON"), ctx.request_id.as_str(), None),
            }
        }
    };
    // Path parameters (`/runs/{run_id}/complete`) are merged into the input and win over body or query fields.
    let mut input = input;
    let mut parts = parts;
    if let Ok(axum::extract::Path(params)) = <axum::extract::Path<Vec<(String, String)>> as axum::extract::FromRequestParts<()>>::from_request_parts(&mut parts, &()).await {
        if let (Value::Object(into), Value::Object(from)) = (&mut input, typed_pairs(&entry, params.into_iter())) {
            into.extend(from);
        }
    }
    serve_entry(rt, entry, ctx, input, parts.method == Method::HEAD).await
}

async fn events_route(State(rt): State<Arc<Runtime>>, headers: HeaderMap, axum::extract::Query(q): axum::extract::Query<std::collections::HashMap<String, String>>) -> Response {
    RequestContext::new(rt, Protocol::Rest).events().sse(&headers, q.get("key").cloned())
}

async fn health(State(rt): State<Arc<Runtime>>) -> Response {
    // 503 while draining so a load balancer or the other colour of a blue-green pair stops sending traffic.
    let status = if rt.health_str() == "draining" { StatusCode::SERVICE_UNAVAILABLE } else { StatusCode::OK };
    json_response(status, &json!({"status": rt.health_str(), "app": rt.identity.name, "version": rt.identity.version}))
}

async fn handlers(State(rt): State<Arc<Runtime>>) -> Response {
    let list: Vec<Value> = rt
        .registry
        .entries
        .iter()
        .map(|e| {
            let mut v = json!({"name": e.name, "description": e.description, "input_schema": e.input_schema, "output_schema": e.output_schema,
                "session": format!("{:?}", e.session), "completion": format!("{:?}", e.completion)});
            if let Some((m, p)) = &e.rest_route {
                v["rest"] = json!({"method": m.as_str(), "path": p});
            }
            if let Some(t) = &e.tool_name {
                v["mcp"] = json!({"tool": t});
            }
            v
        })
        .collect();
    json_response(StatusCode::OK, &Value::Array(list))
}

fn task_ctx(rt: &Arc<Runtime>, headers: &HeaderMap) -> Result<RequestContext, Response> {
    context_from_headers(rt, headers, Protocol::Rest).map_err(|(e, rid)| error_response(rt, &e, rid.as_str(), None))
}

async fn task_status(State(rt): State<Arc<Runtime>>, Path(t): Path<String>, headers: HeaderMap) -> Response {
    let ctx = match task_ctx(&rt, &headers) {
        Ok(c) => c,
        Err(r) => return r,
    };
    match rt.tasks.status_any(&t, &ctx.principal().subject, ctx.session.as_ref()).await {
        Ok(s) => json_response(StatusCode::OK, &serde_json::to_value(s).unwrap_or_default()),
        Err(e) => error_response(&rt, &e, ctx.request_id.as_str(), None),
    }
}

async fn task_cancel(State(rt): State<Arc<Runtime>>, Path(t): Path<String>, headers: HeaderMap) -> Response {
    let ctx = match task_ctx(&rt, &headers) {
        Ok(c) => c,
        Err(r) => return r,
    };
    match rt.tasks.cancel_any(&t, &ctx.principal().subject, ctx.session.as_ref()).await {
        Ok(s) => json_response(StatusCode::OK, &serde_json::to_value(s).unwrap_or_default()),
        Err(e) => error_response(&rt, &e, ctx.request_id.as_str(), None),
    }
}

async fn task_result(State(rt): State<Arc<Runtime>>, Path(t): Path<String>, Query(q): Query<HashMap<String, String>>, headers: HeaderMap) -> Response {
    let ctx = match task_ctx(&rt, &headers) {
        Ok(c) => c,
        Err(r) => return r,
    };
    let wait = q.get("wait_ms").and_then(|w| w.parse::<u64>().ok()).unwrap_or(0);
    match rt.tasks.result(&t, &ctx.principal().subject, ctx.session.as_ref(), Duration::from_millis(wait)).await {
        Ok(Ok(r)) => json_response(StatusCode::OK, &serde_json::to_value(r).unwrap_or_default()),
        Ok(Err(status)) => json_response(StatusCode::ACCEPTED, &serde_json::to_value(status).unwrap_or_default()),
        Err(e) => error_response(&rt, &e, ctx.request_id.as_str(), None),
    }
}

async fn serve_http_hook(State(rt): State<Arc<Runtime>>, Path(event): Path<String>, req: Request) -> Response {
    let (parts, body) = req.into_parts();
    let ctx = match context_from_headers(&rt, &parts.headers, Protocol::Hook) {
        Ok(c) => c,
        Err((e, rid)) => return error_response(&rt, &e, rid.as_str(), None),
    };
    let rid = ctx.request_id.id.clone();
    let Some(hook) = rt.http_hooks.iter().find(|h| h.event == event).cloned() else {
        return error_response(&rt, &AppError::not_found(format!("no HTTP hook registered for {event}")), &rid, None);
    };
    let limit = rt.config.framework.server.max_body_bytes as usize;
    let bytes = match axum::body::to_bytes(body, limit).await {
        Ok(b) => b,
        Err(_) => {
            let e = AppError::new(ErrorKind::InvalidInput, ErrorCode::PAYLOAD_TOO_LARGE, "request body too large")
                .with_details(json!({"max_body_bytes": limit}));
            return error_response(&rt, &e, &rid, None);
        }
    };
    let payload = if bytes.is_empty() {
        Value::Object(Map::new())
    } else {
        match serde_json::from_slice(&bytes) {
            Ok(v) => v,
            Err(_) => return error_response(&rt, &AppError::invalid_input("the hook body is not valid JSON"), &rid, None),
        }
    };
    let mut header_map = BTreeMap::new();
    for (k, v) in parts.headers.iter() {
        if let Ok(s) = v.to_str() {
            header_map.insert(k.as_str().to_string(), s.to_string());
        }
    }
    let span = tracing::info_span!(
        "emcp.http_hook",
        event = %event,
        subject = ctx.principal().subject.as_str(),
        session = ctx.session.as_ref().map(|s| s.as_str()).unwrap_or(""),
        request_id = %ctx.request_id,
        correlation_id = ctx.correlation_id.as_deref().unwrap_or(""),
        trace_id = tracing::field::Empty
    );
    crate::telemetry::set_parent(&span, ctx.trace.as_ref());
    let tid = crate::telemetry::trace_id(&span, ctx.trace.as_ref());
    if let Some(t) = &tid {
        span.record("trace_id", t.as_str());
    }
    let started = Instant::now();
    rt.counters.requests.fetch_add(1, Ordering::Relaxed);
    let corr = ctx.correlation_id.clone();
    let session = ctx.session.as_ref().map(|s| s.as_str().to_string());
    let hook_req = HttpHookRequest { event: event.clone(), headers: header_map, payload };
    let mut err_code: Option<String> = None;
    let resp = match (hook.handler)(ctx, hook_req).instrument(span.clone()).await {
        Ok(Some(r)) => json_response(StatusCode::OK, &r.to_wire_json(&event, hook.async_mode)),
        Ok(None) => json_response(StatusCode::OK, &json!({})),
        Err(e) => {
            crate::telemetry::record_error(&span, &e);
            err_code = Some(e.code.as_str().to_string());
            error_response(&rt, &e, &rid, tid.as_deref())
        }
    };
    let elapsed_ms = started.elapsed().as_millis() as u64;
    if let Some(code) = err_code {
        tracing::warn!(
            target: "emcp",
            parent: &span,
            event = "request",
            protocol = "hook",
            handler = %event,
            session = session.as_deref().unwrap_or(""),
            status = resp.status().as_u16(),
            outcome = "error",
            error_code = %code,
            request_id = %rid,
            correlation_id = corr.as_deref().unwrap_or(""),
            trace_id = tid.as_deref().unwrap_or(""),
            duration_ms = elapsed_ms,
            "request"
        );
    } else {
        tracing::info!(
            target: "emcp",
            parent: &span,
            event = "request",
            protocol = "hook",
            handler = %event,
            session = session.as_deref().unwrap_or(""),
            status = resp.status().as_u16(),
            outcome = "ok",
            request_id = %rid,
            correlation_id = corr.as_deref().unwrap_or(""),
            trace_id = tid.as_deref().unwrap_or(""),
            duration_ms = elapsed_ms,
            "request"
        );
    }
    rt.counters.request_duration_ms_sum.fetch_add(elapsed_ms, Ordering::Relaxed);
    rt.request_duration.record(
        started.elapsed().as_secs_f64() * 1000.0,
        &[opentelemetry::KeyValue::new("protocol", "hook"), opentelemetry::KeyValue::new("handler", event)],
    );
    resp
}

/// Shared runtime context handed to [`crate::AppBuilder::http_router`] builders.
///
/// Cloneable and `Send + Sync + 'static` so it can be passed directly to
/// `axum::Router::with_state(ctx)` or captured in custom route handlers.
#[derive(Clone)]
pub struct CustomHttpContext {
    pub(crate) rt: Arc<Runtime>,
}

impl CustomHttpContext {
    /// The application's shared SQLite document store.
    pub fn store(&self) -> &crate::Store {
        &self.rt.store
    }
    /// The event stream: publish events and serve SSE from custom routes.
    pub fn events(&self) -> crate::EventStream {
        self.context().events()
    }
    /// Looks up a portable database opened with StartContext::open_db.
    pub fn db(&self, name: &str) -> Option<crate::Db> {
        self.rt.app_dbs.lock().unwrap().get(name).cloned()
    }


    /// The application's session store.
    pub fn sessions(&self) -> &crate::Sessions {
        &self.rt.sessions
    }
    /// The application's subscription notifier.
    pub fn notifier(&self) -> &crate::Notifier {
        &self.rt.notifier
    }
    /// The application's outbound webhook client.
    pub fn webhooks(&self) -> &crate::Webhooks {
        &self.rt.webhooks
    }
    /// The application's OpenTelemetry meter helper.
    pub fn metrics(&self) -> &crate::Metrics {
        &self.rt.metrics
    }
    /// The application identity.
    pub fn identity(&self) -> &crate::AppIdentity {
        &self.rt.identity
    }
    /// The application name (`identity.name`).
    pub fn app_name(&self) -> &'static str {
        self.rt.identity.name
    }
    /// The resolved effective configuration.
    pub fn config(&self) -> &crate::EffectiveConfig {
        &self.rt.config
    }
    /// The validated `app` configuration section. Panics if `C` is not the declared type.
    pub fn app_config<C: 'static>(&self) -> &C {
        self.rt.app_config::<C>()
    }
    /// Builds a `Rest` [`RequestContext`] for store transactions and composed calls.
    pub fn context(&self) -> RequestContext {
        RequestContext::new(self.rt.clone(), Protocol::Rest)
    }
    /// Builds a `Rest` [`RequestContext`] populated from inbound HTTP headers
    /// (`X-Request-Id`, `X-Correlation-Id`, `traceparent`, `X-EMCP-Session`, metadata headers).
    pub fn context_from_headers(&self, headers: &HeaderMap) -> crate::AppResult<RequestContext> {
        context_from_headers(&self.rt, headers, Protocol::Rest).map_err(|(e, _)| e)
    }
    /// Invokes a registered [`crate::Handler`] directly in memory (protocol `Direct`).
    pub async fn call<H: crate::Handler>(&self, input: H::Input) -> crate::AppResult<H::Output> {
        RequestContext::new(self.rt.clone(), Protocol::Direct).call::<H>(input).await
    }
    /// Explicitly associates a logical caller session with an MCP transport `Mcp-Session-Id`.
    pub fn bind_mcp_session(&self, logical_session: &str, mcp_session_id: &str) {
        self.rt.mcp_push.bind_session(logical_session, mcp_session_id);
    }
    /// Returns the MCP transport `Mcp-Session-Id`s currently bound to `logical_session`.
    pub fn mcp_sessions_for(&self, logical_session: &str) -> Vec<String> {
        self.rt.mcp_push.sessions_for(logical_session)
    }
    #[allow(dead_code)]
    pub(crate) fn push_mcp_notification(&self, session_id: &str, method: &str, params: Value) -> usize {
        self.rt.mcp_push.push(session_id, method, params)
    }
    /// Pushes one JSON-RPC 2.0 notification to all open `GET /mcp` SSE streams matching any of
    /// `session_ids` (deduplicated per stream).
    pub fn push_mcp_to_sessions<S: AsRef<str>>(&self, session_ids: &[S], method: &str, params: Value) -> usize {
        self.rt.mcp_push.push_to_sessions(session_ids, method, params)
    }
    /// Subscribes `session_id` to `topic` for MCP SSE event fan-out.
    pub fn subscribe_session_to_topic(&self, session_id: &str, topic: &str) {
        self.rt.mcp_push.subscribe_topic(session_id, topic);
    }
    /// Unsubscribes `session_id` from `topic`.
    pub fn unsubscribe_session_from_topic(&self, session_id: &str, topic: &str) {
        self.rt.mcp_push.unsubscribe_topic(session_id, topic);
    }
    /// Returns the sorted list of session IDs currently subscribed to `topic`.
    pub fn topic_subscribers(&self, topic: &str) -> Vec<String> {
        self.rt.mcp_push.topic_subscribers(topic)
    }
    /// Registers a durable outbound webhook subscription in SQLite.
    pub async fn register_webhook(&self, input: crate::events::RegisterWebhookInput) -> crate::AppResult<crate::events::WebhookSubscription> {
        crate::events::register_webhook(&self.rt, input).await
    }
    /// Lists durable outbound webhook subscriptions.
    pub async fn list_webhooks(&self, topic: Option<&str>) -> crate::AppResult<Vec<crate::events::WebhookSubscription>> {
        crate::events::list_webhooks(&self.rt, topic).await
    }
    /// Deletes a durable outbound webhook subscription by id.
    pub async fn delete_webhook(&self, id: &str) -> crate::AppResult<bool> {
        crate::events::delete_webhook(&self.rt, id).await
    }
    /// Emits an event to subscribed MCP SSE sessions and matching durable webhooks.
    pub async fn emit_event(&self, topic: &str, event_type: &str, payload: Value) -> crate::AppResult<crate::events::EmitOutcome> {
        self.context().emit_event(topic, event_type, payload).await
    }
}

async fn trace_custom_http(
    State(rt): State<Arc<Runtime>>,
    req: Request,
    next: axum::middleware::Next,
) -> Response {
    let method = req.method().as_str().to_string();
    let path = req
        .extensions()
        .get::<axum::extract::MatchedPath>()
        .map(|p| p.as_str().to_string())
        .unwrap_or_else(|| req.uri().path().to_string());
    let handler_label = format!("{method} {path}");
    let headers = req.headers();
    let rid = headers
        .get("x-request-id")
        .and_then(|v| v.to_str().ok())
        .filter(|r| !r.is_empty() && r.len() <= 256)
        .map(str::to_string)
        .unwrap_or_else(|| RequestId::generate().id);
    let corr = headers
        .get("x-correlation-id")
        .and_then(|v| v.to_str().ok())
        .filter(|c| !c.is_empty() && c.len() <= 256)
        .map(str::to_string);
    let trace = headers
        .get("traceparent")
        .and_then(|v| v.to_str().ok())
        .and_then(TraceParent::parse);
    let session = headers
        .get("x-emcp-session")
        .and_then(|v| v.to_str().ok())
        .map(str::to_string);

    let span = tracing::info_span!(
        "emcp.request",
        protocol = "rest",
        handler = %handler_label,
        subject = req.extensions().get::<Arc<crate::Principal>>().map(|p| p.subject.as_str()),
        method = %method,
        path = %path,
        session = session.as_deref().unwrap_or(""),
        request_id = %rid,
        correlation_id = corr.as_deref().unwrap_or(""),
        trace_id = tracing::field::Empty,
        response_bytes = tracing::field::Empty
    );
    crate::telemetry::set_parent(&span, trace.as_ref());
    let tid = crate::telemetry::trace_id(&span, trace.as_ref());
    if let Some(t) = &tid {
        span.record("trace_id", t.as_str());
    }

    let started = Instant::now();
    rt.counters.requests.fetch_add(1, Ordering::Relaxed);
    let resp = next.run(req).instrument(span.clone()).await;
    let status = resp.status();
    let elapsed_ms = started.elapsed().as_millis() as u64;
    if status.is_server_error() {
        use tracing_opentelemetry::OpenTelemetrySpanExt as _;
        span.set_status(opentelemetry::trace::Status::error(format!("HTTP {}", status.as_u16())));
    }
    if status.is_client_error() || status.is_server_error() {
        tracing::warn!(
            target: "emcp",
            parent: &span,
            event = "request",
            protocol = "rest",
            handler = %handler_label,
            session = session.as_deref().unwrap_or(""),
            status = status.as_u16(),
            outcome = "error",
            request_id = %rid,
            correlation_id = corr.as_deref().unwrap_or(""),
            trace_id = tid.as_deref().unwrap_or(""),
            duration_ms = elapsed_ms,
            "request"
        );
    } else {
        tracing::info!(
            target: "emcp",
            parent: &span,
            event = "request",
            protocol = "rest",
            handler = %handler_label,
            session = session.as_deref().unwrap_or(""),
            status = status.as_u16(),
            outcome = "ok",
            request_id = %rid,
            correlation_id = corr.as_deref().unwrap_or(""),
            trace_id = tid.as_deref().unwrap_or(""),
            duration_ms = elapsed_ms,
            "request"
        );
    }
    rt.counters.request_duration_ms_sum.fetch_add(elapsed_ms, Ordering::Relaxed);
    rt.request_duration.record(
        started.elapsed().as_secs_f64() * 1000.0,
        &[
            opentelemetry::KeyValue::new("protocol", "rest"),
            opentelemetry::KeyValue::new("handler", handler_label),
        ],
    );
    measure_response(resp, span, method == "HEAD")
}

async fn not_found(State(rt): State<Arc<Runtime>>, headers: HeaderMap) -> Response {
    let rid = headers.get("x-request-id").and_then(|v| v.to_str().ok()).map(str::to_string).unwrap_or_else(|| RequestId::generate().id);
    error_response(&rt, &AppError::not_found("no such route"), &rid, None)
}

/// The full router: application routes, custom HTTP routers, framework routes and the MCP endpoint.
pub(crate) fn router(rt: Arc<Runtime>, mcp: MethodRouter<()>) -> Router {
    let mut by_path: BTreeMap<String, MethodRouter<()>> = BTreeMap::new();
    for e in &rt.registry.entries {
        let Some((m, p)) = &e.rest_route else { continue };
        let Ok(filter) = MethodFilter::try_from(m.clone()) else { continue };
        let (rt2, e2) = (rt.clone(), e.clone());
        let h = move |req: Request| {
            let (rt, e) = (rt2.clone(), e2.clone());
            async move { app_route(rt, e, req).await }
        };
        let mr = by_path.remove(p.as_str()).unwrap_or_default();
        by_path.insert(p.clone(), mr.on(filter, h));
    }
    let mut app: Router<Arc<Runtime>> = Router::new()
        .route("/_emcp/handlers", get(handlers))
        .route("/_emcp/tasks/{ticket}", get(task_status).delete(task_cancel))
        .route("/_emcp/tasks/{ticket}/result", get(task_result))
        .route("/_emcp/events", get(events_route))
        .route("/v1/hooks/{event}", post(serve_http_hook));
    let mcp_path = rt.config.framework.server.mcp.path.clone();
    let mut outer: Router<()> = Router::new();
    for (p, mr) in by_path {
        outer = outer.route(&p, mr);
    }
    if !rt.custom_routers.is_empty() {
        let custom_ctx = CustomHttpContext { rt: rt.clone() };
        let mut custom: Router<()> = Router::new();
        for build in rt.custom_routers.iter() {
            custom = custom.merge(build(custom_ctx.clone()));
        }
        custom = custom.route_layer(axum::middleware::from_fn_with_state(rt.clone(), trace_custom_http));
        outer = outer.merge(custom);
    }
    app = app.fallback(not_found);
    outer = outer.merge(app.with_state(rt.clone()));
    let c = &rt.config.framework.auth;
    let mut transport = Router::new().route(&mcp_path, mcp);
    let mut public = Router::new().route("/_emcp/health", get(health));
    if c.enabled {
        let layer = axum::middleware::from_fn_with_state(rt.clone(), crate::auth::authenticate);
        if c.protect.iter().any(|s| s == "rest") { outer = outer.layer(layer.clone()); }
        if c.protect.iter().any(|s| s == "mcp") { transport = transport.layer(layer); }
        if c.broker.enabled { public = public.merge(crate::broker::routes()); }
        let base = "/.well-known/oauth-protected-resource";
        let paths = [base.to_owned(), format!("{base}{mcp_path}"), crate::auth::metadata_path(&c.resource)];
        for path in paths.into_iter().collect::<std::collections::BTreeSet<_>>() {
            public = public.route(&path, get(crate::auth::metadata));
        }
    }
    outer.merge(transport).merge(public.with_state(rt)).layer(axum::extract::DefaultBodyLimit::disable())
}
