//! # emcp-testkit — testing applications built on emcp
//!
//! - [`TestDb`]: a test-owned data directory (database, spill files), removed on drop.
//! - [`TestServer`]: the application served in-process on an ephemeral loopback port, with
//!   restart against the same database.
//! - [`RestClient`] and [`McpClient`]: drive REST routes and MCP tools/tasks/resources with explicit
//!   session, request id, correlation id and traceparent.
//! - [`fixtures`]: known session ids and loading application JSON fixtures.
//! - [`assert_envelope`], [`assert_output_schema`]: check results against independent expectations.
//! - [`FaultInjector`]: break a handler or a store operation for negative controls.
//! - [`TestTelemetry`]: capture spans and log lines in memory.
//! - [`workload`]: a sustained multi-session load with RSS sampling, for memory checks.
//!
//! Run tests with cargo-nextest (one process per test, so process-wide state such as the
//! telemetry subscriber and the open fault never leaks between tests).

use emcp::{App, ConfigSource, FaultControl, Handler, Server, SessionId, StoreFault};
use serde_json::{Value, json};
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

pub use emcp;

mod postgres;
mod process;
pub use process::BinaryTestServer;

/// nextest isolates each case in its own process, including its choice of backend.
static POSTGRES: std::sync::OnceLock<bool> = std::sync::OnceLock::new();
#[doc(hidden)]
pub fn select_test_backend(postgres:bool) {
    require_process_per_test();
    POSTGRES.set(postgres).expect("one backend per test process");
}

#[macro_export]
macro_rules! backend_cases {
    ($case:ident $(,$option:meta)* ) => {
        mod $case {
            #[tokio::test($($option),*)]
            async fn sqlite() { $crate::select_test_backend(false); super::$case().await; }
            #[tokio::test($($option),*)]
            async fn postgres() { $crate::select_test_backend(true); super::$case().await; }
        }
    };
}
// ---------------------------------------------------------------- TestDb

/// A fresh, test-owned data directory. Reused across restarts; dropping it removes only its own
/// root (which carries the marker file `.emcp-test-owned`).
pub struct TestDb {
    dir: tempfile::TempDir,
    postgres: Option<postgres::Postgres>,
    name: String,
}

impl TestDb {
    pub fn new(name: &str) -> TestDb {
        Self::with_backend(name, POSTGRES.get().copied().unwrap_or(false))
    }
    /// An independent SQLite source and empty PostgreSQL destination for offline copy tests.
    pub fn copy_pair(name: &str) -> (TestDb, TestDb) {
        (Self::with_backend(name, false), Self::with_backend(name, true))
    }
    fn with_backend(name: &str, postgres: bool) -> TestDb {
        let dir = tempfile::Builder::new().prefix(&format!("emcp-test-{name}-")).tempdir().expect("create test dir");
        std::fs::write(dir.path().join(".emcp-test-owned"), name).expect("write marker");
        TestDb { dir, name: name.to_string(), postgres: postgres.then(postgres::Postgres::start) }
    }
    /// Select the same secrets and schema for both colours of the test server.
    pub fn postgres_url(&self)->Option<&str> {
        self.postgres.as_ref().map(|pg|pg.url.as_str())
    }

    pub fn with_store_sql<T>(&self, f:impl FnOnce(&dyn emcp::db::Executor)->T)->T {
        match &self.postgres {
            Some(pg) => {
                let pool=emcp::db::pg::PgPool::from_url(&pg.url,"emcp_store",1,Duration::from_secs(5)).unwrap();
                f(&pool.checkout().unwrap())
            }
            None => f(&rusqlite::Connection::open(self.db_path()).unwrap()),
        }
    }
    pub fn root(&self) -> &Path {
        self.dir.path()
    }
    pub fn db_path(&self) -> PathBuf {
        self.root().join(format!("{}.sqlite3", self.name))
    }
    pub fn spill_dir(&self) -> PathBuf {
        self.root().join("spill")
    }
}

// ---------------------------------------------------------------- TestConfig

/// How a test server is configured. `yaml` overlays the test defaults (same schema, including
/// `app`); `env` holds `<P>__...` overrides.
#[derive(Debug, Clone)]
pub struct TestConfig {
    pub yaml: Option<String>,
    pub env: BTreeMap<String, String>,
    pub startup_timeout: Duration,
}
impl Default for TestConfig {
    fn default() -> Self {
        TestConfig { yaml: None, env: BTreeMap::new(), startup_timeout: Duration::from_secs(30) }
    }
}
impl TestConfig {
    pub fn yaml(mut self, y: &str) -> Self {
        self.yaml = Some(y.to_string());
        self
    }
    pub fn env(mut self, k: &str, v: &str) -> Self {
        self.env.insert(k.to_string(), v.to_string());
        self
    }
}

fn merge(dst: &mut Value, src: Value) {
    match (dst, src) {
        (Value::Object(d), Value::Object(s)) => {
            for (k, v) in s {
                match d.get_mut(&k) {
                    Some(dv) if dv.is_object() && v.is_object() => merge(dv, v),
                    _ => {
                        d.insert(k, v);
                    }
                }
            }
        }
        (d, s) => *d = s,
    }
}

fn source_for(db: &TestDb, cfg: &TestConfig) -> ConfigSource {
    let mut base = json!({
        "server": {"rest": {"bind": "127.0.0.1:0"}},
        "storage": {"path": db.db_path().display().to_string()},
        "tasks": {"spill": {"dir": db.spill_dir().display().to_string()}},
        "shutdown": {"grace": 2000},
    });
    if let Some(pg) = &db.postgres { base["storage"] = json!({"backend":"postgres","url":pg.url}); }
    if let Some(y) = &cfg.yaml {
        let over: Value = serde_yaml_ng::from_str(y).unwrap_or_else(|e| panic!("TestConfig.yaml is not valid YAML: {e}"));
        merge(&mut base, over);
    }
    // JSON is valid YAML.
    ConfigSource { explicit_file: None, env: cfg.env.clone(), cwd: db.root().to_path_buf(), base_yaml: Some(base.to_string()) }
}

// ---------------------------------------------------------------- TestServer

/// The application running in-process on `127.0.0.1:<ephemeral>`.
pub struct TestServer {
    app: App,
    cfg: TestConfig,
    db: Arc<TestDb>,
    server: Option<Server>,
    pub base_url: String,
    pub mcp_url: String,
}

/// The kit relies on one process per test (process-wide telemetry subscriber, store-open fault).
/// Plain `cargo test` shares a process per file and fails those tests spuriously, so refuse it
/// loudly instead. nextest sets `NEXTEST`; `EMCP_TESTKIT_SHARED_PROCESS=1` opts out knowingly.
fn require_process_per_test() {
    if std::env::var_os("NEXTEST").is_none() && std::env::var_os("EMCP_TESTKIT_SHARED_PROCESS").is_none() {
        panic!(
            "emcp-testkit needs one process per test: run `cargo nextest run --workspace`, not `cargo test` \
             (see guides/TESTER.md; set EMCP_TESTKIT_SHARED_PROCESS=1 to override at your own risk)"
        );
    }
}

impl TestServer {
    /// Starts the app on a fresh `TestDb` and waits for `/_emcp/health` to be ready.
    pub async fn start(app: App, cfg: TestConfig) -> TestServer {
        let db = Arc::new(TestDb::new(app.identity().name));
        Self::start_with_db(app, db, cfg).await
    }

    /// Starts on a fresh database and returns any framework startup error for inspection.
    pub async fn try_start(app: App, cfg: TestConfig) -> Result<TestServer, emcp::StartupError> {
        let db = Arc::new(TestDb::new(app.identity().name));
        Self::try_start_with_db(app, db, cfg).await
    }

    /// Starts the app on an existing `TestDb` (restart checks).
    pub async fn start_with_db(app: App, db: Arc<TestDb>, cfg: TestConfig) -> TestServer {
        match Self::try_start_with_db(app, db, cfg).await {
            Ok(s) => s,
            Err(e) => panic!("test server failed to start: {e}"),
        }
    }

    /// Like `start_with_db` but returns the startup error (phase, reason, exit code).
    pub async fn try_start_with_db(app: App, db: Arc<TestDb>, cfg: TestConfig) -> Result<TestServer, emcp::StartupError> {
        require_process_per_test();
        let server = tokio::time::timeout(cfg.startup_timeout, emcp::start(app.clone(), source_for(&db, &cfg)))
            .await
            .unwrap_or_else(|_| panic!("test server did not start within {:?}", cfg.startup_timeout))?;
        let addr = server.local_addr();
        let base_url = format!("http://{addr}");
        let mcp_url = format!("{base_url}{}", server.config().framework.server.mcp.path);
        let ts = TestServer { app, cfg, db, server: Some(server), base_url, mcp_url };
        // Only the readiness probe acts as the gateway. Tests supply their own request headers.
        let gateway = &ts.server().config().framework.auth.gateway;
        let (st, body) = if gateway.enabled {
            let hop = std::fs::read_to_string(&gateway.hop_token_file).expect("gateway test credential");
            ts.rest().call("GET", "/_emcp/health", None, &[("x-emcp-gateway-hop", hop.trim_end())]).await
        } else {
            ts.rest().get("/_emcp/health", None).await
        };
        assert_eq!((st, body["status"].as_str()), (200, Some("ready")), "health not ready: {body}");
        Ok(ts)
    }

    pub fn db(&self) -> Arc<TestDb> {
        self.db.clone()
    }
    pub fn server(&self) -> &Server {
        self.server.as_ref().expect("server stopped")
    }
    /// Framework counters (`emcp.*`).
    pub fn metrics(&self) -> Value {
        self.server().metrics_snapshot()
    }
    /// A `Direct` request context for calling the store or handlers from the test.
    pub fn context(&self) -> emcp::RequestContext {
        self.server().context()
    }
    pub fn store(&self) -> emcp::Store {
        self.server().store().clone()
    }

    /// Graceful stop, then start again on the same database and configuration. The port changes.
    pub async fn restart(&mut self) {
        if let Some(s) = self.server.take() {
            s.shutdown().await;
        }
        let fresh = Self::start_with_db(self.app.clone(), self.db.clone(), self.cfg.clone()).await;
        *self = fresh;
    }

    /// Graceful stop. The `TestDb` is removed when its last owner drops.
    pub async fn stop(mut self) {
        if let Some(s) = self.server.take() {
            s.shutdown().await;
        }
    }

    /// Waits until queued and running commit hooks are done (or the timeout passes).
    pub async fn wait_hooks_idle(&self, timeout: Duration) -> bool {
        let end = tokio::time::Instant::now() + timeout;
        while tokio::time::Instant::now() < end {
            if self.server().hooks_pending() == 0 {
                return true;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        false
    }

    pub fn rest(&self) -> RestClient {
        RestClient { base: self.base_url.clone(), http: reqwest::Client::new() }
    }

    /// An MCP client (initialized, declaring the tasks extension) whose calls carry `session` in
    /// `_meta` unless overridden per call.
    pub async fn mcp(&self, session: Option<&str>) -> McpClient {
        McpClient::connect(&self.mcp_url, session.map(str::to_string), true, vec![]).await
    }
    /// An MCP client sending extra HTTP headers on every request (e.g. `X-EMCP-Session` set by a
    /// per-workspace client configuration) and no `_meta` session.
    pub async fn mcp_with_headers(&self, headers: &[(&str, &str)]) -> McpClient {
        let h = headers.iter().map(|(k, v)| (k.to_string(), v.to_string())).collect();
        McpClient::connect(&self.mcp_url, None, true, h).await
    }
    /// An MCP client that does not declare the tasks extension.
    pub async fn mcp_without_tasks(&self, session: Option<&str>) -> McpClient {
        McpClient::connect(&self.mcp_url, session.map(str::to_string), false, vec![]).await
    }
}

// ---------------------------------------------------------------- RestClient

/// Drives REST routes. Responses are `(status, json)`; a non-JSON body becomes a JSON string.
#[derive(Clone)]
pub struct RestClient {
    base: String,
    http: reqwest::Client,
}

impl RestClient {
    /// A client for any running server by base URL (e.g. `http://127.0.0.1:8080`), not only a `TestServer`.
    pub fn for_url(base: &str) -> RestClient {
        RestClient { base: base.trim_end_matches('/').to_string(), http: reqwest::Client::new() }
    }
    pub async fn call(&self, method: &str, path: &str, body: Option<&Value>, headers: &[(&str, &str)]) -> (u16, Value) {
        let m = reqwest::Method::from_bytes(method.as_bytes()).expect("method");
        let mut req = self.http.request(m, format!("{}{}", self.base, path));
        for (k, v) in headers {
            req = req.header(*k, *v);
        }
        if let Some(b) = body {
            req = req.header("content-type", "application/json").body(b.to_string());
        }
        let r = req.send().await.expect("REST request");
        let st = r.status().as_u16();
        let text = r.text().await.unwrap_or_default();
        (st, serde_json::from_str(&text).unwrap_or(Value::String(text)))
    }
    /// Raw body POST (e.g. oversized or invalid JSON).
    pub async fn post_raw(&self, path: &str, body: Vec<u8>, headers: &[(&str, &str)]) -> (u16, Value) {
        let mut req = self.http.post(format!("{}{}", self.base, path)).header("content-type", "application/json");
        for (k, v) in headers {
            req = req.header(*k, *v);
        }
        let r = req.body(body).send().await.expect("REST request");
        let st = r.status().as_u16();
        let text = r.text().await.unwrap_or_default();
        (st, serde_json::from_str(&text).unwrap_or(Value::String(text)))
    }
    pub async fn get(&self, path: &str, session: Option<&str>) -> (u16, Value) {
        let h: Vec<(&str, &str)> = session.map(|s| vec![("x-emcp-session", s)]).unwrap_or_default();
        self.call("GET", path, None, &h).await
    }
    pub async fn post(&self, path: &str, body: &Value, session: Option<&str>) -> (u16, Value) {
        let h: Vec<(&str, &str)> = session.map(|s| vec![("x-emcp-session", s)]).unwrap_or_default();
        self.call("POST", path, Some(body), &h).await
    }
    pub async fn delete(&self, path: &str, session: Option<&str>) -> (u16, Value) {
        let h: Vec<(&str, &str)> = session.map(|s| vec![("x-emcp-session", s)]).unwrap_or_default();
        self.call("DELETE", path, None, &h).await
    }
    /// Polls `GET /_emcp/tasks/{t}/result?wait_ms=1000` until terminal or `timeout`.
    pub async fn task_result(&self, ticket: &str, session: Option<&str>, timeout: Duration) -> (u16, Value) {
        let end = tokio::time::Instant::now() + timeout;
        loop {
            let (st, v) = self.get(&format!("/_emcp/tasks/{ticket}/result?wait_ms=1000"), session).await;
            if st != 202 || tokio::time::Instant::now() >= end {
                return (st, v);
            }
        }
    }
}

// ---------------------------------------------------------------- McpClient

/// Per-call `_meta` identities. Fields left `None` are not sent.
#[derive(Debug, Clone, Default)]
pub struct CallMeta {
    pub session: Option<String>,
    pub request_id: Option<String>,
    pub correlation_id: Option<String>,
    pub traceparent: Option<String>,
    pub extra: BTreeMap<String, Value>,
}

/// One parsed server-sent event.
#[derive(Debug, Clone, PartialEq)]
pub struct SseEvent {
    pub id: Option<String>,
    pub event: String,
    pub data: String,
}

/// A minimal SSE reader for tests (works against `TestServer` or any URL): optional `Last-Event-ID`, comments skipped.
pub struct SseClient {
    resp: reqwest::Response,
    buf: String,
}

impl SseClient {
    pub async fn connect(url: &str, last_event_id: Option<&str>) -> SseClient {
        let mut rq = reqwest::Client::new().get(url).header("accept", "text/event-stream");
        if let Some(id) = last_event_id {
            rq = rq.header("last-event-id", id);
        }
        let resp = rq.send().await.expect("SSE connect");
        assert_eq!(resp.status().as_u16(), 200, "SSE connect status");
        SseClient { resp, buf: String::new() }
    }
    /// The next event, or `None` if the stream ends or nothing arrives within `timeout`.
    pub async fn next(&mut self, timeout: Duration) -> Option<SseEvent> {
        let end = tokio::time::Instant::now() + timeout;
        loop {
            while let Some(pos) = self.buf.find("\n\n") {
                let block: String = self.buf.drain(..pos + 2).collect();
                let (mut id, mut event, mut data) = (None, String::from("message"), vec![]);
                for line in block.lines() {
                    if let Some(v) = line.strip_prefix("id:") {
                        id = Some(v.trim().to_string());
                    } else if let Some(v) = line.strip_prefix("event:") {
                        event = v.trim().to_string();
                    } else if let Some(v) = line.strip_prefix("data:") {
                        data.push(v.strip_prefix(' ').unwrap_or(v).to_string());
                    }
                }
                if id.is_some() || data.len() > 0 || event != "message" {
                    return Some(SseEvent { id, event, data: data.join("\n") });
                }
            }
            let left = end.checked_duration_since(tokio::time::Instant::now())?;
            match tokio::time::timeout(left, self.resp.chunk()).await {
                Ok(Ok(Some(c))) => self.buf.push_str(&String::from_utf8_lossy(&c).replace("\r\n", "\n")),
                _ => return None,
            }
        }
    }
}

/// A JSON-RPC MCP client over streamable HTTP (JSON response mode) against the real endpoint.
pub struct McpClient {
    url: String,
    http: reqwest::Client,
    mcp_session: Option<String>,
    session: Option<String>,
    headers: Vec<(String, String)>,
    next_id: std::sync::atomic::AtomicU64,
    /// The `initialize` result.
    pub server_info: Value,
}

impl McpClient {
    async fn connect(url: &str, session: Option<String>, tasks: bool, headers: Vec<(String, String)>) -> McpClient {
        let mut c = McpClient { url: url.to_string(), http: reqwest::Client::new(), mcp_session: None, session, headers, next_id: 1.into(), server_info: Value::Null };
        let caps = if tasks { json!({"extensions": {"io.modelcontextprotocol/tasks": {}}}) } else { json!({}) };
        let (resp, sid) = c
            .rpc_raw("initialize", json!({"protocolVersion": "2025-11-25", "capabilities": caps, "clientInfo": {"name": "emcp-testkit", "version": "0"}}))
            .await;
        assert!(resp.get("result").is_some(), "MCP initialize failed: {resp}");
        c.mcp_session = sid;
        c.server_info = resp["result"].clone();
        c.notify("notifications/initialized", json!({})).await;
        c
    }

    /// Initializes against any running server's MCP endpoint (e.g. `http://127.0.0.1:8080/mcp`).
    pub async fn connect_url(url: &str, session: Option<&str>) -> McpClient {
        McpClient::connect(url, session.map(str::to_string), true, vec![]).await
    }

    /// A client that did not initialize: it sends a previously issued `Mcp-Session-Id` to `url`
    /// (replaying an old transport session against a restarted or different process).
    pub fn resume(url: &str, mcp_session_id: &str, session: Option<&str>) -> McpClient {
        McpClient { url: url.to_string(), http: reqwest::Client::new(), mcp_session: Some(mcp_session_id.to_string()), session: session.map(str::to_string), headers: vec![], next_id: 1.into(), server_info: Value::Null }
    }

    async fn post(&self, body: Value) -> reqwest::Response {
        let mut req = self
            .http
            .post(&self.url)
            .header("content-type", "application/json")
            .header("accept", "application/json, text/event-stream")
            .header("mcp-protocol-version", "2025-11-25");
        if let Some(s) = &self.mcp_session {
            req = req.header("mcp-session-id", s);
        }
        for (k, v) in &self.headers {
            req = req.header(k.as_str(), v.as_str());
        }
        req.body(body.to_string()).send().await.expect("MCP request")
    }

    async fn rpc_raw(&self, method: &str, params: Value) -> (Value, Option<String>) {
        let id = self.next_id.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        let r = self.post(json!({"jsonrpc": "2.0", "id": id, "method": method, "params": params})).await;
        let sid = r.headers().get("mcp-session-id").and_then(|v| v.to_str().ok()).map(str::to_string);
        let text = r.text().await.unwrap_or_default();
        let v = serde_json::from_str(&text).unwrap_or_else(|_| {
            // SSE fallback: the last `data:` line.
            text.lines()
                .filter_map(|l| l.strip_prefix("data:"))
                .filter_map(|d| serde_json::from_str(d.trim()).ok())
                .last()
                .unwrap_or(Value::String(text.clone()))
        });
        (v, sid)
    }

    /// One JSON-RPC request; returns the whole response object (`result` or `error`).
    pub async fn rpc(&self, method: &str, params: Value) -> Value {
        self.rpc_raw(method, params).await.0
    }

    async fn notify(&self, method: &str, params: Value) {
        let _ = self.post(json!({"jsonrpc": "2.0", "method": method, "params": params})).await;
    }

    fn meta(&self, m: &CallMeta) -> Value {
        let mut o = serde_json::Map::new();
        if let Some(s) = m.session.clone().or_else(|| self.session.clone()) {
            o.insert("emcp/session".into(), json!(s));
        }
        if let Some(r) = &m.request_id {
            o.insert("emcp/request_id".into(), json!(r));
        }
        if let Some(c) = &m.correlation_id {
            o.insert("emcp/correlation_id".into(), json!(c));
        }
        if let Some(t) = &m.traceparent {
            o.insert("traceparent".into(), json!(t));
        }
        for (k, v) in &m.extra {
            o.insert(k.clone(), v.clone());
        }
        Value::Object(o)
    }

    /// `tools/list` → the `tools` array.
    pub async fn list_tools(&self) -> Vec<Value> {
        let r = self.rpc("tools/list", json!({})).await;
        r["result"]["tools"].as_array().cloned().unwrap_or_default()
    }

    /// `tools/call` → the JSON-RPC `result` (a CallToolResult, or a CreateTaskResult for a
    /// long-running tool), or `{"jsonrpc_error": {...}}` for a protocol fault.
    pub async fn call(&self, tool: &str, args: Value, meta: CallMeta) -> Value {
        let r = self.rpc("tools/call", json!({"name": tool, "arguments": args, "_meta": self.meta(&meta)})).await;
        r.get("result").cloned().unwrap_or_else(|| json!({"jsonrpc_error": r.get("error").cloned().unwrap_or(r.clone())}))
    }

    /// `tasks/get` (session in `_meta`).
    pub async fn task_get(&self, ticket: &str) -> Value {
        let r = self.rpc("tasks/get", json!({"taskId": ticket, "_meta": self.meta(&CallMeta::default())})).await;
        r.get("result").cloned().unwrap_or_else(|| json!({"jsonrpc_error": r.get("error").cloned().unwrap_or(r.clone())}))
    }

    /// Polls `tasks/get` until terminal (30 s cap); the returned object's `result` field is the
    /// CallToolResult.
    pub async fn task_result(&self, ticket: &str) -> Value {
        let end = tokio::time::Instant::now() + Duration::from_secs(30);
        loop {
            let v = self.task_get(ticket).await;
            if v["status"].as_str() != Some("working") || tokio::time::Instant::now() > end {
                return v;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }

    pub async fn task_cancel(&self, ticket: &str) -> Value {
        self.rpc("tasks/cancel", json!({"taskId": ticket, "_meta": self.meta(&CallMeta::default())})).await
    }

    pub async fn list_resources(&self) -> Vec<Value> {
        let r = self.rpc("resources/list", json!({})).await;
        r["result"]["resources"].as_array().cloned().unwrap_or_default()
    }

    /// `resources/read` → the whole JSON-RPC response (`result` or `error`).
    pub async fn read_resource(&self, uri: &str) -> Value {
        self.rpc("resources/read", json!({"uri": uri, "_meta": self.meta(&CallMeta::default())})).await
    }

    /// The `Mcp-Session-Id` issued by the server on `initialize`.
    pub fn mcp_session_id(&self) -> Option<&str> {
        self.mcp_session.as_deref()
    }

    /// The full MCP endpoint URL.
    pub fn url(&self) -> &str {
        &self.url
    }

    /// Sends `DELETE /mcp` with this client's `Mcp-Session-Id` and returns the HTTP status code.
    pub async fn delete_session(&self) -> u16 {
        let mut req = self.http.delete(&self.url).header("mcp-protocol-version", "2025-11-25");
        if let Some(s) = &self.mcp_session {
            req = req.header("mcp-session-id", s);
        }
        for (k, v) in &self.headers {
            req = req.header(k.as_str(), v.as_str());
        }
        req.send().await.expect("DELETE /mcp").status().as_u16()
    }
}

// ---------------------------------------------------------------- fixtures

pub mod fixtures {
    use super::*;

    /// `"test-session-a"`, `"test-session-b"`.
    pub fn known_sessions() -> [SessionId; 2] {
        [SessionId::new("test-session-a").unwrap(), SessionId::new("test-session-b").unwrap()]
    }

    /// One fixture document: `{"collection", "id", "doc_type", "body"}`.
    #[derive(Debug, Clone, serde::Deserialize)]
    pub struct Fixture {
        pub collection: String,
        pub id: String,
        pub doc_type: String,
        pub body: Value,
    }

    /// Loads every `*.json` file in `dir` (a fixture object or an array of them), each document in
    /// its own transaction. Returns `(file, id, result)` so invalid cases can be asserted.
    pub async fn load_documents(server: &TestServer, dir: &Path) -> Vec<(PathBuf, String, emcp::AppResult<u64>)> {
        let mut files: Vec<PathBuf> = std::fs::read_dir(dir)
            .unwrap_or_else(|e| panic!("fixture dir {}: {e}", dir.display()))
            .flatten()
            .map(|e| e.path())
            .filter(|p| p.extension().is_some_and(|x| x == "json"))
            .collect();
        files.sort();
        let mut out = vec![];
        for f in files {
            let text = std::fs::read_to_string(&f).unwrap();
            let v: Value = serde_json::from_str(&text).unwrap_or_else(|e| panic!("fixture {}: {e}", f.display()));
            let items: Vec<Fixture> = match v {
                Value::Array(a) => a.into_iter().map(|x| serde_json::from_value(x).expect("fixture shape")).collect(),
                x => vec![serde_json::from_value(x).expect("fixture shape")],
            };
            for it in items {
                let ctx = server.context();
                let id = it.id.clone();
                let r = server.store().transaction(&ctx, move |tx| tx.put(&it.collection, &it.id, &it.doc_type, it.body, None)).await.map(|c| c.value);
                out.push((f.clone(), id, r));
            }
        }
        out
    }
}

// ---------------------------------------------------------------- assertions

/// Asserts `v` is an error envelope with `code`; returns its `error` object.
pub fn assert_envelope(v: &Value, code: &str) -> Value {
    let e = v.get("error").unwrap_or_else(|| panic!("not an error envelope: {v}"));
    assert_eq!(e["code"].as_str(), Some(code), "unexpected error code in {v}");
    for k in ["message", "kind", "details", "request_id", "trace_id"] {
        assert!(e.get(k).is_some(), "envelope lacks {k}: {v}");
    }
    e.clone()
}

/// Asserts `v` validates against the JSON Schema of `H::Output`.
pub fn assert_output_schema<H: Handler>(v: &Value) {
    let schema = emcp::schema_of::<H::Output>();
    let validator = jsonschema::validator_for(&schema).expect("output schema compiles");
    let errs: Vec<String> = validator.iter_errors(v).map(|e| format!("{} at {}", e, e.instance_path())).collect();
    assert!(errs.is_empty(), "{} output does not match its schema: {errs:?}\n{v}", H::NAME);
}

/// Validates successful MCP output against the schema actually advertised by `tools/list`.
pub fn assert_mcp_output_schema(tool: &Value, result: &Value) {
    let schema = tool.get("outputSchema").expect("tool advertises outputSchema");
    let output = result.get("structuredContent").expect("result has structuredContent");
    assert_ne!(result["isError"], true, "handler returned an error: {result}");
    jsonschema::validator_for(schema).expect("advertised outputSchema compiles")
        .validate(output).expect("structuredContent matches the advertised outputSchema");
}

// ---------------------------------------------------------------- telemetry

/// In-memory span and log capture. Install before starting the server; one per test process.
pub struct TestTelemetry {
    cap: emcp::telemetry::Capture,
}
impl TestTelemetry {
    /// `None` if a subscriber is already installed in this process.
    pub fn install() -> Option<TestTelemetry> {
        emcp::telemetry::install_capture("info").map(|cap| TestTelemetry { cap })
    }
    /// Finished spans as `(name, attributes, trace_id, parent_span_id)`.
    pub fn spans(&self) -> Vec<(String, BTreeMap<String, String>, String, String)> {
        self.cap
            .spans
            .lock()
            .unwrap()
            .iter()
            .map(|s| {
                let attrs = s.attributes.iter().map(|kv| (kv.key.to_string(), kv.value.to_string())).collect();
                (s.name.to_string(), attrs, s.span_context.trace_id().to_string(), s.parent_span_id.to_string())
            })
            .collect()
    }
    pub fn span_names(&self) -> Vec<String> {
        self.spans().into_iter().map(|s| s.0).collect()
    }
    /// Spans whose OpenTelemetry status is `Error`, as `(name, description, trace_id)`.
    pub fn error_spans(&self) -> Vec<(String, String, String)> {
        self.cap
            .spans
            .lock()
            .unwrap()
            .iter()
            .filter_map(|s| match &s.status {
                opentelemetry::trace::Status::Error { description } => {
                    Some((s.name.to_string(), description.to_string(), s.span_context.trace_id().to_string()))
                }
                _ => None,
            })
            .collect()
    }
    /// Log lines parsed as JSON.
    pub fn logs(&self) -> Vec<Value> {
        self.log_text().lines().filter_map(|l| serde_json::from_str(l).ok()).collect()
    }
    /// All captured log text, for "never contains" checks.
    pub fn log_text(&self) -> String {
        String::from_utf8_lossy(&self.cap.logs.lock().unwrap()).to_string()
    }
}

// ---------------------------------------------------------------- faults

/// Undoes its fault when dropped.
#[must_use = "keep the handle alive for as long as the fault should be active"]
pub struct FaultHandle {
    undo: Option<Box<dyn FnOnce() + Send>>,
}
impl Drop for FaultHandle {
    fn drop(&mut self) {
        if let Some(u) = self.undo.take() {
            u();
        }
    }
}

/// Deliberately breaks a handler or a store operation of a `TestServer` (negative controls).
pub struct FaultInjector;
impl FaultInjector {
    /// Replaces `H`'s behaviour (REST, MCP, tasks and `ctx.call`) until the handle drops.
    pub fn replace<H: Handler>(
        server: &TestServer,
        f: impl Fn(&emcp::RequestContext, H::Input) -> emcp::AppResult<H::Output> + Send + Sync + 'static,
    ) -> FaultHandle {
        let fc: FaultControl = server.server().faults();
        assert!(fc.replace_handler::<H>(Arc::new(f)), "{} is not registered", H::NAME);
        FaultHandle { undo: Some(Box::new(move || fc.restore_handler::<H>())) }
    }
    /// Breaks one store operation until the handle drops. `StoreFault::Open` takes no server: it
    /// makes the next server start in this process fail with exit code 3.
    pub fn break_store(server: Option<&TestServer>, op: StoreFault) -> FaultHandle {
        if op == StoreFault::Open {
            emcp::set_open_fault(true);
            return FaultHandle { undo: Some(Box::new(|| emcp::set_open_fault(false))) };
        }
        let fc = server.expect("a running server for this fault").server().faults();
        fc.break_store(op, true);
        FaultHandle { undo: Some(Box::new(move || fc.break_store(op, false))) }
    }
}

// ---------------------------------------------------------------- workload

pub mod workload {
    use super::*;
    use serde::Serialize;

    /// The memory workload report. Limits are application-specific: assert your own.
    #[derive(Debug, Clone, Serialize)]
    pub struct WorkloadReport {
        pub workload: String,
        pub platform: String,
        pub sessions: usize,
        pub commits: u64,
        pub duration_s: f64,
        pub operations: u64,
        pub rss_steady_bytes: u64,
        pub rss_peak_bytes: u64,
        pub samples: Vec<u64>,
        pub cache_bytes: i64,
        pub queue_depths: Value,
        pub drops: Value,
    }

    /// Runs `op(client, session, i)` from `sessions` concurrent sessions for `duration`, sampling
    /// RSS every 100 ms. `rss_steady_bytes` is the median of the second half of the samples.
    pub async fn run<F, Fut>(server: &TestServer, name: &str, sessions: usize, duration: Duration, op: F) -> WorkloadReport
    where
        F: Fn(RestClient, String, u64) -> Fut + Send + Sync + Clone + 'static,
        Fut: std::future::Future<Output = ()> + Send,
    {
        use std::sync::atomic::{AtomicBool, AtomicU64, Ordering::Relaxed};
        let stop = Arc::new(AtomicBool::new(false));
        let ops = Arc::new(AtomicU64::new(0));
        let mut tasks = vec![];
        for s in 0..sessions {
            let (client, op, stop, ops) = (server.rest(), op.clone(), stop.clone(), ops.clone());
            let session = format!("workload-session-{s}");
            tasks.push(tokio::spawn(async move {
                let mut i = 0u64;
                while !stop.load(Relaxed) {
                    op(client.clone(), session.clone(), i).await;
                    ops.fetch_add(1, Relaxed);
                    i += 1;
                }
            }));
        }
        let started = std::time::Instant::now();
        let mut samples = vec![];
        while started.elapsed() < duration {
            samples.push(emcp::rss_bytes());
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        stop.store(true, Relaxed);
        for result in futures::future::join_all(tasks).await {
            if let Err(error) = result {
                if error.is_panic() {
                    std::panic::resume_unwind(error.into_panic());
                }
                panic!("workload session stopped before completion: {error}");
            }
        }
        let mut tail: Vec<u64> = samples[samples.len() / 2..].to_vec();
        tail.sort();
        let m = server.metrics();
        WorkloadReport {
            workload: name.to_string(),
            platform: format!("{}-{}", std::env::consts::OS, std::env::consts::ARCH),
            sessions,
            commits: server.store().commit_seq(),
            duration_s: started.elapsed().as_secs_f64(),
            operations: ops.load(Relaxed),
            rss_steady_bytes: tail.get(tail.len() / 2).copied().unwrap_or(0),
            rss_peak_bytes: samples.iter().copied().max().unwrap_or(0),
            samples,
            cache_bytes: m["emcp.store.cache.bytes"].as_i64().unwrap_or(0),
            queue_depths: json!({"hooks": m["emcp.hooks.queued"], "tasks_active": m["emcp.tasks.active"], "tasks_retained": m["emcp.tasks.retained"]}),
            drops: json!({"hooks": m["emcp.hooks.dropped"], "telemetry": m["emcp.telemetry.dropped"]}),
        }
    }

    /// Writes the report to `<target>/emcp-test-reports/<workload>.json` (kept after the test).
    pub fn write_report(r: &WorkloadReport) -> PathBuf {
        let target = std::env::var("CARGO_TARGET_DIR").map(PathBuf::from).unwrap_or_else(|_| {
            // Tests run with cwd = the crate dir; the workspace target dir is next to the workspace root.
            let mut p = std::env::current_dir().unwrap_or_default();
            while !p.join("Cargo.lock").exists() && p.pop() {}
            p.join("target")
        });
        let dir = target.join("emcp-test-reports");
        let _ = std::fs::create_dir_all(&dir);
        let p = dir.join(format!("{}.json", r.workload));
        let _ = std::fs::write(&p, serde_json::to_vec_pretty(r).unwrap());
        p
    }
}
