//! Integration tests for framework-v2 v2.1:
//! - Custom REST API mounting (`AppBuilder::http_router` / `CustomHttpContext` / re-exported `emcp::axum`)
//!   sharing the same `Store` with MCP tools, pushing live MCP SSE notifications, and emitting OTLP spans.
//! - Atomic monotonic ID helpers (`Tx::next_seq`, `Tx::next_id`, `Store::next_seq`, `Store::next_id`).
use emcp::axum::extract::{Path, State};
use emcp::axum::http::{HeaderMap, StatusCode};
use emcp::axum::routing::{get, post};
use emcp::axum::{Json, Router};
use emcp::*;
use emcp_testkit::*;
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use std::collections::HashSet;
use std::time::Duration;
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::net::TcpStream;

fn id(name: &'static str) -> AppIdentity {
    AppIdentity {
        name,
        version: "0.2.1",
        env_prefix: "V21",
        config_file: "v21.yaml",
        data_dir: "./data",
    }
}

fn item_schema() -> Value {
    json!({
        "$schema": "https://json-schema.org/draft/2020-12/schema",
        "type": "object",
        "required": ["id", "title"],
        "additionalProperties": false,
        "properties": {
            "id": { "type": "string", "minLength": 1 },
            "title": { "type": "string", "minLength": 1 },
            "token": { "type": ["string", "null"] }
        }
    })
}

#[derive(Deserialize, JsonSchema)]
struct GetItemIn {
    id: String,
}

struct GetItem;
impl Handler for GetItem {
    type Input = GetItemIn;
    type Output = Document;
    const NAME: &'static str = "get_item";
    const DESCRIPTION: &'static str = "Read one item by id from the shared store.";
    const SESSION: SessionUse = SessionUse::None;
    async fn call(&self, ctx: &RequestContext, i: GetItemIn) -> AppResult<Document> {
        ctx.store()
            .get("items", &i.id)
            .await?
            .ok_or_else(|| AppError::not_found("no such item").with_details(json!({"id": i.id})))
    }
}

#[derive(Deserialize, JsonSchema)]
struct WatchIn {}
#[derive(Serialize, Deserialize, JsonSchema)]
struct WatchOut {
    ok: bool,
}

struct Watch;
impl Handler for Watch {
    type Input = WatchIn;
    type Output = WatchOut;
    const NAME: &'static str = "watch";
    const DESCRIPTION: &'static str = "Bind caller session for SSE push.";
    const SESSION: SessionUse = SessionUse::Required;
    async fn call(&self, ctx: &RequestContext, _i: WatchIn) -> AppResult<WatchOut> {
        ctx.subscribe_topic("items")?;
        Ok(WatchOut { ok: true })
    }
}

#[derive(Deserialize)]
struct CreateItemReq {
    item: CreateItemBody,
    #[serde(default)]
    notify_session: Option<String>,
}

#[derive(Deserialize)]
struct CreateItemBody {
    title: String,
}

async fn create_item(
    State(ctx): State<CustomHttpContext>,
    headers: HeaderMap,
    Json(req): Json<CreateItemReq>,
) -> (StatusCode, Json<Value>) {
    let token = headers
        .get("authorization")
        .and_then(|v| v.to_str().ok())
        .and_then(|s| s.strip_prefix("Token "))
        .map(str::to_string);
    let rctx = match ctx.context_from_headers(&headers) {
        Ok(c) => c,
        Err(e) => {
            return (
                e.http_status(),
                Json(json!({"errors": {"body": [e.message]}})),
            );
        }
    };
    let title = req.item.title.clone();
    let tok_for_tx = token.clone();
    let created = ctx
        .store()
        .transaction(&rctx, move |tx| {
            let item_id = tx.next_id("items", "item-")?;
            let body = json!({
                "id": item_id,
                "title": title,
                "token": tok_for_tx,
            });
            tx.put("items", &item_id, "item", body.clone(), Some(0))?;
            Ok(body)
        })
        .await;
    match created {
        Ok(committed) => {
            if let Some(session_id) = req.notify_session.as_deref() {
                ctx.subscribe_session_to_topic(session_id, "items");
                let _ = rctx.emit_event("items", "item.created", committed.value.clone()).await;
            }
            (StatusCode::CREATED, Json(json!({ "item": committed.value })))
        }
        Err(e) => (
            e.http_status(),
            Json(json!({"errors": {"body": [e.message]}})),
        ),
    }
}

async fn get_item_custom(
    State(ctx): State<CustomHttpContext>,
    Path(item_id): Path<String>,
) -> (StatusCode, Json<Value>) {
    match ctx.call::<GetItem>(GetItemIn { id: item_id }).await {
        Ok(doc) => (StatusCode::OK, Json(json!({ "item": doc.body }))),
        Err(e) => (
            e.http_status(),
            Json(json!({"errors": {"body": [e.message]}})),
        ),
    }
}

async fn delete_item_custom(
    State(ctx): State<CustomHttpContext>,
    headers: HeaderMap,
    Path(item_id): Path<String>,
) -> StatusCode {
    let rctx = match ctx.context_from_headers(&headers) {
        Ok(c) => c,
        Err(e) => return e.http_status(),
    };
    let res = ctx
        .store()
        .transaction(&rctx, move |tx| tx.delete("items", &item_id))
        .await;
    match res {
        Ok(_) => StatusCode::NO_CONTENT,
        Err(e) => e.http_status(),
    }
}

fn custom_rest_app() -> App {
    AppBuilder::new(id("v21-custom-rest"))
        .document_type(DocumentType {
            name: "item",
            collection: "items",
            schema: item_schema(),
            indexed_fields: &["title"],
        })
        .mcp_only(GetItem)
        .mcp_only(Watch)
        .http_router(|ctx| {
            Router::new()
                .route("/api/items", post(create_item))
                .route("/api/items/{id}", get(get_item_custom).delete(delete_item_custom))
                .with_state(ctx)
        })
        .build()
        .unwrap()
}

/// Minimal raw HTTP/1.1 SSE reader for `GET /mcp`.
struct SseReader {
    reader: BufReader<TcpStream>,
    chunked: bool,
    buf: String,
}

impl SseReader {
    async fn open(url: &str, mcp_sid: &str) -> (u16, Option<Self>) {
        let parsed = Url::parse(url).expect("valid URL");
        let host = parsed.host_str().unwrap_or("127.0.0.1");
        let port = parsed.port().unwrap_or(80);
        let path = parsed.path();
        let mut stream = TcpStream::connect((host, port)).await.expect("connect");
        let req = format!(
            "GET {path} HTTP/1.1\r\nHost: {host}:{port}\r\nAccept: text/event-stream\r\nMcp-Session-Id: {mcp_sid}\r\n\r\n"
        );
        stream.write_all(req.as_bytes()).await.expect("write GET /mcp");

        let mut reader = BufReader::new(stream);
        let mut status_line = String::new();
        reader.read_line(&mut status_line).await.expect("status line");
        let status: u16 = status_line
            .split_whitespace()
            .nth(1)
            .and_then(|s| s.parse().ok())
            .unwrap_or(0);
        let mut chunked = false;
        loop {
            let mut line = String::new();
            let n = reader.read_line(&mut line).await.expect("header line");
            if n == 0 || line == "\r\n" || line == "\n" {
                break;
            }
            if let Some((k, v)) = line.split_once(':') {
                if k.trim().eq_ignore_ascii_case("transfer-encoding")
                    && v.to_ascii_lowercase().contains("chunked")
                {
                    chunked = true;
                }
            }
        }
        if status != 200 {
            return (status, None);
        }
        (status, Some(SseReader { reader, chunked, buf: String::new() }))
    }

    async fn read_more(&mut self, timeout: Duration) -> Option<bool> {
        if self.chunked {
            let mut size_line = String::new();
            let n = tokio::time::timeout(timeout, self.reader.read_line(&mut size_line)).await.ok()?.ok()?;
            if n == 0 {
                return Some(false);
            }
            let hex = size_line.split(';').next().unwrap_or("").trim();
            let size = usize::from_str_radix(hex, 16).ok()?;
            if size == 0 {
                return Some(false);
            }
            let mut data = vec![0u8; size];
            tokio::time::timeout(timeout, self.reader.read_exact(&mut data)).await.ok()?.ok()?;
            let mut crlf = [0u8; 2];
            let _ = tokio::time::timeout(timeout, self.reader.read_exact(&mut crlf)).await;
            self.buf.push_str(&String::from_utf8_lossy(&data).replace("\r\n", "\n"));
            Some(true)
        } else {
            let mut line = String::new();
            let n = tokio::time::timeout(timeout, self.reader.read_line(&mut line)).await.ok()?.ok()?;
            if n == 0 {
                return Some(false);
            }
            self.buf.push_str(&line.replace("\r\n", "\n"));
            Some(true)
        }
    }

    async fn next_json(&mut self, timeout: Duration) -> Option<Value> {
        let deadline = tokio::time::Instant::now() + timeout;
        loop {
            if let Some(idx) = self.buf.find("\n\n") {
                let block = self.buf[..idx].to_string();
                self.buf.drain(..idx + 2);
                let data: Vec<&str> = block
                    .lines()
                    .filter_map(|l| l.strip_prefix("data:").map(str::trim))
                    .collect();
                if !data.is_empty() {
                    let joined = data.join("\n");
                    return Some(serde_json::from_str(&joined).expect("valid JSON in SSE data"));
                }
                continue;
            }
            let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
            if remaining.is_zero() {
                return None;
            }
            match self.read_more(remaining).await {
                Some(true) => continue,
                Some(false) | None => return None,
            }
        }
    }
}

emcp_testkit::backend_cases!(custom_http_router_shares_store_with_mcp_pushes_sse_and_emits_otlp_spans, flavor = "multi_thread");
async fn custom_http_router_shares_store_with_mcp_pushes_sse_and_emits_otlp_spans() {
    let tel = TestTelemetry::install().expect("fresh test process");
    let s = TestServer::start(custom_rest_app(), TestConfig::default()).await;

    // 1. Initialize MCP session "alpha" and open GET /mcp SSE stream.
    let alpha = s.mcp(Some("alpha")).await;
    let watch_res = alpha.call("watch", json!({}), CallMeta::default()).await;
    assert_eq!(watch_res["structuredContent"]["ok"], true);
    let (sse_status, sse) = SseReader::open(alpha.url(), alpha.mcp_session_id().unwrap()).await;
    assert_eq!(sse_status, 200);
    let mut sse = sse.unwrap();

    // 2. Custom REST POST /api/items -> 201 Created with nested JSON envelope & Authorization: Token header.
    let trace_id = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
    let (st, created) = s
        .rest()
        .call(
            "POST",
            "/api/items",
            Some(&json!({
                "item": { "title": "Ship v2.1" },
                "notify_session": "alpha"
            })),
            &[
                ("authorization", "Token jwt-secret-123"),
                ("traceparent", &format!("00-{trace_id}-00f067aa0ba902b7-01")),
                ("x-request-id", "req-custom-post"),
            ],
        )
        .await;
    assert_eq!(st, 201, "expected 201 Created, got {st}: {created}");
    assert_eq!(created["item"]["id"], "item-1");
    assert_eq!(created["item"]["title"], "Ship v2.1");
    assert_eq!(created["item"]["token"], "jwt-secret-123");

    // 3. Live MCP SSE push notification arrived on GET /mcp.
    let pushed = sse
        .next_json(Duration::from_secs(2))
        .await
        .expect("alpha should receive live SSE notification from custom REST POST");
    assert_eq!(pushed["jsonrpc"], "2.0");
    assert_eq!(pushed["method"], "notifications/message");
    assert_eq!(pushed["params"]["logger"], "item.created");
    assert_eq!(pushed["params"]["data"]["id"], "item-1");
    assert_eq!(pushed["params"]["data"]["title"], "Ship v2.1");

    // 4. MCP tool `get_item` reads the exact same document from the shared Store.
    let mcp_get = alpha
        .call("get_item", json!({"id": "item-1"}), CallMeta::default())
        .await;
    assert_eq!(mcp_get["structuredContent"]["id"], "item-1");
    assert_eq!(mcp_get["structuredContent"]["body"]["title"], "Ship v2.1");
    assert_eq!(mcp_get["structuredContent"]["body"]["token"], "jwt-secret-123");

    // 5. Custom REST GET /api/items/{id} (using ctx.call::<GetItem>) -> 200.
    let (st_get, got) = s.rest().get("/api/items/item-1", None).await;
    assert_eq!(st_get, 200);
    assert_eq!(got["item"]["title"], "Ship v2.1");

    // 6. Custom REST DELETE /api/items/{id} -> 204 No Content.
    let (st_del, _) = s.rest().call("DELETE", "/api/items/item-1", None, &[]).await;
    assert_eq!(st_del, 204);

    // Confirm deleted in shared Store via MCP tool.
    let mcp_after = alpha
        .call("get_item", json!({"id": "item-1"}), CallMeta::default())
        .await;
    assert_eq!(mcp_after["isError"], true);

    // 7. Verify OTLP spans were emitted for custom REST routes with traceparent correlation.
    let spans = tel.spans();
    let post_span = spans
        .iter()
        .find(|(name, attrs, _, _)| {
            name == "emcp.request"
                && attrs.get("handler").map(String::as_str) == Some("POST /api/items")
        })
        .expect("expected emcp.request OTLP span for POST /api/items");
    assert_eq!(post_span.2, trace_id);

    let del_span = spans.iter().find(|(name, attrs, _, _)| {
        name == "emcp.request"
            && attrs.get("handler").map(String::as_str) == Some("DELETE /api/items/{id}")
    });
    assert!(del_span.is_some(), "expected emcp.request OTLP span for DELETE /api/items/{{id}}");

    s.stop().await;
}

emcp_testkit::backend_cases!(next_seq_and_next_id_are_unique_and_monotonic_under_concurrency, flavor = "multi_thread");
async fn next_seq_and_next_id_are_unique_and_monotonic_under_concurrency() {
    let app = AppBuilder::new(id("v21-seq"))
        .document_type(DocumentType {
            name: "item",
            collection: "items",
            schema: item_schema(),
            indexed_fields: &["title"],
        })
        .build()
        .unwrap();

    let mut s = TestServer::start(app, TestConfig::default()).await;

    // 20 concurrent transactions calling tx.next_id("tasks", "t-") and writing documents.
    let mut handles = Vec::new();
    for i in 0..20usize {
        let store = s.server().store().clone();
        let ctx = s.context();
        handles.push(tokio::spawn(async move {
            let committed = store
                .transaction(&ctx, move |tx| {
                    let id = tx.next_id("tasks", "t-")?;
                    let body = json!({"id": id, "title": format!("Task {i}"), "token": null});
                    tx.put("items", &id, "item", body, Some(0))?;
                    Ok(id)
                })
                .await
                .expect("tx commit");
            committed.value
        }));
    }

    let mut ids = Vec::new();
    for h in handles {
        ids.push(h.await.unwrap());
    }
    let unique: HashSet<String> = ids.iter().cloned().collect();
    assert_eq!(unique.len(), 20, "all 20 concurrent IDs must be unique: {ids:?}");
    for n in 1..=20u64 {
        assert!(unique.contains(&format!("t-{n}")), "missing t-{n} in {unique:?}");
    }

    // 20 concurrent Store::next_seq calls on a separate counter.
    let mut seq_handles = Vec::new();
    for _ in 0..20usize {
        let store = s.server().store().clone();
        seq_handles.push(tokio::spawn(async move {
            store.next_seq("direct").await.expect("store.next_seq")
        }));
    }
    let mut seqs: Vec<u64> = Vec::new();
    for h in seq_handles {
        seqs.push(h.await.unwrap());
    }
    seqs.sort();
    assert_eq!(seqs, (1..=20).collect::<Vec<u64>>());

    // Rollback inside a transaction must roll back tx.next_seq as well.
    let ctx = s.context();
    let rb_res: AppResult<Committed<u64>> = s
        .server()
        .store()
        .transaction(&ctx, |tx| {
            let n = tx.next_seq("rollback_test")?;
            assert_eq!(n, 1);
            Err(AppError::invalid_input("intentional rollback"))
        })
        .await;
    assert!(rb_res.is_err());
    let after_rb = s.server().store().next_seq("rollback_test").await.unwrap();
    assert_eq!(after_rb, 1, "rolled-back next_seq must not advance the counter");

    // Persistence across restart: next ID on "tasks" must be t-21.
    s.restart().await;
    let next_after_restart = s.server().store().next_id("tasks", "t-").await.unwrap();
    assert_eq!(next_after_restart, "t-21");
    s.stop().await;
}
