//! Integration tests for framework-v2 v2.3 (Event Fan-Out & Built-in Durable Webhooks):
//! - Topic-keyed MCP SSE fan-out (`ctx.subscribe_topic`, `ctx.unsubscribe_topic`, `ctx.emit_event`)
//!   delivering `notifications/message` to multiple subscribed MCP sessions (including wildcard `"*"`),
//!   while isolating unsubscribed sessions, and working from both handlers and `CommitHook`s.
//! - Built-in durable webhook CRUD (`AppBuilder::with_webhooks()` -> `register_webhook`,
//!   `list_webhooks`, `delete_webhook` over REST & MCP) + non-blocking async delivery with
//!   `X-EMCP-Signature: sha256=<hex>` HMAC-SHA256 verification and bounded retry on HTTP 500.
//! - Durability of webhook subscriptions (including signing secrets) across store reopen / server restart.

use emcp::*;
use emcp_testkit::*;
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::net::TcpStream;

fn id(name: &'static str) -> AppIdentity {
    AppIdentity {
        name,
        version: "0.2.3",
        env_prefix: "V23",
        config_file: "v23.yaml",
        data_dir: "./data",
    }
}

fn item_schema() -> Value {
    json!({
        "$schema": "https://json-schema.org/draft/2020-12/schema",
        "type": "object",
        "required": ["id", "board", "title"],
        "additionalProperties": false,
        "properties": {
            "id": { "type": "string", "minLength": 1 },
            "board": { "type": "string", "minLength": 1 },
            "title": { "type": "string", "minLength": 1 }
        }
    })
}

#[derive(Deserialize, JsonSchema)]
struct TopicIn {
    topic: String,
}

#[derive(Serialize, Deserialize, JsonSchema)]
struct TopicOut {
    topic: String,
    session: String,
}

struct SubscribeTopic;
impl Handler for SubscribeTopic {
    type Input = TopicIn;
    type Output = TopicOut;
    const NAME: &'static str = "subscribe_topic";
    const DESCRIPTION: &'static str = "Subscribe the caller's session to a topic.";
    const SESSION: SessionUse = SessionUse::Required;

    async fn call(&self, ctx: &RequestContext, i: TopicIn) -> AppResult<TopicOut> {
        ctx.subscribe_topic(&i.topic)?;
        Ok(TopicOut {
            topic: i.topic,
            session: ctx.session_id().unwrap_or("").to_string(),
        })
    }
}

struct UnsubscribeTopic;
impl Handler for UnsubscribeTopic {
    type Input = TopicIn;
    type Output = TopicOut;
    const NAME: &'static str = "unsubscribe_topic";
    const DESCRIPTION: &'static str = "Unsubscribe the caller's session from a topic.";
    const SESSION: SessionUse = SessionUse::Required;

    async fn call(&self, ctx: &RequestContext, i: TopicIn) -> AppResult<TopicOut> {
        ctx.unsubscribe_topic(&i.topic)?;
        Ok(TopicOut {
            topic: i.topic,
            session: ctx.session_id().unwrap_or("").to_string(),
        })
    }
}

#[derive(Deserialize, JsonSchema)]
struct PublishIn {
    topic: String,
    event_type: String,
    payload: Value,
}

struct PublishEvent;
impl Handler for PublishEvent {
    type Input = PublishIn;
    type Output = EmitOutcome;
    const NAME: &'static str = "publish_event";
    const DESCRIPTION: &'static str = "Emit an event to topic subscribers and matching webhooks.";
    const SESSION: SessionUse = SessionUse::Optional;

    async fn call(&self, ctx: &RequestContext, i: PublishIn) -> AppResult<EmitOutcome> {
        ctx.emit_event(&i.topic, &i.event_type, i.payload).await
    }
}

#[derive(Deserialize, JsonSchema)]
struct CreateItemIn {
    board: String,
    title: String,
}

#[derive(Serialize, Deserialize, JsonSchema)]
struct CreateItemOut {
    id: String,
    board: String,
}

struct CreateItem;
impl Handler for CreateItem {
    type Input = CreateItemIn;
    type Output = CreateItemOut;
    const NAME: &'static str = "create_item";
    const DESCRIPTION: &'static str = "Create an item in a board (triggers commit hook event fan-out).";
    const SESSION: SessionUse = SessionUse::Optional;

    async fn call(&self, ctx: &RequestContext, i: CreateItemIn) -> AppResult<CreateItemOut> {
        let board = i.board.clone();
        let title = i.title.clone();
        let committed = ctx
            .store()
            .transaction(ctx, move |tx| {
                let id = tx.next_id("items", "item-")?;
                tx.put(
                    "items",
                    &id,
                    "item",
                    json!({"id": id, "board": board, "title": title}),
                    Some(0),
                )?;
                Ok(id)
            })
            .await?;
        Ok(CreateItemOut {
            id: committed.value,
            board: i.board,
        })
    }
}

struct ItemEventHook;
impl CommitHook for ItemEventHook {
    fn name(&self) -> &'static str {
        "item-event-hook"
    }

    async fn on_commit(&self, ctx: HookContext, changes: Arc<ChangeSet>) -> Result<(), HookError> {
        for ch in &changes.changes {
            if let Change::DocumentPut { collection, id, .. } = ch {
                if collection == "items" {
                    if let Some(doc) = ctx.store.get(collection, id).await? {
                        let board = doc.body["board"].as_str().unwrap_or("default");
                        let topic = format!("board:{board}");
                        ctx.emit_event(&topic, "item.created", doc.body.clone()).await?;
                    }
                }
            }
        }
        Ok(())
    }
}

fn event_app() -> App {
    AppBuilder::new(id("v23-events"))
        .document_type(DocumentType {
            name: "item",
            collection: "items",
            schema: item_schema(),
            indexed_fields: &["board"],
        })
        .tool(SubscribeTopic)
        .tool(UnsubscribeTopic)
        .tool(PublishEvent)
        .tool(CreateItem)
        .on_commit(ItemEventHook)
        .with_webhooks()
        .build()
        .expect("valid v2.3 app")
}

/// Minimal raw HTTP/1.1 SSE reader over `tokio::net::TcpStream` (supports chunked transfer encoding).
struct SseReader {
    reader: BufReader<TcpStream>,
    chunked: bool,
    buf: String,
}

impl SseReader {
    async fn open(url: &str, mcp_sid: Option<&str>, logical_sid: Option<&str>) -> Self {
        let parsed = Url::parse(url).expect("valid URL");
        let host = parsed.host_str().unwrap_or("127.0.0.1");
        let port = parsed.port().unwrap_or(80);
        let path = parsed.path();
        let mut stream = TcpStream::connect((host, port)).await.expect("connect");
        let mut req = format!("GET {path} HTTP/1.1\r\nHost: {host}:{port}\r\nAccept: text/event-stream\r\n");
        if let Some(s) = mcp_sid {
            req.push_str(&format!("Mcp-Session-Id: {s}\r\n"));
        }
        if let Some(l) = logical_sid {
            req.push_str(&format!("X-EMCP-Session: {l}\r\n"));
        }
        req.push_str("\r\n");
        stream.write_all(req.as_bytes()).await.expect("write GET /mcp");

        let mut reader = BufReader::new(stream);
        let mut status_line = String::new();
        reader.read_line(&mut status_line).await.expect("status line");
        let status: u16 = status_line
            .split_whitespace()
            .nth(1)
            .and_then(|s| s.parse().ok())
            .unwrap_or(0);
        assert_eq!(status, 200, "GET /mcp status line: {status_line}");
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
        SseReader { reader, chunked, buf: String::new() }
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

#[derive(Clone)]
struct CapturedDelivery {
    headers: axum::http::HeaderMap,
    raw_body: Vec<u8>,
    json_body: Value,
}

/// Spawns a local webhook receiver that fails the first `fail_count` requests with `fail_status`,
/// then returns `200 OK`.
async fn spawn_flaky_receiver(fail_count: usize, fail_status: u16) -> (String, Arc<Mutex<Vec<CapturedDelivery>>>) {
    let captured: Arc<Mutex<Vec<CapturedDelivery>>> = Default::default();
    let seen = Arc::new(AtomicUsize::new(0));
    let cap_clone = captured.clone();
    let seen_clone = seen.clone();

    let router = axum::Router::new().route(
        "/hook",
        axum::routing::post(move |headers: axum::http::HeaderMap, body: axum::body::Bytes| {
            let cap = cap_clone.clone();
            let seen = seen_clone.clone();
            async move {
                let attempt_idx = seen.fetch_add(1, Ordering::SeqCst);
                let raw_body = body.to_vec();
                let json_body = serde_json::from_slice(&raw_body).unwrap_or(Value::Null);
                cap.lock().unwrap().push(CapturedDelivery {
                    headers,
                    raw_body,
                    json_body,
                });
                if attempt_idx < fail_count {
                    axum::http::StatusCode::from_u16(fail_status).unwrap()
                } else {
                    axum::http::StatusCode::OK
                }
            }
        }),
    );

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}/hook", listener.local_addr().unwrap());
    tokio::spawn(async move {
        let _ = axum::serve(listener, router).await;
    });
    (url, captured)
}

async fn wait_for_deliveries(captured: &Arc<Mutex<Vec<CapturedDelivery>>>, n: usize, timeout: Duration) -> bool {
    let deadline = tokio::time::Instant::now() + timeout;
    while tokio::time::Instant::now() < deadline {
        if captured.lock().unwrap().len() >= n {
            return true;
        }
        tokio::time::sleep(Duration::from_millis(15)).await;
    }
    false
}

emcp_testkit::backend_cases!(topic_subscription_and_emit_event_fan_out_to_multiple_mcp_sse_sessions, flavor = "multi_thread");
async fn topic_subscription_and_emit_event_fan_out_to_multiple_mcp_sse_sessions() {
    let s = TestServer::start(event_app(), TestConfig::default()).await;

    let alice = s.mcp(Some("alice")).await;
    let bob = s.mcp(Some("bob")).await;
    let carol = s.mcp(Some("carol")).await;
    let observer = s.mcp(Some("observer")).await;

    // Subscribe alice & bob to board:alpha, carol to board:beta, observer to wildcard "*".
    alice.call("subscribe_topic", json!({"topic": "board:alpha"}), CallMeta::default()).await;
    bob.call("subscribe_topic", json!({"topic": "board:alpha"}), CallMeta::default()).await;
    carol.call("subscribe_topic", json!({"topic": "board:beta"}), CallMeta::default()).await;
    observer.call("subscribe_topic", json!({"topic": "*"}), CallMeta::default()).await;

    assert_eq!(s.context().topic_subscribers("board:alpha"), vec!["alice", "bob"]);

    let mut sse_alice = SseReader::open(alice.url(), alice.mcp_session_id(), None).await;
    let mut sse_bob = SseReader::open(bob.url(), bob.mcp_session_id(), None).await;
    let mut sse_carol = SseReader::open(carol.url(), carol.mcp_session_id(), None).await;
    let mut sse_obs = SseReader::open(observer.url(), observer.mcp_session_id(), None).await;

    // 1. Direct emit_event via handler fans out to alice, bob, and wildcard observer (3 streams).
    let (st, out) = s
        .rest()
        .post(
            "/v1/publish_event",
            &json!({
                "topic": "board:alpha",
                "event_type": "item.updated",
                "payload": {"id": "item-42", "status": "done"}
            }),
            None,
        )
        .await;
    assert_eq!(st, 200, "{out}");
    assert_eq!(out["mcp_delivered"], 3);
    assert_eq!(out["webhooks_dispatched"], 0);

    for (name, sse) in [("alice", &mut sse_alice), ("bob", &mut sse_bob), ("observer", &mut sse_obs)] {
        let msg = sse
            .next_json(Duration::from_secs(2))
            .await
            .unwrap_or_else(|| panic!("{name} did not receive SSE notification"));
        assert_eq!(msg["jsonrpc"], "2.0");
        assert_eq!(msg["method"], "notifications/message");
        assert_eq!(msg["params"]["topic"], "board:alpha");
        assert_eq!(msg["params"]["event"], "item.updated");
        assert_eq!(msg["params"]["logger"], "item.updated");
        assert_eq!(msg["params"]["data"]["id"], "item-42");
    }
    assert!(
        sse_carol.next_json(Duration::from_millis(200)).await.is_none(),
        "carol subscribed to board:beta must not receive board:alpha events"
    );

    // 2. Unsubscribe bob; then create an item so CommitHook calls ctx.emit_event.
    bob.call("unsubscribe_topic", json!({"topic": "board:alpha"}), CallMeta::default()).await;
    assert_eq!(s.context().topic_subscribers("board:alpha"), vec!["alice"]);

    let (st, created) = s
        .rest()
        .post("/v1/create_item", &json!({"board": "alpha", "title": "Ship v2.3"}), None)
        .await;
    assert_eq!(st, 200, "{created}");
    assert!(s.wait_hooks_idle(Duration::from_secs(5)).await);

    let msg_a = sse_alice.next_json(Duration::from_secs(2)).await.expect("alice received hook event");
    let msg_o = sse_obs.next_json(Duration::from_secs(2)).await.expect("observer received hook event");
    assert_eq!(msg_a["params"]["event"], "item.created");
    assert_eq!(msg_a["params"]["data"]["title"], "Ship v2.3");
    assert_eq!(msg_o["params"]["data"]["id"], created["id"]);

    assert!(
        sse_bob.next_json(Duration::from_millis(200)).await.is_none(),
        "unsubscribed bob must not receive subsequent events"
    );

    s.stop().await;
}

emcp_testkit::backend_cases!(emit_event_delivers_signed_webhook_with_non_blocking_retry_on_500, flavor = "multi_thread");
async fn emit_event_delivers_signed_webhook_with_non_blocking_retry_on_500() {
    let s = TestServer::start(event_app(), TestConfig::default()).await;

    // Flaky receiver: returns 500 twice, then 200 on attempt 3.
    let (flaky_url, flaky_got) = spawn_flaky_receiver(2, 500).await;
    // Unrelated topic receiver: must never be called for board:alpha.
    let (other_url, other_got) = spawn_flaky_receiver(0, 200).await;
    // 400 receiver: client errors must NOT be retried (exactly 1 attempt).
    let (bad_req_url, bad_req_got) = spawn_flaky_receiver(5, 400).await;

    let secret = "super-secret-signing-key";

    // Register via built-in REST endpoint (/v1/register_webhook).
    let (st, wh1) = s
        .rest()
        .post(
            "/v1/register_webhook",
            &json!({
                "url": flaky_url,
                "topics": ["board:alpha"],
                "events": ["item.created"],
                "secret": secret
            }),
            None,
        )
        .await;
    assert_eq!(st, 200, "{wh1}");
    assert_eq!(wh1["has_secret"], true);
    assert!(wh1.get("secret").is_none(), "secret must never be echoed back");

    // Register second & third webhooks via built-in MCP tool.
    let mcp = s.mcp(Some("admin")).await;
    let r2 = mcp
        .call(
            "register_webhook",
            json!({"url": other_url, "topics": ["board:beta"]}),
            CallMeta::default(),
        )
        .await;
    assert_eq!(r2["structuredContent"]["has_secret"], false);

    mcp.call(
        "register_webhook",
        json!({"url": bad_req_url, "topics": ["board:alpha"], "events": ["item.created"]}),
        CallMeta::default(),
    )
    .await;

    // List webhooks filtered by topic=board:alpha.
    let listed = mcp
        .call("list_webhooks", json!({"topic": "board:alpha"}), CallMeta::default())
        .await;
    let arr = listed["structuredContent"]["webhooks"].as_array().unwrap();
    assert_eq!(arr.len(), 2, "expected 2 webhooks matching board:alpha: {arr:?}");

    // Emit event and verify it returns immediately (non-blocking — retries happen in background).
    let started = Instant::now();
    let (st, out) = s
        .rest()
        .call(
            "POST",
            "/v1/publish_event",
            Some(&json!({
                "topic": "board:alpha",
                "event_type": "item.created",
                "payload": {"id": "item-99", "title": "Retry test"}
            })),
            &[("x-request-id", "req-wh-1"), ("x-correlation-id", "corr-wh-1")],
        )
        .await;
    let elapsed = started.elapsed();
    assert_eq!(st, 200, "{out}");
    assert_eq!(out["webhooks_dispatched"], 2);
    assert!(
        elapsed < Duration::from_millis(150),
        "emit_event must not block on webhook retry backoff (took {elapsed:?})"
    );

    // Wait for all 3 attempts on the flaky 500 receiver (2x 500 + 1x 200).
    assert!(
        wait_for_deliveries(&flaky_got, 3, Duration::from_secs(5)).await,
        "expected 3 attempts (initial + 2 retries), got {}",
        flaky_got.lock().unwrap().len()
    );

    {
        let deliveries = flaky_got.lock().unwrap();
        assert_eq!(deliveries.len(), 3);
        let first_delivery_id = deliveries[0].headers["x-emcp-delivery-id"].to_str().unwrap().to_string();
        for d in deliveries.iter() {
            assert_eq!(d.headers["x-emcp-event"], "item.created");
            assert_eq!(d.headers["x-emcp-topic"], "board:alpha");
            assert_eq!(d.headers["x-emcp-delivery-id"], first_delivery_id.as_str());
            assert_eq!(d.headers["x-request-id"], "req-wh-1");
            assert_eq!(d.headers["x-correlation-id"], "corr-wh-1");

            // Verify HMAC-SHA256 signature against exact raw request body bytes.
            let expected_sig = emcp::webhook_signature(secret, &d.raw_body);
            assert_eq!(
                d.headers["x-emcp-signature"].to_str().unwrap(),
                expected_sig,
                "HMAC-SHA256 signature mismatch"
            );
            assert_eq!(d.json_body["topic"], "board:alpha");
            assert_eq!(d.json_body["event"], "item.created");
            assert_eq!(d.json_body["payload"]["id"], "item-99");
        }
    }

    // 4xx receiver must have received exactly 1 attempt (no retry on client error).
    tokio::time::sleep(Duration::from_millis(250)).await;
    assert_eq!(bad_req_got.lock().unwrap().len(), 1, "4xx must not be retried");
    assert!(other_got.lock().unwrap().is_empty(), "board:beta webhook must not fire for board:alpha");

    s.stop().await;
}

emcp_testkit::backend_cases!(webhook_subscriptions_persist_across_store_reopen, flavor = "multi_thread");
async fn webhook_subscriptions_persist_across_store_reopen() {
    let mut s = TestServer::start(event_app(), TestConfig::default()).await;
    let (url_keep, got_keep) = spawn_flaky_receiver(0, 200).await;
    let (url_del, got_del) = spawn_flaky_receiver(0, 200).await;
    let secret = "persisted-hmac-secret";

    let wh_keep = s
        .server()
        .register_webhook(RegisterWebhookInput {
            url: url_keep.clone(),
            topics: vec!["board:ops".into()],
            events: vec![],
            secret: Some(secret.into()),
        })
        .await
        .expect("register wh_keep");

    let wh_del = s
        .server()
        .register_webhook(RegisterWebhookInput {
            url: url_del.clone(),
            topics: vec!["board:ops".into()],
            events: vec![],
            secret: None,
        })
        .await
        .expect("register wh_del");

    // Delete wh_del via built-in REST endpoint before restart.
    let (st, del_out) = s
        .rest()
        .post("/v1/delete_webhook", &json!({"id": wh_del.id}), None)
        .await;
    assert_eq!(st, 200, "{del_out}");
    assert_eq!(del_out["deleted"], true);

    // Restart the server against the same SQLite database file.
    s.restart().await;

    let listed = s.server().list_webhooks(None).await.expect("list after restart");
    assert_eq!(listed.len(), 1, "only wh_keep should survive restart: {listed:?}");
    assert_eq!(listed[0].id, wh_keep.id);
    assert_eq!(listed[0].url, url_keep);
    assert_eq!(listed[0].topics, vec!["board:ops"]);
    assert!(listed[0].has_secret);

    // Emit an event after restart and confirm wh_keep delivers with the persisted HMAC secret.
    let out = s
        .server()
        .emit_event("board:ops", "item.archived", json!({"id": "item-7"}))
        .await
        .expect("emit after restart");
    assert_eq!(out.webhooks_dispatched, 1);

    assert!(
        wait_for_deliveries(&got_keep, 1, Duration::from_secs(5)).await,
        "persisted webhook did not deliver after restart"
    );
    {
        let deliveries = got_keep.lock().unwrap();
        let expected_sig = emcp::webhook_signature(secret, &deliveries[0].raw_body);
        assert_eq!(deliveries[0].headers["x-emcp-signature"].to_str().unwrap(), expected_sig);
        assert_eq!(deliveries[0].json_body["payload"]["id"], "item-7");
    }
    assert!(got_del.lock().unwrap().is_empty(), "deleted webhook must not deliver after restart");

    s.stop().await;
}
