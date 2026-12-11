//! End-to-end tests for MCP server-initiated SSE push over `GET /mcp`.
use emcp::*;
use emcp_testkit::*;
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use std::time::Duration;
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::net::TcpStream;

fn id(name: &'static str) -> AppIdentity {
    AppIdentity { name, version: "0.0.1", env_prefix: "PUSH", config_file: "p.yaml", data_dir: "./data" }
}

#[derive(Deserialize, JsonSchema)]
struct WatchIn {
    #[serde(default)]
    list: Option<String>,
}
#[derive(Serialize, Deserialize, JsonSchema)]
struct WatchOut {
    list: String,
    mcp_session_id: Option<String>,
}

struct Watch;
impl Handler for Watch {
    type Input = WatchIn;
    type Output = WatchOut;
    const NAME: &'static str = "watch";
    const DESCRIPTION: &'static str = "Bind caller session to a task list.";
    const SESSION: SessionUse = SessionUse::Required;
    async fn call(&self, ctx: &RequestContext, i: WatchIn) -> AppResult<WatchOut> {
        let list = i
            .list
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .ok_or_else(|| AppError::invalid_input("list is required"))?
            .to_string();
        Ok(WatchOut { list, mcp_session_id: ctx.mcp_session_id().map(str::to_string) })
    }
}

#[derive(Deserialize, JsonSchema)]
struct NotifyIn {
    targets: Vec<String>,
    method: String,
    data: Value,
}
#[derive(Serialize, Deserialize, JsonSchema)]
struct NotifyOut {
    delivered: usize,
}

struct Notify;
impl Handler for Notify {
    type Input = NotifyIn;
    type Output = NotifyOut;
    const NAME: &'static str = "notify";
    const DESCRIPTION: &'static str = "Push a notification to target sessions.";
    const SESSION: SessionUse = SessionUse::Optional;
    async fn call(&self, ctx: &RequestContext, i: NotifyIn) -> AppResult<NotifyOut> {
        let delivered = ctx.push_mcp_to_sessions(&i.targets, &i.method, i.data);
        Ok(NotifyOut { delivered })
    }
}

fn app() -> App {
    AppBuilder::new(id("push-test"))
        .mcp_only(Watch)
        .tool_with_rest(Notify, Method::POST, "/notify")
        .build()
        .unwrap()
}

/// Minimal raw HTTP/1.1 SSE reader over `tokio::net::TcpStream` (supports chunked transfer encoding).
struct SseReader {
    reader: BufReader<TcpStream>,
    chunked: bool,
    buf: String,
}

impl SseReader {
    async fn open_with_accept(
        url: &str,
        accept: &str,
        mcp_sid: Option<&str>,
        logical_sid: Option<&str>,
    ) -> (u16, String, String, Option<Self>) {
        let parsed = Url::parse(url).expect("valid URL");
        let host = parsed.host_str().unwrap_or("127.0.0.1");
        let port = parsed.port().unwrap_or(80);
        let path = parsed.path();
        let mut stream = TcpStream::connect((host, port)).await.expect("connect");
        let mut req = format!("GET {path} HTTP/1.1\r\nHost: {host}:{port}\r\nAccept: {accept}\r\n");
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
        let mut ctype = String::new();
        let mut cc = String::new();
        let mut chunked = false;
        loop {
            let mut line = String::new();
            let n = reader.read_line(&mut line).await.expect("header line");
            if n == 0 || line == "\r\n" || line == "\n" {
                break;
            }
            if let Some((k, v)) = line.split_once(':') {
                let k = k.trim().to_ascii_lowercase();
                let v = v.trim().to_string();
                match k.as_str() {
                    "content-type" => ctype = v,
                    "cache-control" => cc = v,
                    "transfer-encoding" if v.to_ascii_lowercase().contains("chunked") => chunked = true,
                    _ => {}
                }
            }
        }
        if status != 200 {
            return (status, ctype, cc, None);
        }
        (status, ctype, cc, Some(SseReader { reader, chunked, buf: String::new() }))
    }

    async fn open(url: &str, mcp_sid: Option<&str>, logical_sid: Option<&str>) -> (u16, String, String, Option<Self>) {
        Self::open_with_accept(url, "text/event-stream", mcp_sid, logical_sid).await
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

    async fn wait_eof(&mut self, timeout: Duration) -> bool {
        let deadline = tokio::time::Instant::now() + timeout;
        loop {
            let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
            if remaining.is_zero() {
                return false;
            }
            match self.read_more(remaining).await {
                Some(false) => return true,
                Some(true) => continue,
                None => return false,
            }
        }
    }
}

emcp_testkit::backend_cases!(mcp_get_sse_delivers_to_targeted_session_and_isolates_others, flavor = "multi_thread");
async fn mcp_get_sse_delivers_to_targeted_session_and_isolates_others() {
    let s = TestServer::start(app(), TestConfig::default()).await;
    let alpha = s.mcp(Some("alpha")).await;
    let beta = s.mcp(Some("beta")).await;

    let r_a = alpha.call("watch", json!({"list": "ops"}), CallMeta::default()).await;
    assert_eq!(r_a["structuredContent"]["mcp_session_id"].as_str(), alpha.mcp_session_id());
    let r_b = beta.call("watch", json!({"list": "dev"}), CallMeta::default()).await;
    assert_eq!(r_b["structuredContent"]["mcp_session_id"].as_str(), beta.mcp_session_id());

    let (st_a, ct_a, cc_a, mut sse_a) = SseReader::open(alpha.url(), alpha.mcp_session_id(), None).await;
    assert_eq!(st_a, 200);
    assert!(ct_a.contains("text/event-stream"), "content-type: {ct_a}");
    assert!(cc_a.contains("no-cache"), "cache-control: {cc_a}");
    let sse_a = sse_a.as_mut().unwrap();

    let (st_b, ct_b, _, mut sse_b) = SseReader::open(beta.url(), beta.mcp_session_id(), None).await;
    assert_eq!(st_b, 200);
    assert!(ct_b.contains("text/event-stream"));
    let sse_b = sse_b.as_mut().unwrap();

    // Push from beta (MCP) to alpha (logical session).
    let res = beta
        .call(
            "notify",
            json!({"targets": ["alpha"], "method": "notifications/message", "data": {"logger": "task.created", "data": "Task 1"}}),
            CallMeta::default(),
        )
        .await;
    assert_eq!(res["structuredContent"]["delivered"], 1);

    let msg = sse_a.next_json(Duration::from_secs(2)).await.expect("alpha received notification");
    assert_eq!(msg["jsonrpc"], "2.0");
    assert_eq!(msg["method"], "notifications/message");
    assert_eq!(msg["params"]["logger"], "task.created");
    assert_eq!(msg["params"]["data"], "Task 1");

    // Push from REST directly to alpha's logical session as well.
    let (st, body) = s
        .rest()
        .post("/notify", &json!({"targets": ["alpha"], "method": "task.created", "data": {"id": "t2"}}), None)
        .await;
    assert_eq!(st, 200);
    assert_eq!(body["delivered"], 1);

    let msg2 = sse_a.next_json(Duration::from_secs(2)).await.expect("alpha received REST-triggered notification");
    assert_eq!(msg2["method"], "task.created");
    assert_eq!(msg2["params"]["id"], "t2");

    // Beta must have received nothing.
    assert!(sse_b.next_json(Duration::from_millis(250)).await.is_none(), "beta should not receive alpha's notifications");

    s.stop().await;
}

emcp_testkit::backend_cases!(mcp_get_sse_survives_reconnect_without_replaying_missed_events, flavor = "multi_thread");
async fn mcp_get_sse_survives_reconnect_without_replaying_missed_events() {
    let s = TestServer::start(app(), TestConfig::default()).await;
    let alpha = s.mcp(Some("alpha")).await;
    let _ = alpha.call("watch", json!({"list": "ops"}), CallMeta::default()).await;

    let (st, _, _, sse1) = SseReader::open(alpha.url(), alpha.mcp_session_id(), None).await;
    assert_eq!(st, 200);
    drop(sse1);
    tokio::time::sleep(Duration::from_millis(100)).await;

    // Push while disconnected: must be dropped, not buffered.
    let (st, body) = s
        .rest()
        .post("/notify", &json!({"targets": ["alpha"], "method": "notifications/message", "data": {"text": "while-disconnected"}}), None)
        .await;
    assert_eq!(st, 200);
    assert_eq!(body["delivered"], 0);

    // Reconnect with the same Mcp-Session-Id.
    let (st2, _, _, sse2) = SseReader::open(alpha.url(), alpha.mcp_session_id(), None).await;
    assert_eq!(st2, 200);
    let mut sse2 = sse2.unwrap();

    // No replay before the next push.
    assert!(sse2.next_json(Duration::from_millis(150)).await.is_none());

    let (st, body) = s
        .rest()
        .post("/notify", &json!({"targets": ["alpha"], "method": "notifications/message", "data": {"text": "after-reconnect"}}), None)
        .await;
    assert_eq!(st, 200);
    assert_eq!(body["delivered"], 1);

    let msg = sse2.next_json(Duration::from_secs(2)).await.expect("received after reconnect");
    assert_eq!(msg["params"]["text"], "after-reconnect");
    assert!(sse2.next_json(Duration::from_millis(150)).await.is_none());

    s.stop().await;
}

emcp_testkit::backend_cases!(mcp_delete_tears_down_stream_and_session_binding, flavor = "multi_thread");
async fn mcp_delete_tears_down_stream_and_session_binding() {
    let s = TestServer::start(app(), TestConfig::default()).await;
    let alpha = s.mcp(Some("alpha")).await;
    let _ = alpha.call("watch", json!({"list": "ops"}), CallMeta::default()).await;

    let sid = alpha.mcp_session_id().unwrap().to_string();
    assert_eq!(s.context().mcp_sessions_for("alpha"), vec![sid.clone()]);

    let (st, _, _, sse) = SseReader::open(alpha.url(), Some(&sid), None).await;
    assert_eq!(st, 200);
    let mut sse = sse.unwrap();

    // DELETE /mcp closes the active stream and removes the binding.
    let del_status = alpha.delete_session().await;
    assert!(del_status == 200 || del_status == 202 || del_status == 204, "unexpected DELETE status {del_status}");
    assert!(sse.wait_eof(Duration::from_secs(2)).await, "SSE stream should close on DELETE /mcp");
    assert!(s.context().mcp_sessions_for("alpha").is_empty(), "binding should be removed on DELETE /mcp");

    // Re-opening GET /mcp with the deleted Mcp-Session-Id returns 404.
    let (st_after, _, _, _) = SseReader::open(alpha.url(), Some(&sid), None).await;
    assert_eq!(st_after, 404);

    // Missing Accept: text/event-stream returns 406; missing session headers returns 400.
    let (st_406, _, _, _) = SseReader::open_with_accept(alpha.url(), "application/json", Some(&sid), None).await;
    assert_eq!(st_406, 406);

    let (st_400, _, _, _) = SseReader::open(alpha.url(), None, None).await;
    assert_eq!(st_400, 400);

    s.stop().await;
}

emcp_testkit::backend_cases!(mcp_push_to_sessions_deduplicates_targets, flavor = "multi_thread");
async fn mcp_push_to_sessions_deduplicates_targets() {
    let s = TestServer::start(app(), TestConfig::default()).await;
    let alpha = s.mcp(Some("alpha")).await;
    let beta = s.mcp(Some("beta")).await;
    let _ = alpha.call("watch", json!({"list": "ops"}), CallMeta::default()).await;
    let _ = beta.call("watch", json!({"list": "ops"}), CallMeta::default()).await;

    let (_, _, _, sse_a) = SseReader::open(alpha.url(), alpha.mcp_session_id(), None).await;
    let (_, _, _, sse_b) = SseReader::open(beta.url(), beta.mcp_session_id(), None).await;
    let mut sse_a = sse_a.unwrap();
    let mut sse_b = sse_b.unwrap();

    let delivered = s
        .server()
        .push_mcp_to_sessions(&["alpha", "alpha", "beta"], "task.updated", json!({"id": "t9"}));
    assert_eq!(delivered, 2);

    let ma = sse_a.next_json(Duration::from_secs(2)).await.unwrap();
    let mb = sse_b.next_json(Duration::from_secs(2)).await.unwrap();
    assert_eq!(ma["params"]["id"], "t9");
    assert_eq!(mb["params"]["id"], "t9");
    assert!(sse_a.next_json(Duration::from_millis(150)).await.is_none());

    s.stop().await;
}
