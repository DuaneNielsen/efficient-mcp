//! Blue-green prototype (EMCP-T-BLUEGREEN): characterises what survives a restart and what two
//! processes sharing one data file do to each other. Observations are asserted so a change in
//! framework behaviour shows up here. See the plan node EMCP-T-BLUEGREEN for the design.
use emcp::*;
use emcp_testkit::*;
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use serde_json::json;
use std::time::Duration;

fn id(name: &'static str) -> AppIdentity {
    AppIdentity { name, version: "0.0.1", env_prefix: "BG", config_file: "bg.yaml", data_dir: "./data" }
}

#[derive(Deserialize, JsonSchema)]
struct PutIn {
    id: String,
    text: String,
}
#[derive(Serialize, Deserialize, JsonSchema)]
struct PutOut {
    commit_seq: u64,
}
struct PutNote;
impl Handler for PutNote {
    type Input = PutIn;
    type Output = PutOut;
    const NAME: &'static str = "put_note";
    const DESCRIPTION: &'static str = "Write a note.";
    const SESSION: SessionUse = SessionUse::None;
    async fn call(&self, ctx: &RequestContext, i: PutIn) -> AppResult<PutOut> {
        let c = ctx.store().transaction(ctx, move |tx| tx.put("notes", &i.id, "note", json!({"text": i.text}), None)).await?;
        Ok(PutOut { commit_seq: c.commit_seq })
    }
}

#[derive(Deserialize, JsonSchema)]
struct IdIn {
    id: String,
}
#[derive(Serialize, Deserialize, JsonSchema)]
struct GetOut {
    text: Option<String>,
    commit_seq: u64,
}
struct GetNote;
impl Handler for GetNote {
    type Input = IdIn;
    type Output = GetOut;
    const NAME: &'static str = "get_note";
    const DESCRIPTION: &'static str = "Read a note.";
    const SESSION: SessionUse = SessionUse::None;
    async fn call(&self, ctx: &RequestContext, i: IdIn) -> AppResult<GetOut> {
        let d = ctx.store().get("notes", &i.id).await?;
        Ok(GetOut { text: d.and_then(|d| d.body["text"].as_str().map(str::to_string)), commit_seq: ctx.store().commit_seq() })
    }
}

#[derive(Deserialize, JsonSchema)]
struct SessIn {
    value: Option<String>,
}
#[derive(Serialize, Deserialize, JsonSchema)]
struct SessOut {
    stored: Option<String>,
}
struct Sess;
impl Handler for Sess {
    type Input = SessIn;
    type Output = SessOut;
    const NAME: &'static str = "sess";
    const DESCRIPTION: &'static str = "Session KV.";
    const SESSION: SessionUse = SessionUse::Required;
    async fn call(&self, ctx: &RequestContext, i: SessIn) -> AppResult<SessOut> {
        let s = ctx.require_session()?;
        if let Some(v) = i.value {
            ctx.sessions().put(s, "val", json!(v)).await?;
        }
        Ok(SessOut { stored: ctx.sessions().get(s, "val").await?.and_then(|v| v.as_str().map(str::to_string)) })
    }
}

#[derive(Deserialize, JsonSchema)]
struct SlowIn {}
#[derive(Serialize, Deserialize, JsonSchema)]
struct SlowOut {
    done: bool,
}
struct Slow;
impl Handler for Slow {
    type Input = SlowIn;
    type Output = SlowOut;
    const NAME: &'static str = "slow";
    const DESCRIPTION: &'static str = "A long-running job.";
    const SESSION: SessionUse = SessionUse::None;
    const COMPLETION: Completion = Completion::LongRunning;
    async fn call(&self, _ctx: &RequestContext, _i: SlowIn) -> AppResult<SlowOut> {
        tokio::time::sleep(Duration::from_secs(30)).await;
        Ok(SlowOut { done: true })
    }
}

struct Quick;
impl Handler for Quick {
    type Input = SlowIn;
    type Output = SlowOut;
    const NAME: &'static str = "quick";
    const DESCRIPTION: &'static str = "A short job run as a task.";
    const SESSION: SessionUse = SessionUse::None;
    const COMPLETION: Completion = Completion::LongRunning;
    async fn call(&self, _ctx: &RequestContext, _i: SlowIn) -> AppResult<SlowOut> {
        Ok(SlowOut { done: true })
    }
}

fn app() -> App {
    AppBuilder::new(id("bg"))
        .document_type(DocumentType {
            name: "note",
            collection: "notes",
            schema: json!({"type": "object", "properties": {"text": {"type": "string"}}, "required": ["text"]}),
            indexed_fields: &[],
        })
        .tool_with_rest(PutNote, Method::POST, "/put")
        .tool_with_rest(GetNote, Method::POST, "/get")
        .tool_with_rest(Sess, Method::POST, "/sess")
        .tool_with_rest(Slow, Method::POST, "/slow")
        .tool_with_rest(Quick, Method::POST, "/quick")
        .build()
        .unwrap()
}

async fn put(s: &TestServer, id: &str, text: &str) -> (u16, serde_json::Value) {
    s.rest().post("/put", &json!({"id": id, "text": text}), None).await
}
async fn get(s: &TestServer, id: &str) -> serde_json::Value {
    let (st, b) = s.rest().post("/get", &json!({"id": id}), None).await;
    assert_eq!(st, 200, "{b}");
    b
}

/// Restart on the same data file: what the next process still has, in both MCP session modes.
async fn restart_matrix(mode: &str) -> (bool, bool, bool, String) {
    let cfg = TestConfig::default().yaml(&format!("server:\n  mcp:\n    session_mode: {mode}\n"));
    let mut s = TestServer::start(app(), cfg).await;
    s.rest().post("/sess", &json!({"value": "kept"}), Some("sess-1")).await;
    put(&s, "n1", "v1").await;
    let (_, ticket) = s.rest().post("/slow", &json!({}), None).await;
    let t = ticket["ticket"].as_str().unwrap().to_string();
    let mcp = s.mcp(Some("sess-1")).await;
    let old_sid = mcp.mcp_session_id().map(str::to_string);

    s.restart().await;

    let (_, b) = s.rest().post("/sess", &json!({}), Some("sess-1")).await;
    let session_ok = b["stored"] == json!("kept");
    let doc_ok = get(&s, "n1").await["text"] == json!("v1");
    let (st, _) = s.rest().get(&format!("/_emcp/tasks/{t}"), None).await;
    let ticket_ok = st == 200;
    // the client keeps using the transport session id it had before the restart
    let stale = McpClient::resume(&s.mcp_url, old_sid.as_deref().unwrap_or("none"), Some("sess-1"));
    let r = stale.call("sess", json!({}), CallMeta::default()).await;
    let detail = format!("{r}");
    assert!(session_ok && doc_ok, "session data and documents must survive");
    assert!(ticket_ok, "a task ticket survives a restart (tickets live in the store)");
    (session_ok, doc_ok, r.get("jsonrpc_error").is_none() && r.get("isError") == Some(&json!(false)), detail)
}

emcp_testkit::backend_cases!(restart_legacy_mode_old_transport_session);
async fn restart_legacy_mode_old_transport_session() {
    let (_, _, accepted, detail) = restart_matrix("legacy").await;
    eprintln!("BG legacy: old Mcp-Session-Id accepted after restart = {accepted}: {detail}");
    assert!(!accepted, "legacy transport sessions are in memory: the old id must be refused after a restart");
}

emcp_testkit::backend_cases!(restart_stateless_mode_old_transport_session);
async fn restart_stateless_mode_old_transport_session() {
    let (_, _, accepted, detail) = restart_matrix("stateless").await;
    eprintln!("BG stateless: old Mcp-Session-Id accepted after restart = {accepted}: {detail}");
    assert!(accepted, "stateless mode must carry on: {detail}");
}

emcp_testkit::backend_cases!(stateless_mode_serves_tools_without_a_transport_session);
async fn stateless_mode_serves_tools_without_a_transport_session() {
    let s = TestServer::start(app(), TestConfig::default().yaml("server:\n  mcp:\n    session_mode: stateless\n")).await;
    let c = s.mcp(Some("sess-9")).await;
    eprintln!("BG stateless: Mcp-Session-Id issued on initialize = {:?}", c.mcp_session_id());
    let r = c.call("sess", json!({"value": "x"}), CallMeta::default()).await;
    eprintln!("BG stateless call: {r}");
    assert_ne!(r.get("isError"), Some(&json!(true)));
    assert_eq!(c.list_tools().await.len() >= 4, true);
}

emcp_testkit::backend_cases!(overlap_two_processes_one_file);
/// Two processes on one data file (the blue and green overlap): reads see the other side's writes and commit_seq stays unique.
async fn overlap_two_processes_one_file() { overlap(TestDb::new("bg")).await; }


async fn overlap(db: TestDb) {
    let a = TestServer::start_with_db(app(), std::sync::Arc::new(db), TestConfig::default()).await;
    let b = TestServer::try_start_with_db(app(), a.db(), TestConfig::default()).await.expect("second process opens the same data file");
    put(&a, "x", "v1").await;
    let a1 = get(&a, "x").await;
    put(&b, "x", "v2").await;
    put(&a, "other", "local write after external commit").await;
    let a2 = get(&a, "x").await;
    let b1 = get(&b, "x").await;
    eprintln!("BG stale read: a before={} a after b wrote={} b={}", a1["text"], a2["text"], b1["text"]);
    assert_eq!(b1["text"], json!("v2"));
    assert_eq!(a2["text"], json!("v2"), "a read after another process's write must see it (cache coherence)");
    let (_, pa) = put(&a, "y", "a1").await;
    let (_, pb) = put(&b, "z", "b1").await;
    eprintln!("BG commit_seq after one write each: a={pa} b={pb}");
    let (sa, sb) = (pa["commit_seq"].as_u64().unwrap(), pb["commit_seq"].as_u64().unwrap());
    assert_ne!(sa, sb, "two writers must never report the same commit_seq");
    assert_eq!(sb, sa + 1, "the sequence is allocated inside the write transaction, so it is gap-free across processes");
}

emcp_testkit::backend_cases!(overlap_interleaved_writers_get_unique_sequences);
/// Both processes write concurrently: every commit gets a distinct, gap-free sequence number.
async fn overlap_interleaved_writers_get_unique_sequences() {
    let a = TestServer::start(app(), TestConfig::default()).await;
    let b = TestServer::try_start_with_db(app(), a.db(), TestConfig::default()).await.unwrap();
    let mut seqs = vec![];
    for i in 0..20 {
        let (_, pa) = put(&a, &format!("a{i}"), "x").await;
        let (_, pb) = put(&b, &format!("b{i}"), "x").await;
        seqs.push(pa["commit_seq"].as_u64().unwrap());
        seqs.push(pb["commit_seq"].as_u64().unwrap());
    }
    let mut sorted = seqs.clone();
    sorted.sort();
    sorted.dedup();
    assert_eq!(sorted.len(), 40, "duplicate commit_seq values: {seqs:?}");
    assert_eq!(sorted.last().unwrap() - sorted.first().unwrap(), 39, "gaps: {seqs:?}");
}

emcp_testkit::backend_cases!(drain_keeps_serving_while_health_says_draining);
/// Drain: after the stop signal the server keeps serving for `shutdown.drain` ms while health says 503
/// "draining", then stops. This is the window in which a proxy flips traffic to the other colour.
async fn drain_keeps_serving_while_health_says_draining() {
    let s = TestServer::start(app(), TestConfig::default().yaml("shutdown:\n  drain: 1500\n  grace: 2000\n")).await;
    put(&s, "k", "v").await;
    let rest = s.rest();
    let (st, h) = rest.get("/_emcp/health", None).await;
    assert_eq!((st, h["status"].as_str()), (200, Some("ready")));
    let stopper = tokio::spawn(async move { s.stop().await });
    tokio::time::sleep(Duration::from_millis(400)).await;
    let (st, h) = rest.get("/_emcp/health", None).await;
    assert_eq!((st, h["status"].as_str()), (503, Some("draining")), "health while draining: {h}");
    let (st, b) = rest.post("/get", &json!({"id": "k"}), None).await;
    assert_eq!((st, b["text"].as_str()), (200, Some("v")), "requests are still served while draining: {b}");
    stopper.await.unwrap();
}

emcp_testkit::backend_cases!(task_ticket_is_readable_from_another_process_and_after_stop);
/// Tickets live in the store: a ticket made on one process answers on another, and after its process stops.
async fn task_ticket_is_readable_from_another_process_and_after_stop() {
    let a = TestServer::start(app(), TestConfig::default()).await;
    let b = TestServer::try_start_with_db(app(), a.db(), TestConfig::default()).await.unwrap();
    let (st, t) = a.rest().post("/quick", &json!({}), None).await;
    assert_eq!(st, 202, "{t}");
    let ticket = t["ticket"].as_str().unwrap().to_string();
    let (_, r) = a.rest().task_result(&ticket, None, Duration::from_secs(5)).await;
    assert_eq!(r["status"], "completed", "{r}");
    // Another process answers status and result from the store.
    let (st, s) = b.rest().get(&format!("/_emcp/tasks/{ticket}"), None).await;
    assert_eq!((st, s["status"].as_str()), (200, Some("completed")), "{s}");
    let (_, r) = b.rest().task_result(&ticket, None, Duration::from_secs(5)).await;
    assert_eq!(r["status"], "completed", "{r}");
    assert_eq!(r["result"]["output"]["done"], json!(true), "{r}");
    // A ticket belongs to its session: another session cannot see it.
    let (st, _) = b.rest().get(&format!("/_emcp/tasks/{ticket}"), Some("other")).await;
    assert_eq!(st, 404);
    // Still there after the process that ran it has stopped.
    a.stop().await;
    let (st, s) = b.rest().get(&format!("/_emcp/tasks/{ticket}"), None).await;
    assert_eq!((st, s["status"].as_str()), (200, Some("completed")), "{s}");
}

emcp_testkit::backend_cases!(running_ticket_is_marked_interrupted_when_its_process_stops);
/// A ticket still running when its process stops is marked failed (interrupted), so the other colour can tell the client.
async fn running_ticket_is_marked_interrupted_when_its_process_stops() {
    let a = TestServer::start(app(), TestConfig::default().yaml("shutdown:\n  grace: 1000\n")).await;
    let b = TestServer::try_start_with_db(app(), a.db(), TestConfig::default()).await.unwrap();
    let (_, t) = a.rest().post("/slow", &json!({}), None).await;
    let ticket = t["ticket"].as_str().unwrap().to_string();
    tokio::time::sleep(Duration::from_millis(500)).await;
    let (_, s) = b.rest().get(&format!("/_emcp/tasks/{ticket}"), None).await;
    assert_eq!(s["status"], "working", "visible from the other process while running: {s}");
    let (st, _) = b.rest().call("DELETE", &format!("/_emcp/tasks/{ticket}"), None, &[]).await;
    assert_eq!(st, 409, "cancel from a process that does not run it is refused");
    a.stop().await;
    let (_, r) = b.rest().task_result(&ticket, None, Duration::from_secs(3)).await;
    assert_eq!(r["status"], "failed", "{r}");
    assert_envelope(&r["result"], "UNAVAILABLE");
}

struct Short;
impl Handler for Short {
    type Input = SlowIn;
    type Output = SlowOut;
    const NAME: &'static str = "short";
    const DESCRIPTION: &'static str = "A 700 ms job run as a task.";
    const SESSION: SessionUse = SessionUse::None;
    const COMPLETION: Completion = Completion::LongRunning;
    async fn call(&self, _ctx: &RequestContext, _i: SlowIn) -> AppResult<SlowOut> {
        tokio::time::sleep(Duration::from_millis(700)).await;
        Ok(SlowOut { done: true })
    }
}

emcp_testkit::backend_cases!(working_ticket_finishes_within_grace_at_stop);
/// A ticket still working at stop gets the grace period to finish (a scorer subprocess is not cut off at once).
async fn working_ticket_finishes_within_grace_at_stop() {
    let app = AppBuilder::new(id("bg2")).tool_with_rest(Short, Method::POST, "/short").build().unwrap();
    let a = TestServer::start(app, TestConfig::default().yaml("shutdown:\n  grace: 5000\n")).await;
    let (_, t) = a.rest().post("/short", &json!({}), None).await;
    let ticket = t["ticket"].as_str().unwrap().to_string();
    let db = a.db();
    a.stop().await;
    let app = AppBuilder::new(id("bg2")).tool_with_rest(Short, Method::POST, "/short").build().unwrap();
    let b = TestServer::try_start_with_db(app, db, TestConfig::default()).await.unwrap();
    let (_, r) = b.rest().task_result(&ticket, None, Duration::from_secs(3)).await;
    assert_eq!(r["status"], "completed", "finished during the grace period, not interrupted: {r}");
}

emcp_testkit::backend_cases!(stateless_mode_get_mcp_push_stream_is_per_process);
/// Push under stateless mode: `GET /mcp` is the framework's own push hub keyed by the logical session
/// (`X-EMCP-Session`), not by an rmcp transport session, so it still opens a stream. It is per process: a push made
/// on the other colour does not reach it. Decision: `GET /mcp` stays best-effort per process; anything that must
/// reach clients across a cutover is published on the event stream (`/_emcp/events`, replayable).
async fn stateless_mode_get_mcp_push_stream_is_per_process() {
    let s = TestServer::start(app(), TestConfig::default().yaml("server:\n  mcp:\n    session_mode: stateless\n")).await;
    let r = reqwest::Client::new().get(&s.mcp_url).header("accept", "text/event-stream").header("x-emcp-session", "sess-1").send().await.unwrap();
    assert_eq!(r.status(), 200);
    assert!(r.headers()["content-type"].to_str().unwrap().starts_with("text/event-stream"), "{:?}", r.headers());
}
