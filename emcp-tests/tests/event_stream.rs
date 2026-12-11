//! The event stream (EMCP-M-BG-EVENTS) and legacy-path REST routes (EMCP-M-BG-SURFACE).
use emcp::*;
use emcp_testkit::*;
use futures::StreamExt;
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use serde_json::json;
use std::time::Duration;

fn id() -> AppIdentity {
    AppIdentity { name: "evs", version: "0.0.1", env_prefix: "EVS", config_file: "evs.yaml", data_dir: "./data" }
}

#[derive(Deserialize, JsonSchema)]
struct CompleteIn {
    run_id: String,
    attempt: Option<u32>,
    status: Option<String>,
}
#[derive(Serialize, Deserialize, JsonSchema)]
struct CompleteOut {
    run_id: String,
    attempt: Option<u32>,
    status: Option<String>,
}
struct Complete;
impl Handler for Complete {
    type Input = CompleteIn;
    type Output = CompleteOut;
    const NAME: &'static str = "complete_run";
    const DESCRIPTION: &'static str = "Completes a run; the run id is a path parameter.";
    const SESSION: SessionUse = SessionUse::None;
    async fn call(&self, ctx: &RequestContext, i: CompleteIn) -> AppResult<CompleteOut> {
        ctx.events().publish("run.completed", &i.run_id, json!({"run_id": i.run_id})).await?;
        Ok(CompleteOut { run_id: i.run_id, attempt: i.attempt, status: i.status })
    }
}

struct Create;
impl Handler for Create {
    type Input = CompleteIn;
    type Output = CompleteOut;
    const NAME: &'static str = "create_run";
    const DESCRIPTION: &'static str = "Creates a run; REST answers 201.";
    const SESSION: SessionUse = SessionUse::None;
    const REST_SUCCESS_STATUS: http::StatusCode = http::StatusCode::CREATED;
    /// A refusal returned as data is not a creation: answer 200.
    fn rest_status(&self, out: &CompleteOut) -> http::StatusCode {
        if out.status.as_deref() == Some("refused") { http::StatusCode::OK } else { http::StatusCode::CREATED }
    }
    async fn call(&self, _ctx: &RequestContext, i: CompleteIn) -> AppResult<CompleteOut> {
        Ok(CompleteOut { run_id: i.run_id, attempt: i.attempt, status: i.status })
    }
}

fn app() -> App {
    AppBuilder::new(id())
        .tool_with_rest(Complete, Method::PATCH, "/api/v1/runs/{run_id}/complete")
        .tool_with_rest(Create, Method::POST, "/api/v1/runs/{run_id}")
        .build()
        .unwrap()
}

async fn next(s: &mut (impl futures::Stream<Item = StoredEvent> + Unpin)) -> StoredEvent {
    tokio::time::timeout(Duration::from_secs(3), s.next()).await.expect("event within 3s").expect("stream open")
}

emcp_testkit::backend_cases!(legacy_path_with_param_and_patch_verb);
async fn legacy_path_with_param_and_patch_verb() {
    let s = TestServer::start(app(), TestConfig::default()).await;
    let (st, b) = s.rest().call("PATCH", "/api/v1/runs/run-0007/complete?attempt=2", Some(&json!({"status": "passed", "run_id": "ignored"})), &[]).await;
    assert_eq!(st, 200, "{b}");
    assert_eq!(b["run_id"], json!("run-0007"), "the path parameter wins over a body field: {b}");
    assert_eq!(b["status"], json!("passed"));
    // The same handler over MCP takes the id as a normal argument.
    let m = s.mcp(None).await;
    let r = m.call("complete_run", json!({"run_id": "run-0008"}), CallMeta::default()).await;
    assert_eq!(r["isError"], json!(false), "{r}");
}

emcp_testkit::backend_cases!(handler_chooses_the_rest_success_status);
async fn handler_chooses_the_rest_success_status() {
    let s = TestServer::start(app(), TestConfig::default()).await;
    let (st, b) = s.rest().post("/api/v1/runs/run-9", &json!({}), None).await;
    assert_eq!((st, b["run_id"].as_str()), (201, Some("run-9")), "{b}");
    let (st, b) = s.rest().post("/api/v1/runs/run-11", &json!({"status": "refused"}), None).await;
    assert_eq!((st, b["status"].as_str()), (200, Some("refused")), "per-result status: a refusal is not a creation: {b}");
    let r = s.mcp(None).await.call("create_run", json!({"run_id": "run-10"}), CallMeta::default()).await;
    assert_eq!(r["isError"], json!(false), "MCP is unaffected by the REST status: {r}");
}

emcp_testkit::backend_cases!(publish_subscribe_filter_replay_and_other_process);
async fn publish_subscribe_filter_replay_and_other_process() {
    let a = TestServer::start(app(), TestConfig::default().yaml("event_stream:\n  poll: 50\n")).await;
    let b = TestServer::try_start_with_db(app(), a.db(), TestConfig::default().yaml("event_stream:\n  poll: 50\n")).await.unwrap();
    let (ea, eb) = (a.context().events().clone(), b.context().events().clone());
    let mut all = Box::pin(ea.subscribe(EventFilter::default()));
    let mut only_x = Box::pin(ea.subscribe(EventFilter { key: Some("x".into()), after: None }));
    let mut on_b = Box::pin(eb.subscribe(EventFilter::default()));
    // first poll registers each stream's starting point
    assert!(tokio::time::timeout(Duration::from_millis(50), all.next()).await.is_err());
    assert!(tokio::time::timeout(Duration::from_millis(50), only_x.next()).await.is_err());
    assert!(tokio::time::timeout(Duration::from_millis(50), on_b.next()).await.is_err());

    ea.publish_to("another", "private", "x", json!({})).await.unwrap();
    let s1 = ea.publish("run.started", "x", json!({"n": 1})).await.unwrap();
    let s2 = ea.publish_to("local", "ledger.updated", "", json!({"entity": "theory"})).await.unwrap();
    let s3 = ea.publish("run.outcomes", "y", json!({"n": 3})).await.unwrap();
    assert!(s1 < s2 && s2 < s3);
    let got: Vec<u64> = vec![next(&mut all).await.seq, next(&mut all).await.seq, next(&mut all).await.seq];
    assert_eq!(got, vec![s1, s2, s3], "unfiltered sees every event, in order");
    assert_eq!(next(&mut only_x).await.seq, s1, "key filter is exact: the unkeyed and y events are not delivered");
    assert!(tokio::time::timeout(Duration::from_millis(300), only_x.next()).await.is_err());
    // The other process delivers the same events (it did not publish them).
    assert_eq!(next(&mut on_b).await.seq, s1);
    assert_eq!(next(&mut on_b).await.seq, s2);
    // Published on b, seen on a.
    eb.publish_to("another", "private", "x", json!({})).await.unwrap();
    let s4 = eb.publish("run.updated", "x", json!({})).await.unwrap();
    assert_eq!(next(&mut all).await.seq, s4);
    // Replay after an id, with the key filter.
    let mut replay = Box::pin(ea.subscribe(EventFilter { key: Some("x".into()), after: Some(s1) }));
    assert_eq!(next(&mut replay).await.seq, s4);
}

emcp_testkit::backend_cases!(replay_before_the_oldest_retained_event_reports_a_gap);
async fn replay_before_the_oldest_retained_event_reports_a_gap() {
    let a = TestServer::start(app(), TestConfig::default().yaml("event_stream:\n  retention:\n    max_events: 64\n")).await;
    let e = a.context().events().clone();
    for i in 0..200 {
        e.publish("k", "", json!({"i": i})).await.unwrap();
    }
    let mut s = Box::pin(e.subscribe(EventFilter { key: None, after: Some(1) }));
    let first = next(&mut s).await;
    assert_eq!(first.kind, "emcp.gap", "{first:?}");
    let second = next(&mut s).await;
    assert!(second.seq > 1 && second.kind == "k");
}

emcp_testkit::backend_cases!(sse_endpoint_carries_ids_and_resumes_from_last_event_id_and_ends_on_drain);
async fn sse_endpoint_carries_ids_and_resumes_from_last_event_id_and_ends_on_drain() {
    let s = TestServer::start(app(), TestConfig::default().yaml("shutdown:\n  grace: 2000\n")).await;
    let e2 = s.context().events().clone();
    let e = e2.clone();
    async fn e_pub(e: &EventStream) {
        e.publish("run.updated", "x", json!({"a": 3})).await.unwrap();
    }
    e.publish("run.started", "x", json!({"a": 1})).await.unwrap();
    e.publish_to("another", "private", "x", json!({})).await.unwrap();
    let s2 = e.publish_to("local", "run.completed", "x", json!({"a": 2})).await.unwrap();
    let url = format!("{}/_emcp/events?key=x", s.mcp_url.trim_end_matches("/mcp"));
    // Resume after the first event: only the second is replayed.
    let mut c = SseClient::connect(&url, Some("1")).await;
    let e = c.next(Duration::from_secs(3)).await.expect("replayed event");
    assert_eq!((e.id.as_deref(), e.event.as_str()), (Some(s2.to_string().as_str()), "run.completed"), "{e:?}");
    assert_eq!(e.data, "{\"a\":2}");
    // A live event arrives.
    e_pub(&e2).await;
    let e = c.next(Duration::from_secs(3)).await.expect("live event");
    assert_eq!(e.event, "run.updated");
    // Stopping the server ends the stream with emcp.draining.
    let stopper = tokio::spawn(async move { s.stop().await });
    let mut last = None;
    while let Some(ev) = c.next(Duration::from_secs(3)).await {
        last = Some(ev);
    }
    assert_eq!(last.map(|e| e.event), Some("emcp.draining".to_string()));
    stopper.await.unwrap();
}
