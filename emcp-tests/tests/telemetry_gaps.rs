//! Tests for OTLP error span status, structured stderr request log correlation, and peak RSS metrics.
use emcp::*;
use emcp_testkit::*;
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use std::sync::{Arc, Mutex};
use std::time::Duration;

fn id(name: &'static str) -> AppIdentity {
    AppIdentity { name, version: "0.0.1", env_prefix: "TG", config_file: "tg.yaml", data_dir: "./data" }
}

#[derive(Deserialize, JsonSchema)]
struct TaskIn {
    #[serde(default)]
    title: Option<String>,
}
#[derive(Serialize, Deserialize, JsonSchema)]
struct TaskOut {
    title: String,
}

struct AddTask;
impl Handler for AddTask {
    type Input = TaskIn;
    type Output = TaskOut;
    const NAME: &'static str = "add_task";
    const DESCRIPTION: &'static str = "Create a task.";
    const SESSION: SessionUse = SessionUse::None;
    async fn call(&self, _ctx: &RequestContext, i: TaskIn) -> AppResult<TaskOut> {
        let title = i
            .title
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .ok_or_else(|| AppError::invalid_input("title is required"))?
            .to_string();
        if title == "offline" { return Err(AppError::unavailable("database offline")); }
        Ok(TaskOut { title })
    }
}

struct AddTaskLater;
impl Handler for AddTaskLater {
    type Input = TaskIn;
    type Output = TaskOut;
    const NAME: &'static str = "add_task_later";
    const DESCRIPTION: &'static str = "Create a task in the background.";
    const COMPLETION: Completion = Completion::LongRunning;
    const SESSION: SessionUse = SessionUse::None;
    async fn call(&self, ctx: &RequestContext, input: TaskIn) -> AppResult<TaskOut> {
        AddTask.call(ctx, input).await
    }
}

fn app() -> App {
    AppBuilder::new(id("telemetry-gaps"))
        .tool(AddTaskLater)
        .tool_with_rest(AddTask, Method::POST, "/tasks")
        .build()
        .unwrap()
}

emcp_testkit::backend_cases!(rest_and_mcp_report_refusals_separately_from_failures, flavor = "multi_thread");
async fn rest_and_mcp_report_refusals_separately_from_failures() {
    let tel = TestTelemetry::install().expect("fresh test process");
    let s = TestServer::start(app(), TestConfig::default()).await;

    let rest_err_tid = "11111111111111111111111111111111";
    let rest_ok_tid = "22222222222222222222222222222222";
    let mcp_err_tid = "33333333333333333333333333333333";

    // 1. Failing REST call with traceparent + request_id + correlation_id + session.
    let (st, body) = s
        .rest()
        .call(
            "POST",
            "/tasks",
            Some(&json!({})),
            &[
                ("traceparent", &format!("00-{rest_err_tid}-00f067aa0ba902b7-01")),
                ("x-request-id", "req-rest-err"),
                ("x-correlation-id", "corr-rest-err"),
                ("x-emcp-session", "sess-rest-err"),
            ],
        )
        .await;
    assert_eq!(st, 422);
    assert_eq!(body["error"]["message"], "title is required");

    // 2. Failing MCP call with _meta traceparent + request_id + correlation_id + session.
    let mcp = s.mcp(Some("sess-mcp-err")).await;
    let res = mcp
        .call(
            "add_task",
            json!({"title": "   "}),
            CallMeta {
                request_id: Some("req-mcp-err".into()),
                correlation_id: Some("corr-mcp-err".into()),
                traceparent: Some(format!("00-{mcp_err_tid}-00f067aa0ba902b7-01")),
                ..Default::default()
            },
        )
        .await;
    assert_eq!(res["isError"], true);
    assert_eq!(res["structuredContent"]["error"]["message"], "title is required");

    // 3. Successful REST call with traceparent + request_id + correlation_id + session.
    let (st_ok, _) = s
        .rest()
        .call(
            "POST",
            "/tasks",
            Some(&json!({"title": "ship it"})),
            &[
                ("traceparent", &format!("00-{rest_ok_tid}-00f067aa0ba902b7-01")),
                ("x-request-id", "req-rest-ok"),
                ("x-correlation-id", "corr-rest-ok"),
                ("x-emcp-session", "sess-rest-ok"),
            ],
        )
        .await;
    assert_eq!(st_ok, 200);

    let rest_fail_tid = "44444444444444444444444444444444";
    let mcp_fail_tid = "55555555555555555555555555555555";
    let (status, _) = s.rest().call("POST", "/tasks", Some(&json!({"title":"offline"})), &[
        ("traceparent", &format!("00-{rest_fail_tid}-00f067aa0ba902b7-01")),
    ]).await;
    assert_eq!(status, 503);
    let failure = mcp.call("add_task", json!({"title":"offline"}), CallMeta {
        traceparent: Some(format!("00-{mcp_fail_tid}-00f067aa0ba902b7-01")), ..Default::default()
    }).await;
    assert_eq!(failure["structuredContent"]["error"]["code"], "UNAVAILABLE");

    let task_tid = "66666666666666666666666666666666";
    let inline = s.mcp_without_tasks(None).await.call("add_task_later", json!({}), CallMeta {
        traceparent: Some(format!("00-{task_tid}-00f067aa0ba902b7-01")), ..Default::default()
    }).await;
    assert_eq!(inline["structuredContent"]["error"]["code"], "INVALID_INPUT");

    // Every non-empty line in stderr logs must be a structured JSON object.
    let raw_logs = tel.log_text();
    let non_empty: Vec<&str> = raw_logs.lines().filter(|l| !l.trim().is_empty()).collect();
    assert!(!non_empty.is_empty(), "expected structured log lines");
    let mut parsed_logs = Vec::with_capacity(non_empty.len());
    for line in &non_empty {
        let parsed: Value = serde_json::from_str(line).unwrap_or_else(|e| panic!("non-JSON log line: {e}: {line}"));
        assert!(parsed.is_object(), "log line is not a JSON object: {line}");
        parsed_logs.push(parsed);
    }

    // Structured logs must correlate trace_id, request_id, correlation_id, and session for all 3 calls.
    for (tid, rid, cid, sess) in [
        (rest_err_tid, "req-rest-err", "corr-rest-err", "sess-rest-err"),
        (mcp_err_tid, "req-mcp-err", "corr-mcp-err", "sess-mcp-err"),
        (rest_ok_tid, "req-rest-ok", "corr-rest-ok", "sess-rest-ok"),
    ] {
        let matched = parsed_logs.iter().any(|v| {
            let f = &v["fields"];
            f["event"] == "request"
                && f["trace_id"] == tid
                && f["request_id"] == rid
                && f["correlation_id"] == cid
                && f["session"] == sess
        });
        assert!(matched, "no structured request log line carries ({tid}, {rid}, {cid}, {sess}); logs:\n{raw_logs}");
    }

    let spans = tel.spans();
    let errors = tel.error_spans();
    for (tid, outcome) in [(rest_err_tid, "refused"), (mcp_err_tid, "refused"), (rest_ok_tid, "ok"),
                           (rest_fail_tid, "failed"), (mcp_fail_tid, "failed"), (task_tid, "refused")] {
        for name in ["emcp.request", "emcp.handler"] {
            assert!(spans.iter().any(|(n, attrs, trace, _)| n == name && trace == tid
                && attrs.get("outcome").map(String::as_str) == Some(outcome)), "{name} missing {outcome} on {tid}");
            if outcome == "failed" {
                assert!(errors.iter().any(|(n, message, trace)| n == name && trace == tid && message == "database offline"));
            } else {
                assert!(!errors.iter().any(|(n, _, trace)| n == name && trace == tid));
            }
        }
        assert!(parsed_logs.iter().any(|log| log["fields"]["event"] == "request" &&
            log["fields"]["trace_id"] == tid && log["fields"]["outcome"] == outcome &&
            log["level"] == if outcome == "failed" { "WARN" } else { "INFO" }));
    }
    assert!(spans.iter().any(|(name, attrs, trace, _)| name == "emcp.task" && trace == task_tid
        && attrs.get("outcome").map(String::as_str) == Some("refused")));
    assert_eq!(s.metrics()["emcp.request.errors"]["UNAVAILABLE"], 2);
    assert!(s.metrics()["emcp.request.errors"]["INVALID_INPUT"].is_null());
    assert_eq!(s.metrics()["emcp.request.refusals"]["INVALID_INPUT"], 3);

    s.stop().await;
}

emcp_testkit::backend_cases!(metrics_snapshot_and_otlp_export_include_rss_and_peak_rss, flavor = "multi_thread");
async fn metrics_snapshot_and_otlp_export_include_rss_and_peak_rss() {
    let bodies: Arc<Mutex<Vec<(String, Vec<u8>)>>> = Default::default();
    let b2 = bodies.clone();
    let router = axum::Router::new().fallback(move |uri: axum::http::Uri, body: axum::body::Bytes| {
        let b2 = b2.clone();
        async move {
            b2.lock().unwrap().push((uri.path().to_string(), body.to_vec()));
            axum::http::StatusCode::OK
        }
    });
    let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", l.local_addr().unwrap());
    tokio::spawn(async move { axum::serve(l, router).await.unwrap() });

    let yaml = format!("telemetry:\n  otlp:\n    endpoint: \"{url}\"\n  metrics:\n    interval: 1000\n");
    let s = TestServer::start(app(), TestConfig::default().yaml(&yaml)).await;

    let rss = emcp::rss_bytes();
    let peak = emcp::rss_peak_bytes();
    assert!(peak >= rss, "peak RSS ({peak}) must be >= current RSS ({rss})");
    #[cfg(target_os = "linux")]
    assert!(rss > 0 && peak > 0, "expected non-zero RSS on Linux: rss={rss}, peak={peak}");

    let snap = s.metrics();
    let snap_rss = snap["emcp.process.rss_bytes"].as_u64().expect("rss_bytes in snapshot");
    let snap_peak = snap["emcp.process.rss_peak_bytes"].as_u64().expect("rss_peak_bytes in snapshot");
    assert!(snap_peak >= snap_rss, "snapshot peak ({snap_peak}) < rss ({snap_rss})");

    let (st, _) = s.rest().post("/tasks", &json!({"title": "measure"}), None).await;
    assert_eq!(st, 200);
    tokio::time::sleep(Duration::from_millis(1300)).await;
    s.stop().await;
    tokio::time::sleep(Duration::from_millis(200)).await;

    let metric_payloads: Vec<Vec<u8>> = bodies
        .lock()
        .unwrap()
        .iter()
        .filter(|(p, _)| p == "/v1/metrics")
        .map(|(_, b)| b.clone())
        .collect();
    assert!(!metric_payloads.is_empty(), "expected /v1/metrics OTLP export");
    let has_metric = |needle: &str| {
        metric_payloads
            .iter()
            .any(|b| b.windows(needle.len()).any(|w| w == needle.as_bytes()))
    };
    assert!(has_metric("emcp.process.rss_bytes"), "OTLP metrics missing emcp.process.rss_bytes");
    assert!(has_metric("emcp.process.rss_peak_bytes"), "OTLP metrics missing emcp.process.rss_peak_bytes");
}
