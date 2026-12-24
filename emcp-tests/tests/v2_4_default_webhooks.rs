//! Integration tests for framework-v2 v2.4 (Default Durable Webhooks in `AppBuilder::new()`):
//! - `AppBuilder::new()` enables built-in durable webhooks (`register_webhook`, `list_webhooks`,
//!   `delete_webhook`) over both REST (`/v1/...`) and MCP by default, and `emit_event` delivers
//!   to webhooks registered via the default endpoints.
//! - `AppBuilder::with_webhooks()` is a backwards-compatible idempotent no-op (no `DuplicateHandler`).
//! - `AppBuilder::without_webhooks()` opts out cleanly, removing the 3 built-in handlers from REST
//!   and MCP discovery.

use emcp::*;
use emcp_testkit::*;
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

fn id(name: &'static str) -> AppIdentity {
    AppIdentity {
        name,
        version: "0.2.4",
        env_prefix: "V24",
        config_file: "v24.yaml",
        data_dir: "./data",
    }
}

#[derive(Deserialize, JsonSchema)]
struct PingIn {
    topic: String,
    message: String,
}

#[derive(Serialize, Deserialize, JsonSchema)]
struct PingOut {
    webhooks_dispatched: usize,
}

struct PingAndEmit;
impl Handler for PingAndEmit {
    type Input = PingIn;
    type Output = PingOut;
    const NAME: &'static str = "ping_and_emit";
    const DESCRIPTION: &'static str = "Emit a ping event to matching webhooks.";
    const SESSION: SessionUse = SessionUse::Optional;

    async fn call(&self, ctx: &RequestContext, i: PingIn) -> AppResult<PingOut> {
        let out = ctx
            .emit_event(&i.topic, "ping.sent", json!({ "message": i.message }))
            .await?;
        Ok(PingOut {
            webhooks_dispatched: out.webhooks_dispatched,
        })
    }
}

async fn start_receiver() -> (String, Arc<Mutex<Vec<Value>>>) {
    let received: Arc<Mutex<Vec<Value>>> = Arc::new(Mutex::new(Vec::new()));
    let state = received.clone();
    let app = emcp::axum::Router::new().route(
        "/hook",
        emcp::axum::routing::post(move |emcp::axum::Json(body): emcp::axum::Json<Value>| {
            let state = state.clone();
            async move {
                state.lock().unwrap().push(body);
                emcp::axum::http::StatusCode::OK
            }
        }),
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        let _ = emcp::axum::serve(listener, app).await;
    });
    (format!("http://{addr}/hook"), received)
}

emcp_testkit::backend_cases!(default_app_builder_enables_durable_webhooks_over_rest_and_mcp);
async fn default_app_builder_enables_durable_webhooks_over_rest_and_mcp() {
    // Notice: NO `.with_webhooks()` call!
    let app = AppBuilder::new(id("v24-default"))
        .tool(PingAndEmit)
        .build()
        .expect("default AppBuilder with webhooks should build");

    let s = TestServer::start(app, TestConfig::default()).await;
    let m = s.mcp(Some("sess-default")).await;

    // 1. MCP tools/list includes the 3 built-in webhook tools alongside PingAndEmit.
    let tools = m.list_tools().await;
    let tool_names: Vec<&str> = tools.iter().filter_map(|t| t["name"].as_str()).collect();
    for expected in ["ping_and_emit", "register_webhook", "list_webhooks", "delete_webhook"] {
        assert!(
            tool_names.contains(&expected),
            "expected default MCP tool `{expected}` in {tool_names:?}"
        );
    }

    // 2. REST /_emcp/handlers exposes all 4 handlers over both REST and MCP.
    let (st, handlers) = s.rest().get("/_emcp/handlers", None).await;
    assert_eq!(st, 200);
    let handler_names: Vec<&str> = handlers
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|h| h["name"].as_str())
        .collect();
    for expected in ["ping_and_emit", "register_webhook", "list_webhooks", "delete_webhook"] {
        assert!(
            handler_names.contains(&expected),
            "expected default REST handler `{expected}` in {handler_names:?}"
        );
    }

    // 3. Register a webhook via REST POST /v1/register_webhook, list via MCP, emit_event delivers,
    //    then delete via REST POST /v1/delete_webhook.
    let (hook_url, received) = start_receiver().await;
    let (st, reg) = s
        .rest()
        .post(
            "/v1/register_webhook",
            &json!({
                "url": hook_url,
                "topics": ["ops"],
                "events": ["ping.sent"]
            }),
            None,
        )
        .await;
    assert_eq!(st, 200, "register_webhook failed: {reg}");
    let wh_id = reg["id"].as_str().expect("webhook id").to_string();

    let listed = m.call("list_webhooks", json!({}), CallMeta::default()).await;
    assert_ne!(listed["isError"], json!(true), "{listed}");
    let hooks = listed["structuredContent"]["webhooks"].as_array().unwrap();
    assert_eq!(hooks.len(), 1);
    assert_eq!(hooks[0]["id"], wh_id);

    let (st, emit_out) = s
        .rest()
        .post(
            "/v1/ping_and_emit",
            &json!({ "topic": "ops", "message": "hello-v24" }),
            None,
        )
        .await;
    assert_eq!(st, 200, "{emit_out}");
    assert_eq!(emit_out["webhooks_dispatched"], 1);

    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        if !received.lock().unwrap().is_empty() {
            break;
        }
        assert!(Instant::now() < deadline, "timed out waiting for webhook delivery");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let delivered = received.lock().unwrap().clone();
    assert_eq!(delivered.len(), 1);
    assert_eq!(delivered[0]["topic"], "ops");
    assert_eq!(delivered[0]["event"], "ping.sent");
    assert_eq!(delivered[0]["payload"]["message"], "hello-v24");

    let (st, del) = s
        .rest()
        .post("/v1/delete_webhook", &json!({ "id": wh_id }), None)
        .await;
    assert_eq!(st, 200, "{del}");
    assert_eq!(del["deleted"], true);

    s.stop().await;
}

emcp_testkit::backend_cases!(with_webhooks_is_idempotent_and_without_webhooks_opts_out);
async fn with_webhooks_is_idempotent_and_without_webhooks_opts_out() {
    // 1. Calling `.with_webhooks()` repeatedly is backwards-compatible and idempotent.
    let app_idem = AppBuilder::new(id("v24-idem"))
        .with_webhooks()
        .with_webhooks()
        .tool(PingAndEmit)
        .build()
        .expect("idempotent with_webhooks should build without DuplicateHandler");
    let s_idem = TestServer::start(app_idem, TestConfig::default()).await;
    let m_idem = s_idem.mcp(Some("sess-idem")).await;
    let tools_idem = m_idem.list_tools().await;
    assert_eq!(tools_idem.len(), 5, "expected 5 tools (API discovery + 1 app + 3 webhooks), got {tools_idem:?}");
    s_idem.stop().await;

    // 2. Calling `.without_webhooks()` removes all 3 built-in webhook tools from REST and MCP.
    let app_off = AppBuilder::new(id("v24-off"))
        .tool(PingAndEmit)
        .without_webhooks()
        .build()
        .expect("without_webhooks should build");
    let s_off = TestServer::start(app_off, TestConfig::default()).await;
    let m_off = s_off.mcp(Some("sess-off")).await;

    let tools_off = m_off.list_tools().await;
    let names_off: Vec<&str> = tools_off.iter().filter_map(|t| t["name"].as_str()).collect();
    assert_eq!(names_off, vec!["api_spec", "ping_and_emit"]);

    let (st, handlers_off) = s_off.rest().get("/_emcp/handlers", None).await;
    assert_eq!(st, 200);
    let rest_names: Vec<&str> = handlers_off
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|h| h["name"].as_str())
        .collect();
    assert_eq!(rest_names, vec!["ping_and_emit"]);

    let (st, _) = s_off
        .rest()
        .post(
            "/v1/register_webhook",
            &json!({ "url": "http://127.0.0.1:9/hook" }),
            None,
        )
        .await;
    assert_eq!(st, 404, "register_webhook REST route must not exist when without_webhooks() is set");

    s_off.stop().await;

    // 3. `.without_webhooks().with_webhooks()` re-enables them cleanly.
    let app_reenabled = AppBuilder::new(id("v24-re"))
        .tool(PingAndEmit)
        .without_webhooks()
        .with_webhooks()
        .build()
        .expect("re-enabled webhooks should build");
    let s_re = TestServer::start(app_reenabled, TestConfig::default()).await;
    let m_re = s_re.mcp(Some("sess-re")).await;
    assert_eq!(m_re.list_tools().await.len(), 5);
    s_re.stop().await;
}
