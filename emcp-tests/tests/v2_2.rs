//! Integration tests for framework-v2 v2.2 ("Pit of Success" API defaults):
//! - `AppBuilder::tool(h)` defaults to `Exposure::Both` (`POST /v1/{H::NAME}` + MCP `{H::NAME}`),
//!   while `AppBuilder::mcp_only(h)` opts out to MCP-only cleanly.
//! - `Store::query_all` and `Tx::query_all` return all matching records past `max_limit` (1,500+).
//! - `HttpHookRequest::env("KEY")` reads caller-supplied env vars from payload `env` or headers
//!   over real `POST /v1/hooks/{event}` requests without touching `std::env::var`.
//! - MCP `tools/list` publishes normalized `outputSchema` with top-level `type: "object"`,
//!   inlined nested structs (zero `$ref` / `$defs`), and object schemas for `serde_json::Value`.

use emcp::*;
use emcp_testkit::*;
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

fn id(name: &'static str) -> AppIdentity {
    AppIdentity {
        name,
        version: "0.2.2",
        env_prefix: "V22",
        config_file: "v22.yaml",
        data_dir: "./data",
    }
}

fn item_schema() -> Value {
    json!({
        "$schema": "https://json-schema.org/draft/2020-12/schema",
        "type": "object",
        "required": ["id", "bucket"],
        "additionalProperties": false,
        "properties": {
            "id": { "type": "string", "minLength": 1 },
            "bucket": { "type": "string", "minLength": 1 }
        }
    })
}

#[derive(Deserialize, JsonSchema)]
struct EchoIn {
    text: String,
}

#[derive(Serialize, Deserialize, JsonSchema)]
struct InnerUser {
    id: String,
    name: String,
}

#[derive(Serialize, Deserialize, JsonSchema)]
struct EchoOut {
    echo: String,
    user: InnerUser,
    extra: Value,
}

struct DefaultBothTool;
impl Handler for DefaultBothTool {
    type Input = EchoIn;
    type Output = EchoOut;
    const NAME: &'static str = "echo_item";
    const DESCRIPTION: &'static str = "Echoes text with a nested user struct.";
    const SESSION: SessionUse = SessionUse::None;

    async fn call(&self, _ctx: &RequestContext, i: EchoIn) -> AppResult<EchoOut> {
        Ok(EchoOut {
            echo: i.text,
            user: InnerUser {
                id: "u-1".into(),
                name: "Ada".into(),
            },
            extra: json!({"ok": true}),
        })
    }
}

struct McpOnlyTool;
impl Handler for McpOnlyTool {
    type Input = EchoIn;
    type Output = EchoOut;
    const NAME: &'static str = "mcp_only_echo";
    const DESCRIPTION: &'static str = "Explicit MCP-only opt-out.";
    const SESSION: SessionUse = SessionUse::None;

    async fn call(&self, _ctx: &RequestContext, i: EchoIn) -> AppResult<EchoOut> {
        Ok(EchoOut {
            echo: i.text,
            user: InnerUser {
                id: "u-2".into(),
                name: "Grace".into(),
            },
            extra: json!({"mcp_only": true}),
        })
    }
}

fn contains_key_recursive(v: &Value, key: &str) -> bool {
    match v {
        Value::Object(m) => m.contains_key(key) || m.values().any(|c| contains_key_recursive(c, key)),
        Value::Array(a) => a.iter().any(|c| contains_key_recursive(c, key)),
        _ => false,
    }
}

emcp_testkit::backend_cases!(tool_defaults_to_both_mcp_only_opts_out_and_output_schema_is_normalized, flavor = "multi_thread");
async fn tool_defaults_to_both_mcp_only_opts_out_and_output_schema_is_normalized() {
    let app = AppBuilder::new(id("v22-exposure"))
        .tool(DefaultBothTool)
        .mcp_only(McpOnlyTool)
        .build()
        .expect("valid v2.2 app");

    let s = TestServer::start(app, TestConfig::default()).await;

    // 1. Default `.tool(DefaultBothTool)` is reachable over REST at POST /v1/echo_item.
    let (st, rest_body) = s
        .rest()
        .post("/v1/echo_item", &json!({"text": "hello-rest"}), None)
        .await;
    assert_eq!(st, 200, "POST /v1/echo_item should work by default: {rest_body}");
    assert_eq!(rest_body["echo"], "hello-rest");
    assert_eq!(rest_body["user"]["name"], "Ada");

    // 2. `.mcp_only(McpOnlyTool)` is NOT exposed over REST.
    let (st_mcp_only, _) = s
        .rest()
        .post("/v1/mcp_only_echo", &json!({"text": "nope"}), None)
        .await;
    assert_eq!(st_mcp_only, 404, "mcp_only handler must not be exposed on REST");

    // 3. Discovery (`GET /_emcp/handlers`) reports both REST and MCP for DefaultBothTool,
    //    and only MCP for McpOnlyTool.
    let (st_h, handlers) = s.rest().get("/_emcp/handlers", None).await;
    assert_eq!(st_h, 200);
    let arr = handlers.as_array().expect("handlers array");
    let echo_entry = arr.iter().find(|h| h["name"] == "echo_item").expect("echo_item in /_emcp/handlers");
    assert_eq!(echo_entry["rest"]["method"], "POST");
    assert_eq!(echo_entry["rest"]["path"], "/v1/echo_item");
    assert_eq!(echo_entry["mcp"]["tool"], "echo_item");

    let mcp_only_entry = arr.iter().find(|h| h["name"] == "mcp_only_echo").expect("mcp_only_echo in /_emcp/handlers");
    assert!(mcp_only_entry.get("rest").is_none());
    assert_eq!(mcp_only_entry["mcp"]["tool"], "mcp_only_echo");

    // 4. Both tools are reachable over MCP, and MCP `tools/list` outputSchema is normalized.
    let mcp = s.mcp(None).await;
    let tools = mcp.list_tools().await;
    let echo_tool = tools
        .iter()
        .find(|t| t["name"] == "echo_item")
        .expect("echo_item in MCP tools/list");
    let out_schema = &echo_tool["outputSchema"];
    assert_eq!(out_schema["type"], "object", "outputSchema must have top-level type=object: {out_schema}");
    assert!(
        !contains_key_recursive(out_schema, "$ref"),
        "outputSchema must not contain dangling $ref: {out_schema}"
    );
    assert!(
        out_schema.get("$defs").is_none(),
        "outputSchema must not retain unused $defs: {out_schema}"
    );
    assert_eq!(out_schema["properties"]["user"]["type"], "object");
    assert_eq!(out_schema["properties"]["user"]["properties"]["name"]["type"], "string");
    assert!(
        out_schema["properties"]["extra"].is_object(),
        "serde_json::Value property must be an object schema, not boolean: {out_schema}"
    );

    let mcp_call = mcp
        .call("echo_item", json!({"text": "hello-mcp"}), CallMeta::default())
        .await;
    assert_eq!(mcp_call["structuredContent"]["echo"], "hello-mcp");

    let mcp_only_call = mcp
        .call("mcp_only_echo", json!({"text": "only-mcp"}), CallMeta::default())
        .await;
    assert_eq!(mcp_only_call["structuredContent"]["echo"], "only-mcp");

    s.stop().await;
}

emcp_testkit::backend_cases!(store_and_tx_query_all_returns_1500_records, flavor = "multi_thread");
async fn store_and_tx_query_all_returns_1500_records() {
    let app = AppBuilder::new(id("v22-query-all"))
        .document_type(DocumentType {
            name: "item",
            collection: "items",
            schema: item_schema(),
            indexed_fields: &["bucket"],
        })
        .build()
        .expect("valid app");

    let s = TestServer::start(app, TestConfig::default()).await;
    let store = s.server().store().clone();
    let ctx = s.context();

    // Insert 1,500 records (exceeding default storage.query.max_limit = 1000) in one transaction,
    // and verify `tx.query_all` sees all 1,500 uncommitted records inside the same transaction.
    let tx_count = store
        .transaction(&ctx, |tx| {
            for i in 0..1500usize {
                let id = format!("item-{i:04}");
                let bucket = if i % 2 == 0 { "even" } else { "odd" };
                tx.put(
                    "items",
                    &id,
                    "item",
                    json!({"id": id, "bucket": bucket}),
                    Some(0),
                )?;
            }
            let all_in_tx = tx.query_all("items", Query::new())?;
            let even_in_tx = tx.query_all("items", Query::new().filter(Filter::eq("bucket", "even")))?;
            Ok((all_in_tx.len(), even_in_tx.len()))
        })
        .await
        .expect("bulk insert tx")
        .value;

    assert_eq!(tx_count, (1500, 750));

    // Verify `Store::query_all` returns all 1,500 committed records cleanly.
    let all = store
        .query_all("items", Query::new())
        .await
        .expect("store.query_all");
    assert_eq!(all.len(), 1500);
    assert_eq!(all.first().unwrap().id, "item-0000");
    assert_eq!(all.last().unwrap().id, "item-1499");

    // Verify `Store::query_all` supports filters as well.
    let odd = store
        .query_all("items", Query::new().filter(Filter::eq("bucket", "odd")))
        .await
        .expect("filtered store.query_all");
    assert_eq!(odd.len(), 750);

    s.stop().await;
}

emcp_testkit::backend_cases!(http_hook_request_env_helper_over_http, flavor = "multi_thread");
async fn http_hook_request_env_helper_over_http() {
    let app = AppBuilder::new(id("v22-hook-env"))
        .http_hook("SessionStart", |_ctx, req| async move {
            match req.env("TASK_ROLE") {
                Some(role) => Ok(Some(HttpHookResponse::context(format!("role={role}")))),
                None => Ok(Some(HttpHookResponse::context("role=none"))),
            }
        })
        .build()
        .expect("valid app");

    let s = TestServer::start(app, TestConfig::default()).await;

    // 1. Caller-supplied payload env.TASK_ROLE.
    let (st1, body1) = s
        .rest()
        .post(
            "/v1/hooks/SessionStart",
            &json!({"env": {"TASK_ROLE": "builder"}}),
            None,
        )
        .await;
    assert_eq!(st1, 200);
    assert_eq!(body1["hookSpecificOutput"]["additionalContext"], "role=builder");

    // 2. Caller-supplied X-Env-Task-Role header fallback.
    let (st2, body2) = s
        .rest()
        .call(
            "POST",
            "/v1/hooks/SessionStart",
            Some(&json!({})),
            &[("X-Env-Task-Role", "reviewer")],
        )
        .await;
    assert_eq!(st2, 200);
    assert_eq!(body2["hookSpecificOutput"]["additionalContext"], "role=reviewer");

    // 3. Caller-supplied X-Task-Role header fallback.
    let (st3, body3) = s
        .rest()
        .call(
            "POST",
            "/v1/hooks/SessionStart",
            Some(&json!({})),
            &[("X-Task-Role", "planner")],
        )
        .await;
    assert_eq!(st3, 200);
    assert_eq!(body3["hookSpecificOutput"]["additionalContext"], "role=planner");

    // 4. Absent env var returns None.
    let (st4, body4) = s
        .rest()
        .post("/v1/hooks/SessionStart", &json!({}), None)
        .await;
    assert_eq!(st4, 200);
    assert_eq!(body4["hookSpecificOutput"]["additionalContext"], "role=none");

    s.stop().await;
}
