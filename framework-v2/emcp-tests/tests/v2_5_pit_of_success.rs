//! Integration tests for framework-v2 v2.5 (single-variable Pit-of-Success registration API):
//! - `AppBuilder::tool(h)` and `AppBuilder::handler(h)` (no `Exposure` argument) both expose
//!   **Both** REST (`POST /v1/{H::NAME}`) and MCP (`{H::NAME}`) by default.
//! - `AppBuilder::tool_with_rest(h, method, path)` exposes **Both** custom REST and MCP (`{H::NAME}`).
//! - `AppBuilder::mcp_only(h)`, `AppBuilder::rest_only(h, method, path)`, and `AppBuilder::internal(h)`
//!   are the explicit opt-out registration methods.

use emcp::*;
use emcp_testkit::*;
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

fn id(name: &'static str) -> AppIdentity {
    AppIdentity {
        name,
        version: "0.2.5",
        env_prefix: "V25",
        config_file: "v25.yaml",
        data_dir: "./data",
    }
}

#[derive(Deserialize, JsonSchema)]
struct PingIn {
    label: String,
}

#[derive(Serialize, Deserialize, JsonSchema)]
struct PingOut {
    label: String,
    via: String,
}

struct PrimaryTool;
impl Handler for PrimaryTool {
    type Input = PingIn;
    type Output = PingOut;
    const NAME: &'static str = "primary_item";
    const DESCRIPTION: &'static str = "Registered via .tool(h).";
    const SESSION: SessionUse = SessionUse::None;
    async fn call(&self, ctx: &RequestContext, i: PingIn) -> AppResult<PingOut> {
        let inner = ctx.call::<InternalHelper>(PingIn { label: i.label }).await?;
        Ok(PingOut { label: inner.label, via: "tool".into() })
    }
}

struct AliasHandler;
impl Handler for AliasHandler {
    type Input = PingIn;
    type Output = PingOut;
    const NAME: &'static str = "alias_item";
    const DESCRIPTION: &'static str = "Registered via .handler(h) alias.";
    const SESSION: SessionUse = SessionUse::None;
    async fn call(&self, _ctx: &RequestContext, i: PingIn) -> AppResult<PingOut> {
        Ok(PingOut { label: i.label, via: "handler".into() })
    }
}

struct CustomRestTool;
impl Handler for CustomRestTool {
    type Input = PingIn;
    type Output = PingOut;
    const NAME: &'static str = "custom_rest_item";
    const DESCRIPTION: &'static str = "Registered via .tool_with_rest(h, GET, /v1/custom-item).";
    const SESSION: SessionUse = SessionUse::None;
    async fn call(&self, _ctx: &RequestContext, i: PingIn) -> AppResult<PingOut> {
        Ok(PingOut { label: i.label, via: "tool_with_rest".into() })
    }
}

struct McpOnlyTool;
impl Handler for McpOnlyTool {
    type Input = PingIn;
    type Output = PingOut;
    const NAME: &'static str = "mcp_only_item";
    const DESCRIPTION: &'static str = "Explicitly MCP-only.";
    const SESSION: SessionUse = SessionUse::None;
    async fn call(&self, _ctx: &RequestContext, i: PingIn) -> AppResult<PingOut> {
        Ok(PingOut { label: i.label, via: "mcp_only".into() })
    }
}

struct RestOnlyTool;
impl Handler for RestOnlyTool {
    type Input = PingIn;
    type Output = PingOut;
    const NAME: &'static str = "rest_only_item";
    const DESCRIPTION: &'static str = "Explicitly REST-only.";
    const SESSION: SessionUse = SessionUse::None;
    async fn call(&self, _ctx: &RequestContext, i: PingIn) -> AppResult<PingOut> {
        Ok(PingOut { label: i.label, via: "rest_only".into() })
    }
}

struct InternalHelper;
impl Handler for InternalHelper {
    type Input = PingIn;
    type Output = PingOut;
    const NAME: &'static str = "internal_item";
    const DESCRIPTION: &'static str = "Internal composition helper.";
    const SESSION: SessionUse = SessionUse::None;
    async fn call(&self, _ctx: &RequestContext, i: PingIn) -> AppResult<PingOut> {
        Ok(PingOut { label: format!("ok:{}", i.label), via: "internal".into() })
    }
}

emcp_testkit::backend_cases!(v2_5_tool_and_handler_expose_both_and_opt_outs_isolate_cleanly);
async fn v2_5_tool_and_handler_expose_both_and_opt_outs_isolate_cleanly() {
    let app = AppBuilder::new(id("v25-pit"))
        .tool(PrimaryTool)
        .handler(AliasHandler)
        .tool_with_rest(CustomRestTool, Method::GET, "/v1/custom-item")
        .mcp_only(McpOnlyTool)
        .rest_only(RestOnlyTool, Method::POST, "/v1/rest-only-item")
        .internal(InternalHelper)
        .build()
        .expect("v2.5 app builds");
    let s = TestServer::start(app, TestConfig::default()).await;

    // 1. .tool(h) exposes Both REST (POST /v1/{NAME}) and MCP ({NAME}) + composes .internal(h).
    let (st, v) = s.rest().call("POST", "/v1/primary_item", Some(&json!({"label": "a"})), &[]).await;
    assert_eq!(st, 200, "rest .tool(h) failed: {v}");
    assert_eq!(v, json!({"label": "ok:a", "via": "tool"}));

    let m = s.mcp(None).await;
    let r = m.call("primary_item", json!({"label": "b"}), CallMeta::default()).await;
    assert_ne!(r.get("isError"), Some(&json!(true)), "mcp .tool(h) failed: {r}");
    assert_eq!(r["structuredContent"], json!({"label": "ok:b", "via": "tool"}));

    // 2. .handler(h) (1-arg alias, no Exposure param) exposes Both REST and MCP identically.
    let (st, v) = s.rest().call("POST", "/v1/alias_item", Some(&json!({"label": "c"})), &[]).await;
    assert_eq!(st, 200, "rest .handler(h) failed: {v}");
    assert_eq!(v, json!({"label": "c", "via": "handler"}));

    let r = m.call("alias_item", json!({"label": "d"}), CallMeta::default()).await;
    assert_ne!(r.get("isError"), Some(&json!(true)), "mcp .handler(h) failed: {r}");
    assert_eq!(r["structuredContent"], json!({"label": "d", "via": "handler"}));

    // 3. .tool_with_rest(h, GET, /v1/custom-item) exposes Both custom REST and MCP.
    let (st, v) = s.rest().call("GET", "/v1/custom-item?label=e", None, &[]).await;
    assert_eq!(st, 200, "rest .tool_with_rest failed: {v}");
    assert_eq!(v, json!({"label": "e", "via": "tool_with_rest"}));

    let r = m.call("custom_rest_item", json!({"label": "f"}), CallMeta::default()).await;
    assert_ne!(r.get("isError"), Some(&json!(true)), "mcp .tool_with_rest failed: {r}");
    assert_eq!(r["structuredContent"], json!({"label": "f", "via": "tool_with_rest"}));

    // 4. .mcp_only(h) opts out of REST cleanly while remaining callable over MCP.
    let (st, _) = s.rest().call("POST", "/v1/mcp_only_item", Some(&json!({"label": "g"})), &[]).await;
    assert_eq!(st, 404, "mcp_only must not expose REST route");

    let r = m.call("mcp_only_item", json!({"label": "h"}), CallMeta::default()).await;
    assert_ne!(r.get("isError"), Some(&json!(true)), "mcp .mcp_only failed: {r}");
    assert_eq!(r["structuredContent"], json!({"label": "h", "via": "mcp_only"}));

    // 5. .rest_only(h, ...) opts out of MCP cleanly while remaining callable over REST.
    let (st, v) = s.rest().call("POST", "/v1/rest-only-item", Some(&json!({"label": "i"})), &[]).await;
    assert_eq!(st, 200, "rest .rest_only failed: {v}");
    assert_eq!(v, json!({"label": "i", "via": "rest_only"}));

    // 6. .internal(h) is exposed on neither REST nor MCP.
    let (st, _) = s.rest().call("POST", "/v1/internal_item", Some(&json!({"label": "j"})), &[]).await;
    assert_eq!(st, 404, "internal must not expose REST route");

    // Verify MCP tools/list contains exactly the MCP-exposed tools (excluding rest_only & internal).
    let tools = m.list_tools().await;
    let names: Vec<&str> = tools.iter().filter_map(|t| t["name"].as_str()).collect();
    assert!(names.contains(&"primary_item"), "missing primary_item in {names:?}");
    assert!(names.contains(&"alias_item"), "missing alias_item in {names:?}");
    assert!(names.contains(&"custom_rest_item"), "missing custom_rest_item in {names:?}");
    assert!(names.contains(&"mcp_only_item"), "missing mcp_only_item in {names:?}");
    assert!(!names.contains(&"rest_only_item"), "rest_only_item leaked to MCP: {names:?}");
    assert!(!names.contains(&"internal_item"), "internal_item leaked to MCP: {names:?}");
}
