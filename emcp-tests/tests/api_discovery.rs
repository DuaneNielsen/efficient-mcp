use emcp::axum::http::Method;
use emcp::*;
use emcp_testkit::*;
use serde_json::{Value, json};

struct ReadItems;
impl Handler for ReadItems {
    type Input = Value;
    type Output = Value;
    const NAME: &'static str = "read_items";
    const DESCRIPTION: &'static str = "Read items";
    const SESSION: SessionUse = SessionUse::None;
    const REQUIRES_AUTH: bool = true;
    async fn call(&self, _: &RequestContext, _: Value) -> AppResult<Value> {
        Ok(json!({"items": []}))
    }
}

fn identity() -> AppIdentity {
    AppIdentity {
        name: "api-discovery",
        version: "1.2.3",
        env_prefix: "API_DISCOVERY",
        config_file: "app.yaml",
        data_dir: "./data",
    }
}

#[tokio::test]
async fn api_discovery_is_available_over_rest_mcp_tool_and_resource() {
    let app = AppBuilder::new(identity())
        .tool_with_rest(ReadItems, Method::GET, "/items")
        .build()
        .unwrap();
    let s = TestServer::start(app, TestConfig::default()).await;

    let (status, document) = s.rest().get("/openapi.json", None).await;
    assert_eq!(status, 200);
    assert_eq!(document["openapi"], "3.1.0");
    assert_eq!(document["info"]["title"], "api-discovery");
    assert_eq!(
        document["paths"]["/items"]["get"]["operationId"],
        "read_items"
    );
    assert_eq!(
        document["paths"]["/items"]["get"]["security"][0]["bearerAuth"],
        json!([])
    );

    let mcp = s.mcp(None).await;
    let tools = mcp.list_tools().await;
    assert!(tools.iter().any(|tool| tool["name"] == "api_spec"));
    let index = mcp.call("api_spec", json!({}), CallMeta::default()).await;
    assert_eq!(
        index["structuredContent"]["operations"][0]["operation_id"],
        "read_items"
    );
    let detail = mcp
        .call(
            "api_spec",
            json!({"operation_id":"read_items"}),
            CallMeta::default(),
        )
        .await;
    assert!(detail["structuredContent"]["operation"]["output_schema"].is_object());
    assert_eq!(
        detail["structuredContent"]["operation"]["requires_auth"],
        true
    );
    let full = mcp
        .call(
            "api_spec",
            json!({"include_openapi":true}),
            CallMeta::default(),
        )
        .await;
    assert_eq!(full["structuredContent"]["openapi"]["openapi"], "3.1.0");

    let resources = mcp.list_resources().await;
    assert!(
        resources
            .iter()
            .any(|resource| resource["uri"] == "emcp://openapi")
    );
    let resource = mcp.read_resource("emcp://openapi").await;
    assert!(
        resource["result"]["contents"][0]["text"]
            .as_str()
            .unwrap()
            .contains("\"openapi\":\"3.1.0\"")
    );
}

#[tokio::test]
async fn api_discovery_can_be_disabled() {
    let app = AppBuilder::new(identity())
        .api_discovery(false)
        .build()
        .unwrap();
    let s = TestServer::start(app, TestConfig::default()).await;
    let mcp = s.mcp(None).await;
    assert!(!mcp.list_tools().await.iter().any(|tool| tool["name"] == "api_spec"));
    assert!(!mcp.list_resources().await.iter().any(|resource| resource["uri"] == "emcp://openapi"));
    assert_eq!(s.rest().get("/openapi.json", None).await.0, 404);
}
