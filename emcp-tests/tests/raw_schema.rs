use emcp::*;
use emcp_testkit::*;
use serde::Deserialize;

#[derive(Deserialize, JsonSchema)]
struct Input {
    #[allow(dead_code)]
    name: Option<String>,
}

struct Derived;
impl Handler for Derived {
    type Input = Input;
    type Output = Value;
    const NAME: &'static str = "derived_tool";
    const DESCRIPTION: &'static str = "Uses the derived schema";
    const SESSION: SessionUse = SessionUse::None;

    async fn call(&self, _: &RequestContext, _: Input) -> AppResult<Value> {
        Ok(json!({}))
    }
}

struct Raw;
impl Handler for Raw {
    type Input = Input;
    type Output = Value;
    const NAME: &'static str = "raw_tool";
    const DESCRIPTION: &'static str = "Serves its own schema verbatim";
    const SESSION: SessionUse = SessionUse::None;

    fn raw_input_schema() -> Option<Value> {
        Some(json!({"type": "object", "properties": {"name": {"type": "string"}}}))
    }

    async fn call(&self, _: &RequestContext, _: Input) -> AppResult<Value> {
        Ok(json!({}))
    }
}

emcp_testkit::backend_cases!(raw_schema_is_served_verbatim, flavor = "multi_thread");
async fn raw_schema_is_served_verbatim() {
    let id = AppIdentity {
        name: "raw",
        version: "1",
        env_prefix: "RAW",
        config_file: "raw.yaml",
        data_dir: "./data",
    };
    let app = AppBuilder::new(id).tool(Derived).tool(Raw).build().unwrap();
    let s = TestServer::start(app, TestConfig::default()).await;
    let mcp = s.mcp(None).await;
    let tools = mcp.list_tools().await;
    let find = |name: &str| tools.iter().find(|t| t["name"] == name).unwrap().clone();

    let raw = find("raw_tool");
    assert_eq!(
        raw["inputSchema"],
        json!({"type": "object", "properties": {"name": {"type": "string"}}})
    );
    assert!(raw["inputSchema"].get("$schema").is_none());
    assert!(raw["inputSchema"].get("title").is_none());

    let derived = find("derived_tool");
    assert!(derived["inputSchema"].get("$schema").is_some());
}
