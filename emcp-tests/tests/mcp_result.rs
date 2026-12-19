//! Handler wire formatting is isolated to immediate MCP invocations.
use emcp::*;
use emcp_testkit::*;
use serde_json::{Value, json};
struct Formatted;
impl Handler for Formatted {
    type Input = Value;
    type Output = Value;
    const NAME: &'static str = "formatted";
    const DESCRIPTION: &'static str = "Custom result";
    const SESSION: SessionUse = SessionUse::None;
    async fn call(&self, _: &RequestContext, input: Value) -> AppResult<Value> {
        if input["protocol"] == true {
            Err(AppError::internal(std::io::Error::other("handler failed")))
        } else if input["fail"] == true {
            Err(AppError::invalid_input("refused"))
        } else {
            Ok(json!({"answer":42}))
        }
    }
    fn mcp_protocol_error(&self, input: &Value, _error: &AppError) -> Option<McpProtocolError> {
        (input["protocol"] == true).then(|| {
            McpProtocolError::internal_error(
                "caller-safe protocol failure",
                Some(json!({"tag":input["tag"]})),
            )
        })
    }
    fn mcp_result(&self, input: &Value, result: McpToolResult) -> McpToolResult {
        let v = serde_json::to_value(result).unwrap();
        if v["isError"] == true {
            serde_json::from_value(
                json!({"content":[{"type":"text","text":"custom refusal"}],"isError":true}),
            )
            .unwrap()
        } else {
            serde_json::from_value(json!({"content":[{"type":"text","text":"custom success"},{"type":"text","text":input["tag"]}],"structuredContent":v["structuredContent"]})).unwrap()
        }
    }
}
struct Standard;
impl Handler for Standard {
    type Input = Value;
    type Output = Value;
    const NAME: &'static str = "standard";
    const DESCRIPTION: &'static str = "Default result";
    const SESSION: SessionUse = SessionUse::None;
    async fn call(&self, _: &RequestContext, _: Value) -> AppResult<Value> {
        Ok(json!({"answer":42}))
    }
}
fn app() -> App {
    AppBuilder::new(AppIdentity {
        name: "format-test",
        version: "0",
        env_prefix: "FORMAT",
        config_file: "format.yaml",
        data_dir: "./data",
    })
    .handler(Formatted)
    .handler(Standard)
    .build()
    .unwrap()
}
#[tokio::test]
async fn success_and_error_are_formatted_only_over_mcp() {
    let s = TestServer::start(app(), TestConfig::default()).await;
    let m = s.mcp(None).await;
    let success = m
        .call(
            "formatted",
            json!({"tag":"request tag"}),
            CallMeta::default(),
        )
        .await;
    assert_eq!(success["content"][0]["text"], "custom success");
    assert_eq!(success["content"][1]["text"], "request tag");
    assert_eq!(success["structuredContent"], json!({"answer":42}));
    let error = m
        .call("formatted", json!({"fail":true}), CallMeta::default())
        .await;
    assert_eq!(error["isError"], true);
    assert_eq!(error["content"][0]["text"], "custom refusal");
    assert!(error.get("structuredContent").is_none());
    let (status, rest) = s.rest().post("/v1/formatted", &json!({}), None).await;
    assert_eq!(status, 200);
    assert_eq!(rest, json!({"answer":42}));
    let (status, error) = s
        .rest()
        .post("/v1/formatted", &json!({"fail":true}), None)
        .await;
    assert_eq!(status, 422);
    assert_eq!(error["error"]["message"], "refused");
    let ordinary = m.call("standard", json!({}), CallMeta::default()).await;
    assert_eq!(ordinary["structuredContent"], json!({"answer":42}));
    assert_eq!(ordinary["content"][0]["text"], "{\"answer\":42}");
}

#[tokio::test]
async fn protocol_errors_preserve_json_rpc_code_message_and_data_without_changing_rest() {
    let s = TestServer::start(app(), TestConfig::default()).await;
    let m = s.mcp(None).await;
    let error = m
        .call(
            "formatted",
            json!({"protocol":true,"tag":"p"}),
            CallMeta::default(),
        )
        .await;
    assert_eq!(
        error["jsonrpc_error"],
        json!({"code":-32603,"message":"caller-safe protocol failure","data":{"tag":"p"}})
    );
    let (status, error) = s
        .rest()
        .post("/v1/formatted", &json!({"protocol":true}), None)
        .await;
    assert_eq!(status, 500);
    assert_eq!(error["error"]["code"], "INTERNAL");
    let ordinary = m.call("standard", json!({}), CallMeta::default()).await;
    assert_eq!(ordinary["structuredContent"], json!({"answer":42}));
}
