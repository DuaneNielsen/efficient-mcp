//! Verify exported integer attributes against bytes received by clients.
use axum::{Router, body::Body, routing::get};
use emcp::*;
use emcp_testkit::*;
use opentelemetry::Value as Attribute;
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use serde_json::json;

#[derive(Deserialize, JsonSchema)]
struct EchoIn {
    fail: bool,
}

#[derive(Serialize, JsonSchema)]
struct EchoOut {
    text: &'static str,
}

struct Echo;
impl Handler for Echo {
    type Input = EchoIn;
    type Output = EchoOut;
    const NAME: &'static str = "echo";
    const DESCRIPTION: &'static str = "Echo test payload";
    const SESSION: SessionUse = SessionUse::None;
    async fn call(&self, _: &RequestContext, input: EchoIn) -> AppResult<EchoOut> {
        if input.fail {
            Err(AppError::invalid_input("bad input"))
        } else {
            Ok(EchoOut { text: "雪\n\"" })
        }
    }
}

emcp_testkit::backend_cases!(response_bytes_match_payloads);
async fn response_bytes_match_payloads() {
    let capture = emcp::telemetry::install_capture("info").unwrap();
    let app = AppBuilder::new(AppIdentity {
        name: "sizes",
        version: "0.1",
        env_prefix: "SIZES",
        config_file: "sizes.yaml",
        data_dir: "./data",
    })
    .tool(Echo)
    .http_router(|_| {
        Router::new().route(
            "/chunks",
            get(|| async {
                Body::from_stream(futures::stream::iter([
                    Ok::<_, std::convert::Infallible>("one"),
                    Ok("雪"),
                ]))
            }),
        )
    })
    .build()
    .unwrap();
    let server = TestServer::start(app, Default::default()).await;
    let http = reqwest::Client::new();
    let mut rest_sizes = vec![];
    let mut tool_sizes = vec![];
    let mcp = server.mcp(None).await;
    for fail in [false, true] {
        let input = json!({"fail":fail});
        let res = http
            .post(format!("{}/v1/echo", server.base_url))
            .json(&input)
            .send()
            .await
            .unwrap();
        assert_eq!(res.status().is_success(), !fail);
        let bytes = res.bytes().await.unwrap();
        if !fail {
            assert_eq!(bytes.as_ref(), "{\"text\":\"雪\\n\\\"\"}".as_bytes());
        }
        rest_sizes.push(bytes.len() as i64);
        let result = mcp.call("echo", input, Default::default()).await;
        let payload = &result["structuredContent"];
        if fail {
            assert_eq!(payload["error"]["code"], "INVALID_INPUT");
        } else {
            assert_eq!(payload, &json!({"text":"雪\n\""}));
        }
        tool_sizes.push(serde_json::to_vec(payload).unwrap().len() as i64);
    }
    let body = http
        .get(format!("{}/chunks", server.base_url))
        .send()
        .await
        .unwrap()
        .bytes()
        .await
        .unwrap();
    assert_eq!(body.as_ref(), "one雪".as_bytes());
    let head = http
        .head(format!("{}/chunks", server.base_url))
        .send()
        .await
        .unwrap();
    assert!(head.status().is_success());
    assert!(head.bytes().await.unwrap().is_empty());
    server.stop().await;
    let spans = capture.spans.lock().unwrap();
    let sizes = |name: &str, protocol: &str, label_key: &str, label: &str| {
        spans
            .iter()
            .filter(|s| {
                let has = |key, value| {
                    s.attributes
                        .iter()
                        .any(|a| a.key.as_str() == key && a.value.to_string() == value)
                };
                s.name == name && has("protocol", protocol) && has(label_key, label)
            })
            .map(|s| {
                match s
                    .attributes
                    .iter()
                    .find(|a| a.key.as_str() == "response_bytes")
                    .map(|a| &a.value)
                {
                    Some(Attribute::I64(n)) => *n,
                    other => panic!("expected integer response_bytes for {label}, got {other:?}"),
                }
            })
            .collect::<Vec<_>>()
    };
    assert_eq!(sizes("emcp.request", "rest", "handler", "echo"), rest_sizes);
    assert_eq!(sizes("emcp.handler", "mcp", "name", "echo"), tool_sizes);
    assert_eq!(
        sizes("emcp.request", "rest", "handler", "GET /chunks"),
        vec![body.len() as i64]
    );
    assert_eq!(
        sizes("emcp.request", "rest", "handler", "HEAD /chunks"),
        vec![0]
    );
}
