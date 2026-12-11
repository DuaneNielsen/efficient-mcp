//! Custom MCP resources beside the skill resources (an application-provided `emcp://openapi` catalog).
use emcp::*;
use emcp_testkit::*;
use serde_json::json;

fn id() -> AppIdentity {
    AppIdentity { name: "res", version: "0.0.1", env_prefix: "RES", config_file: "res.yaml", data_dir: "./data" }
}

emcp_testkit::backend_cases!(custom_resource_is_listed_and_readable);
async fn custom_resource_is_listed_and_readable() {
    let app = AppBuilder::new(id())
        .skill(Skill { name: "how-to", summary: "s", body: "# b" })
        .resource("emcp://openapi", "openapi", "REST endpoint catalog", "application/json", || json!({"paths": ["/a"]}).to_string())
        .build()
        .unwrap();
    let s = TestServer::start(app, TestConfig::default()).await;
    let m = s.mcp(None).await;
    let list = m.list_resources().await;
    let uris: Vec<&str> = list.iter().filter_map(|r| r["uri"].as_str()).collect();
    assert!(uris.contains(&"skill://how-to/SKILL.md") && uris.contains(&"emcp://openapi"), "{uris:?}");
    let r = m.read_resource("emcp://openapi").await;
    let r = r.get("result").cloned().unwrap_or(r);
    assert_eq!(r["contents"][0]["mimeType"], json!("application/json"), "{r}");
    assert_eq!(r["contents"][0]["text"], json!("{\"paths\":[\"/a\"]}"));
    let missing = m.rpc("resources/read", json!({"uri": "emcp://nope"})).await;
    assert_eq!(missing["error"]["code"], json!(-32002), "{missing}");
}

#[test]
fn resource_uri_rules() {
    let dup = AppBuilder::new(id()).resource("emcp://x", "x", "d", "text/plain", String::new).resource("emcp://x", "y", "d", "text/plain", String::new).build();
    assert!(matches!(dup, Err(BuildError::DuplicateResource(_))));
    let skill_scheme = AppBuilder::new(id()).resource("skill://a/SKILL.md", "x", "d", "text/plain", String::new).build();
    assert!(matches!(skill_scheme, Err(BuildError::InvalidResourceUri(_))));
}
