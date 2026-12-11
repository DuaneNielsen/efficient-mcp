//! One handler definition served over REST and MCP; the error envelope on both; request context.
mod common;
use common::*;
use emcp_testkit::*;
use parts_catalog::*;
use serde_json::json;

emcp_testkit::backend_cases!(same_handler_over_rest_and_mcp);
async fn same_handler_over_rest_and_mcp() {
    let s = server().await;
    create(&s, "bolt-1", "fastener", 0.25).await;
    // REST read.
    let (st, v) = s.rest().get("/parts/one?id=bolt-1", None).await;
    assert_eq!(st, 200);
    assert_eq!(v["part"]["name"], "Part bolt-1");
    assert_output_schema::<GetPart>(&v);
    // MCP read of the same document through the same handler.
    let m = s.mcp(None).await;
    let r = m.call("get_part", json!({"id": "bolt-1"}), CallMeta::default()).await;
    assert_ne!(r["isError"], json!(true), "{r}");
    assert_eq!(r["structuredContent"], v, "MCP structuredContent equals the REST body");
    // And a write over MCP is visible over REST.
    let w = m.call("create_part", part("nut-1", "fastener", 0.1), CallMeta::default()).await;
    assert_eq!(w["structuredContent"]["rev"], 1, "{w}");
    let (st, v) = s.rest().get("/parts/one?id=nut-1", None).await;
    assert_eq!((st, v["rev"].as_u64()), (200, Some(1)));
}

emcp_testkit::backend_cases!(tools_list_reflects_exposures_and_schemas);
async fn tools_list_reflects_exposures_and_schemas() {
    let s = server().await;
    let tools = s.mcp(None).await.list_tools().await;
    let names: Vec<&str> = tools.iter().filter_map(|t| t["name"].as_str()).collect();
    for t in ["create_part", "get_part", "list_parts", "add_component", "bill_of_materials", "describe_part", "subscribe", "unsubscribe"] {
        assert!(names.contains(&t), "missing tool {t}: {names:?}");
    }
    // REST-only handlers are not tools.
    assert!(!names.contains(&"delete_part") && !names.contains(&"remove_component"));
    let get = tools.iter().find(|t| t["name"] == "get_part").unwrap();
    assert_eq!(get["inputSchema"]["properties"]["id"]["type"], "string");
    assert!(get["outputSchema"]["properties"]["part"].is_object());
    // Long-running tool: outputSchema is anyOf [output, {spill}, working ticket], marked as task-required.
    let bom = tools.iter().find(|t| t["name"] == "bill_of_materials").unwrap();
    assert_eq!(bom["outputSchema"]["anyOf"].as_array().map(|a| a.len()), Some(3), "{bom}");
    assert_eq!(bom["_meta"]["io.modelcontextprotocol/tasks"]["taskSupport"], "required");
    // MCP-only handler has no REST route.
    let (st, v) = s.rest().get("/describe", None).await;
    assert_eq!(st, 404);
    assert_envelope(&v, "NOT_FOUND");
    // REST discovery lists every handler with schemas.
    let (st, list) = s.rest().get("/_emcp/handlers", None).await;
    assert_eq!(st, 200);
    let d = list.as_array().unwrap().iter().find(|h| h["name"] == "describe_part").unwrap();
    assert!(d.get("rest").is_none() && d["mcp"]["tool"] == "describe_part");
}

emcp_testkit::backend_cases!(errors_use_one_envelope_on_both_protocols);
async fn errors_use_one_envelope_on_both_protocols() {
    let s = server().await;
    let (st, v) = s.rest().get("/parts/one?id=missing", None).await;
    assert_eq!(st, 404);
    let e = assert_envelope(&v, "NOT_FOUND");
    assert_eq!(e["details"], json!({"collection": "parts", "id": "missing"}));
    let m = s.mcp(None).await;
    let r = m.call("get_part", json!({"id": "missing"}), CallMeta::default()).await;
    assert_eq!(r["isError"], true);
    let me = assert_envelope(&r["structuredContent"], "NOT_FOUND");
    assert_eq!(me["details"], e["details"]);
    // Domain error with a chosen 4xx.
    create(&s, "p", "x", 1.0).await;
    let (st, v) = s.rest().post("/parts", &part("p", "x", 1.0), None).await;
    assert_eq!(st, 409);
    assert_eq!(assert_envelope(&v, "DUPLICATE_PART")["kind"], "Domain");
    // Input that does not deserialize: 422 INVALID_INPUT, no value echoed.
    let (st, v) = s.rest().post("/parts", &json!({"part": {"id": "q", "name": "n", "category": "c", "unit_cost": "SECRET-VALUE"}}), None).await;
    assert_eq!(st, 422);
    assert_envelope(&v, "INVALID_INPUT");
    assert!(!v.to_string().contains("SECRET-VALUE"), "input values must not be echoed: {v}");
    // Store schema violation (negative cost passes the Rust type, fails the document schema).
    let (st, v) = s.rest().post("/parts", &part("neg", "x", -1.0), None).await;
    assert_eq!(st, 422);
    let e = assert_envelope(&v, "SCHEMA_VIOLATION");
    assert_eq!(e["details"]["violations"][0]["instance_path"], "/unit_cost");
    // Unknown tool is a JSON-RPC protocol error.
    let r = m.call("no_such_tool", json!({}), CallMeta::default()).await;
    assert_eq!(r["jsonrpc_error"]["code"], -32602, "{r}");
    // Invalid JSON body.
    let (st, v) = s.rest().post_raw("/parts", b"{not json".to_vec(), &[]).await;
    assert_eq!(st, 422);
    assert_envelope(&v, "INVALID_INPUT");
}

emcp_testkit::backend_cases!(body_over_limit_is_413);
async fn body_over_limit_is_413() {
    let s = server_with("server:\n  max_body_bytes: 512\n").await;
    let big = json!({"part": {"id": "big", "name": "x".repeat(2000), "category": "c", "unit_cost": 1}});
    let (st, v) = s.rest().post("/parts", &big, None).await;
    assert_eq!(st, 413, "{v}");
    assert_envelope(&v, "PAYLOAD_TOO_LARGE");
}

emcp_testkit::backend_cases!(request_context_ids_flow_through);
async fn request_context_ids_flow_through() {
    let s = server().await;
    // Supplied request id is used; absent one is generated.
    let (_, v) = s.rest().call("GET", "/parts/one?id=nope", None, &[("x-request-id", "req-42"), ("x-correlation-id", "corr-7")]).await;
    assert_eq!(v["error"]["request_id"], "req-42");
    let (_, v) = s.rest().get("/parts/one?id=nope", None).await;
    let rid = v["error"]["request_id"].as_str().unwrap();
    assert_eq!(rid.len(), 36, "generated UUIDv7: {rid}");
    // Supplied traceparent: the envelope carries its trace id (no fabricated trace otherwise).
    let tp = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01";
    let (_, v) = s.rest().call("GET", "/parts/one?id=nope", None, &[("traceparent", tp)]).await;
    assert_eq!(v["error"]["trace_id"], "4bf92f3577b34da6a3ce929d0e0e4736");
    // MCP _meta request id.
    let m = s.mcp(None).await;
    let r = m.call("get_part", json!({"id": "nope"}), CallMeta { request_id: Some("mcp-req-1".into()), ..Default::default() }).await;
    assert_eq!(r["structuredContent"]["error"]["request_id"], "mcp-req-1");
}

emcp_testkit::backend_cases!(composite_mcp_tool_composes_handlers_in_memory);
async fn composite_mcp_tool_composes_handlers_in_memory() {
    let s = server().await;
    create(&s, "frame", "assembly", 50.0).await;
    create(&s, "wheel", "assembly", 20.0).await;
    create(&s, "spoke", "part", 0.5).await;
    assert_eq!(link(&s, "frame", "wheel").await.0, 200);
    assert_eq!(link(&s, "wheel", "spoke").await.0, 200);
    let r = s.mcp(None).await.call("describe_part", json!({"id": "wheel"}), CallMeta::default()).await;
    let out = &r["structuredContent"];
    assert_eq!(out["part"]["id"], "wheel");
    assert_eq!(out["components"], json!(["spoke"]));
    assert_eq!(out["used_in"], json!(["frame"]));
    assert_output_schema::<DescribePart>(out);
    // Composition propagates the composed handler's error unchanged.
    let r = s.mcp(None).await.call("describe_part", json!({"id": "ghost"}), CallMeta::default()).await;
    assert_envelope(&r["structuredContent"], "NOT_FOUND");
}

emcp_testkit::backend_cases!(get_query_inputs_are_typed_from_the_schema);
async fn get_query_inputs_are_typed_from_the_schema() {
    let s = server().await;
    create(&s, "a", "x", 1.0).await;
    create(&s, "b", "x", 5.0).await;
    create(&s, "c", "y", 2.0).await;
    let (st, v) = s.rest().get("/parts?category=x&max_cost=2.5", None).await;
    assert_eq!(st, 200, "{v}");
    let ids: Vec<&str> = v["items"].as_array().unwrap().iter().map(|p| p["id"].as_str().unwrap()).collect();
    assert_eq!(ids, vec!["a"]);
    let (st, v) = s.rest().get("/parts?max_cost=not-a-number", None).await;
    assert_eq!(st, 422);
    assert_envelope(&v, "INVALID_INPUT");
}

emcp_testkit::backend_cases!(mcp_proxy_host_and_origin);
async fn mcp_proxy_host_and_origin() {
    const EXTERNAL: &str = "ledger.example:8443";
    const ORIGIN: &str = "https://ledger.example:8443";
    let client = reqwest::Client::new();
    for (yaml, public, loopback) in [
        ("{}", false, true),
        ("server: {mcp: {allowed_hosts: [], allowed_origins: []}}", false, true),
        ("server: {mcp: {allowed_hosts: ['ledger.example:8443'], allowed_origins: ['https://ledger.example:8443']}}", true, false),
        ("auth: {resource: 'https://ledger.example:8443/mcp', issuer: 'https://identity.example'}", true, true),
    ] {
        let server = TestServer::start(build_app(), TestConfig::default().yaml(yaml)).await;
        let url = format!("{}/mcp", server.base_url);
        for (host, origin, accepted) in [
            (EXTERNAL, ORIGIN, public),
            ("unlisted.example", ORIGIN, false),
            (EXTERNAL, "https://unlisted.example", false),
            (EXTERNAL, "https://ledger.example:8444", false),
            ("identity.example", ORIGIN, false),
            ("localhost", "http://localhost:1234", loopback),
            ("localhost", "https://unlisted.example", false),
        ] {
            let post = client.post(&url).header("host",host).header("origin",origin)
                .header("accept","application/json, text/event-stream")
                .json(&json!({"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2025-03-26","capabilities":{},"clientInfo":{"name":"proxy-test","version":"1"}}}))
                .send().await.unwrap();
            assert_eq!(post.status(), if accepted {200} else {403}, "POST {host} {origin}, config {yaml}");
            let stream = client.get(&url).header("host",host).header("origin",origin)
                .header("accept","text/event-stream").header("x-emcp-session","proxy-test")
                .send().await.unwrap();
            assert_eq!(stream.status(), if accepted {200} else {403}, "GET {host} {origin}, config {yaml}");
        }
        server.stop().await;
    }
}
