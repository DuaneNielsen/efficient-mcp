//! Exercise the command, including exit codes, without starting the catalog listener.
use axum::{Json, Router, routing::get};
use serde_json::{Value, json};

async fn check(issuer: &str, extra: &str) -> (bool, String) {
    let dir = emcp_testkit::TestDb::new("auth-doctor");
    let path = dir.root().join("config.yaml");
    std::fs::write(&path, format!("auth:\n  enabled: true\n  issuer: {issuer}\n{extra}\n")).unwrap();
    let out = std::process::Command::new(env!("CARGO_BIN_EXE_parts-catalog"))
        .current_dir(dir.root()).arg("auth-check").arg("--config").arg(path).output().unwrap();
    assert!(!dir.root().join("data").exists());
    (out.status.success(), format!("{}{}", String::from_utf8_lossy(&out.stdout), String::from_utf8_lossy(&out.stderr)))
}

emcp_testkit::backend_cases!(doctor_reports_config_discovery_keys_and_registration, flavor = "multi_thread", worker_threads = 2);
async fn doctor_reports_config_discovery_keys_and_registration() {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let origin = format!("http://{}", listener.local_addr().unwrap());
    let mut routes = Router::new();
    for (name, registration, keys) in [
        ("dcr", json!({"registration_endpoint":format!("{origin}/register")}), "keys"),
        ("cimd", json!({"client_id_metadata_document_supported":true}), "keys"),
        ("manual", json!({}), "keys"),
        ("empty", json!({"client_id_metadata_document_supported":true}), "empty"),
        ("broken", json!({"client_id_metadata_document_supported":true}), "missing"),
    ] {
        let mut doc = registration;
        doc["issuer"] = Value::String(format!("{origin}/{name}"));
        doc["jwks_uri"] = Value::String(format!("{origin}/{keys}"));
        routes = routes.route(&format!("/.well-known/oauth-authorization-server/{name}"), get(move || async move { Json(doc) }));
    }
    routes = routes.route("/keys", get(|| async { Json(json!({"keys":[{"kty":"EC","crv":"P-256","x":"AQ","y":"AQ"}]})) }))
        .route("/empty", get(|| async { Json(json!({"keys":[]})) }));
    tokio::spawn(async move { axum::serve(listener, routes).await.unwrap() });
    for name in ["dcr", "cimd", "manual", "empty", "broken", "missing"] {
        let (ok, text) = check(&format!("{origin}/{name}"), "  api_tokens: {enabled: true}\n  resource: https://catalog.example:8443/mcp").await;
        assert!(text.contains("API tokens enabled: true"));
        assert!(text.lines().any(|l| l.starts_with("server.mcp.allowed_hosts:") && l.contains("catalog.example:8443")));
        assert!(text.lines().any(|l| l.starts_with("server.mcp.allowed_origins:") && l.contains("https://catalog.example:8443")));
        assert_eq!(ok, matches!(name, "dcr" | "cimd"), "{text}");
        assert!(text.contains("PASS auth configuration") && text.contains("Resource Indicator"), "{text}");
        match name {
            "manual" => assert!(text.contains("FAIL client registration") && text.contains("clients cannot register themselves; enable CIMD and DCR"), "{text}"),
            "empty" | "broken" => assert!(text.contains("FAIL jwks_uri"), "{text}"),
            "missing" => assert!(text.contains("FAIL issuer metadata"), "{text}"),
            _ => assert!(!text.contains("FAIL"), "{text}"),
        }
    }
    let (ok, text) = check(&origin, "  provider: invalid").await;
    assert!(!ok && text.contains("FAIL auth configuration"), "{text}");
}
