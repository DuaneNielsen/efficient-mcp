//! PWA static files through AppBuilder::http_router (EMCP-T-BG-SURFACE-STATIC): a catch-all route, the service
//! worker and manifest with their own headers, alongside framework routes (health, REST handlers, MCP).
use emcp::axum::{Router, extract::Path, http::header, response::IntoResponse, routing::get};
use emcp::*;
use emcp_testkit::*;

fn id() -> AppIdentity {
    AppIdentity { name: "pwa", version: "0.0.1", env_prefix: "PWA", config_file: "pwa.yaml", data_dir: "./data" }
}

fn app() -> App {
    AppBuilder::new(id())
        .http_router(|_ctx| {
            Router::new()
                .route("/", get(|| async { ([(header::CONTENT_TYPE, "text/html")], "<html>pwa</html>") }))
                .route("/sw.js", get(|| async { ([(header::CONTENT_TYPE, "application/javascript"), (header::CACHE_CONTROL, "no-cache")], "// sw") }))
                .route("/manifest.webmanifest", get(|| async { ([(header::CONTENT_TYPE, "application/manifest+json")], "{\"name\":\"pwa\"}") }))
                .route("/assets/{*file}", get(|Path(f): Path<String>| async move { ([(header::CONTENT_TYPE, "text/plain")], format!("asset:{f}")).into_response() }))
        })
        .build()
        .unwrap()
}

emcp_testkit::backend_cases!(static_files_alongside_framework_routes);
async fn static_files_alongside_framework_routes() {
    let s = TestServer::start(app(), TestConfig::default()).await;
    let base = s.mcp_url.trim_end_matches("/mcp").to_string();
    let http = reqwest::Client::new();
    let r = http.get(format!("{base}/")).send().await.unwrap();
    assert_eq!((r.status().as_u16(), r.headers()["content-type"].to_str().unwrap()), (200, "text/html"));
    let r = http.get(format!("{base}/sw.js")).send().await.unwrap();
    assert_eq!(r.headers()["cache-control"], "no-cache");
    let r = http.get(format!("{base}/manifest.webmanifest")).send().await.unwrap();
    assert_eq!(r.headers()["content-type"], "application/manifest+json");
    let r = http.get(format!("{base}/assets/img/a.png")).send().await.unwrap();
    assert_eq!(r.text().await.unwrap(), "asset:img/a.png");
    // Framework routes are unaffected, and an unknown path is still the framework's JSON not-found.
    let (st, h) = s.rest().get("/_emcp/health", None).await;
    assert_eq!((st, h["status"].as_str()), (200, Some("ready")));
    let (st, b) = s.rest().get("/nope", None).await;
    assert_eq!(st, 404, "{b}");
}
