//! OTLP/HTTP export to a collector, and an unavailable collector never stalling requests.
//! Each test runs in its own process under nextest, so each installs its own global subscriber.
use emcp::*;
use emcp_testkit::*;
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

#[derive(Deserialize, JsonSchema)]
struct In {}
#[derive(Serialize, Deserialize, JsonSchema)]
struct Out {
    ok: bool,
}
struct Ping;
impl Handler for Ping {
    type Input = In;
    type Output = Out;
    const NAME: &'static str = "ping";
    const DESCRIPTION: &'static str = "ping";
    const SESSION: SessionUse = SessionUse::None;
    async fn call(&self, ctx: &RequestContext, _i: In) -> AppResult<Out> {
        ctx.metrics().counter("app.pings").add(1, &[]);
        Ok(Out { ok: true })
    }
}

fn app() -> App {
    AppBuilder::new(AppIdentity { name: "otlp-test", version: "0.0.1", env_prefix: "OT", config_file: "o.yaml", data_dir: "./data" })
        .rest_only(Ping, Method::GET, "/ping")
        .build()
        .unwrap()
}

type Got = Arc<Mutex<Vec<(String, usize)>>>;
async fn collector() -> (String, Got) {
    let got: Got = Default::default();
    let g = got.clone();
    let r = axum::Router::new().fallback(move |uri: axum::http::Uri, body: axum::body::Bytes| {
        let g = g.clone();
        async move {
            g.lock().unwrap().push((uri.path().to_string(), body.len()));
            axum::http::StatusCode::OK
        }
    });
    let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", l.local_addr().unwrap());
    tokio::spawn(async move { axum::serve(l, r).await.unwrap() });
    (url, got)
}

emcp_testkit::backend_cases!(spans_and_metrics_export_over_otlp_http, flavor = "multi_thread");
async fn spans_and_metrics_export_over_otlp_http() {
    let (url, got) = collector().await;
    let yaml = format!("telemetry:\n  otlp:\n    endpoint: \"{url}\"\n    headers:\n      authorization: \"Bearer not-logged\"\n  metrics:\n    interval: 1000\n");
    let s = TestServer::start(app(), TestConfig::default().yaml(&yaml)).await;
    for _ in 0..5 {
        assert_eq!(s.rest().get("/ping", None).await.0, 200);
    }
    tokio::time::sleep(Duration::from_millis(1500)).await;
    s.stop().await; // flushes the span batch
    tokio::time::sleep(Duration::from_millis(200)).await;
    let paths: Vec<String> = got.lock().unwrap().iter().map(|p| p.0.clone()).collect();
    assert!(paths.iter().any(|p| p == "/v1/traces"), "{paths:?}");
    assert!(paths.iter().any(|p| p == "/v1/metrics"), "{paths:?}");
}

emcp_testkit::backend_cases!(an_unavailable_collector_does_not_stall_requests, flavor = "multi_thread");
async fn an_unavailable_collector_does_not_stall_requests() {
    // A black-hole collector: connections are accepted by the kernel but never answered, so every
    // export waits for telemetry.export.timeout (2 s here).
    let hole = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let dead = format!("http://{}", hole.local_addr().unwrap());
    let yaml = format!("telemetry:\n  otlp:\n    endpoint: \"{dead}\"\n  queue:\n    max_spans: 64\n  export:\n    timeout: 2000\n");
    let s = TestServer::start(app(), TestConfig::default().yaml(&yaml)).await;
    let started = Instant::now();
    let mut worst = Duration::ZERO;
    for _ in 0..300 {
        let t = Instant::now();
        assert_eq!(s.rest().get("/ping", None).await.0, 200);
        worst = worst.max(t.elapsed());
    }
    let per = started.elapsed() / 300;
    // A request blocked behind an export would take about the 2 s export timeout.
    assert!(worst < Duration::from_millis(1500), "a request stalled behind the exporter: worst {worst:?}");
    assert!(per < Duration::from_millis(300), "requests slowed by the exporter: mean {per:?}");
    drop(hole);
}

async fn start_stoppable_collector(addr: std::net::SocketAddr) -> (std::net::SocketAddr, Got, tokio::sync::oneshot::Sender<()>, tokio::task::JoinHandle<()>) {
    let got: Got = Default::default();
    let g = got.clone();
    let r = axum::Router::new().fallback(move |uri: axum::http::Uri, body: axum::body::Bytes| {
        let g = g.clone();
        async move {
            g.lock().unwrap().push((uri.path().to_string(), body.len()));
            axum::http::StatusCode::OK
        }
    });
    let l = tokio::net::TcpListener::bind(addr).await.unwrap();
    let bound = l.local_addr().unwrap();
    let (tx, rx) = tokio::sync::oneshot::channel::<()>();
    let handle = tokio::spawn(async move {
        let _ = axum::serve(l, r)
            .with_graceful_shutdown(async move {
                let _ = rx.await;
            })
            .await;
    });
    (bound, got, tx, handle)
}

emcp_testkit::backend_cases!(otlp_reconnects_after_collector_restart_within_5s, flavor = "multi_thread");
async fn otlp_reconnects_after_collector_restart_within_5s() {
    let (addr, got1, stop1, handle1) = start_stoppable_collector("127.0.0.1:0".parse().unwrap()).await;
    let url = format!("http://{addr}");
    let yaml = format!("telemetry:\n  otlp:\n    endpoint: \"{url}\"\n");
    let s = TestServer::start(app(), TestConfig::default().yaml(&yaml)).await;

    // 1. Initial spans arrive at collector #1.
    for _ in 0..3 {
        assert_eq!(s.rest().get("/ping", None).await.0, 200);
    }
    let deadline1 = Instant::now() + Duration::from_secs(3);
    while Instant::now() < deadline1 {
        if got1.lock().unwrap().iter().any(|(p, _)| p == "/v1/traces") {
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    assert!(
        got1.lock().unwrap().iter().any(|(p, _)| p == "/v1/traces"),
        "expected initial spans on collector #1"
    );

    // 2. Stop collector #1 completely so its port is closed.
    let _ = stop1.send(());
    handle1.await.unwrap();

    // Generate spans while collector is down to trigger a failed export attempt.
    for _ in 0..3 {
        assert_eq!(s.rest().get("/ping", None).await.0, 200);
    }
    tokio::time::sleep(Duration::from_millis(700)).await;

    // 3. Restart collector #2 on the exact same port.
    let (_addr2, got2, stop2, handle2) = start_stoppable_collector(addr).await;
    let t0 = Instant::now();
    let deadline2 = t0 + Duration::from_secs(5);
    let mut arrived = false;
    while Instant::now() < deadline2 {
        assert_eq!(s.rest().get("/ping", None).await.0, 200);
        if got2.lock().unwrap().iter().any(|(p, _)| p == "/v1/traces") {
            arrived = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
    assert!(
        arrived,
        "expected new spans on restarted collector #2 within 5s (elapsed {:?})",
        t0.elapsed()
    );

    s.stop().await;
    let _ = stop2.send(());
    let _ = handle2.await;
}
