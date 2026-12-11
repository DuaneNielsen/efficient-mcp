//! Post-commit hooks, the subscription hook point and outbound webhooks, through the app.
mod common;
use common::*;
use emcp::{Query, WebhookTarget};
use emcp_testkit::*;
use serde_json::{Value, json};
use std::sync::{Arc, Mutex};
use std::time::Duration;

type Got = Arc<Mutex<Vec<(axum::http::HeaderMap, Value)>>>;

/// A webhook receiver on an ephemeral port; `status` is what it answers.
async fn receiver(status: u16) -> (String, Got) {
    let got: Got = Default::default();
    let g = got.clone();
    let app = axum::Router::new().route(
        "/hook",
        axum::routing::post(move |h: axum::http::HeaderMap, body: String| {
            let g = g.clone();
            async move {
                g.lock().unwrap().push((h, serde_json::from_str(&body).unwrap_or(Value::Null)));
                axum::http::StatusCode::from_u16(status).unwrap()
            }
        }),
    );
    let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}/hook", l.local_addr().unwrap());
    tokio::spawn(async move { axum::serve(l, app).await.unwrap() });
    (url, got)
}

async fn wait_for(got: &Got, n: usize) -> bool {
    for _ in 0..200 {
        if got.lock().unwrap().len() >= n {
            return true;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    false
}

emcp_testkit::backend_cases!(hook_runs_after_commit_and_writes_derived_data);
async fn hook_runs_after_commit_and_writes_derived_data() {
    let s = server().await;
    create(&s, "h1", "x", 1.0).await;
    s.rest().call("PUT", "/parts", Some(&part("h1", "x", 2.0)), &[]).await;
    assert!(s.wait_hooks_idle(Duration::from_secs(5)).await);
    let audit = s.store().query("audit", Query::new()).await.unwrap();
    let ids: Vec<&str> = audit.items.iter().map(|d| d.id.as_str()).collect();
    assert_eq!(ids, vec!["h1@1", "h1@2"], "one invocation per commit, in order");
    // The hook's own audit writes are not dispatched back to it (no audit-of-audit loop).
    assert_eq!(s.store().commit_seq(), 4, "2 part commits + 2 audit commits");
    // A rejected write produces no hook invocation.
    let (st, _) = s.rest().post("/parts", &part("bad", "x", -5.0), None).await;
    assert_eq!(st, 422);
    assert!(s.wait_hooks_idle(Duration::from_secs(5)).await);
    assert_eq!(s.store().query("audit", Query::new()).await.unwrap().items.len(), 2);
}

emcp_testkit::backend_cases!(subscribers_receive_webhooks_with_request_correlation);
async fn subscribers_receive_webhooks_with_request_correlation() {
    let s = server().await;
    let (url, got) = receiver(200).await;
    let (url2, got2) = receiver(200).await;
    let (st, sub) = s.rest().post("/subscriptions", &json!({"url": url, "category": "gears"}), Some("sub-a")).await;
    assert_eq!(st, 200, "{sub}");
    // A second subscriber over MCP, all categories.
    let m = s.mcp(Some("sub-b")).await;
    let r = m.call("subscribe", json!({"url": url2}), CallMeta::default()).await;
    let sub2 = r["structuredContent"]["subscription_id"].as_str().unwrap().to_string();
    let (st, _) = s.rest().call("POST", "/parts", Some(&part("g1", "gears", 3.0)), &[("x-request-id", "req-gear"), ("x-correlation-id", "flow-9")]).await;
    assert_eq!(st, 200);
    create(&s, "b1", "bolts", 1.0).await;
    assert!(wait_for(&got, 1).await && wait_for(&got2, 2).await);
    {
        let g = got.lock().unwrap();
        assert_eq!(g.len(), 1, "category filter: only the gears change");
        let (h, body) = &g[0];
        assert_eq!(body["part_id"], "g1");
        assert_eq!(h["x-request-id"], "req-gear");
        assert_eq!(h["x-correlation-id"], "flow-9");
        assert_eq!(h["user-agent"], "parts-catalog/0.2.0");
    }
    // Unsubscribe: no more deliveries to that subscriber.
    let (st, _) = s.rest().post("/subscriptions/remove", &json!({"subscription_id": sub2}), Some("sub-b")).await;
    assert_eq!(st, 200);
    create(&s, "b2", "bolts", 1.0).await;
    assert!(s.wait_hooks_idle(Duration::from_secs(5)).await);
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert_eq!(got2.lock().unwrap().len(), 2);
}

emcp_testkit::backend_cases!(webhook_post_reports_failures_without_retry);
async fn webhook_post_reports_failures_without_retry() {
    let s = server().await;
    let ctx = s.context();
    let wh = ctx.webhooks();
    let (url, got) = receiver(500).await;
    let e = wh.post(&ctx, &WebhookTarget::new(url.parse().unwrap()), &json!({"x": 1})).await.unwrap_err();
    assert_eq!((e.code.as_str(), e.details["status"].as_u64()), ("UNAVAILABLE", Some(500)));
    assert_eq!(got.lock().unwrap().len(), 1, "exactly one attempt");
    // Nothing listening.
    let l = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let dead = format!("http://{}/x", l.local_addr().unwrap());
    drop(l);
    let e = wh.post(&ctx, &WebhookTarget::new(dead.parse().unwrap()), &json!({})).await.unwrap_err();
    assert_eq!((e.code.as_str(), e.details["url_host"].as_str()), ("UNAVAILABLE", Some("127.0.0.1")));
    // Non-http scheme.
    let e = wh.post(&ctx, &WebhookTarget::new("ftp://example.com/x".parse().unwrap()), &json!({})).await.unwrap_err();
    assert_eq!(e.code.as_str(), "INVALID_INPUT");
    let (ok_url, _) = receiver(204).await;
    let r = wh.post(&ctx, &WebhookTarget::new(ok_url.parse().unwrap()), &json!({})).await.unwrap();
    assert_eq!(r.status, 204);
    let m = s.metrics();
    assert_eq!(m["emcp.webhooks.posts"]["ok"], 1, "{m}");
}

emcp_testkit::backend_cases!(webhook_body_limit_is_enforced);
async fn webhook_body_limit_is_enforced() {
    let s = server_with("webhooks:\n  max_body_bytes: 16\n").await;
    let ctx = s.context();
    let (url, got) = receiver(200).await;
    let e = ctx.webhooks().post(&ctx, &WebhookTarget::new(url.parse().unwrap()), &json!({"long": "xxxxxxxxxxxxxxxxxxxxxxxx"})).await.unwrap_err();
    assert_eq!(e.code.as_str(), "INVALID_INPUT");
    assert!(got.lock().unwrap().is_empty());
}
