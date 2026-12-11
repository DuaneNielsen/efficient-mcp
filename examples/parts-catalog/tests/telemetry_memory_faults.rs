//! Traces and logs, the memory workload check, and negative controls (fault injection).
mod common;
use common::*;
use emcp::{AppError, StoreFault};
use emcp_testkit::*;
use parts_catalog::*;
use serde_json::json;
use std::time::Duration;

emcp_testkit::backend_cases!(spans_follow_the_supplied_trace_and_logs_omit_payloads);
async fn spans_follow_the_supplied_trace_and_logs_omit_payloads() {
    let tel = TestTelemetry::install().expect("first subscriber in this test process");
    let s = server().await;
    let tp = "00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01";
    let body = json!({"part": {"id": "t1", "name": "SECRET-PART-NAME", "category": "x", "unit_cost": 1}});
    let (st, _) = s.rest().call("POST", "/parts", Some(&body), &[("traceparent", tp), ("x-request-id", "rq-tel")]).await;
    assert_eq!(st, 200);
    assert!(s.wait_hooks_idle(Duration::from_secs(5)).await);
    let spans = tel.spans();
    let names: Vec<&str> = spans.iter().map(|s| s.0.as_str()).collect();
    for n in ["emcp.request", "emcp.handler", "emcp.store.tx", "emcp.hook"] {
        assert!(names.contains(&n), "missing span {n}: {names:?}");
    }
    let req = spans.iter().find(|s| s.0 == "emcp.request").unwrap();
    assert_eq!(req.2, "0af7651916cd43dd8448eb211c80319c", "request span joins the caller's trace");
    assert_eq!(req.3, "b7ad6b7169203331", "caller span is the remote parent");
    assert_eq!(req.1.get("request_id").map(String::as_str), Some("rq-tel"));
    let hook = spans.iter().find(|s| s.0 == "emcp.hook").unwrap();
    assert_eq!(hook.2, req.2, "hook span keeps the committing request's trace");
    // No trace is fabricated when none is supplied: the envelope trace_id is the server's own span
    // only when an exporter is installed (it is here), and absent upstream ids stay absent.
    let (_, v) = s.rest().get("/parts/one?id=none", None).await;
    assert!(v["error"]["correlation_id"].is_null());
    // Payload values never reach the logs.
    let logs = tel.log_text();
    assert!(logs.contains("rq-tel"), "log lines carry request ids");
    assert!(!logs.contains("SECRET-PART-NAME"), "document bodies must not be logged");
}

emcp_testkit::backend_cases!(memory_stays_bounded_under_a_multi_session_workload);
async fn memory_stays_bounded_under_a_multi_session_workload() {
    let s = server_with("storage:\n  cache:\n    max_bytes: 65536\nhooks:\n  queue:\n    capacity: 64\n").await;
    for i in 0..50 {
        create(&s, &format!("w{i}"), "x", i as f64).await;
    }
    let report = workload::run(&s, "parts-catalog-mixed", 8, Duration::from_secs(4), |c, session, i| async move {
        let id = format!("w{}", i % 50);
        let (st, _) = c.get(&format!("/parts/one?id={id}"), Some(&session)).await;
        assert_eq!(st, 200);
        if i % 5 == 0 {
            let p = json!({"part": {"id": format!("{session}-{i}"), "name": "n", "category": "load", "unit_cost": 1.0}});
            let (st, _) = c.post("/parts", &p, Some(&session)).await;
            assert_eq!(st, 200);
        }
        if i % 7 == 0 {
            c.post("/preferences", &json!({"favorite_category": format!("c{i}")}), Some(&session)).await;
        }
        let (st, _) = c.get("/parts?category=x&limit=10", None).await;
        assert_eq!(st, 200);
    })
    .await;
    let path = workload::write_report(&report);
    eprintln!("workload report: {}", path.display());
    assert!(report.operations > 100, "workload ran: {report:?}");
    assert!(report.cache_bytes <= 65536, "cache stays within storage.cache.max_bytes");
    // Application-specific limit for this example: steady RSS under 256 MiB, and the second half of
    // the run does not keep growing (median within 25% of the first-half median).
    assert!(report.rss_steady_bytes < 256 * 1024 * 1024, "{}", report.rss_steady_bytes);
    let mut first: Vec<u64> = report.samples[..report.samples.len() / 2].to_vec();
    first.sort();
    let first_median = first[first.len() / 2];
    assert!(report.rss_steady_bytes as f64 <= first_median as f64 * 1.25, "RSS grew: {first_median} -> {}", report.rss_steady_bytes);
}

#[tokio::test]
#[should_panic(expected = "workload assertion reached caller")]
async fn workload_propagates_session_assertions() {
    let s = server().await;
    workload::run(&s, "assertion", 1, Duration::from_millis(100), |_, _, _| async {
        panic!("workload assertion reached caller");
    }).await;
}

/// The claimed behaviour: get_part returns the stored part. Returns Err when it does not.
async fn check_get_part_returns_stored_part(s: &TestServer) -> Result<(), String> {
    let (st, v) = s.rest().get("/parts/one?id=nc", None).await;
    if st != 200 {
        return Err(format!("status {st}"));
    }
    if v["part"]["name"] != "Part nc" || v["part"]["unit_cost"] != 2.0 {
        return Err(format!("wrong part: {v}"));
    }
    Ok(())
}

emcp_testkit::backend_cases!(negative_control_schema_valid_but_wrong_result_fails_the_check);
async fn negative_control_schema_valid_but_wrong_result_fails_the_check() {
    let s = server().await;
    create(&s, "nc", "x", 2.0).await;
    check_get_part_returns_stored_part(&s).await.expect("correct behaviour passes");
    {
        // Break the handler: a schema-valid but wrong part.
        let _f = FaultInjector::replace::<GetPart>(&s, |_ctx, i| {
            Ok(PartOut { part: Part { id: i.id, name: "wrong".into(), category: "x".into(), unit_cost: 2.0, tags: vec![] }, rev: 1 })
        });
        let (_, v) = s.rest().get("/parts/one?id=nc", None).await;
        assert_output_schema::<GetPart>(&v); // shape alone still passes...
        assert!(check_get_part_returns_stored_part(&s).await.is_err(), "...but the behavioural check must fail");
        // The fault also applies to in-memory composition.
        let r = s.mcp(None).await.call("describe_part", json!({"id": "nc"}), CallMeta::default()).await;
        assert_eq!(r["structuredContent"]["part"]["name"], "wrong");
    }
    check_get_part_returns_stored_part(&s).await.expect("restored after the fault handle drops");
    // A replaced handler can also fail.
    let _f = FaultInjector::replace::<GetPart>(&s, |_ctx, _i| Err(AppError::unavailable("injected")));
    let (st, _) = s.rest().get("/parts/one?id=nc", None).await;
    assert_eq!(st, 503);
}

emcp_testkit::backend_cases!(store_faults_surface_as_unavailable_and_roll_back);
async fn store_faults_surface_as_unavailable_and_roll_back() {
    let s = server().await;
    create(&s, "ok", "x", 1.0).await;
    {
        let _f = FaultInjector::break_store(Some(&s), StoreFault::Write);
        let (st, v) = s.rest().post("/parts", &part("w", "x", 1.0), None).await;
        assert_eq!(st, 503);
        assert_envelope(&v, "UNAVAILABLE");
    }
    {
        let _f = FaultInjector::break_store(Some(&s), StoreFault::Commit);
        let (st, _) = s.rest().post("/parts", &part("c", "x", 1.0), None).await;
        assert_eq!(st, 503);
    }
    assert!(s.store().get("parts", "c").await.unwrap().is_none(), "commit fault rolled back");
    {
        let _f = FaultInjector::break_store(Some(&s), StoreFault::Read);
        let (st, _) = s.rest().get("/parts?category=x", None).await;
        assert_eq!(st, 503);
    }
    let (st, _) = s.rest().post("/parts", &part("w", "x", 1.0), None).await;
    assert_eq!(st, 200, "faults undone");
}
