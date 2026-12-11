//! Application field selection applies to both tracing sinks and late span recordings.
use emcp::*;
use emcp_testkit::TestServer;

#[tokio::test]
async fn declared_application_fields_reach_logs_and_spans() {
    let capture = telemetry::install_capture("info").unwrap();
    let app = AppBuilder::new(AppIdentity {
        name: "fields",
        version: "0.1",
        env_prefix: "FIELDS",
        config_file: "fields.yaml",
        data_dir: "./data",
    })
    .telemetry_fields(&["quantity"])
    .build()
    .unwrap();
    let server = TestServer::start(app, Default::default()).await;
    let root = tracing::info_span!(parent: None, "app-root", quantity = tracing::field::Empty, private = tracing::field::Empty);
    root.record("quantity", 42);
    root.record("private", "private-late-span-value");
    let child = tracing::info_span!(parent: &root, "app-child", quantity = 3, private = "private-span-value");
    tracing::info!(parent: &child, quantity = 5, private = "private-event-value", "inventory");
    drop(child);
    drop(root);
    server.stop().await;

    let logs = String::from_utf8(capture.logs.lock().unwrap().clone()).unwrap();
    let event: serde_json::Value = logs
        .lines()
        .filter_map(|line| serde_json::from_str::<serde_json::Value>(line).ok())
        .find(|event| event["fields"]["message"] == "inventory")
        .unwrap();
    assert_eq!(event["fields"]["quantity"], 5);
    assert!(!logs.contains("private-"));
    let spans = capture.spans.lock().unwrap();
    let root = spans.iter().find(|s| s.name == "app-root").unwrap();
    let child = spans.iter().find(|s| s.name == "app-child").unwrap();
    assert_eq!(root.span_context.span_id(), child.parent_span_id);
    for (span, expected) in [(root, 42), (child, 3)] {
        assert!(span.attributes.iter().any(
            |a| a.key.as_str() == "quantity" && a.value == opentelemetry::Value::I64(expected)
        ));
        assert!(span.attributes.iter().all(|a| a.key.as_str() != "private"));
    }
    let event = child.events.iter().find(|e| e.name == "inventory").unwrap();
    assert!(
        event
            .attributes
            .iter()
            .any(|a| a.key.as_str() == "quantity" && a.value == opentelemetry::Value::I64(5))
    );
    assert!(event.attributes.iter().all(|a| a.key.as_str() != "private"));
}
