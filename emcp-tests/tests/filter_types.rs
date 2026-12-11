//! Indexed filters use the scalar types accepted by the collection's document declarations.
use emcp::*;
use emcp_testkit::*;

emcp_testkit::backend_cases!(filters_check_declared_types_before_reading_rows);
async fn filters_check_declared_types_before_reading_rows() {
    let mut app = AppBuilder::new(AppIdentity {
        name: "filter-types", version: "1", env_prefix: "FILTER_TYPES",
        config_file: "filters.yaml", data_dir: "./data",
    });
    for (name, tag) in [("alpha", "integer"), ("beta", "string")] {
        app = app.document_type(DocumentType {
            name, collection: "items",
            schema: json!({"type": "object", "properties": {
                "meta": {"type":"object", "properties":{"count":{"type":"integer", "minimum": 10}}},
                "tag": {"type": tag}, "weight": {"type": ["number", "null"]}, "open": {}
            }}),
            indexed_fields: &["meta.count", "tag", "weight", "open"],
        });
    }
    let server = TestServer::start(app.build().unwrap(), TestConfig::default()).await;
    let store = server.store();
    for filter in [
        Filter::eq("meta.count", 1.5),
        Filter::new("weight", FilterOp::Gt, "3"),
        Filter::new("tag", FilterOp::In, json!(["a", 3, true])),
    ] {
        let field = filter.field.clone();
        let err = store.query("items", Query::new().filter(filter)).await.unwrap_err();
        assert_eq!(err.code.as_str(), "INVALID_INPUT");
        assert_eq!(err.details["field"], field);
    }
    for filter in [
        Filter::eq("meta.count", 3.0),
        Filter::new("meta.count", FilterOp::Lt, 0),
        Filter::eq("meta.count", Value::Null),
        Filter::new("tag", FilterOp::In, json!(["a", 3])),
        Filter::new("weight", FilterOp::In, json!([3.5, null])),
        Filter::eq("open", true),
    ] {
        store.query("items", Query::new().filter(filter)).await.unwrap();
    }
    server.stop().await;
}
