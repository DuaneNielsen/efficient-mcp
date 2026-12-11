#![allow(dead_code)]
use emcp_testkit::*;
use serde_json::{Value, json};

pub async fn server() -> TestServer {
    TestServer::start(parts_catalog::build_app(), TestConfig::default()).await
}

pub async fn server_with(yaml: &str) -> TestServer {
    TestServer::start(parts_catalog::build_app(), TestConfig::default().yaml(yaml)).await
}

pub fn part(id: &str, category: &str, cost: f64) -> Value {
    json!({"part": {"id": id, "name": format!("Part {id}"), "category": category, "unit_cost": cost}})
}

pub async fn create(s: &TestServer, id: &str, category: &str, cost: f64) -> Value {
    let (st, v) = s.rest().post("/parts", &part(id, category, cost), None).await;
    assert_eq!(st, 200, "create {id}: {v}");
    v
}

pub async fn link(s: &TestServer, a: &str, c: &str) -> (u16, Value) {
    s.rest().post("/components", &json!({"assembly_id": a, "component_id": c}), None).await
}

pub fn enc(s: &str) -> String {
    url_encode(s)
}
fn url_encode(s: &str) -> String {
    s.bytes()
        .map(|b| if b.is_ascii_alphanumeric() || b"-_.~".contains(&b) { (b as char).to_string() } else { format!("%{b:02X}") })
        .collect()
}
