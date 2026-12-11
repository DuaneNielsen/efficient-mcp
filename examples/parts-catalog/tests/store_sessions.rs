//! The document store (queries, links, transactions, restart) and sessions, through the app.
mod common;
use common::*;
use emcp::{Change, DocRef, Filter, FilterOp, Order, Query};
use emcp_testkit::*;
use serde_json::json;

emcp_testkit::backend_cases!(query_pages_with_cursor_in_field_then_id_order);
async fn query_pages_with_cursor_in_field_then_id_order() {
    let s = server().await;
    for (i, cost) in [3.0, 1.0, 2.0, 1.0, 5.0].iter().enumerate() {
        create(&s, &format!("p{i}"), "x", *cost).await;
    }
    let mut seen = vec![];
    let mut after: Option<String> = None;
    loop {
        let q = match &after {
            Some(a) => format!("/parts?category=x&limit=2&after={}", enc(a)),
            None => "/parts?category=x&limit=2".to_string(),
        };
        let (st, v) = s.rest().get(&q, None).await;
        assert_eq!(st, 200, "{v}");
        for p in v["items"].as_array().unwrap() {
            seen.push(p["id"].as_str().unwrap().to_string());
        }
        // A document added between pages does not disturb the cursor.
        if seen.len() == 2 {
            create(&s, "p-late", "x", 0.5).await;
        }
        match v["next"].as_str() {
            Some(n) => after = Some(n.to_string()),
            None => break,
        }
    }
    // cost order 1.0(p1),1.0(p3),2.0(p2),3.0(p0),5.0(p4); p-late (0.5) sorts before the cursor.
    assert_eq!(seen, vec!["p1", "p3", "p2", "p0", "p4"]);
}

emcp_testkit::backend_cases!(query_rejects_undeclared_fields_bad_cursors_and_limits);
async fn query_rejects_undeclared_fields_bad_cursors_and_limits() {
    let s = server().await;
    create(&s, "a", "x", 1.0).await;
    let store = s.store();
    let e = store.query("parts", Query::new().filter(Filter::eq("not_indexed", 1))).await.unwrap_err();
    assert_eq!((e.code.as_str(), e.details["field"].as_str()), ("INVALID_INPUT", Some("not_indexed")));
    let e = store.query("parts", Query::new().limit(5000)).await.unwrap_err();
    assert_eq!(e.code.as_str(), "INVALID_INPUT");
    let e = store.query("nope", Query::new()).await.unwrap_err();
    assert_eq!(e.details["collection"], "nope");
    // A cursor from one query is refused by another.
    create(&s, "b", "x", 2.0).await;
    let p = store.query("parts", Query::new().limit(1).order_by("unit_cost", Order::Asc)).await.unwrap();
    let e = store.query("parts", Query::new().limit(1).after(p.next.clone())).await.unwrap_err();
    assert_eq!(e.details["cursor"], "invalid");
    // In filter.
    let p = store.query("parts", Query::new().filter(Filter::new("unit_cost", FilterOp::In, json!([2.0, 9.0])))).await.unwrap();
    assert_eq!(p.items.len(), 1);
    assert_eq!(p.items[0].id, "b");
}

emcp_testkit::backend_cases!(ids_with_slashes_are_opaque);
async fn ids_with_slashes_are_opaque() {
    let s = server().await;
    let id = "catalog/2026/bolt%20x";
    create(&s, id, "x", 1.0).await;
    let (st, v) = s.rest().get(&format!("/parts/one?id={}", enc(id)), None).await;
    assert_eq!((st, v["part"]["id"].as_str()), (200, Some(id)));
    let (st, v) = s.rest().get(&format!("/parts/one?id={}", enc("catalog/2026")), None).await;
    assert_eq!(st, 404, "{v}");
}

emcp_testkit::backend_cases!(transactions_are_all_or_nothing);
async fn transactions_are_all_or_nothing() {
    let s = server().await;
    let ctx = s.context();
    let r = s
        .store()
        .transaction(&ctx, |tx| {
            tx.put("parts", "t1", "part", json!({"id": "t1", "name": "a", "category": "c", "unit_cost": 1}), None)?;
            tx.put("parts", "t2", "part", json!({"id": "t2", "name": "b", "category": "c", "unit_cost": 1}), None)?;
            assert!(tx.get("parts", "t1")?.is_some(), "a transaction sees its own writes");
            tx.put("parts", "t3", "part", json!({"id": "t3", "name": "", "category": "c", "unit_cost": 1}), None)
        })
        .await;
    assert_eq!(r.unwrap_err().code.as_str(), "SCHEMA_VIOLATION");
    for id in ["t1", "t2", "t3"] {
        assert!(s.store().get("parts", id).await.unwrap().is_none(), "{id} must not exist after rollback");
    }
    // Optimistic concurrency.
    create(&s, "v", "c", 1.0).await;
    let e = s.store().transaction(&ctx, |tx| tx.put("parts", "v", "part", json!({"id": "v", "name": "n", "category": "c", "unit_cost": 2}), Some(7))).await.unwrap_err();
    assert_eq!((e.code.as_str(), e.details["current_rev"].as_u64()), ("CONFLICT", Some(1)));
}

emcp_testkit::backend_cases!(named_document_writes_enforce_their_preconditions);
async fn named_document_writes_enforce_their_preconditions() {
    let s = server().await;
    s.store().transaction(&s.context(), |tx| {
        let body = json!({"id": "p", "name": "part", "category": "c", "unit_cost": 1});
        assert_eq!(tx.insert("parts", "p", "part", body.clone())?, 1);
        assert_eq!(tx.insert("parts", "p", "part", body.clone()).unwrap_err().code.as_str(), "CONFLICT");
        assert_eq!(tx.replace_if_rev("parts", "p", "part", body.clone(), 1)?, 2);
        let stale = tx.replace_if_rev("parts", "p", "part", body.clone(), 1).unwrap_err();
        assert_eq!((stale.code.as_str(), stale.details["current_rev"].as_u64()), ("CONFLICT", Some(2)));
        assert_eq!(tx.replace_if_rev("parts", "q", "part", body.clone(), 0).unwrap_err().code.as_str(), "INVALID_INPUT");
        assert_eq!(tx.replace_if_rev("parts", "q", "part", body.clone(), 1).unwrap_err().code.as_str(), "CONFLICT");
        assert_eq!(tx.upsert("parts", "p", "part", body.clone())?, 3);
        assert_eq!(tx.upsert("parts", "q", "part", body)?, 1);
        Ok(())
    }).await.unwrap();
}

emcp_testkit::backend_cases!(links_check_targets_cycles_and_deletes);
async fn links_check_targets_cycles_and_deletes() {
    let s = server().await;
    for id in ["a", "b", "c"] {
        create(&s, id, "x", 1.0).await;
    }
    assert_eq!(link(&s, "a", "b").await.0, 200);
    assert_eq!(link(&s, "b", "c").await.0, 200);
    let (st, v) = link(&s, "c", "a").await;
    assert_eq!(st, 422);
    let e = assert_envelope(&v, "LINK_CYCLE");
    let path: Vec<&str> = e["details"]["path"].as_array().unwrap().iter().map(|r| r["id"].as_str().unwrap()).collect();
    assert_eq!(path, vec!["c", "a", "b", "c"]);
    let (st, v) = link(&s, "a", "ghost").await;
    assert_eq!(st, 422);
    assert_envelope(&v, "LINK_TARGET_MISSING");
    // Deleting a linked part is a conflict naming the links.
    let (st, v) = s.rest().delete("/parts?id=b", None).await;
    assert_eq!(st, 409);
    assert_eq!(assert_envelope(&v, "CONFLICT")["details"]["links"].as_array().unwrap().len(), 2);
    // Unlink then delete in one transaction: LinkRemoved precedes DocumentDeleted.
    let ctx = s.context();
    let c = s
        .store()
        .transaction(&ctx, |tx| {
            tx.unlink("contains", DocRef::new("parts", "a"), DocRef::new("parts", "b"))?;
            tx.unlink("contains", DocRef::new("parts", "b"), DocRef::new("parts", "c"))?;
            tx.delete("parts", "b")
        })
        .await
        .unwrap();
    let kinds: Vec<&str> = c
        .changes
        .changes
        .iter()
        .map(|ch| match ch {
            Change::LinkRemoved { .. } => "unlink",
            Change::DocumentDeleted { .. } => "delete",
            _ => "other",
        })
        .collect();
    assert_eq!(kinds, vec!["unlink", "unlink", "delete"]);
}

emcp_testkit::backend_cases!(committed_state_and_sessions_survive_restart);
async fn committed_state_and_sessions_survive_restart() {
    let mut s = server().await;
    let [a, b] = fixtures::known_sessions();
    create(&s, "keep", "x", 1.0).await;
    create(&s, "keep2", "x", 1.0).await;
    assert_eq!(link(&s, "keep", "keep2").await.0, 200);
    let (st, _) = s.rest().post("/preferences", &json!({"favorite_category": "gears"}), Some(a.as_str())).await;
    assert_eq!(st, 200);
    s.restart().await;
    let (st, v) = s.rest().get("/parts/one?id=keep", None).await;
    assert_eq!(st, 200, "{v}");
    let links = s.store().links("contains", &DocRef::new("parts", "keep"), emcp::Direction::Outgoing).await.unwrap();
    assert_eq!(links.len(), 1);
    let (_, v) = s.rest().get("/preferences", Some(a.as_str())).await;
    assert_eq!(v["favorite_category"], "gears");
    // Session data is per session; documents are shared.
    let (_, v) = s.rest().get("/preferences", Some(b.as_str())).await;
    assert_eq!(v["favorite_category"], serde_json::Value::Null);
    let (st, _) = s.rest().get("/parts/one?id=keep", Some(b.as_str())).await;
    assert_eq!(st, 200);
}

emcp_testkit::backend_cases!(sessions_are_required_validated_and_shared_by_protocols);
async fn sessions_are_required_validated_and_shared_by_protocols() {
    let s = server().await;
    let (st, v) = s.rest().get("/preferences", None).await;
    assert_eq!(st, 422);
    assert_envelope(&v, "SESSION_REQUIRED");
    let long = "s".repeat(300);
    let (st, v) = s.rest().get("/preferences", Some(&long)).await;
    assert_eq!(st, 422);
    assert_envelope(&v, "INVALID_INPUT");
    // A session written over REST is read over MCP (session from _meta, not the transport session).
    s.rest().post("/preferences", &json!({"favorite_category": "bearings"}), Some("agent-7")).await;
    let m = s.mcp(Some("agent-7")).await;
    let r = m.call("get_preference", json!({}), CallMeta::default()).await;
    assert_eq!(r["structuredContent"]["favorite_category"], "bearings");
    // The session can also come from the X-EMCP-Session HTTP header of the MCP transport.
    let mh = s.mcp_with_headers(&[("x-emcp-session", "agent-7")]).await;
    let r = mh.call("get_preference", json!({}), CallMeta::default()).await;
    assert_eq!(r["structuredContent"]["favorite_category"], "bearings", "{r}");
    // Standard Streamable HTTP MCP clients sending only Mcp-Session-Id fall back to that id as
    // their isolated caller session (not "agent-7" and not SESSION_REQUIRED).
    let m2 = s.mcp(None).await;
    let r = m2.call("get_preference", json!({}), CallMeta::default()).await;
    assert_eq!(r["structuredContent"]["favorite_category"], serde_json::Value::Null, "{r}");
}

emcp_testkit::backend_cases!(fixtures_load_valid_and_report_invalid);
async fn fixtures_load_valid_and_report_invalid() {
    let s = server().await;
    let dir = s.db().root().join("fixtures");
    std::fs::create_dir_all(&dir).unwrap();
    std::fs::write(dir.join("01-valid.json"), json!([{"collection": "parts", "id": "f1", "doc_type": "part", "body": {"id": "f1", "name": "F", "category": "c", "unit_cost": 1}}]).to_string()).unwrap();
    std::fs::write(dir.join("02-invalid.json"), json!({"collection": "parts", "id": "f2", "doc_type": "part", "body": {"id": "f2"}}).to_string()).unwrap();
    let r = fixtures::load_documents(&s, &dir).await;
    assert_eq!(r.len(), 2);
    assert_eq!(r[0].2.as_ref().ok(), Some(&1));
    assert_eq!(r[1].2.as_ref().unwrap_err().code.as_str(), "SCHEMA_VIOLATION");
}

emcp_testkit::backend_cases!(document_cache_is_bounded_and_counts_hits);
async fn document_cache_is_bounded_and_counts_hits() {
    let s = server_with("storage:\n  cache:\n    max_bytes: 2048\n").await;
    for i in 0..20 {
        create(&s, &format!("c{i}"), "x", 1.0).await;
        s.store().get("parts", &format!("c{i}")).await.unwrap();
        s.store().get("parts", &format!("c{i}")).await.unwrap();
    }
    let m = s.metrics();
    assert!(m["emcp.store.cache.hits"].as_u64().unwrap() >= 20, "{m}");
    assert!(m["emcp.store.cache.bytes"].as_i64().unwrap() <= 2048, "{m}");
    // A write invalidates the cached copy.
    s.rest().call("PUT", "/parts", Some(&part("c19", "y", 9.0)), &[]).await;
    assert_eq!(s.store().get("parts", "c19").await.unwrap().unwrap().body["category"], "y");
}
