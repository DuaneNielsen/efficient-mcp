//! Long-running handlers: tickets, wait/status/cancel, spill to file, MCP Tasks.
mod common;
use common::*;
use emcp_testkit::*;
use parts_catalog::*;
use serde_json::json;
use sha2::{Digest, Sha256};
use std::time::Duration;

async fn tree(s: &TestServer, n: usize) {
    create(s, "root", "assembly", 1.0).await;
    for i in 0..n {
        let id = format!("leaf-{i:04}-{}", "x".repeat(40));
        create(s, &id, "leaf", 0.5).await;
        assert_eq!(link(s, "root", &id).await.0, 200);
    }
}

emcp_testkit::backend_cases!(rest_long_running_returns_ticket_then_result);
async fn rest_long_running_returns_ticket_then_result() {
    let s = server().await;
    tree(&s, 3).await;
    let (st, t) = s.rest().post("/bom", &json!({"root_id": "root"}), Some("sess-1")).await;
    assert_eq!(st, 202, "{t}");
    assert_eq!(t["status"], "working");
    let ticket = t["ticket"].as_str().unwrap().to_string();
    let (st, r) = s.rest().task_result(&ticket, Some("sess-1"), Duration::from_secs(10)).await;
    assert_eq!(st, 200, "{r}");
    assert_eq!(r["status"], "completed");
    let out = &r["result"]["output"];
    assert_output_schema::<BillOfMaterials>(out);
    assert_eq!(out["lines"].as_array().unwrap().len(), 4);
    assert_eq!(out["total_cost"], 2.5);
    assert_eq!(out["currency"], "EUR");
    // Status, and the ticket is bound to its session.
    let (st, v) = s.rest().get(&format!("/_emcp/tasks/{ticket}"), Some("sess-1")).await;
    assert_eq!((st, v["status"].as_str()), (200, Some("completed")));
    assert!(v["expires_at"].is_string());
    let (st, v) = s.rest().get(&format!("/_emcp/tasks/{ticket}"), Some("someone-else")).await;
    assert_eq!(st, 404);
    assert_envelope(&v, "NOT_FOUND");
    let (st, _) = s.rest().get(&format!("/_emcp/tasks/{ticket}"), None).await;
    assert_eq!(st, 404);
}

emcp_testkit::backend_cases!(task_failure_carries_the_handler_error);
async fn task_failure_carries_the_handler_error() {
    let s = server().await;
    let (st, t) = s.rest().post("/bom", &json!({"root_id": "ghost"}), None).await;
    assert_eq!(st, 202);
    let (_, r) = s.rest().task_result(t["ticket"].as_str().unwrap(), None, Duration::from_secs(10)).await;
    assert_eq!(r["status"], "failed");
    assert_envelope(&r["result"], "NOT_FOUND");
    // The same handler error is returned within the MCP completed payload.
    let m = s.mcp(Some("task-errors")).await;
    let call = m.call("bill_of_materials", json!({"root_id": "ghost"}), CallMeta::default()).await;
    let ticket = call["taskId"].as_str().unwrap();
    let task = m.task_result(ticket).await;
    assert_eq!(task["status"], "completed", "{task}");
    assert_eq!(task["result"]["isError"], true);
    let (status, rest) = s.rest().task_result(ticket, Some("task-errors"), Duration::from_secs(10)).await;
    assert_eq!(status, 200);
    assert_eq!(rest["status"], "failed");
    assert_eq!(rest["result"], task["result"]["structuredContent"]);
    assert_envelope(&rest["result"], "NOT_FOUND");
}

emcp_testkit::backend_cases!(large_results_spill_to_a_file_and_are_freed_after_retention);
async fn large_results_spill_to_a_file_and_are_freed_after_retention() {
    let s = server_with("tasks:\n  spill:\n    threshold_bytes: 1024\n  retention: 1500\n").await;
    tree(&s, 30).await;
    let (_, t) = s.rest().post("/bom", &json!({"root_id": "root"}), None).await;
    let ticket = t["ticket"].as_str().unwrap().to_string();
    let (_, r) = s.rest().task_result(&ticket, None, Duration::from_secs(10)).await;
    assert_eq!(r["status"], "completed", "{r}");
    let sp = &r["result"]["spill"];
    assert_eq!(sp["summary"]["lines"], 31, "summary from Handler::summarize: {sp}");
    assert_eq!(sp["media_type"], "application/json");
    let path = std::path::PathBuf::from(sp["path"].as_str().unwrap());
    assert!(path.starts_with(std::fs::canonicalize(s.db().spill_dir()).unwrap()));
    let bytes = std::fs::read(&path).unwrap();
    assert_eq!(bytes.len() as u64, sp["bytes"].as_u64().unwrap());
    let content: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
    assert_eq!(content["lines"].as_array().unwrap().len(), 31);
    assert_eq!(sp["sha256"].as_str().unwrap(), hex::encode(Sha256::digest(&bytes)), "digest of the file content");
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        assert_eq!(std::fs::metadata(&path).unwrap().permissions().mode() & 0o777, 0o600);
    }
    assert_eq!(s.metrics()["emcp.tasks.spilled"], 1);
    // After retention the ticket and its file are gone.
    tokio::time::sleep(Duration::from_millis(2500)).await;
    assert!(!path.exists(), "spill file freed with its ticket");
    let (st, _) = s.rest().get(&format!("/_emcp/tasks/{ticket}"), None).await;
    assert_eq!(st, 404);
}

emcp_testkit::backend_cases!(cancel_and_capacity);
async fn cancel_and_capacity() {
    let s = server_with("app:\n  bom_delay_ms: 3000\ntasks:\n  max_active: 1\n").await;
    create(&s, "root", "a", 1.0).await;
    let (st, t) = s.rest().post("/bom", &json!({"root_id": "root"}), None).await;
    assert_eq!(st, 202);
    let ticket = t["ticket"].as_str().unwrap().to_string();
    // A second submit beyond tasks.max_active is refused.
    let (st, v) = s.rest().post("/bom", &json!({"root_id": "root"}), None).await;
    assert_eq!(st, 503, "{v}");
    assert_envelope(&v, "UNAVAILABLE");
    // Waiting shorter than the work returns 202 with the status.
    let (st, v) = s.rest().get(&format!("/_emcp/tasks/{ticket}/result?wait_ms=100"), None).await;
    assert_eq!((st, v["status"].as_str()), (202, Some("working")));
    let (st, v) = s.rest().delete(&format!("/_emcp/tasks/{ticket}"), None).await;
    assert_eq!((st, v["status"].as_str()), (200, Some("cancelled")));
    // Native MCP cancellation reaches the same terminal state.
    let m = s.mcp(Some("cancel")).await;
    let call = m.call("bill_of_materials", json!({"root_id": "root"}), CallMeta::default()).await;
    let id = call["taskId"].as_str().expect("capacity is free again");
    let cancel = m.task_cancel(id).await;
    assert!(cancel.get("error").is_none(), "{cancel}");
    assert_eq!(m.task_get(id).await["status"], "cancelled");
}

emcp_testkit::backend_cases!(mcp_task_flow_with_tasks_extension);
async fn mcp_task_flow_with_tasks_extension() {
    let s = server().await;
    tree(&s, 2).await;
    let m = s.mcp(Some("agent-1")).await;
    let r = m.call("bill_of_materials", json!({"root_id": "root"}), CallMeta::default()).await;
    assert_eq!(r["resultType"], "task", "{r}");
    let task_id = r["taskId"].as_str().unwrap().to_string();
    let done = m.task_result(&task_id).await;
    assert_eq!(done["status"], "completed", "{done}");
    let out = &done["result"]["structuredContent"];
    assert_output_schema::<BillOfMaterials>(out);
    assert_eq!(out["lines"].as_array().unwrap().len(), 3);
    // Another session cannot read the task.
    let other = s.mcp(Some("agent-2")).await;
    let r = other.task_get(&task_id).await;
    assert!(r.get("jsonrpc_error").is_some(), "{r}");
}

emcp_testkit::backend_cases!(mcp_spilled_result_has_resource_link_and_summary);
async fn mcp_spilled_result_has_resource_link_and_summary() {
    let s = server_with("tasks:\n  spill:\n    threshold_bytes: 1024\n").await;
    tree(&s, 30).await;
    let m = s.mcp(None).await;
    let r = m.call("bill_of_materials", json!({"root_id": "root"}), CallMeta::default()).await;
    let done = m.task_result(r["taskId"].as_str().unwrap()).await;
    let res = &done["result"];
    assert!(res["structuredContent"]["spill"]["path"].is_string(), "{res}");
    let kinds: Vec<&str> = res["content"].as_array().unwrap().iter().map(|c| c["type"].as_str().unwrap()).collect();
    assert_eq!(kinds, vec!["resource_link", "text", "resource_link"]);
    assert!(res["content"][0]["uri"].as_str().unwrap().starts_with("file:///"));
    assert_eq!(res["content"][2]["uri"], format!("emcp-task://chunk/{}/0", r["taskId"].as_str().unwrap()));
}

emcp_testkit::backend_cases!(mcp_client_without_tasks_gets_the_result_inline);
async fn mcp_client_without_tasks_gets_the_result_inline() {
    let s = server().await;
    tree(&s, 2).await;
    let m = s.mcp_without_tasks(None).await;
    let r = m.call("bill_of_materials", json!({"root_id": "root"}), CallMeta::default()).await;
    assert!(r.pointer("/_meta/emcp~1task").is_none());
    let tools = m.list_tools().await;
    assert_mcp_output_schema(tools.iter().find(|t| t["name"] == "bill_of_materials").unwrap(), &r);
    assert_eq!(r["structuredContent"]["lines"].as_array().map(|a| a.len()), Some(3), "{r}");
}

emcp_testkit::backend_cases!(pending_mcp_call_links_to_the_same_result_on_mcp_and_rest);
async fn pending_mcp_call_links_to_the_same_result_on_mcp_and_rest() {
    let s = server_with("app: {bom_delay_ms: 300}\ntasks: {wait: {max: 10}}").await;
    tree(&s, 1).await;
    let client = s.mcp_without_tasks(Some("owner")).await;
    let ticket = client.call("bill_of_materials", json!({"root_id": "root"}), CallMeta::default()).await;
    let tools = client.list_tools().await;
    let tool = tools.iter().find(|t| t["name"] == "bill_of_materials").unwrap();
    assert_mcp_output_schema(tool, &ticket);
    let uri = ticket["_meta"]["emcp/task"]["result_uri"].as_str().unwrap();
    let path = ticket["_meta"]["emcp/task"]["result_path"].as_str().unwrap();
    assert!(ticket["content"].as_array().unwrap().iter().any(|c| c["type"] == "resource_link" && c["uri"] == uri));
    let other = s.mcp_without_tasks(Some("other")).await;
    assert_eq!(other.read_resource(uri).await["error"]["code"], -32002);
    let done = tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let read = client.read_resource(uri).await;
            let task: serde_json::Value = serde_json::from_str(read["result"]["contents"][0]["text"].as_str().unwrap()).unwrap();
            if task["status"] != "working" { break task; }
            tokio::time::sleep(Duration::from_millis(ticket["structuredContent"]["poll_after_ms"].as_u64().unwrap())).await;
        }
    }).await.expect("linked task completed");
    assert_eq!(done["status"], "completed");
    assert_output_schema::<BillOfMaterials>(&done["result"]["output"]);
    assert_eq!(s.rest().get(path, Some("owner")).await, (200, done));
}

emcp_testkit::backend_cases!(direct_composition_runs_long_running_inline);
async fn direct_composition_runs_long_running_inline() {
    let s = server().await;
    tree(&s, 1).await;
    let ctx = s.context();
    let out = ctx.call::<BillOfMaterials>(serde_json::from_value(json!({"root_id": "root"})).unwrap()).await.unwrap();
    assert_eq!(out.lines.len(), 2);
}

#[tokio::test]
async fn postgres_spill_survives_the_producing_host() {
    emcp_testkit::select_test_backend(true);
    let blue=server_with("tasks: {spill: {threshold_bytes: 1024}}").await;
    tree(&blue,20).await;
    let (_,t)=blue.rest().post("/bom",&json!({"root_id":"root"}),None).await;
    let id=t["ticket"].as_str().unwrap();
    let (_,r)=blue.rest().task_result(id,None,Duration::from_secs(10)).await;
    let original=std::path::PathBuf::from(r["result"]["spill"]["path"].as_str().unwrap());
    let bytes=std::fs::read(&original).unwrap();
    let db=blue.db();
    blue.stop().await;
    std::fs::remove_file(original).unwrap();
    let green=TestServer::start_with_db(build_app(),db,TestConfig::default().yaml("tasks: {spill: {dir: green-spills}}")).await;
    let (_,result)=green.rest().task_result(id,None,Duration::from_secs(10)).await;
    let copy=std::path::PathBuf::from(result["result"]["spill"]["path"].as_str().unwrap());
    assert!(copy.starts_with(green.db().root().join("green-spills")));
    assert_eq!(std::fs::read(copy).unwrap(),bytes);
    green.stop().await;
}
