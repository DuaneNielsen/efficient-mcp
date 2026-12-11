//! Framework v2.6 integration tests:
//! 1. MCP non-object (`Vec<T>`) tool output ergonomics (omit `outputSchema`, return clean JSON array text without `{"value": ...}`).
//! 2. First-class `ctx.spill_dir()` and `ctx.write_spill_file(...)` helpers inside handlers.
//! 3. `Store::write_retry_async` concurrent document updates without `409 Conflict`.
use emcp::*;
use emcp_testkit::*;
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

fn id(name: &'static str) -> AppIdentity {
    AppIdentity {
        name,
        version: "0.0.1",
        env_prefix: "V26",
        config_file: "v26.yaml",
        data_dir: "./data",
    }
}

#[derive(Deserialize, JsonSchema)]
struct EmptyIn {}

#[derive(Serialize, Deserialize, JsonSchema, Debug, PartialEq)]
struct Item {
    id: String,
    title: String,
}

struct ListItems;
impl Handler for ListItems {
    type Input = EmptyIn;
    type Output = Vec<Item>;
    const NAME: &'static str = "list_items";
    const DESCRIPTION: &'static str = "Returns a JSON array of items.";
    const SESSION: SessionUse = SessionUse::None;
    async fn call(&self, _ctx: &RequestContext, _i: EmptyIn) -> AppResult<Vec<Item>> {
        Ok(vec![
            Item { id: "i-1".into(), title: "First".into() },
            Item { id: "i-2".into(), title: "Second".into() },
        ])
    }
}

struct ListItemsLong;
impl Handler for ListItemsLong {
    type Input = EmptyIn;
    type Output = Vec<Item>;
    const NAME: &'static str = "list_items_long";
    const DESCRIPTION: &'static str = "Long-running handler returning a JSON array of items.";
    const SESSION: SessionUse = SessionUse::None;
    const COMPLETION: Completion = Completion::LongRunning;
    async fn call(&self, _ctx: &RequestContext, _i: EmptyIn) -> AppResult<Vec<Item>> {
        Ok(vec![Item { id: "l-1".into(), title: "Async".into() }])
    }
}

struct GetItemObj;
impl Handler for GetItemObj {
    type Input = EmptyIn;
    type Output = Item;
    const NAME: &'static str = "get_item_obj";
    const DESCRIPTION: &'static str = "Returns a single item object.";
    const SESSION: SessionUse = SessionUse::None;
    async fn call(&self, _ctx: &RequestContext, _i: EmptyIn) -> AppResult<Item> {
        Ok(Item { id: "i-1".into(), title: "First".into() })
    }
}

#[derive(Deserialize, JsonSchema)]
struct ExportIn {
    filename: String,
    content: String,
}
#[derive(Serialize, Deserialize, JsonSchema)]
struct ExportOut {
    path: String,
    spill_dir: String,
}

struct ExportSpill;
impl Handler for ExportSpill {
    type Input = ExportIn;
    type Output = ExportOut;
    const NAME: &'static str = "export_spill";
    const DESCRIPTION: &'static str = "Writes an export file via ctx.write_spill_file.";
    const SESSION: SessionUse = SessionUse::None;
    async fn call(&self, ctx: &RequestContext, i: ExportIn) -> AppResult<ExportOut> {
        let path = ctx.write_spill_file(&i.filename, i.content.as_bytes())?;
        Ok(ExportOut {
            path: path.display().to_string(),
            spill_dir: ctx.spill_dir().display().to_string(),
        })
    }
}

emcp_testkit::backend_cases!(mcp_vec_tool_omits_output_schema_and_returns_clean_json_array_text, flavor = "multi_thread");
async fn mcp_vec_tool_omits_output_schema_and_returns_clean_json_array_text() {
    let app = AppBuilder::new(id("v26-vec"))
        .tool(ListItems)
        .tool(ListItemsLong)
        .tool(GetItemObj)
        .build()
        .unwrap();
    let s = TestServer::start(app, TestConfig::default()).await;
    let m = s.mcp(None).await;

    // 1. tools/list: Vec<Item> omits outputSchema; object Item includes outputSchema.
    let tools = m.list_tools().await;
    let list_tool = tools.iter().find(|t| t["name"] == "list_items").expect("list_items tool");
    assert!(
        list_tool.get("outputSchema").is_none(),
        "Vec<T> tool must omit outputSchema: {list_tool}"
    );
    let long_tool = tools.iter().find(|t| t["name"] == "list_items_long").expect("list_items_long tool");
    assert!(
        long_tool.get("outputSchema").is_none(),
        "LongRunning Vec<T> tool must omit outputSchema: {long_tool}"
    );
    let obj_tool = tools.iter().find(|t| t["name"] == "get_item_obj").expect("get_item_obj tool");
    assert_eq!(
        obj_tool["outputSchema"]["type"], "object",
        "object-returning tool must emit outputSchema: {obj_tool}"
    );

    // 2. tools/call on Vec<Item>: clean JSON array text, NO structuredContent / {"value": ...}.
    let vec_res = m.call("list_items", json!({}), CallMeta::default()).await;
    assert!(
        vec_res.get("structuredContent").is_none(),
        "Vec<T> call_tool result must omit structuredContent: {vec_res}"
    );
    let text = vec_res["content"][0]["text"].as_str().expect("text content");
    let items: Vec<Item> = serde_json::from_str(text).expect("clean JSON array text");
    assert_eq!(
        items,
        vec![
            Item { id: "i-1".into(), title: "First".into() },
            Item { id: "i-2".into(), title: "Second".into() },
        ]
    );

    // 3. LongRunning Vec<Item> completed MCP Task result: also clean JSON array text without structuredContent.
    let created = m.call("list_items_long", json!({}), CallMeta::default()).await;
    let ticket = created["taskId"].as_str().expect("taskId from long-running call");
    let task_done = m.task_result(ticket).await;
    let long_res = &task_done["result"];
    assert!(
        long_res.get("structuredContent").is_none(),
        "LongRunning Vec<T> task result must omit structuredContent: {long_res}"
    );
    let long_text = long_res["content"][0]["text"].as_str().expect("long text content");
    let long_items: Vec<Item> = serde_json::from_str(long_text).expect("clean JSON array text");
    assert_eq!(long_items, vec![Item { id: "l-1".into(), title: "Async".into() }]);

    // 4. Object-returning tool still emits structuredContent.
    let obj_res = m.call("get_item_obj", json!({}), CallMeta::default()).await;
    assert_eq!(obj_res["structuredContent"], json!({"id": "i-1", "title": "First"}));

    s.stop().await;
}

#[derive(Serialize, Deserialize, JsonSchema)]
#[schemars(rename = "TaskState")]
struct Branch {
    children: Vec<Branch>,
}

#[derive(Serialize, Deserialize, JsonSchema)]
struct Tree {
    root: Branch,
}

struct BuildTree;
impl Handler for BuildTree {
    type Input = EmptyIn;
    type Output = Tree;
    const NAME: &'static str = "build_tree";
    const DESCRIPTION: &'static str = "Return a nested tree.";
    const SESSION: SessionUse = SessionUse::None;
    const COMPLETION: Completion = Completion::LongRunning;

    async fn call(&self, _ctx: &RequestContext, _: EmptyIn) -> AppResult<Tree> {
        Ok(Tree { root: Branch { children: vec![Branch { children: vec![] }] } })
    }
}

emcp_testkit::backend_cases!(ticket_schema_preserves_application_definitions);
async fn ticket_schema_preserves_application_definitions() {
    let app = AppBuilder::new(id("tree")).tool(BuildTree).build().unwrap();
    let server = TestServer::start(app, TestConfig::default()).await;
    let client = server.mcp(None).await;
    let tools = client.list_tools().await;
    let tool = tools.iter().find(|t| t["name"] == "build_tree").unwrap();
    // The handler's recursive type deliberately shares the framework task enum's schema name.
    assert!(tool["outputSchema"]["$defs"]["TaskState"].is_object(), "{tool}");
    let created = client.call("build_tree", json!({}), CallMeta::default()).await;
    let task = client.task_result(created["taskId"].as_str().unwrap()).await;
    assert_mcp_output_schema(tool, &task["result"]);
    let ticket = emcp::TaskTicket { ticket: "example".into(), status: TaskState::Working, poll_after_ms: 250 };
    assert_mcp_output_schema(tool, &json!({"structuredContent": ticket}));
}

emcp_testkit::backend_cases!(context_spill_helpers_write_and_reject_traversal, flavor = "multi_thread");
async fn context_spill_helpers_write_and_reject_traversal() {
    let app = AppBuilder::new(id("v26-spill")).tool(ExportSpill).build().unwrap();
    let s = TestServer::start(app, TestConfig::default()).await;
    let m = s.mcp(None).await;

    let res = m
        .call("export_spill", json!({"filename": "report.json", "content": "{\"ok\":true}"}), CallMeta::default())
        .await;
    let path = res["structuredContent"]["path"].as_str().unwrap();
    let spill_dir = res["structuredContent"]["spill_dir"].as_str().unwrap();
    assert!(path.starts_with(spill_dir), "path {path} should be inside {spill_dir}");
    assert_eq!(std::fs::read_to_string(path).unwrap(), "{\"ok\":true}");

    // Path traversal rejected cleanly as INVALID_INPUT.
    let bad = m
        .call("export_spill", json!({"filename": "../escape.json", "content": "x"}), CallMeta::default())
        .await;
    assert_eq!(bad["isError"], true);
    assert_eq!(bad["structuredContent"]["error"]["code"], "INVALID_INPUT");

    s.stop().await;
}

emcp_testkit::backend_cases!(store_write_retry_async_resolves_concurrent_document_updates, flavor = "multi_thread");
async fn store_write_retry_async_resolves_concurrent_document_updates() {
    let doc_type = DocumentType {
        name: "counter",
        collection: "counters",
        schema: json!({
            "$schema": "https://json-schema.org/draft/2020-12/schema",
            "type": "object",
            "required": ["n"],
            "properties": { "n": { "type": "integer" } }
        }),
        indexed_fields: &["n"],
    };
    let app = AppBuilder::new(id("v26-retry")).document_type(doc_type).build().unwrap();
    let s = TestServer::start(app, TestConfig::default()).await;
    let ctx = s.context();

    ctx.store()
        .transaction(&ctx, |tx| tx.put("counters", "c1", "counter", json!({"n": 0}), Some(0)))
        .await
        .unwrap();

    let mut set = tokio::task::JoinSet::new();
    for _ in 0..5 {
        let ctx = ctx.clone();
        set.spawn(async move {
            ctx.store()
                .write_retry_async(|| {
                    let ctx = ctx.clone();
                    async move {
                        let cur = ctx.store().get("counters", "c1").await?.unwrap();
                        let next_n = cur.body["n"].as_i64().unwrap() + 1;
                        ctx.store()
                            .transaction(&ctx, move |tx| {
                                tx.put("counters", "c1", "counter", json!({"n": next_n}), Some(cur.rev))
                            })
                            .await
                    }
                })
                .await
                .expect("write_retry_async should succeed without 409 Conflict");
        });
    }
    while let Some(res) = set.join_next().await {
        res.unwrap();
    }

    let final_doc = ctx.store().get("counters", "c1").await.unwrap().unwrap();
    assert_eq!(final_doc.body["n"], 5);
    assert_eq!(final_doc.rev, 6);

    s.stop().await;
}
