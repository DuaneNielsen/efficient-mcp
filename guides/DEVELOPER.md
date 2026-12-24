# Developer guide: building an application on emcp

How to build a Rust application on the `emcp` framework: one process that serves the same typed
handlers over REST and MCP on one listener, over a schema-validated SQLite or PostgreSQL document store. The
worked example is `examples/parts-catalog/src/lib.rs`; read it alongside this guide. Snippets
below use a neutral `item` document in an `items` collection.

## 1. Shape

`emcp` owns context, errors, store, sessions, hooks, webhooks, tasks, skills, configuration,
telemetry and lifecycle; your crate owns handlers, document and link types, error codes, the `app`
config type and events. Depend on `emcp` (dev: `emcp-testkit`) by path, plus `serde` and, for tests,
`tokio` (`macros`, `rt-multi-thread`). Use its re-exports (`emcp::{axum, json, Value, JsonSchema, Method,
tracing, Url}`); `use emcp::*;` brings in everything below. Rust 1.90, edition 2024.

## 2. A minimal application

Put the registry in `build_app()` in `src/lib.rs` and keep `main.rs` to `emcp::run(my_app::build_app())`,
so integration tests in `tests/` start the same app in-process.

```rust
use emcp::*;
use serde::{Deserialize, Serialize};

#[derive(Deserialize, JsonSchema)]
struct PutItemIn { id: String, title: String, status: String }
#[derive(Serialize, JsonSchema)]
struct PutItemOut { id: String, rev: u64 }
#[derive(Deserialize, JsonSchema)]
struct GetItemIn { id: String }

fn item_schema() -> Value {
    json!({ "$schema": "https://json-schema.org/draft/2020-12/schema", "type": "object",
        "required": ["id", "title", "status"], "additionalProperties": false,
        "properties": { "id": {"type": "string", "minLength": 1},
            "title": {"type": "string"}, "status": {"type": "string"} } })
}

struct PutItem;
impl Handler for PutItem {
    type Input = PutItemIn;
    type Output = PutItemOut;
    const NAME: &'static str = "put_item";
    const DESCRIPTION: &'static str = "Create or replace an item.";
    const SESSION: SessionUse = SessionUse::Optional;
    async fn call(&self, ctx: &RequestContext, i: PutItemIn) -> AppResult<PutItemOut> {
        let id = i.id.clone();
        let body = json!({"id": i.id, "title": i.title, "status": i.status});
        let committed = ctx.store().transaction(ctx, move |tx| {
            let expected = tx.get("items", &i.id)?.map(|d| d.rev).unwrap_or(0);
            tx.put("items", &i.id, "item", body, Some(expected))
        }).await?;
        Ok(PutItemOut { id, rev: committed.value })
    }
}

struct GetItem;
impl Handler for GetItem {
    type Input = GetItemIn;
    type Output = Document; // the stored document: id, rev, body, ..
    const NAME: &'static str = "get_item";
    const DESCRIPTION: &'static str = "Read one item by id.";
    const SESSION: SessionUse = SessionUse::None;
    async fn call(&self, ctx: &RequestContext, i: GetItemIn) -> AppResult<Document> {
        ctx.store().get("items", &i.id).await?
            .ok_or_else(|| AppError::not_found("no such item").with_details(json!({"id": i.id})))
    }
}

fn build_app() -> App {
    AppBuilder::new(AppIdentity { name: "my-app", version: env!("CARGO_PKG_VERSION"),
            env_prefix: "MY_APP", config_file: "my-app.yaml", data_dir: "./data" })
        .document_type(DocumentType { name: "item", collection: "items",
            schema: item_schema(), indexed_fields: &["status"] })
        .tool(PutItem) // exposes both POST /v1/put_item + MCP tool "put_item"
        .tool_with_rest(GetItem, Method::GET, "/items") // custom REST route + MCP tool "get_item"
        .build().expect("valid registry")
}

fn main() -> std::process::ExitCode {
    emcp::run(build_app()) // exit 0 ok, 2 config, 3 store, 4 bind, 5 lifecycle start
}
```

`build()` rejects duplicate handlers or routes, bad names (`[A-Za-z0-9_.-]` only), unknown
collections, a non-flat GET/DELETE input and bad telemetry fields: call `build_app()` in a unit test.
Further builder calls: `.link_type`, `.on_commit`, `.http_hook`, `.http_hook_async`, `.http_router`, `.without_webhooks`, `.subscriptions`, `.skill`, `.lifecycle`,
`.config_schema::<C>()`, `.telemetry_fields`.

## 3. Handlers

- `Input`: `DeserializeOwned + JsonSchema`. `Output`: `Serialize + JsonSchema`. Object outputs emit
  `outputSchema` in `tools/list` and `structuredContent` + text in `tools/call`; non-object outputs
  (such as `Vec<T>`) omit `outputSchema` and return clean JSON text without `structuredContent`.
  Schemas are published in MCP `tools/list` and `GET /_emcp/handlers` (local `$defs` are inlined
  and dynamic `Value` fields are normalized to `{}` automatically by `schema_of::<T>()`).
- **Primary registration (`AppBuilder::tool`)**: `.tool(MyHandler)` (and its 1-arg alias
  `.handler(MyHandler)`) always exposes a handler over **both** REST (`POST /v1/{H::NAME}`) and
  MCP (tool `{H::NAME}`). Use `.tool_with_rest(H, method, path)` when you need a custom REST
  method/path while keeping both REST and MCP exposure. Use `.mcp_only(H)`,
  `.rest_only(H, method, path)`, or `.internal(H)` only when explicitly opting out of one or both
  protocols. REST can expose low-level operations while MCP tools compose them.
- GET and DELETE read their input from the query string, so it must be flat (scalars, `Option` of
  scalars). Use POST/PUT for arrays and nested input.
- Compose in memory with `ctx.call::<GetItem>(input).await` to reuse a typed handler with the same
  request context. After building the registry and before serving, use `app.require_handler::<GetItem>()?`
  to check the callee. For a feature-dependent call, run this check when that feature is enabled.
  A missing dependency identifies the handler name and Rust type. Dynamic calls still check registration
  at invocation and return `INTERNAL` if the target is missing.
- Errors: `AppError::invalid_input / not_found / conflict / unavailable(msg)`,
  `AppError::internal(cause)` (cause logged, never sent), `AppError::domain(ErrorCode::new("ITEM_LOCKED"),
  msg)` (HTTP 400; `.with_http_status(..)`). `.with_details(json!({..}))`: ids and counts, never
  payloads. One envelope maps to the REST status and to MCP `isError: true`.
- Exact domain validation errors: `emcp` deserializes `H::Input` with `serde_json` before calling
  `Handler::call`. If a specification requires an exact domain error message when a field is
  missing or blank (for example `"title is required"` on `add_task`), declare the field as
  `#[serde(default)] pub title: Option<String>` and validate it inside `call`:

```rust
#[derive(Deserialize, JsonSchema)]
struct AddTaskIn {
    #[serde(default)]
    title: Option<String>,
}
// Inside Handler::call:
let title = i.title.as_deref().map(str::trim).filter(|s| !s.is_empty())
    .ok_or_else(|| AppError::invalid_input("title is required"))?;
```

  Without `Option<String>` + `#[serde(default)]`, `serde_json` rejects `{}` with a generic schema
  error (`"missing field ..."`) before your handler runs.

### Paged list handlers

Declare the collection name and its fields once. For an inventory list, a compact page might carry only the SKU while callers can also request the quantity.

```rust
use emcp::paging::{self, ListSpec, PagedList, PageWindow};
use emcp::JsonSchema;
use serde::Deserialize;

struct Stock;

impl ListSpec for Stock {
    const ROWS: &'static str = "items";
    const COMPACT: &'static [&'static str] = &["sku"];
    const ALL: &'static [&'static str] = &["sku", "quantity"];
    const ALWAYS: &'static [&'static str] = &["sku"];
}

#[derive(Deserialize, JsonSchema)]
struct ListStock {
    #[schemars(transform = paging::limit_schema)]
    limit: Option<u64>,
    #[schemars(transform = paging::offset_schema)]
    offset: Option<u64>,
    #[schemars(transform = paging::fields_schema::<Stock>)]
    fields: Option<String>,
    #[schemars(transform = paging::order_schema)]
    order: Option<String>,
}
```

Use `PagedList<Stock>` as the handler output. Call `Stock::select(input.fields.as_deref())` before querying, and map an unknown-field error to the application's invalid-query response. The default selector is `compact`. Callers can send `all` or a comma-separated list such as `sku,quantity`. The schema helpers expose the defaults and the declared field sets in discovery. An OpenAPI generator can use the same handler input and output schemas as MCP.

Parse the order with `paging::PageOrder::parse(input.order.as_deref())` and select the corresponding ascending or descending SQL ordering. Build a `PageWindow::new(input.limit, input.offset)`. Pass its effective limit and offset to `Db::query_page` with a filtered SELECT, a static ordering with a unique tie-breaker, and bound filter values. The helper returns the rows and total matches in one database snapshot. Convert those rows to JSON objects and call `window.finish::<Stock>(rows, total, fields)` to project the selected fields and build the response.

A request with no paging arguments starts at offset 0 with up to 50 rows. Limits above 500 are capped, and limit 0 returns just the count and an empty collection. Clients pass `next` as the new `offset` with the same filters and order until `next` is null. Each request reads its own snapshot, so concurrent writes can shift offsets between requests.

### Custom REST APIs (`AppBuilder::http_router`)

- Use `.tool(H)` (or `.tool_with_rest(H, method, path)`) for greenfield operations where the
  framework's standard REST and MCP contracts fit.
- Use `.http_router(|ctx: CustomHttpContext| -> emcp::axum::Router { ... })` when implementing a
  **pre-existing external REST API contract** that requires path parameters (`/api/tasks/{id}`),
  custom HTTP status codes (`201`, `204`, `409`, `422`), custom headers (e.g.
  `Authorization: Token <jwt>`), or custom JSON envelopes.
- `emcp` re-exports `emcp::axum` (Axum 0.8, `{param}` path syntax) so you do not need a separate
  `axum` dependency. Mounted routers share the exact same `Store`, `emit_event`,
  `context_from_headers`, and in-memory `call::<H>(...)` as MCP handlers, and automatically run
  under the framework's OTLP tracing, structured request logging, metrics, and graceful shutdown:

```rust
use emcp::axum::{Json, Router, extract::{Path, State}, http::{HeaderMap, StatusCode}, routing::{delete, post}};

async fn create_task(
    State(ctx): State<CustomHttpContext>,
    headers: HeaderMap,
    Json(body): Json<Value>,
) -> (StatusCode, Json<Value>) {
    let rctx = ctx.context_from_headers(&headers).unwrap_or_else(|_| ctx.context());
    let title = body["task"]["title"].as_str().unwrap_or("").to_string();
    let res = ctx.store().transaction(&rctx, move |tx| {
        let id = tx.next_id("tasks", "t-")?;
        let doc = json!({"id": id, "title": title, "status": "open"});
        tx.put("tasks", &id, "task", doc.clone(), Some(0))?;
        Ok(doc)
    }).await;
    match res {
        Ok(committed) => {
            let _ = rctx.emit_event("tasks", "task.created", committed.value.clone()).await;
            (StatusCode::CREATED, Json(json!({"task": committed.value})))
        }
        Err(e) => (e.http_status(), Json(json!({"error": e.message}))),
    }
}

async fn delete_task(State(ctx): State<CustomHttpContext>, Path(id): Path<String>) -> StatusCode {
    let rctx = ctx.context();
    match ctx.store().transaction(&rctx, move |tx| tx.delete("tasks", &id)).await {
        Ok(_) => StatusCode::NO_CONTENT,
        Err(e) => e.http_status(),
    }
}

// On AppBuilder:
// .http_router(|ctx| Router::new()
//     .route("/api/tasks", post(create_task))
//     .route("/api/tasks/{id}", delete(delete_task))
//     .with_state(ctx))
```

## 4. Request context and sessions

- `RequestContext` carries `session`, `request_id` (generated only when absent), `correlation_id`,
  `trace` (W3C `traceparent`), allow-listed `metadata` and `protocol`. Never construct one; pass `ctx`
  into `ctx.call`, `transaction`, `notifier().emit` and `webhooks().post` so correlation survives.
- Wire names: `X-EMCP-Session` / `_meta["emcp/session"]`, `X-Request-Id` / `emcp/request_id`,
  `X-Correlation-Id` / `emcp/correlation_id`, `traceparent`; more headers via
  `server.context.metadata_headers`. Over MCP, caller session precedence is
  `_meta["emcp/session"]` > `X-EMCP-Session` > standard Streamable HTTP `Mcp-Session-Id`.
- A session is a caller-supplied string (1 to 256 bytes, no control characters); there is no login.
  `SessionUse::Required` is rejected with `SESSION_REQUIRED` before `call`. Read it with
  `ctx.require_session()?`.
- `ctx.sessions().get/put/delete/keys(&session, key)` is private to the session and survives restarts;
  documents are shared. `tx.session_put(..)` writes it inside a transaction.

## 5. Document store

- Register a declaration once per type with
  `DocumentType::try_new("item", "items", item_schema(), &["status"])?`. This checks each name
  at declaration time and accepts ASCII letters, digits, underscores, periods and hyphens.
  Existing struct literals support opaque document-type identifiers. Both forms check collection and
  indexed-field names when building the app. Every write validates the whole body against its JSON
  Schema (2020-12). Only indexed fields can be filtered or ordered.
- Reads: `store.get(coll, id)`; `store.query(coll, Query::new().filter(Filter::eq("status", "open"))
  .filter(Filter::new("n", FilterOp::Le, 5)).order_by("n", Order::Asc).limit(50).after(cursor))` gives
  `Page { items, next }` (pass `next` back as `Cursor`); `store.query_all(coll, Query::new())` and
  `tx.query_all(coll, Query::new().filter(...))` return all matching documents without a
  `storage.query.max_limit` cap (never hardcode `.limit(1000)` when you need every row);
  `store.links(link_type, &DocRef, Direction::Outgoing | Incoming)`. A multi-hop read is your loop
  over `links`.
- Writes are one all-or-nothing transaction. The closure is synchronous; keep it free of side effects.

```rust
let committed = ctx.store().transaction(ctx, move |tx| {
    let id = tx.next_id("items", "item-")?; // atomic monotonic ID ("item-1", "item-2", ...)
    let rev = tx.insert("items", &id, "item", body)?; // CONFLICT if the id exists
    tx.link("depends_on", DocRef::new("items", &id), DocRef::new("items", &dep))?;
    Ok((id, rev))
}).await?;   // Committed { value, commit_seq, .. }
```

- **Concurrency-safe IDs:** never derive IDs from `store.query(limit(1000)).items.len() + 1` — that
  collides under concurrency and breaks once a collection exceeds the query limit. Always use
  `tx.next_seq("tasks")` / `tx.next_id("tasks", "t-")` inside a transaction (or
  `store.next_seq("tasks").await` / `store.next_id("tasks", "t-").await` outside one). Counters are
  persisted in the configured database, survive restarts, roll back if their enclosing transaction fails, and scale
  without limit.

- **Write-contention retries:** when a read-modify-write uses `replace_if_rev` across
  concurrent callers, wrap the write with `ctx.store().write_retry(|| ...)` (sync) or
  `ctx.store().write_retry_async(|| async { ... }).await` (async) — retries up to 5 times with
  5–20 ms backoff on `CONFLICT` or transient database contention.

- Use `tx.insert` to require a new id, `tx.upsert` to create or replace, and
  `tx.replace_if_rev` to replace an existing document at a positive revision. A stale revision
  returns `CONFLICT` with the expected and current revision. Existing `tx.put` calls retain their
  `Some(0)`, `None`, and `Some(rev)` preconditions, respectively.
- Register links with `.link_type(LinkType { name, from, to, acyclic })`.
- Any error (`SCHEMA_VIOLATION`, `LINK_TARGET_MISSING`, `LINK_CYCLE`, `CONFLICT`, yours) rolls the
  whole transaction back; prior state is untouched. Deleting a linked document is `CONFLICT` unless
  you unlink in the same transaction. No cascades.
- Document ids are opaque strings that may contain `/`: carry them in bodies or query strings, never
  as path segments, never split them. A changed schema revalidates stored documents at startup (an
  invalid one refuses start, exit 3). Filters on fields with explicit JSON types validate scalar operands and each value in an `In` list. Invalid operands return `INVALID_INPUT`. Equality and inequality with null can still test for missing values.

## 6. Commit hooks, subscriptions, webhooks

A post-commit hook is your `f(updated_node)`:

```rust
struct ItemHook;
impl CommitHook for ItemHook {
    fn name(&self) -> &'static str { "item-hook" }
    async fn on_commit(&self, ctx: HookContext, cs: Arc<ChangeSet>) -> Result<(), HookError> {
        if cs.gap_before { /* queue overflowed earlier: re-query, don't trust deltas */ }
        for ch in &cs.changes {
            if let Change::DocumentPut { collection, id, .. } = ch {
                let doc = ctx.store.get(collection, id).await?;   // committed state
                // write derived data, or: ctx.notifier.emit(&ctx.request, MyEvent { .. }).await?;
            }
        }
        Ok(())
    }
}
```

- Register with `.on_commit(ItemHook)`. Runs after commit only, once per transaction, in `commit_seq`
  order; a rolled-back write fires nothing; a hook failure is logged and counted and never undoes the
  commit. No exactly-once delivery or replay. `Change` is `DocumentPut`, `DocumentDeleted`,
  `LinkAdded` or `LinkRemoved`; bodies come from the store.
- A hook may write with `ctx.store.transaction(&ctx.request, ..)`; that commit is not fed back to the
  same hook, and chains stop at `hooks.max_chain_depth`.
Register the subscribe and unsubscribe handlers just like other tools. Give each the same
subscriber registry and register a delivery callback for your event type:

```rust
builder
    .tool_with_rest(Subscribe(subs.clone()), Method::POST, "/subscriptions")
    .tool_with_rest(Unsubscribe(subs.clone()), Method::POST, "/subscriptions/remove")
    .on_notification(move |ctx, change: PartChanged| {
        let subs = subs.clone();
        async move { subs.deliver_change(&ctx, change).await }
    })
```

The callback receives the emitting request's context. In parts-catalog it sends one webhook
per matching subscriber with `ctx.webhooks().post(..)`. Your application owns the registry
and any replay or retry policy. Existing `SubscriptionHandlers` implementations can keep
using `.subscriptions(x)` or `.subscriptions_with_rest(x, ...)`.

### Claude Code HTTP lifecycle hooks (`POST /v1/hooks/{event}`)

Post-commit hooks (`.on_commit` / `CommitHook`) react to committed store writes inside
the server. **Claude Code HTTP lifecycle hooks** are separate synchronous endpoints (`SessionStart`,
`Stop`, `UserPromptSubmit`, `PreToolUse`, etc.) invoked by the client harness at `POST /v1/hooks/{event}`.

Register them with `.http_hook(event, handler)` (or `.http_hook_async(event, handler)` for async
hooks where `block` is omitted on the wire) and return `AppResult<Option<HttpHookResponse>>`:

```rust
AppBuilder::new(identity)
    .http_hook("SessionStart", |ctx, req| async move {
        // Read caller-supplied env vars from `req.env("KEY")` — NEVER `std::env::var`.
        let role = req.env("TASK_ROLE").unwrap_or("default");
        let msg = format!("Task list ready for {role} ({:?}).", ctx.session);
        Ok(Some(HttpHookResponse::context(&msg).with_show(msg)))
    })
    .http_hook("Stop", |_ctx, _req| async move {
        // Return Ok(None) or Ok(Some(HttpHookResponse::quiet())) for silent `{}`.
        Ok(Some(HttpHookResponse::block("1 pending task").with_show("1 pending task")))
    })
```

Read caller-supplied environment variables with `req.env("KEY")` (checks payload `env.<KEY>`, then
`X-Env-<kebab-key>`, then `X-<kebab-key>`). Never call `std::env::var` inside a hook handler: the
server runs in its own process and does not inherit the caller's environment.

`emcp` serializes `HttpHookResponse` via `to_wire_json(&event, async_mode)` directly as Claude
Code's wire JSON (R16) — **never** raw `{context, show, block}` keys and **never** wrapped in a
REST success envelope:

- silent (`Ok(None)` or `HttpHookResponse::quiet()`): `{}`
- `context`: `{"hookSpecificOutput": {"hookEventName": "<event>", "additionalContext": "..."}}`
- `show`: `{"systemMessage": "..."}`
- `block` (non-async only): `{"decision": "block", "reason": "..."}`

### MCP server-initiated SSE push (`GET /mcp`)

An MCP client with an initialized `Mcp-Session-Id` can open `GET /mcp` with
`Accept: text/event-stream` and `Mcp-Session-Id: <id>` to receive server-initiated JSON-RPC 2.0
notifications (`data: {"jsonrpc":"2.0","method":...,"params":...}\n\n`). Whenever an MCP request
(or `GET /mcp`) carries both `Mcp-Session-Id` and a logical caller session (`_meta["emcp/session"]`
or `X-EMCP-Session`), `emcp` binds them automatically; you can also call `ctx.bind_mcp_session` or
inspect `ctx.mcp_session_id()` and `ctx.mcp_sessions_for(logical)`.

Emit events through `ctx.subscribe_topic` + `ctx.emit_event` (below) so both topic SSE subscribers
and durable webhooks receive every event through one path.

- Each open `GET /mcp` stream uses a bounded channel (dropped on disconnect or `DELETE /mcp`).
- Notifications sent while a client has no open `GET /mcp` stream are dropped and never replayed
  on reconnect; closing and re-opening `GET /mcp` with the same `Mcp-Session-Id` cleanly resumes
  delivery for subsequent notifications.
- `DELETE /mcp` closes the stream and removes the session binding.

### Event fan-out and built-in webhooks (`subscribe_topic`, `emit_event`, durable webhooks)

For applications that need topic-keyed MCP SSE push and durable outbound webhooks without hand-wiring database tables, HMAC signing, or retry loops:

1. **Built-in durable webhooks (enabled by default in `AppBuilder::new()`)**: `AppBuilder::new()` automatically registers `register_webhook`, `list_webhooks`, and `delete_webhook` over both REST (`POST /v1/register_webhook`, `POST /v1/list_webhooks`, `POST /v1/delete_webhook`) and MCP — no extra builder call is needed. Opt out with `.without_webhooks()` if an application intentionally hides webhook management tools (`.with_webhooks()` remains as a backwards-compatible idempotent no-op). Subscriptions are persisted in the configured database (`emcp_webhooks`), support optional topic/event filters (`["*"]` or empty = all) and optional HMAC-SHA256 signing secrets (`writeOnly`, never echoed back in `list_webhooks`). Programmatic `ctx.register_webhook`, `ctx.list_webhooks`, and `ctx.delete_webhook` are always available even with `.without_webhooks()`.
2. **Topic-keyed MCP SSE subscriptions**: inside any handler, call `ctx.subscribe_topic("board:ops")?` (or `ctx.unsubscribe_topic("board:ops")?`) to subscribe the current session (`ctx.session_id()`, or `"*"` for all topics). Explicit session variants (`subscribe_session_to_topic`, `topic_subscribers`) are also available on `RequestContext`, `CustomHttpContext`, `StartContext`, and `Server`.
3. **One-call fan-out (`ctx.emit_event`)**: call `ctx.emit_event(topic, event_type, payload).await?` from any handler or `CommitHook` (`HookContext::emit_event`):
   - Pushes an MCP `notifications/message` JSON-RPC notification (`params: {level, logger, topic, event, data}`) to every active `GET /mcp` SSE stream subscribed to `topic` (or `"*"`), deduplicated per stream.
   - Dispatches non-blocking async HTTP `POST` deliveries to every matching durable webhook (with `X-EMCP-Event`, `X-EMCP-Topic`, `X-EMCP-Delivery-Id`, `X-EMCP-Signature: sha256=<hex>` when a secret is set, and bounded retry/backoff on 5xx or transport errors, never blocking the caller).

```rust
// Inside a handler subscribing the caller's MCP session to a topic:
ctx.subscribe_topic(&format!("board:{}", input.board))?;

// Inside a handler or CommitHook after a task/item is created:
let outcome = ctx
    .emit_event(&format!("board:{}", item.board), "item.created", json!({"id": item.id, "title": item.title}))
    .await?;
// outcome.mcp_delivered, outcome.webhooks_dispatched
```

## 7. Long-running handlers

- `const COMPLETION: Completion = Completion::LongRunning;` (the body of `call` is unchanged). REST
  returns `202 {ticket, status, poll_after_ms}` with `Location: /_emcp/tasks/{ticket}`; poll
  `GET /_emcp/tasks/{ticket}`, wait with `GET .../result?wait_ms=N`, cancel with `DELETE`.
- With the MCP Tasks extension, `tools/call` returns a typed task handle. In rmcp 3.6 use
  `call_tool_once` and match `CallToolResponse::Task(created)`. Pass `created.task.task_id`
  to `get_task(GetTaskParams::new(id))` or `cancel_task(CancelTaskParams::new(id))`. Poll at
  `pollIntervalMs` until the task is terminal. The terminal `tasks/get` includes the result.
  Clients deciding whether to offer task controls before a call can inspect
  `_meta["io.modelcontextprotocol/tasks"].taskSupport` on its `tools/list` entry.
- Without the Tasks extension, MCP waits up to `tasks.wait.max` (60 s by default). A completed
  call returns its usual output. A pending call carries `_meta["emcp/task"]` with a `result_uri`
  for MCP `resources/read` and a `result_path` for HTTP GET. Its structured content still carries
  `ticket`, `status`, and `poll_after_ms`. Poll either link at that interval using the original
  credentials and logical session. The MCP resource returns the REST task object as JSON text.
- A failed handler produces the same error envelope on either transport. For a native MCP task,
  `completed` means the tool produced a result. Check its `isError` before using the content.
  REST and the linked MCP resource expose a handler failure as `status: "failed"` with
  `result.error`. Cancellation has its own `cancelled` status.
- Implement `summarize(&self, out) -> Value`. Output above `tasks.spill.threshold_bytes` becomes
  `spill { path, bytes, sha256, media_type, summary }` with the full content in that file. On MCP the
  framework marks its spill with `_meta["emcp/spilled"] = true` and supplies local and remote resource links. An inline
  application object may have its own `spill` field. REST places inline data in `result.output`
  and a framework spill in `result.spill`.
- To download the spilled JSON over MCP, read the `task-result-chunk` resource link with
  `resources/read`. A client polling the deferred MCP result resource can use its terminal
  `chunk_uri` instead. The first URI is `emcp-task://chunk/{ticket}/0`.
  Parse `contents[0].text` as JSON. Each response has a byte `offset`, `total_bytes`,
  standard Base64 `data` (up to 65,536 decoded bytes), and `next_uri`. Decode the bytes,
  append them in order, and follow `next_uri` until it is null. Decode UTF-8 after joining the
  bytes since a chunk boundary can fall inside a character. The spill descriptor's `sha256`
  covers those complete bytes. Reuse the original subject and logical session on every read.
- **Explicit spill files for async export tasks:**
  - Read the configured spill directory with `ctx.spill_dir()` (comes from `tasks.spill.dir`).
  - Write export artifacts atomically with `ctx.write_spill_file("export-1.json", &bytes)?` —
    creates `spill_dir()` if needed, writes to a unique temp file, syncs, atomically renames into
    place, rejects path traversal (`..` / `/`), and returns `AppError` if the directory is
    unwritable.
- The shared store keeps ticket status and results across server restarts until expiry. Read them with the same subject and session. Cancel running work on the process executing it.

## 8. Skills

Use `AppBuilder::instructions` to tell an MCP client where to start. For example,
`.instructions("Call list_notes first, then pass a note ID to read_note.")` sends that
text in `InitializeResult.instructions` during the MCP handshake. The method accepts
a string literal or an owned `String`. If you omit the call, the JSON field is absent.

For longer workflows, register `.skill(Skill { name, summary, body })` with a kebab-case
name and a Markdown body. Clients can discover each skill as an MCP resource and read
it at `skill://<name>/SKILL.md`.
For opt-in discovery and multi-file directories, see [Skills over MCP](skills.md).

## 9. Configuration and lifecycle

- Declare `#[derive(Deserialize, JsonSchema)] #[serde(deny_unknown_fields)] struct AppConfig {..}`
  with serde defaults, register it with `.config_schema::<AppConfig>()`, read it with
  `ctx.app_config::<AppConfig>()`. Mark secrets `#[schemars(extend("writeOnly" = true))]` (masked).
- It lives under `app:` in YAML. Precedence: env `<PREFIX>__APP__KEY` over the file over defaults.
  File: `--config <path>`, else `<PREFIX>__CONFIG`, else `./<config_file>`. Unknown keys and bad
  values fail start (exit 2, all violations listed). No hot reload. `<binary> --print-effective-config`
  prints supplied application keys with secrets masked. For a configuration that also derives
  `Serialize`, register `.config_schema_with_effective_values::<AppConfig>()` to display resolved
  values, including serde defaults. The display uses declared input properties and masks
  `writeOnly` values. See the [parts catalog registration](../examples/parts-catalog/src/lib.rs).
- Own resources go in `AppLifecycle { start(&StartContext), shutdown(&StartContext) }`, registered
  with `.lifecycle(..)`. In a startup callback, use `ctx.transaction(|tx| ...).await?` to write documents.
  A successful transaction dispatches the normal commit hooks with the configured local identity.
  A closure error rolls back its writes and propagates to the callback. For a composed handler call, use
  `ctx.context().call::<H>(input).await?`.

## 10. Telemetry

- Logs are JSON on stderr (with `ready`, `stopped`, periodic `emcp.metrics`, and per-request
  completion lines carrying `trace_id`, `request_id`, and `correlation_id`); spans and metrics go
  over OTLP/HTTP when `telemetry.otlp.endpoint` is set. A supplied `traceparent` becomes the parent;
  none is made up.
- Request completion logs and spans carry `outcome`. A successful call records `ok`. A caller
  mistake or business-rule refusal records `refused` at INFO, with its application error code
  when available. An unavailable dependency or internal failure records `failed` at WARN and
  sets the OpenTelemetry span status to ERROR. Handler spans use the same outcomes.
- For endpoint health, alert on `outcome="failed"` or on the rate of `emcp.request.errors`.
  Track caller mistakes separately with `emcp.request.refusals`. Both counters group framework
  error responses by application code and appear in OTLP metrics and periodic metric snapshots.
  The same rule applies on REST and MCP, including when MCP delivers a tool error over HTTP 200.
- The integer `response_bytes` on an MCP `emcp.handler` span measures the UTF-8 length of the
  compact JSON handler result or application error envelope, before MCP adds its protocol framing.
  On a REST `emcp.request` span it measures the HTTP response body. Streaming custom routes count
  data frames as the body is consumed. HEAD and bodyless HTTP responses record zero.
- Your `emcp::tracing` spans and events nest under `emcp.request` and `emcp.handler`. Add field names
  with `.telemetry_fields(&["item_kind"])`. The process-wide subscriber uses the first application's
  declaration. Application message text is retained; keep sensitive data out of messages. Application
  fields outside the declaration are omitted from logs and exported spans. Framework fields remain
  available for request correlation. `emcp.telemetry.dropped` counts spans rejected when the export
  queue is full. Metrics: `ctx.metrics().counter("app.items_put").add(1, &[])`
  (names start `app.`). Framework gauges automatically export both steady-state
  `emcp.process.rss_bytes` and high-water-mark `emcp.process.rss_peak_bytes` over OTLP and in
  `emcp.metrics` snapshots. `GET /_emcp/health` returns `{"status": "ready"}`.

## 11. Memory

No garbage collector: every allocation has an owner and a release point. Request data dies with the
handler. Long-lived state (subscriber lists, caches, client pools) has one owner (your lifecycle or a
struct it holds), a bound and an eviction rule, and is freed in `shutdown` or when its owner (a
session, a subscription) ends. Page big reads; return big results through a spill. Size the framework
bounds (`storage.cache.max_bytes`, `hooks.queue.capacity`, `tasks.max_active`, `webhooks.max_in_flight`,
`telemetry.queue.max_spans`) and prove it with the workload in TESTER.md.

## App-owned SQL

Register numbered migrations during app construction and open the logical database during lifecycle startup. The parts-catalog example uses this flow for its startup counter. Handlers obtain the shared handle with `ctx.db(name)`. For parameter binding, transaction retries and backend selection, see the [database guide](database.md).

## 12. API discovery

Every application exposes the `api_spec` MCP tool by default. Call it without arguments for a compact index of registered REST operations. Pass `operation_id` to get that operation's input and output JSON Schemas, or pass `include_openapi: true` to include the complete OpenAPI 3.1 document. The same document is available at `GET /openapi.json`, `GET /api/v1/openapi`, and as the `emcp://openapi` MCP resource.

The document is generated from registered handler routes, schemas, success statuses, and authentication requirements. GET and DELETE inputs appear as query or path parameters; other inputs are JSON request bodies. Apps can turn the built-in discovery surface off with `.api_discovery(false)`.
