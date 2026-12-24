# Tester guide: testing an emcp application with emcp-testkit

How to test an application built on `emcp` (see DEVELOPER.md): in-process servers, REST and MCP
clients, owned databases, fault injection, telemetry capture and a memory workload. The worked
example is `examples/parts-catalog/tests/`; each section names the file that shows the pattern.
Snippets use a neutral `item` document in an `items` collection.

## 1. Running tests

Run from the repository root.

```bash
cargo nextest run --workspace --profile ci
```

The CI setup starts a PostgreSQL 17 container with Podman. Shared cases run once on SQLite and once on PostgreSQL, each with its own test database. PostgreSQL setup or connectivity errors fail the run. Reuse the same TestDb for two colours in a test. Register a shared async test body with `emcp_testkit::backend_cases!(case_name)`. Nextest lists `case_name::sqlite` and `case_name::postgres`. For an example that writes a row, restarts the server and checks the result, see the [app database tests](../emcp-tests/tests/app_database.rs).

nextest runs each test in its own process. The kit relies on that: the telemetry subscriber
(`TestTelemetry::install`) and the store-open fault are process-wide. Plain `cargo test` shares one
process per file and fails those tests spuriously, so the kit refuses to start a server under it. Install with `cargo install cargo-nextest --locked`.

Tests call `my_app::build_app()` (src/lib.rs). Dev-dependencies: `emcp-testkit` (path), `tokio`
(`macros`, `rt-multi-thread`), `serde_json`. Report counts plainly: passed, failed, skipped, with a
reason for every skip.

## 2. Servers and databases

```rust
use emcp_testkit::*;
use serde_json::json;

#[tokio::test]
async fn put_then_get() {
    let s = TestServer::start(my_app::build_app(), TestConfig::default()).await;
    let (st, v) = s.rest().post("/items", &json!({"id":"a","title":"t","status":"open"}), None).await;
    assert_eq!((st, v["rev"].as_u64()), (200, Some(1)), "{v}");
}
```

- `TestServer::start(app, cfg)` creates a `TestDb` (a fresh temp directory with a `.emcp-test-owned`
  marker), binds `127.0.0.1:0`, puts `storage.path` and the spill dir under that directory, waits for
  `/_emcp/health` to be `ready`, and returns. Dropping the last owner of the `TestDb` deletes only
  that directory.
- `TestConfig::default().yaml("app:\n  key: 1\ntasks:\n  max_active: 1\n").env("MY_APP__X", "y")`
  overlays config (same schema as the real file, including `app:`).
- Restart on the same data: `s.restart().await` (graceful stop, same `TestDb`, new port), or
  `TestServer::start_with_db(app, s.db(), cfg)` to start a second server on the same data.
- To test startup errors on fresh data, call `TestServer::try_start(app, cfg).await`. To test
  existing data, use `TestServer::try_start_with_db(app, db, cfg).await`. Both return the
  framework's `StartupError`, including phase, reason, exit code and configuration errors.
  See the [parts-catalog startup tests](../examples/parts-catalog/tests/skills_config_lifecycle.rs).
- Direct access for set-up and assertions: `s.store()`, `s.context()` (a `Direct` context),
  `s.metrics()` (`emcp.*` counters), `s.wait_hooks_idle(timeout).await`.
- To exercise the compiled CLI, launch it with `BinaryTestServer::start`. Use a test-owned directory,
  JSON info logs, and a loopback bind with port zero. The test kit reads the bound address from
  the ready event. Its REST and MCP clients use the same interfaces as the in-process server.
  On Unix, `stop` sends SIGTERM and waits for the shutdown hooks. Dropping the handle cleans up the child.

  ```rust
  let dir = TestDb::new("catalog-cli");
  let server = BinaryTestServer::start(
      std::process::Command::new(env!("CARGO_BIN_EXE_parts-catalog"))
          .current_dir(dir.root())
          .env("PARTS_CATALOG__SERVER__REST__BIND", "127.0.0.1:0"),
      std::time::Duration::from_secs(20),
  )?;
  let (status, _) = server.rest().get("/_emcp/health", None).await;
  assert_eq!(status, 200);
  server.stop(std::time::Duration::from_secs(20))?;
  ```
- Put `server()`, `server_with(yaml)` and create helpers in `tests/common/mod.rs`
  (see the example's).

## 3. Clients

- `s.rest()` gives `get(path, session)`, `post(path, &body, session)`, `delete(path, session)`,
  `call(method, path, Option<&body>, &[(header, value)])`, `post_raw(path, bytes, headers)` and
  `task_result(ticket, session, timeout)`. Each returns `(status, json)`. GET and DELETE inputs go in
  the query string: `get("/items?id=a", None)`.
- `s.mcp(Some("session")).await` is an initialized JSON-RPC client over streamable HTTP that
  declares the MCP tasks extension. Variants: `mcp_without_tasks(session)`,
  `mcp_with_headers(&[("X-EMCP-Session", "s")])`. Methods: `list_tools()`,
  `call(tool, args, CallMeta { session, request_id, correlation_id, traceparent, .. })` (returns the
  `CallToolResult`; a protocol fault comes back as `{"jsonrpc_error": ..}`), `task_get`,
  `task_result` (polls to terminal), `task_cancel`, `list_resources()`, `read_resource(uri)`,
  `rpc(method, params)`.

## 4. Expected results come from the specification

Derive each expected value from the requirement or specification for the handler, not by running the
code and pasting what it printed. Write expected outputs before the implementation exists where you
can (fixture files, or constants in the test). Assert values, not just shape:

- `assert_output_schema::<H>(&json)` checks the shape of an output.
- `assert_envelope(&json, "NOT_FOUND")` checks an error envelope (`code`, `message`, `kind`,
  `details`, `request_id`, `trace_id`) and returns it.
- Then compare the actual fields to the expected ones. A schema-valid but wrong answer must fail.
- `fixtures::load_documents(&server, dir)` loads `*.json` fixtures
  (`{collection, id, doc_type, body}`, one object or an array) and returns `(file, id, result)` per
  document, so invalid fixtures (schema-breaking, dangling link, slash-containing id) can be asserted.

## 5. One case, three ways

For each handler run the same case directly, over REST and over MCP, and compare the outcome.

- **Direct:** `s.context()` with `ctx.call::<H>(input)`, or a composing handler.
- **REST:** `s.rest().post("/items", &body, Some("sess"))`.
- **MCP:** `s.mcp(Some("sess")).await.call("put_item", body, CallMeta::default())`; read
  `r["structuredContent"]`, and `r["isError"] == true` for an error (same envelope).
- The same handler gives equal REST body and MCP `structuredContent` (`protocols.rs`).
- Discovery: `list_tools()` and `GET /_emcp/handlers` publish the declared schemas; `Internal` and
  REST-only handlers are not tools; MCP-only handlers have no route (404 `NOT_FOUND`).
- Errors: invalid input 422 `INVALID_INPUT`; missing 404; conflict 409; schema violation 422
  `SCHEMA_VIOLATION` with `details.violations`; domain error 400 (or what you set); internal 500
  with no cause in the body; unavailable 503. An unknown tool is JSON-RPC error `-32602`; a body over
  `server.max_body_bytes` is 413 `PAYLOAD_TOO_LARGE`.
- Context: pass `x-request-id`, `x-correlation-id`, `traceparent`, `x-emcp-session` as REST headers
  (`call(method, path, body, headers)`) or `CallMeta` fields over MCP, and check they reach nested
  handlers and logs. With none supplied the request id is generated and no trace is invented.

## 6. Store behaviour

Read state before, attempt, read state after:

- Query each indexed field, page with `next` cursors; a query on an undeclared field is
  `INVALID_INPUT`.
- A schema violation, a missing link target and (for acyclic links) a cycle each reject with their
  code (`SCHEMA_VIOLATION`, `LINK_TARGET_MISSING`, `LINK_CYCLE`), leave prior state unchanged, and
  the corrected edit then succeeds. A multi-write transaction that fails on its last write leaves
  none of its writes. Deleting a linked document is `CONFLICT`.
- Slash-containing ids (`a/b/c`) round-trip through input, links, results and error details.
- `store.query(..)`, `store.links(..)` and `store.commit_seq()` on `s.store()` give direct reads.

## 7. Sessions and restart

- Session A writes session data; session B reads the same documents but not A's session data.
- `s.restart().await`, reconnect with the same session string, read documents and session data back.
- A `SessionUse::Required` handler without a session returns `SESSION_REQUIRED`.
- Task tickets do not survive restart; subscriber state you keep in memory does not either.

## 8. Hooks, subscriptions, webhooks

- Commit an edit, call `s.wait_hooks_idle(Duration::from_secs(5)).await`, then assert on what the hook
  did (documents it wrote, events it emitted; `hooks_webhooks.rs`). A rejected write fires no hook.
  A hook's own derived commit is not fed back to it.
- A failing hook (`Err` or panic) leaves the write committed and raises `s.metrics()["emcp.hooks.failed"]`. Overflow sets `gap_before` and counts
  `emcp.hooks.dropped` (shrink `hooks.queue.capacity` in the test config to provoke it).
- Webhook receiver: start a small axum server on `127.0.0.1:0` that records headers and bodies and
  answers a status you choose (`receiver(200)` in `hooks_webhooks.rs`; add `axum` to your
  dev-dependencies). Subscribe over REST and MCP, commit, and check the POST arrives with
  `traceparent`, `X-Request-Id`, `X-Correlation-Id` equal to the committing request's. Answer 500 or
  hang: committed state stays, `deliver` sees `UNAVAILABLE`, nothing is retried.
- After unsubscribe nothing is delivered; resubscribe works without a restart.

## 9. Long-running handlers and skills

- REST: `post` gives `202` with `ticket` and `status: "working"`;
  `s.rest().task_result(&ticket, session, timeout)` waits and returns `(200, {status: "completed",
  result: {output: ..}})`. `GET /_emcp/tasks/{t}` is the status, `DELETE` cancels, another session's
  ticket is 404, beyond `tasks.max_active` is 503 (`tasks.rs`).
- With the MCP Tasks extension, pass the `taskId` returned by `call` to `m.task_result(id)`
  or `m.task_cancel(id)`. On completion inspect `result.isError` and the tool output.
  With `mcp_without_tasks`, fast work returns inline. For a pending ticket, pass
  `_meta["emcp/task"].result_uri` to `m.read_resource(uri)` and decode `result.contents[0].text`.
  Validate structured output against its advertised tool definition with
  `assert_mcp_output_schema(tool, result)`.
- Large output: set `tasks.spill.threshold_bytes` low; the result carries `spill { path, bytes,
  sha256, media_type, summary }`; read the file, compare its length and SHA-256, and check the summary
  equals what `summarize` returns. Lower `tasks.retention` to check the file is freed with its ticket.
- A failing task shows its error envelope through the ticket (MCP reports a task `completed` with an
  `isError` result; REST reports `failed`).
- Skills: `list_resources()` includes `skill://<name>/SKILL.md` with its summary;
  `read_resource(uri)` returns the body; unknown skill is error `-32002`.

## 10. Faults and negative controls

A test that cannot fail proves nothing. For each claimed check, show it fails when the behaviour is
broken and passes when restored. Faults need `emcp-testkit` (it turns on `emcp`'s `fault-injection`).

```rust
use emcp::StoreFault;
{
    let _f = FaultInjector::replace::<GetItem>(&s, |_ctx, i| Ok(wrong_document_for(i.id)));
    assert_output_schema::<GetItem>(&body);       // shape alone still passes
    assert!(behavioural_check(&s).await.is_err()); // the real check must fail
}                                                 // _f dropped: restored
behavioural_check(&s).await.unwrap();
```

- `FaultInjector::replace::<H>(&server, |ctx, input| ..)` replaces `H` over REST, MCP, tasks and
  `ctx.call` until the `FaultHandle` drops. Return an `Err(AppError::unavailable(..))` to test callers.
- `FaultInjector::break_store(Some(&server), StoreFault::Write | Read | Commit | Busy)` makes store
  operations return `UNAVAILABLE` (503) with the transaction rolled back; prior state unchanged.
  `break_store(None, StoreFault::Open)` makes startup fail with exit 3 while its handle is alive.
- Config: an invalid value, an unknown key or a bad env override each fail start with exit 2 and the
  key named. Use `TestServer::try_start`, or run the binary and check `--print-effective-config` masks
  secrets (`skills_config_lifecycle.rs`).
Run the example's negative control from the repository root. It substitutes a schema-valid but
incorrect result and checks that the behavior assertion detects it.

```sh
cargo nextest run --profile ci -p parts-catalog --test telemetry_memory_faults -E 'test(negative_control)'
```

## 11. Telemetry

```rust
let tel = TestTelemetry::install().expect("first subscriber in this process"); // before the server
let s = TestServer::start(build_app(), TestConfig::default()).await;
// ... one request with a traceparent ...
let spans = tel.spans();   // (name, attributes, trace_id, parent_span_id)
```

- Check one trace across protocol, handler, store and hook: `emcp.request` -> `emcp.handler` ->
  `emcp.store.tx` -> `emcp.hook`, sharing the supplied trace id, the caller's span as the remote parent,
  request and correlation ids as attributes. Composition via `ctx.call` adds `emcp.handler` child
  spans and no extra request.
- `tel.logs()` (JSON lines) and `tel.log_text()`: assert request ids appear and that fixture secrets
  and payload values do not.
- Exporter failure: point `telemetry.otlp.endpoint` at a dead port; calls must keep their latency.
  (`emcp.telemetry.dropped` does not count dropped spans today.)

## 12. Memory workload

```rust
let report = workload::run(&s, "my-app-mixed", 8, Duration::from_secs(4), |client, session, i| async move {
    let (st, _) = client.get("/items?id=a", Some(&session)).await;
    assert_eq!(st, 200);
}).await;
let path = workload::write_report(&report);   // <target>/emcp-test-reports/my-app-mixed.json
```

`workload::run` drives N concurrent sessions for a duration, sampling RSS every 100 ms. The report has
steady and peak RSS, samples, cache bytes, queue depths and drops. An assertion failure in any
session fails the calling test. Include create/release cycles in
the op (create, subscribe, unsubscribe, delete) and assert your own thresholds: no growth between the
first and second half, bounded queues (drops are counted, not grown), and that memory returns after
sessions and subscriptions end. The framework sets no numeric limit; keep the report with the run.

## 13. Evidence from a run

Keep per run: the exact command, the commit tested, passed/failed/skipped counts (a reason for every
skip), per-test timing and workload reports. A nextest profile with JUnit output
(`.config/nextest.toml`: `[profile.ci.junit] path = "junit.xml"`, run with `--profile ci`) gives counts
and timings to recompute the summary from.

## 14. API discovery

Check that `/openapi.json` and `/api/v1/openapi` return the same OpenAPI 3.1 document, and that each registered REST handler appears with its method, path, schemas, success response and auth requirement. Over MCP, verify `api_spec` returns the compact operation index, one operation's schemas when selected, and the full document when requested. Verify `emcp://openapi` is listed and readable. With `.api_discovery(false)`, the built-in tool, resource and REST document routes are absent.
