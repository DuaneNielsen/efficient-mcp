# Framework reference

## What the framework gives an application

See the [area-by-area developer and test guides](../README.md#what-the-framework-gives-an-application).

## Notes on the API

Things that are easy to get wrong, found while building against the pinned libraries:

1. **`SubscriptionHandlers` has two extra required methods**, `subscribe_handler(&self) ->
   Self::Subscribe` and `unsubscribe_handler(&self) -> Self::Unsubscribe`. The framework
   has no other way to obtain the handler instances, so it asks for them.
2. **`StartContext::context()`** returns a `Direct` `RequestContext`. `Store::transaction` needs a
   context, and lifecycle code had no way to get one.
3. **MCP Tasks follow rmcp 3.6.0 (SEP-2663):** there is no `tasks/result`. A long-running
   `tools/call` returns `{resultType: "task", taskId, status, pollIntervalMs, ttlMs}`; `tasks/get`
   returns the status and, once terminal, a `result` holding the CallToolResult. `tasks/cancel`
   cancels. A tool is marked long-running in its `_meta`
   (`"io.modelcontextprotocol/tasks": {"taskSupport": "required"}`, `"emcp/long_running": true`)
   because rmcp 3.6.0's `Tool` has no `execution.taskSupport` field.
4. **A client that does not declare the MCP tasks extension** (most agent clients today) gets the
   long-running result inline: the server waits up to `tasks.wait.max` (60 s). If the work is
   still running then, the call returns `{ticket, status, poll_after_ms}` and the REST task routes
   take over.
5. **Handler errors inside a task** report MCP task status `completed` with an `isError`
   CallToolResult (MCP's rule), while REST reports `status: "failed"` with the error envelope.
6. **Non-object outputs** are wrapped as `{"value": ...}` in MCP `structuredContent`, and the tool
   gets no `outputSchema`. Use object outputs.
7. **`Tx::put(.., expected_rev)`:** `Some(0)` means "must not exist yet".
8. **`ctx.call::<H>` on an unregistered handler type** is an `INTERNAL` error at runtime, not a
   `BuildError`: Rust cannot see the call sites at `build()`.
9. **`BuildError` has two extra variants**: `SpillFieldConflict(handler)` (a long-running output with a top-level `spill` field) and `InvalidName(..)` (collection, field and document-type
   names must be `[A-Za-z0-9_.-]`).
10. **Test kit signatures:** `TestServer::start(app, TestConfig)` creates its own `TestDb`;
    `TestServer::start_with_db(app, Arc<TestDb>, cfg)` reuses one across restarts;
    `try_start_with_db` returns the `StartupError {phase, reason, exit_code, config_errors}`.
    `FaultInjector::replace::<H>(&server, closure)` and
    `FaultInjector::break_store(Some(&server), StoreFault::..)` return a `FaultHandle` that undoes
    the fault on drop. `McpClient` is a JSON-RPC client over streamable HTTP, not rmcp's client.
    The memory workload is a library function, `workload::run(..)`, not an
    `emcp-memory-workload` binary.

## Not implemented (honest gaps)

- `telemetry_fields` names are validated at `build()`, but application span and event fields are
  not filtered against the allow-list. The framework itself records no bodies, payloads or secrets.
- `emcp.telemetry.dropped` stays 0: the OpenTelemetry batch processor drops spans from its bounded
  queue (`telemetry.queue.max_spans`) without reporting a count.
- `--print-effective-config` shows the `app` keys that were set, not `C`'s serde defaults.
- Query filters do not check a value's JSON type against the field's declared type.
- `TestServer` runs in-process only; there is no spawned-binary launch mode. The example's tests
  drive the real binary with `std::process::Command` (`CARGO_BIN_EXE_parts-catalog`).
- There is no `emcp-testkit negative-control` CLI. Negative controls are ordinary tests that use
  `FaultInjector` (see `examples/parts-catalog/tests/telemetry_memory_faults.rs`).
- SDK distribution, packaging, qualification and tool bundling are out of scope for this build.
