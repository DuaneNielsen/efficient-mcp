# Efficient MCP

Build a Rust service that people can call over HTTP and agents can use through the Model Context Protocol (MCP). Define each handler once. Efficient MCP exposes its input and output schemas, runs it on either transport, and gives it access to the same SQLite or PostgreSQL store.

In the parts catalog example, a single registration exposes the `list_parts` MCP tool and the `GET /parts` REST endpoint:

```rust
.tool_with_rest(ListParts, Method::GET, "/parts")
```

## Try the parts catalog

With Rust 1.90 or newer, run this from the repository root:

```sh
cargo run --locked -p parts-catalog -- --config examples/parts-catalog/parts-catalog.sample.yaml
```

The example starts on loopback with a local SQLite database. In a second terminal, list the parts:

```sh
curl 'http://127.0.0.1:8080/parts?limit=5'
```

To make the same call from an MCP client, connect it to `http://127.0.0.1:8080/mcp` using Streamable HTTP and call `list_parts` with `{"limit": 5}`. [Browse the example handlers](examples/parts-catalog/src/lib.rs).

## Build your own service

Add the framework to your application's Cargo manifest:

```toml
[dependencies]
emcp = { git = "https://github.com/DuaneNielsen/efficient-mcp", branch = "main" }
```

Start with [a minimal application](guides/DEVELOPER.md#2-a-minimal-application), then use the guides below as you add features.

## What the framework gives an application

| Area | Entry points | Test guide |
| --- | --- | --- |
| [handlers over REST and MCP](guides/DEVELOPER.md#3-handlers) | `Handler`, `AppBuilder::{tool, tool_with_rest, handler, mcp_only, rest_only, internal}` | [One case, three ways](guides/TESTER.md#5-one-case-three-ways) |
| [API discovery](guides/DEVELOPER.md#12-api-discovery) | default `api_spec` MCP tool, `emcp://openapi` resource, `/openapi.json` OpenAPI 3.1 document | [API discovery](guides/TESTER.md#14-api-discovery) |
| [plugin marketplace](guides/marketplace.md) | `AppBuilder::marketplace`, `Marketplace::from_directory` | [Try the server](guides/marketplace.md#try-the-server) |
| [composition](guides/DEVELOPER.md#3-handlers) | `ctx.call::<H>(input)` (in memory, no HTTP, no JSON) | [One case, three ways](guides/TESTER.md#5-one-case-three-ways) |
| [context](guides/DEVELOPER.md#4-request-context-and-sessions) | `RequestContext {session, request_id, correlation_id, trace, metadata, protocol}` | [One case, three ways](guides/TESTER.md#5-one-case-three-ways) |
| [errors](guides/DEVELOPER.md#3-handlers) | `AppError::{not_found, invalid_input, conflict, unavailable, domain, internal}`, `ErrorCode::new` | [One case, three ways](guides/TESTER.md#5-one-case-three-ways) |
| [store](guides/DEVELOPER.md#5-document-store) | `ctx.store().get/query/links/transaction`, `Tx::{put, delete, link, unlink, get, query, session_put}` | [Store behaviour](guides/TESTER.md#6-store-behaviour) |
| [sessions](guides/DEVELOPER.md#4-request-context-and-sessions) | `ctx.sessions().get/put/delete/keys`, `ctx.require_session()` | [Sessions and restart](guides/TESTER.md#7-sessions-and-restart) |
| [commit hooks](guides/DEVELOPER.md#6-commit-hooks-subscriptions-webhooks) | `CommitHook`, `ChangeSet`, `Change`, `HookContext`, `AppBuilder::on_commit` | [Hooks, subscriptions, webhooks](guides/TESTER.md#8-hooks-subscriptions-webhooks) |
| [subscriptions](guides/DEVELOPER.md#6-commit-hooks-subscriptions-webhooks) | `SubscriptionHandlers`, `ctx.notifier().emit(ctx, event)` | [Hooks, subscriptions, webhooks](guides/TESTER.md#8-hooks-subscriptions-webhooks) |
| [webhooks](guides/DEVELOPER.md#6-commit-hooks-subscriptions-webhooks) | `ctx.webhooks().post(ctx, &WebhookTarget::new(url), &body)` | [Hooks, subscriptions, webhooks](guides/TESTER.md#8-hooks-subscriptions-webhooks) |
| [long-running](guides/DEVELOPER.md#7-long-running-handlers) | `Completion::LongRunning`, `Handler::summarize`; `/_emcp/tasks/...`; MCP Tasks | [Long-running handlers and skills](guides/TESTER.md#9-long-running-handlers-and-skills) |
| [skills](guides/DEVELOPER.md#8-skills) | [Optional SEP-2640](guides/skills.md) and `Skill`, served at `skill://<name>/SKILL.md` | [Long-running handlers and skills](guides/TESTER.md#9-long-running-handlers-and-skills) |
| [config](guides/DEVELOPER.md#9-configuration-and-lifecycle) | YAML + `<P>__SECTION__KEY` env; `config_schema::<C>()`, `ctx.app_config::<C>()` | [Servers and databases](guides/TESTER.md#2-servers-and-databases) |
| [telemetry](guides/DEVELOPER.md#10-telemetry) | `emcp::tracing` spans and events; `ctx.metrics().counter("app.x")` | [Telemetry](guides/TESTER.md#11-telemetry) |
| [lifecycle](guides/DEVELOPER.md#9-configuration-and-lifecycle) | `AppLifecycle::{start, shutdown}`, `StartContext` | [Servers and databases](guides/TESTER.md#2-servers-and-databases) |

For deployment, see [application databases](guides/database.md), [authentication](guides/auth.md), [external gateways](guides/gateway.md), and [blue-green deployment](guides/blue-green.md). The [framework reference](guides/framework.md) covers API behavior and known limitations.

## Build and test

```sh
cargo build --workspace --locked
cargo nextest run --workspace --profile ci --locked
cargo test --doc --workspace --locked
```

The full test suite uses Cargo Nextest and Podman on Linux. It starts a temporary PostgreSQL 17 container for the PostgreSQL cases.

### Contributing from a fork

Run the commands above on your own system before opening a pull request. Include the tested commit, commands, and results in the pull request description. Describe any failures or checks you could not run. Remove credentials and private data from logs before sharing them.

Maintainers review the change and the submitted results first. Fork workflows do not run automatically. To run the required project checks after review, a maintainer can bring the reviewed changes onto a project branch.

## License

[MIT](LICENSE)
