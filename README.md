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

Start with the [developer guide](guides/DEVELOPER.md) for a minimal application. The [framework reference](guides/framework.md) covers the handler registry, typed composition, sessions, and background tasks.

| To work with | Read |
| --- | --- |
| SQLite and PostgreSQL, migrations, and transactions | [Application databases](guides/database.md) |
| Authentication, permissions, and API tokens | [Authentication](guides/auth.md) |
| REST and MCP integration tests | [Testing guide](guides/TESTER.md) |
| Running two instances during a rollout | [Blue-green deployment](guides/blue-green.md) |

## Build and test

```sh
cargo build --workspace --locked
cargo nextest run --workspace --profile ci --locked
```

The full test suite uses Cargo Nextest and Podman on Linux. It starts a temporary PostgreSQL 17 container for the PostgreSQL cases.

## License

[MIT](LICENSE)
