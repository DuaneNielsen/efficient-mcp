# Efficient MCP

Efficient MCP is a Rust framework for exposing typed handlers as both MCP tools and REST endpoints on a single HTTP listener. It includes schema discovery, SQLite and PostgreSQL storage, authentication, and a test kit. The parts catalog example is a runnable server.

## Build and run

From the repository root, use Rust 1.90 or newer and Cargo:

```sh
cd framework-v2
cargo build --workspace --locked
cargo run --locked -p parts-catalog -- --help
cargo run --locked -p parts-catalog -- --config examples/parts-catalog/parts-catalog.sample.yaml
```

The sample configuration uses SQLite. Stop the server with Ctrl-C. To use the framework in another Cargo project, add this Git dependency:

```toml
[dependencies]
emcp = { git = "https://github.com/DuaneNielsen/efficient-mcp", branch = "main" }
```

## Test

From `framework-v2/`, run the full suite on Linux with Cargo Nextest and Podman installed. The CI profile starts a temporary PostgreSQL 17 container and runs the SQLite cases alongside it.

```sh
cargo nextest run --workspace --profile ci --locked
```

See the [developer guide](framework-v2/guides/DEVELOPER.md), [database guide](framework-v2/guides/database.md), [authentication guide](framework-v2/guides/auth.md), and [testing guide](framework-v2/guides/TESTER.md). Distributed under the [MIT license](LICENSE).
