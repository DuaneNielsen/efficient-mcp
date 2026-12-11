# Application databases

The document Store and every app database use the configured storage backend. SQLite is the default. PostgreSQL colours use the same database URL, so they can run on different hosts with private data directories. Give the database role permission to create schemas and tables. Supply the URL through the application's environment, for example `PARTS_CATALOG__STORAGE__URL`. The effective config masks this field.

```yaml
storage:
  backend: postgres
```

## Open a database and run a transaction

Register numbered migrations with `AppBuilder::database_migrations`. Open the logical database in lifecycle startup before serving requests. SQLite resolves the file relative to the data directory. PostgreSQL uses the logical name to select an app-owned schema distinct from the framework tables. Keep that name stable across deployments.

```rust
fn initialize(tx: &mut emcp::db::MigrationTx<'_>) -> emcp::db::DbResult<()> {
    tx.execute("CREATE TABLE stock(sku TEXT PRIMARY KEY, quantity INTEGER NOT NULL)", &[])?;
    Ok(())
}

// During app construction
let builder = builder.database_migrations("inventory", &[
    emcp::db::Migration::new(1, "create_stock", initialize),
]);

// Within async lifecycle startup
let startup = ctx.clone();
tokio::task::spawn_blocking(move || startup.open_db("inventory", "inventory.sqlite3"))
    .await.map_err(emcp::AppError::internal)??;
```

Handlers retrieve the cloneable handle with `ctx.db("inventory")`. Run synchronous database work in a blocking handler or `spawn_blocking`. A transaction keeps one connection for the entire closure.

```rust
let remaining = db.transaction(|tx| {
    tx.execute("UPDATE stock SET quantity = quantity - ? WHERE sku = ?", &[1.into(), sku.into()])?;
    tx.query_one("SELECT quantity FROM stock WHERE sku = ?", &[sku.into()])?.get::<i64>("quantity")
})?;
```

`query` returns owned rows. `query_one` requires exactly one result. `query_optional` also permits zero rows. `execute` returns the affected row count. Read columns by name or zero-based position. Use `Option<T>` for nullable results. Bind one value per bare question mark, repeating a value for each occurrence. Quoted text and comments retain literal question marks.

SQLite begins write transactions with IMMEDIATE. PostgreSQL uses SERIALIZABLE. The whole closure can run again when a known transaction abort or lock conflict occurs, up to eight retries within the busy-timeout budget. Keep network calls, event publication and other external effects outside the closure. A terminal unique-key collision returns `DbError::UniqueViolation`, exhausted contention returns `Retryable`, and other failures return `Other`. A disconnected commit can have an unknown outcome. Resolve it by checking application state. `transaction_with` preserves domain errors whose source chain includes the underlying `DbError`. `emcp-ids` uses this interface so ID allocation, collision checks and the insert commit together.

## Portable SQL

| SQL type | Rust value | Storage |
| --- | --- | --- |
| INTEGER | Integer(i64) | Signed 64-bit, BIGINT on PostgreSQL |
| REAL | Real(f64) | Finite double precision |
| TEXT | Text(String) | UTF-8 |
| BLOB | Blob(Vec<u8>) | Bytes, BYTEA on PostgreSQL |
| BOOLEAN | Bool(bool) | Native PostgreSQL boolean, SQLite 0 or 1 |
| SQL NULL | Null | Read with Option<T> |

Use integer Unix milliseconds for timestamps and TEXT for serialized JSON. Decode JSON in Rust. Use explicit types, bind booleans as bool and give every conflict target a matching primary key or unique constraint. Use one SQL statement per call.

Supported operations include SELECT, explicit joins, INSERT VALUES, INSERT SELECT, UPDATE, DELETE, additive table/index DDL and ON CONFLICT. Use an explicit ORDER BY with a unique tie-breaker for reproducible LIMIT/OFFSET pagination. Specify NULLS FIRST or NULLS LAST when a nullable key determines order. LIKE is case-sensitive on portable app connections. Use % for a sequence and _ for one character. Supply an explicit ESCAPE clause when escaping a wildcard and normalize search keys in application code for case-insensitive search.

Use `tx.upsert(table, columns, values, conflict_columns, update_columns)` to update selected fields on collision and `tx.insert_ignore(table, columns, values, conflict_columns)` to ignore the named conflict. `tx.add_column_if_missing(table, column, definition)` probes the backend catalog and validates the existing type. The helpers quote identifiers and bind the values.

The statement lint reports non-portable syntax in development and tests. Call `emcp::db::lint(sql)` explicitly to check SQL before opening a database. Avoid INSERT OR IGNORE, INSERT OR REPLACE, PRAGMA and SQLite catalog tables, implicit rowid, AUTOINCREMENT, GLOB, JSON functions, julianday/datetime, numbered ?N parameters, backend-specific operators, and reliance on loose typing. Schema-dependent comparisons and value conversions also require exercising both backends.

For ID allocation, use `emcp_ids::portable::{SequenceTable, resolve_id}` inside a portable transaction. Open the database with `StartContext::open_db` and look it up with `ctx.db(name)`. Shutdown closes the shared Db handle. Subsequent operations on any clone return an error.

## Migrations and switching backends

Give each step a positive version and a stable name. Register steps in increasing order. Each step acquires the cross-process lock, rechecks the app journal, applies its SQL and records completion in one transaction. Startup fails if a step fails. The next startup resumes from the last committed step. Explicit `MigrationTx::dialect_sql(sqlite, postgres)` supports a one-time backfill that needs native SQL. Keep migrations additive while colours overlap. Add nullable or defaulted columns. DROP and RENAME in a dialect variant emit a warning. An older colour may start with an already applied additive tail.

### Switching from SQLite to PostgreSQL

1. Stop the blue instance and all other SQLite writers. Take a consistent snapshot of the data directory, including committed WAL files and task spill files. Keep it until read-back checks pass. If spill files live outside the data directory, use a copy configuration whose `tasks.spill.dir` points to their snapshot.
2. Provision a dedicated PostgreSQL destination. The account needs permission to create schemas and run the app's migrations. Use the same app binary and migration registrations as the source. Supply the destination through `storage.url` in the copy configuration or through `--to`.
3. Inventory the snapshot, copy it, and independently verify the target. Each command exits nonzero on an error. The initial copy checks every selected target for existing objects before it creates any schema. A failed copy can leave prepared schemas or completed databases. Discard that dedicated destination and retry from the same snapshot.
4. Set the green configuration to `storage.backend: postgres` and the verified URL. Start green, run the app's read-back checks, then switch traffic and resume writes. Keep blue stopped while green accepts writes.

```sh
parts-catalog db copy --from ./snapshot --config ./green.yaml --dry-run
parts-catalog db copy --from ./snapshot --config ./green.yaml --batch 128
parts-catalog db copy --from ./snapshot --config ./green.yaml --verify-only --json
```

A successful copy prints a line for each table, for example `catalog.catalog_startups: 1 source rows, 1 target rows, checksum matched`. The JSON report includes both row counts, SHA-256 checksums and any collation warning. Check application sort order when the destination collation differs from C.

The default selection includes every registered app database and the framework store. This preserves event cursors, commit sequence, sessions, token hashes and task results. Use `--databases ledger` to select an app database. If its migration journal matches several files, pass its SQLite file directly with `--from`. Use `--framework-store skip` to leave the destination store alone. A fresh store starts with new sessions and event history. A client resuming beyond the new history receives `emcp.gap` before subsequent events. The configured batch size bounds rows per insert and verification fetch. A single row, including its spill payload, must fit in memory.

The target runs registered migrations through the source journal version against an empty schema. The tool replaces seed data with the source rows and journal, converting values according to the target columns. A conversion error identifies the table, column and row. Apps can register `AppBuilder::db_copy_transform` to adjust a named table's values before conversion and verification.
