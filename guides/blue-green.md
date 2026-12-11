# Blue-green deployment of an Efficient MCP app

Two colours can serve the same database during cutover. SQLite colours share a data directory on one host. PostgreSQL colours can use private data directories on separate hosts and connect to the same database.

## State shared across colours

- Documents, links, application sessions and webhook subscriptions live in the framework database. Transactions that commit document changes allocate a unique, gap-free `commit_seq`. A colour checks for committed changes before serving a cached document.
- **Task tickets** (`Completion::LongRunning`): rows in the store. Status and result are answered by either colour,
  after a restart too; a colour that stops marks its still-working tickets failed ("interrupted"). Cancel works only
  on the colour running the ticket (409 elsewhere).
- **Events** (`ctx.events().publish`, `/_emcp/events`): rows in the store, delivered by both colours (poll, default 150 ms),
  replayable with `Last-Event-ID` while retained.
- App-owned databases use a shared SQLite file or a PostgreSQL schema for each logical name. The portable transaction API handles contention.
- PostgreSQL stores spilled task results as bytes keyed by ticket. The colour serving the result materializes it under its own spill directory. SQLite deployments retain the shared spill path.

## Per-process state

- Commit hooks and subscription fan-out run only in the process that wrote. Use the event stream for anything the other colour must see.
- `GET /mcp` push (the in-memory hub keyed by the logical session). Best effort, per process.
- The document cache and rmcp transport sessions (legacy mode).

## MCP session mode
`server.mcp.session_mode`: `legacy` (default) keeps rmcp transport sessions: an `Mcp-Session-Id` issued by a
stopped process is refused by the next one, so clients must re-initialize. `stateless` keeps none: any colour
serves any request, so a cutover loses nothing. Application sessions (`X-EMCP-Session`) are rows in the store in both
modes. **Use `stateless` for blue-green.**

## Cutover
1. Start green with the same PostgreSQL URL, or with the same SQLite data directory and storage path.
2. Flip traffic to green (health of green is `ready`).
3. Stop blue with `shutdown.drain` > 0: blue answers `/_emcp/health` 503 `draining` while still serving, so the proxy
   moves away; then it stops accepting, finishes in-flight requests and working tickets within `shutdown.grace`
   (set it above your slowest handler; spawn subprocesses with `kill_on_drop(true)`), interrupts what is left, ends open
   event streams with `emcp.draining` (clients reconnect to green with `Last-Event-ID`), checkpoints and closes the databases.

## Schema changes: expand, then contract
Both colours use one schema during overlap. Add tables, indexes and nullable or defaulted columns while the older colour serves traffic. Remove or rename objects after it retires. The framework checks the layout version in `emcp_meta` and imports the version from older SQLite files during startup. A colour refuses a newer incompatible layout.

Register app schema changes as numbered migrations. Each step holds the cross-colour database lock through the commit that records its completion. For an upgrade that switches database engines, arrange the app-specific data transfer before cutover. See the [database guide](database.md).
