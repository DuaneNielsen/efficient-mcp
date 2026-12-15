# Skills over MCP (opt-in)

Use the [marketplace](marketplace.md) for client installations. The
[SEP-2640 beta extension](https://github.com/modelcontextprotocol/ext-skills/blob/main/specification/beta/skills.mdx)
is a separate discovery channel for clients that negotiate MCP 2026-07-28.
By default, an existing `.skill(...)` remains an ordinary readable MCP resource.
Registering a marketplace never enables the extension or exports uploads over MCP.

## Share a directory deliberately

With the greeting plugin from the marketplace example, use these calls on the same builder.

```rust
.marketplace(Marketplace::from_directory("plugins"))
.skills_over_mcp()
.skill_directory("plugins/hello/skills/greet")
```

`.skills_over_mcp()` includes the builder's existing `Skill` values in extension
discovery. Registering a directory also opts in. Give each directory its own
`SKILL.md` with YAML frontmatter containing a name matching the directory and
a nonempty description. A directory is a complete skill, including its supporting
files. Keep files you do not intend to serve outside it. A plugin-level helper
outside this directory is not available to MCP clients. Leave a dependent skill
plugin-only unless you also provide a self-contained MCP version.

The builder snapshots the files at build time. Rebuild the app to refresh MCP
content. Marketplace changes remain live. This distinction lets an operator
review new uploads before exposing a new MCP skill. Both channels have their
own access policies. Protect MCP separately when a skill is private.

Use `.skill_directory_at("v2", "archive/v2/greet")` to serve another version at
`skill://v2/greet/SKILL.md`. Prefixes are kebab-case segments. Duplicate URIs
fail the build. A skill includes at most 512 files and 16 MiB. The server
rejects links and serves only exact resource URIs from the snapshot.

## Wire example

Send `server/discover` with the standard request metadata. Look for
`capabilities.extensions["io.modelcontextprotocol/skills"]`. The extension
does not advertise optional directory reads. A request for one skill looks like this.

```json
{
  "jsonrpc": "2.0", "id": 1, "method": "skills/get",
  "params": {
    "uri": "skill://greet/SKILL.md",
    "_meta": {
      "io.modelcontextprotocol/protocolVersion": "2026-07-28",
      "io.modelcontextprotocol/clientInfo": {"name": "reader", "version": "1"},
      "io.modelcontextprotocol/clientCapabilities": {}
    }
  }
}
```

Send the same metadata on every request. For `skills/list`, omit the URI and
pass each returned `nextCursor` as `cursor`. Each entry in `result.skills` has
the same shape as `result.skill` from `skills/get`. It contains the document
URI, complete frontmatter and an array of resources with URI, byte size and
`sha256:` digest. Read each URI using `resources/read`. Check sizes and digests
against raw bytes after UTF-8 encoding text or decoding base64 blobs. If a
check fails, refresh the entry. An unknown skill returns JSON-RPC error -32602.

## Client responsibilities

Identify MCP content by server **and** URI. Keep the installed plugin's source
and version distinct. An installed copy and a live skill can differ even when
names match. Show both origins and ask the user which version to activate.
Never silently override one with the other. Ask for permission before running
scripts or granting tools. Nested skills need separate approval. The server
only serves bytes and cannot see a user's local installations.
