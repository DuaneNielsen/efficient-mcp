# Host a plugin marketplace

Register a dedicated directory of publishable assets. Each immediate child directory
or ZIP contains a Claude Code plugin with `.claude-plugin/plugin.json` at its root.
The name must be lower-case kebab-case and the version must follow SemVer.
Each name and version pair must be unique. The directory must exist at startup.

```rust
.marketplace(
    Marketplace::from_directory("plugins")
        .visibility(Visibility::Public)
        .publish_scope("plugins:publish")
)
```

## Try the server

From the repository root, create a small plugin and start the [example](../emcp/examples/marketplace.rs).

```sh
mkdir -p plugins/hello/.claude-plugin plugins/hello/skills/greet
echo '{"name":"hello","version":"1.0.0","description":"Greeting skills"}' > plugins/hello/.claude-plugin/plugin.json
printf '%s\n' '---' 'name: greet' 'description: Greet a user' '---' 'Ask for a name and greet that person.' > plugins/hello/skills/greet/SKILL.md
cargo run --locked -p emcp --example marketplace
```

In another terminal, read the catalog and download a plugin.

```sh
curl -f http://127.0.0.1:8080/marketplace/marketplace.json
curl -fo hello.zip http://127.0.0.1:8080/marketplace/plugins/hello/1.0.0
unzip -l hello.zip
```

The JSON catalog includes each plugin's name, version, description and service-relative
download URL. The server scans on each request. Stage changes under a hidden name
and rename into place when complete. A malformed or duplicate package prevents
a consistent listing. Removing the invalid entry restores service immediately.
Keep the directory small and include only files intended for distribution.
Each package may contain up to 512 files and 16 MiB of uncompressed data.
The upload limit is 18 MiB. Symlinks and paths outside the plugin are rejected.

## Read and publish policies

Without registration the endpoints are absent. Registration defaults to public
reads and disabled HTTP publishing. Public visibility permits anonymous catalog
and download requests even when other REST routes require a token.
Choose `Visibility::Authenticated` for protected reads. For HTTP publishing
set `publish_scope` and grant that scope only to trusted publishers. Both options
require [authentication](auth.md). The example reads `MARKET_PRIVATE` (set for
private reads) and `MARKET_PUBLISH_SCOPE` (scope name). The application authorizer
sees protected requests as `marketplace_read` or `marketplace_publish` with the
request path.

Upload a complete ZIP to publish a new version in one operation.

```sh
curl -f -X PUT -H "Authorization: Bearer $TOKEN" --data-binary @hello.zip \
  https://plugins.example/marketplace/plugins/hello/1.0.0
```

A successful upload returns 201. The manifest must match the URL. A conflicting
version returns 409, including when two publishers race. The server never runs
a plugin during publication.

## Install from a bundle

For a clean, local installation of the example, download a snapshot and extract
it into a fresh directory. Use a persistent path if the client retains it as
a marketplace. For private catalogs add an Authorization header to curl.

```sh
curl -fo bundle.zip http://127.0.0.1:8080/marketplace/bundle.zip
unzip bundle.zip -d bundle

# Claude Code
claude plugin marketplace add "$PWD/bundle"
claude plugin install hello@plugin-market

# Codex
codex plugin marketplace add "$PWD/bundle"
codex plugin add hello@plugin-market

# Antigravity
agy plugin validate "$PWD/bundle/plugins/hello" --strict
agy plugin install "$PWD/bundle/plugins/hello"
```

The marketplace name comes from the application identity. The bundle includes
the highest SemVer for each name (including prereleases), a Claude Code
marketplace, and a Codex marketplace. Use the individual archive to pin a version.
An installed copy does not track changes on the server. Download a fresh copy
and update through your client when you need another version.

```sh
curl -fo hello.zip http://127.0.0.1:8080/marketplace/archives/hello/1.0.0.zip
agy plugin validate hello.zip --strict
```

## What travels with a plugin

Author the plugin once using the standard Claude Code layout. The individual
archive and the bundle preserve the source files and add missing
`.codex-plugin/plugin.json` and `.antigravity-plugin/plugin.json` manifests.
The original download endpoint still serves the source alone.
Use the standard `skills/<name>/SKILL.md` layout. To ship a helper with the
example, add a file such as `plugins/hello/scripts/hello.py` before downloading.

| Component | Claude Code | Codex | Antigravity |
| --- | --- | --- | --- |
| Standard skills | Native discovery | Generated skills path | Native discovery |
| Helper scripts | Included | Included | Included |
| CLI files | Included | Included | Included |
| Claude-specific hooks | Original configuration | No translation | No translation |
| Inline Claude MCP server configuration | Original configuration | No translation | No translation |

Files that a client auto-discovers, such as hook files or `.mcp.json`, can
still take effect. Inspect them before installation. The server does not
execute helpers, install runtimes, modify PATH, or reconcile different hook or
MCP schemas. Supply client-specific manifests where necessary and validate
them in each target client. An override must match the source name and version.
Executable bits are preserved in the archive. Some extractors drop them.

Use the bundle for clients that need a local marketplace, including Codex.
When the service has a stable public HTTPS origin, set
`.public_origin("https://plugins.example")` to enable native catalogs at
`/marketplace/claude/marketplace.json` and `/marketplace/antigravity/marketplace.json`.
Each references the versioned archive with a SHA-256 digest. The server uses
only the configured origin. Use the authenticated curl flow if the client
cannot supply credentials on both catalog and archive requests.

A local install check used Claude Code 2.1.348, Codex CLI 0.177.4 and
Antigravity 1.5.31. A separate fixture with a SessionStart hook and a stdio
server in Claude layout produced these results.

* Claude Code validation identified both components. Third-party directory
  submission has extra requirements beyond local installation.
* Codex installed both files. Its [plugin layout](https://developers.openai.com/codex/plugins/build)
  includes `hooks/hooks.json` and `.mcp.json`. Verify each event and server
  with the client before relying on it. File presence alone does not prove execution.
* Antigravity strict validation warned that neither file would load.
  Use root `hooks.json` and `mcp_config.json` with
  [Antigravity's schemas](https://antigravity.google/docs/build-plugins/).

Bundles are limited to 64 MiB and 4,096 plugin files including generated
manifests. Use individual archives for larger catalogs. Check the generic
catalog entry’s `warnings` array before installing a cross-client package.
