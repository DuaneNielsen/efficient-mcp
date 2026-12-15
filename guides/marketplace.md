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
