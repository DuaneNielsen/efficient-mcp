# Protecting MCP and REST with bearer tokens

The identity provider signs users in, obtains consent and issues access tokens. The MCP client discovers the provider, opens the browser sign-in flow, stores the tokens and refreshes the access token when it has a refresh token. emcp acts as the protected resource. It verifies each request and gives your application the verified identity for authorization. [Claude Code MCP authentication](https://code.claude.com/docs/en/mcp#authenticate-with-remote-mcp-servers)

For a dedicated authorization server and a gateway, see [external login, identity continuity and rollback](gateway.md).

## Configure the resource

Auth is off by default. For a catalog exposed at `https://catalog.example.com/mcp`, register that URL as the resource at your provider and use the same value for the expected token audience. This example requires the provider to grant `catalog:read`.

```yaml
auth:
  enabled: true
  provider: workos
  authkit_domain: YOUR-ENV.authkit.app
  resource: "https://catalog.example.com/mcp"
  jwks_url: ""
  scopes_supported: ["catalog:read", "catalog:write"]
  required_scopes: ["catalog:read"]
  algorithms: ["RS256", "ES256"]
  clock_skew_secs: 60
  jwks_cache_secs: 600
  protect: ["mcp", "rest"]
```

`issuer` must match the token's `iss` exactly, including any trailing slash. With an empty `jwks_url`, emcp discovers the signing keys through OpenID Connect or OAuth authorization server metadata. An unknown key ID triggers a refresh with a 30-second cooldown. Cache entries expire after at most one day. Only configured asymmetric algorithms are accepted.

The WorkOS preset derives the issuer as `https://<authkit_domain>`. An explicit issuer takes precedence. For another OIDC provider, omit the preset and set `issuer` and optionally `jwks_url`. The expected audience defaults to the resource. To accept several public URLs during a cutover, set `audience: ["https://blue.example/mcp", "https://green.example/mcp"]`. At least one value must appear in the token’s audience.

Set `resource` to the public URL when serving behind a TLS proxy. Its default is the HTTP origin derived from the request's Host header. With direct bearer JWT validation both scope lists default to empty. The supported list is advertised to clients. Every token presented on a protected surface must carry all required scopes. The usual environment overrides apply, for example `PARTS_CATALOG__AUTH__ISSUER`.

## Open reads, protected writes

Set `auth.mode` to `optional` to let callers browse before signing in. The default mode is `required`.

```yaml
auth:
  enabled: true
  mode: optional
  issuer: "https://issuer.example.com"
  resource: "https://catalog.example.com/mcp"
  protect: ["rest", "mcp"]
```

In the handler's existing `impl Handler` block, mark a write with one associated constant:

```rust
const REQUIRES_AUTH: bool = true;
```

The flag applies to both the registered REST method and path and the MCP tool. Omit it on reads and identity lookups. With no Authorization header, those handlers see `auth.default_user` and `authenticated == false`. Metadata, static UI, custom HTTP routes and event streams also accept requests without a token.

An anonymous caller can initialize MCP and list all tools. Calling a flagged tool returns HTTP 401 on the `tools/call` POST, with the same `WWW-Authenticate` protected-resource metadata challenge as its REST route. The client can sign in and retry in the same session. Each request supplies its own identity.

An invalid token on a protected surface receives 401 even on open reads. A verified token missing a required scope receives 403. Application authorizers still run on admitted calls. With auth disabled, or on a surface omitted from `protect`, the flag has no effect and handlers keep the local principal.

## Direct WorkOS authorization

The December 9 Python demo verified WorkOS login, loopback callback, PKCE exchange, authenticated MCP access and refresh with a dynamically registered client. These steps describe that direct flow. For the deployed service's HTTPS callback, see **Use the service's HTTPS callback for WorkOS sign-in** below.

1. `npx workos@latest env provision` creates a temporary environment and prints its AuthKit domain (`https://NAME-sandbox.authkit.app`; that is the `issuer`). It expires after 7 days unless claimed.
2. Claim it with `npx workos@latest claim` (sign in or create an account). The environment becomes your account's. Note the dashboard may open on a different environment (for example "Staging"); switch to the one whose domain matches.
3. In the dashboard, Connect → Configuration: switch on **Client ID Metadata Document (CIMD)** and **Dynamic Client Registration (DCR)**. Both are off by default and there is no API for them. Without them, clients cannot register themselves and need a pre-registered client ID.
4. Register the MCP URL as a Resource Indicator so the token's `aud` matches `audience`: `npx workos@latest api /user_management/authkit_oauth_resources -d '{"uri":"https://catalog.example.com/mcp"}'`. In the dashboard, set it as the default so clients that omit `resource` still get that audience.
5. Configure social login (Google, GitHub and so on) in AuthKit if you want it on the login page.

Check that the dashboard environment and CLI profile match the configured AuthKit domain before editing settings.

Claude Code uses `https://claude.ai/oauth/claude-code-client-metadata` as its CIMD client ID. It discovers CIMD and DCR through authorization server metadata. With both disabled, supply a pre-registered `--client-id` and its `--callback-port`. Each client using DCR registers its own application.

WorkOS accepts an HTTP loopback URL as a Resource Indicator. Setting the default is dashboard-only. **Applications → Sessions** controls maximum session length, access token duration and inactivity timeout in the dashboard. Changing access token duration from five minutes to three changed MCP’s `expires_in` from 300 to 180 seconds. WorkOS hosts the login page. Configure social providers and branding in the dashboard, or use `workos branding` for logo, icon and favicon.

With that done a user runs only `claude mcp add --transport http catalog https://catalog.example.com/mcp`, signs in once in the browser, and the client refreshes tokens on its own. Access tokens last 5 minutes by default. [WorkOS MCP setup](https://workos.com/docs/authkit/mcp)

Direct JWT validation also supports other OIDC providers through `issuer` and `audience`. The provider must publish authorization server metadata, support CIMD or DCR so clients can register, and issue asymmetric JWTs whose `aud` is the MCP URL. Auth0 has not been tried: its DCR and CIMD options are tenant settings and its audience is the API identifier.

## Connect and authorize a tool call

Start parts-catalog with the configuration above and point Claude Code at the public listener.

```sh
claude mcp add --transport http catalog https://catalog.example.com/mcp
```

Select catalog in `/mcp` and sign in. On the first request, the server answers 401 and points the client to its protected-resource metadata. After sign-in, the client sends its access token in the Authorization header. A verified token with `catalog:read` can invoke `list_parts`. A token missing that scope receives 403. Health and discovery stay public.

To restrict `create_part` further, insert this hook in the catalog's existing builder chain. The same check runs for the MCP tool and its registered REST route before the handler runs.

```rust
.authorizer(|user, call| {
    if call.name == "create_part" && !user.has_scope("catalog:write") {
        emcp::AuthDecision::Deny("Creating a part requires catalog:write".into())
    } else {
        emcp::AuthDecision::Allow
    }
})
```

To give clients a machine-readable refusal, return a coded denial. REST responds with HTTP 403, and MCP sets `isError` on the tool result. Both error envelopes carry the same code, message and details. Use `None` for the standard empty details object. Existing `AuthDecision::Deny(message)` policies keep the `FORBIDDEN` code.

```rust
emcp::AuthDecision::DenyWithCode {
    code: emcp::ErrorCode::new("RUNNER_TOKEN_FORBIDDEN"),
    message: "Runner tokens cannot call this tool".into(),
    details: Some(serde_json::json!({"tool": call.name})),
}
```


## Write against a user from day one

Every request context has a principal. With auth disabled or a surface left unprotected, its subject is `auth.default_user` (default `local`), its issuer and claims are empty, and `authenticated` is false. Its `has_scope` returns true for any scope. Requests with a verified token on a protected surface receive the verified subject, issuer, scopes and claims with `authenticated` true. A registered authorizer runs for both kinds of request and can deny either. For policies requiring a verified identity, check `authenticated` explicitly. Custom HTTP routes can apply their policy using `ctx.context().principal()`. Hooks carrying a request context see the calling user.

Use `ctx.user_key("preferences")` as a document ID for per-user data. The format is `user:<subject byte length>:<subject>:<key>`, so subjects and keys can contain colons. Store operations still use the IDs the application supplies.

New tickets belong to the caller’s subject and retain their session restriction. Either colour serves status and result. Another user receives the unknown-ticket response for status, result and cancel. Cancelling a working task requires its running colour. Old rows have a NULL user owner and retain their original session visibility. The SQLite column is `owner_subject` because the existing `owner` records the process responsible for shutdown.

`ctx.events().publish(kind, key, data)` broadcasts a global event. Use `publish_to(subject, kind, key, data)` for a single recipient. In-process subscriptions and `GET /_emcp/events` see global events and the caller’s addressed events, including across colours and on replay after `Last-Event-ID`. Obtain the event handle from the current request when serving custom SSE routes. Upgrade both colours before relying on user isolation. Older binaries can use the expanded schema and retain their original visibility rules.

## Check the setup

Run `parts-catalog auth-check --config parts-catalog.yaml`. The command checks the effective configuration, issuer discovery, signing keys and client registration before opening a listener. A failed check gives a nonzero exit status.

From the framework workspace, run `python3 tools/mcp-oauth-client.py http://127.0.0.1:18080/mcp` to verify the OAuth flow. The client follows the 401 challenge, discovers the issuer, registers a public client with an ephemeral loopback callback and opens the sign-in page. Complete sign-in in your browser. The client exchanges the code with PKCE, calls MCP and checks refresh, keeping tokens in memory. Use `--stop-before-login` to finish after registration. Both modes create a provider application. Use its printed public client ID to remove the verification application when finished.

## Personal API tokens for unattended runners

Enable API tokens alongside JWT authentication. Lifetimes and returned timestamps are in seconds (timestamps use the Unix epoch).

```yaml
auth:
  enabled: true
  api_tokens:
    enabled: true
    default_lifetime: 86400
    max_lifetime: 2592000
```

In a signed-in MCP session call `create_api_token` with a label, for example `{"label":"research-runner","scopes":["runs:submit"]}`. Its structured result contains `id`, `label`, `expires_at`, `scopes` and `token` in one object. **Store the token immediately in your secret manager.** The plaintext is shown once. Treat it like a password. The equivalent REST endpoint is `POST /v1/create_api_token`.

An omitted scope list copies all scopes from the minting JWT. An explicit list can select a subset. These scopes are stored at mint time. Revoke the token if the user loses a scope it contains. With both lifetime settings omitted, a token has no expiry unless the caller supplies `expires_in`. A configured maximum caps both explicit and default lifetimes. Each protected request checks the shared store, so revocation takes effect on the next request across colours. Last-use timestamps are updated at most once per minute.

Use `list_api_tokens` to see your tokens and `revoke_api_token {"id":"…"}` to revoke one. Both have corresponding REST POST routes under `/v1/`. Minting and revocation require a user JWT. Token-authenticated calls use the owner's subject and carry `principal.api_token` with the public ID and label. An application's `AppBuilder::authorizer` can inspect that marker and the tool name on both registered REST routes and MCP tools. Limit runner writes there. Only JWTs carry provider-specific claims.

A Python runner can read the secret from its environment and send it over HTTPS:

```python
import json
import os
import urllib.request

request = urllib.request.Request(
    "https://catalog.example.com/v1/list_api_tokens",
    data=b"{}",
    headers={"Authorization": "Bearer " + os.environ["EMCP_API_TOKEN"],
             "Content-Type": "application/json"},
)
with urllib.request.urlopen(request, timeout=15) as response:
    metadata = json.load(response)
```

### MCP behind a reverse proxy

Set `auth.resource` to the public MCP URL, for example `https://ledger.example:8443/mcp`, and configure the proxy to preserve the public Host header. The default MCP Host list includes localhost, IPv4 and IPv6 loopback, and the resource hostname both with and without its port. The default Origin list accepts HTTP and HTTPS loopback origins on any port and the resource's exact origin. These defaults also apply with authentication disabled. An issuer on another domain does not add that domain to either list.

Override `server.mcp.allowed_hosts` to choose the authorities served by the proxy. Override `server.mcp.allowed_origins` to choose which browser origins can call MCP. Each nonempty list replaces its own defaults. An omitted or empty list keeps them. Use a hostname or `host:port` for Host. A bare hostname accepts any port. For Origin use an HTTP(S) origin, such as `https://console.example` (port 443) or `https://console.example:8443`. An explicit `:*` permits any port on that origin's host. Clients without an Origin header still undergo Host validation. Run `auth-check` to see both effective lists.

### Minting a runner token on the service host

An operator with access to the service's configured framework store can provision a runner before its first browser sign-in. Run the application binary with the same configuration and working directory as the service. Both authentication and API tokens must be enabled. These commands open the store directly, so they work with the listener stopped.

```sh
parts-catalog --config parts-catalog.yaml api-token mint --subject user_123 --label catalog-runner --scopes parts:read --out /private/runner.token
parts-catalog --config parts-catalog.yaml api-token list --subject user_123
parts-catalog --config parts-catalog.yaml api-token revoke --id PUBLIC_TOKEN_ID
```

Use the provider's exact subject for the intended token owner. Mint accepts a nonempty subject even if the store has never seen it. The operator supplies this identity directly, so check the subject before minting.

The operator grants explicit scopes, separated by commas or spaces. When the service declares supported scopes, select from that list. The configured default and maximum lifetimes also apply to operator tokens. Use `--expires-in SECONDS` to request a lifetime. The bearer occupies one line in the new mode-0600 output file. Choose a private directory and a fresh filename. Standard output contains public JSON metadata. `subject` identifies the application identity the token acts as. The audit field `minted_by` records the effective Unix account running the mint command. List without a subject to inspect the configured issuer's tokens. Revocation takes effect through the usual shared-store checks.

## Use the service's HTTPS callback for WorkOS sign-in

Enable the framework broker when WorkOS should return the browser to the application's public domain. Apply the same settings to both colours, route `/.well-known/*` and `/oauth/*` to EMCP over HTTPS, and share the configured database between instances.

```yaml
auth:
  enabled: true
  provider: workos
  authkit_domain: YOUR-ENV.authkit.app
  resource: https://catalog.example.com/mcp
  broker:
    enabled: true
    display_name: Parts Catalog
  scopes_supported: [openid, profile, email, offline_access]
```

The optional `auth.broker.display_name` sets the service name on its consent page and in the upstream client metadata that WorkOS reads. It defaults to the application identity name and must contain visible text.

The protected-resource document names the service origin as the authorization server. EMCP publishes its upstream client identity at `/oauth/workos/client-metadata.json`. WorkOS must allow Client ID Metadata Documents (CIMD) in this environment. The sole URI in that document's `redirect_uris` is `https://catalog.example.com/oauth/workos/callback`. This mode requires no dashboard-created OAuth client or client secret. A deployment with an existing confidential WorkOS Connect client can set `auth.broker.client_id` and `auth.broker.client_secret_env` instead. The latter names a secret environment variable injected into the service on both colours. Register the same exact public callback for that client.

The broker also accepts Google Antigravity’s published client ID
`https://antigravity.google/oauth/client-metadata.json` with the exact callback
`https://antigravity.google/oauth-callback`. Choose Authenticate in Antigravity.
WorkOS still returns to the service’s HTTPS callback first. The broker returns the
PKCE authorization code to Antigravity. Dynamic registration accepts loopback callbacks only.

In Claude Code, authenticate from the MCP connection. EMCP displays the requesting client, its permissions, and the application you will return to on your computer. The client ID is available on the consent page. Continue to WorkOS and sign in. WorkOS returns the browser to the service's HTTPS callback. EMCP verifies the signed identity, then returns its own authorization code to Claude's local callback. The client exchanges that code with its own S256 verifier. The browser can close once Claude finishes. The service issues a 15-minute access token. The `offline_access` scope also permits a rotating refresh token with a 30-day maximum session duration.

To check the rollout, open the public client metadata URL, inspect its fixed redirect, then inspect `/.well-known/oauth-authorization-server` on the service. Confirm a fresh Claude Code sign-in reaches the expected WorkOS domain, shows the service callback if consent is displayed, and allows an authenticated call as the signed-in user. Existing clients using direct WorkOS bearer tokens must sign in again when broker mode is enabled. Existing personal API tokens still use their shared token store.
