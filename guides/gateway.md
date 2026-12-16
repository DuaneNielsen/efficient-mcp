# Run EMCP behind an external OAuth gateway

Use this deployment when an external authorization server owns browser login. The embedded [WorkOS broker](auth.md#use-the-services-https-callback-for-workos-sign-in) remains available for existing installations. The two modes are mutually exclusive on one listener.

```mermaid
sequenceDiagram
  participant C as MCP client
  participant G as Agentgateway
  participant E as EMCP
  participant K as Keycloak
  participant W as WorkOS
  C->>G: Discover protected resource
  G->>E: Forward with private hop header
  E-->>C: Public resource URL and Keycloak issuer
  C->>K: Authorize with PKCE
  K->>W: Sign in through registered HTTPS callback
  W-->>K: Return authorization code
  K-->>C: Complete desktop authorization
  C->>K: Exchange code and verifier
  K-->>C: Access token for this resource
  C->>G: Bearer token
  G->>E: Verified JWT and private hop header
  E->>E: Verify token, resolve owner, check revocation and policy
  E-->>C: Result
```

## Configure the issuer

Use a dedicated HTTPS realm and a resource-specific audience. Configure the [Keycloak OIDC identity provider](https://www.keycloak.org/docs/latest/server_admin/index.html#_identity_broker) with a first-party confidential [WorkOS Connect application](https://workos.com/docs/reference/workos-connect/applications). Register only the broker callback, for example `https://login.example.com/realms/catalog/broker/workos/endpoint`. Keep the upstream secret in the identity service. Enable signature and issuer verification. Route browser sign-in directly to the upstream provider and allow the existing realm session on repeat visits.

Register public desktop clients with S256 and the exact client IDs and callback paths from their published metadata. Loopback redirects are confined to the final desktop leg. Check the actual sign-in and consent pages. Keep client registration restricted. [Keycloak MCP support](https://www.keycloak.org/securing-apps/mcp-authz-server) describes experimental client metadata and resource indicators. A fixed audience mapper on dedicated clients avoids depending on dynamic resource selection.

To preserve prior ownership, map the upstream ID token's `sub` into an administrator-controlled user attribute on each login, then into a top-level string access-token claim such as `workos_id`. Only the intended upstream may populate it. Disable user edits and untrusted account linking. Verify with two real accounts. Never map email, a display name, or a caller-provided header.

## Configure EMCP

```yaml
server:
  rest:
    bind: "127.0.0.1:8080"
auth:
  enabled: true
  mode: optional
  protect: [mcp, rest]
  issuer: "https://login.example.com/realms/catalog"
  resource: "https://catalog.example.com/mcp"
  audience: ["https://catalog.example.com/mcp"]
  scopes_supported: [openid]
  api_tokens:
    enabled: true
  gateway:
    enabled: true
    hop_token_file: "/run/catalog/hop.token"
    subject_claim: "workos_id"
    identity_issuer: "https://tenant.authkit.app"
    revocations_file: "/run/catalog/revocations.json"
```

Preserve your current scopes, default user, required scopes and token lifetime settings. Use `mode: required` for private services. In optional mode flag writes with `REQUIRES_AUTH` and protect custom HTTP handlers explicitly. The framework authorizer runs on typed tools and handlers. Apply the same policy inside custom routes. Keep marketplace read visibility and publishing scope configured separately.

The protected-resource metadata at `/.well-known/oauth-protected-resource/mcp` advertises the external issuer. The 401 challenge points back to this metadata. EMCP verifies signature, expiry, issuer and audience before mapping. `Principal.claims` keeps the original JWT claims. `Principal.subject` becomes the mapped value, and `Principal.issuer` becomes the configured identity issuer. Use the exact original issuer string, including any trailing slash. Both personal and operator tokens use this same ownership pair. Existing stored tokens remain scoped to it. The old issuer's JWTs are not accepted by the new verifier.

For new deployments using the realm's own identity, omit both mapping keys. The defaults use signed `sub` and the signing issuer. Gateway mode rejects missing, blank, malformed or anonymous-default subjects. Startup requires authentication on both transports, an explicit resource and a readable hop credential. Run the service's `auth-check` to check issuer metadata, keys and advertised registration support. This check cannot confirm a particular client's registration or a real login.

## Configure the gateway

Use a private backend. Generate a separate 32-byte random secret as 64 hex characters in a private file, mode 0600 on Unix. Restrict gateway configuration and logs as carefully as the file. Replace any incoming `x-emcp-gateway-hop` with this value on **every** route. EMCP checks exactly one copy and removes it before dispatch. This includes public discovery, marketplace, custom routes and health checks. Probe health through the gateway. A missing or wrong header returns 403. An unreadable or invalid credential returns 503. Both credentials and revocation files are reread on requests, so replace them atomically.

Forward the original host, origin, authorization, MCP session headers and streaming responses. Disable response buffering for SSE. Do not log credentials. For Agentgateway 1.8.1 use two routes to the same private backend, each with the hop transformation.

| Route | Match and policy |
| --- | --- |
| Signed access token | Match Authorization against `^Bearer [^. ]+\..+$`. Set `jwtAuth.mode: strict`, `preserveToken: true`, the realm issuer, JWKS and the resource audience. |
| Anonymous or opaque runner | Fallback authorization rule `!("authorization" in request.headers) \|\| request.headers["authorization"].startsWith("Bearer emcp_pat_")`. Pass the credential unchanged. EMCP verifies the stored hash, owner, scopes, expiry and revocation. |

The fallback only routes requests. It never grants application privileges. A malformed supplied bearer must fail even with optional reads. Keep signing keys synchronized across both layers. During rotation publish overlapping keys and refresh file-based gateway snapshots before switching signers.

## Revoke access

For a single runner, use [API token revocation](auth.md#personal-api-tokens-for-unattended-runners). To block a mapped subject across interactive sessions and runners, atomically publish the same JSON snapshot on each replica. For a single realm session add its signed `sid` to `session_ids`. Tokens without a session ID require subject-level revocation.

```json
{"subjects":["user_example"],"session_ids":["example-session-id"]}
```

Both arrays are required. Use empty arrays initially. The file limit is 1 MiB. An unreadable or malformed configured snapshot fails startup or returns 503 on authenticated requests. A revoked identity gets 401 on its next request, including requests in a reused MCP session. Existing streams and running operations must be drained separately. Keep application membership checks current before side effects. Omitting the file disables snapshot checks. Offline JWT verification alone cannot observe provider logout until expiry. End the provider session and revoke refresh grants as well. The operator must maintain this file or arrange an update feed.

## Roll out and roll back

1. Preserve the old configuration, broker store and secrets. Back up the application database and realm state. Stage a second listener privately with separate gateway credentials. Keep administrative endpoints private.
2. Check discovery, first and repeat desktop sign-in, refresh, owner continuity, another account's isolation, authenticated writes, optional reads, custom routes and SSE. Check existing and newly minted runners on both versions. Exercise direct-backend refusal, invalid credentials, revocation on a reused session, unavailable files and key rotation.
3. Switch discovery and application traffic together. Expect desktop users to authenticate again because old broker grants are local to that broker. Drain old sessions. Monitor login failures, 401/403, 503, application refusals and latency separately.
4. On an identity mismatch, missing data, login or runner regression, restore the previous route and discovery document together. Restore the prior configuration, including the embedded broker if used. Keep the token store current and carry forward revocations. Enforce any new subject blocks on the old path before restoring traffic. Reauthenticate clients and recheck both owners. No database rewrite is required for the mapping.
5. Keep the previous broker and credentials until the rollback window closes and all consumers have migrated.
