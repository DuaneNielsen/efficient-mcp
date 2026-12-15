//! A public native client authorizes with EMCP. WorkOS sees only the service callback.
use crate::{
    AuthConfig, StartContext, broker_client::*, broker_store::*, broker_upstream::*,
    runtime::Runtime,
};
use axum::{
    Form, Json, Router,
    extract::{DefaultBodyLimit, Query, State},
    response::{Html, IntoResponse, Redirect, Response},
    routing::{get, post},
};
use http::{HeaderMap, StatusCode, header};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::{
    sync::Arc,
    time::{SystemTime, UNIX_EPOCH},
};
use url::Url;

pub(crate) struct Broker {
    pub store: BrokerStore,
    upstream: WorkosUpstream,
}
impl Broker {
    // SQLite and the portable PostgreSQL facade both expose blocking operations.
    // Keep pool checkout and transaction waits off async request workers.
    async fn db<T: Send + 'static>(
        &self,
        f: impl FnOnce(BrokerStore) -> emcp_db::DbResult<T> + Send + 'static,
    ) -> emcp_db::DbResult<T> {
        let store = self.store.clone();
        tokio::task::spawn_blocking(move || f(store))
            .await
            .map_err(|_| emcp_db::DbError::Other("broker database worker stopped".into()))?
    }
    pub fn open(ctx: &StartContext, c: &AuthConfig) -> Result<Self, String> {
        let secret = c
            .broker
            .client_secret_env
            .as_ref()
            .map(|key| std::env::var(key))
            .transpose()
            .map_err(|_| "configured broker secret environment variable is unset")?;
        let upstream = WorkosUpstream::new(c, c.broker.client_id.as_deref(), secret.as_deref())?;
        let store = BrokerStore::new(
            ctx.open_db("emcp_broker", "emcp-broker.sqlite")
                .map_err(|e| e.to_string())?,
        )
        .map_err(|e| e.to_string())?;
        Ok(Self { store, upstream })
    }
}
pub(crate) fn issuer(c: &AuthConfig) -> String {
    if c.broker.enabled {
        Url::parse(&c.resource)
            .expect("validated broker resource")
            .origin()
            .ascii_serialization()
    } else {
        c.issuer.clone()
    }
}
pub(crate) fn now() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs() as i64
}
fn nonce() -> String {
    uuid::Uuid::new_v4().simple().to_string()
}
fn broker(rt: &Runtime) -> &Broker {
    rt.broker
        .get()
        .expect("broker routes mounted after startup")
}
type Rt = State<Arc<Runtime>>;
pub(crate) fn routes() -> Router<Arc<Runtime>> {
    Router::new()
        .route("/.well-known/oauth-authorization-server", get(metadata))
        .route(METADATA_PATH, get(client_document))
        .route("/oauth/register", post(register))
        .route("/oauth/authorize", get(authorize))
        .route("/oauth/consent", post(consent))
        .route(
            "/oauth/consent.css",
            get(|| async {
                (
                    [(header::CONTENT_TYPE, "text/css; charset=utf-8")],
                    include_str!("broker_consent.css"),
                )
            }),
        )
        .route(CALLBACK_PATH, get(callback))
        .route("/oauth/token", post(token))
        .layer(DefaultBodyLimit::max(16384))
        .layer(axum::middleware::map_response(
            |mut r: Response| async move {
                let h = r.headers_mut();
                h.insert(header::CACHE_CONTROL, "no-store".parse().unwrap());
                h.insert(header::REFERRER_POLICY, "no-referrer".parse().unwrap());
                h.insert(
                    header::CONTENT_SECURITY_POLICY,
                    "default-src 'none'; style-src 'self'; frame-ancestors 'none'; base-uri 'none'"
                        .parse()
                        .unwrap(),
                );
                r
            },
        ))
}
async fn metadata(State(rt): Rt) -> Json<Value> {
    let c = &rt.config.framework.auth;
    let base = issuer(c);
    Json(
        json!({"issuer":base,"authorization_endpoint":format!("{base}/oauth/authorize"),"token_endpoint":format!("{base}/oauth/token"),
        "registration_endpoint":format!("{base}/oauth/register"),"client_id_metadata_document_supported":true,
        "response_types_supported":["code"],"grant_types_supported":["authorization_code","refresh_token"],"token_endpoint_auth_methods_supported":["none"],
        "code_challenge_methods_supported":["S256"],"scopes_supported":c.scopes_supported}),
    )
}
fn display_name(rt: &Runtime) -> &str {
    rt.config
        .framework
        .auth
        .broker
        .display_name
        .as_deref()
        .unwrap_or(rt.identity.name)
}

async fn client_document(State(rt): Rt) -> Json<Value> {
    Json(
        metadata_document(&rt.config.framework.auth, display_name(&rt))
            .expect("validated HTTPS origin"),
    )
}
fn error(status: StatusCode, code: &str) -> Response {
    (status, Json(json!({"error":code}))).into_response()
}
fn invalid() -> Response {
    error(StatusCode::BAD_REQUEST, "invalid_request")
}
fn internal() -> Response {
    error(StatusCode::INTERNAL_SERVER_ERROR, "server_error")
}
async fn register(State(rt): Rt, Json(mut m): Json<ClientMetadata>) -> Response {
    if !validate_registration(&m) || m.client_id.is_some() {
        return error(StatusCode::BAD_REQUEST, "invalid_client_metadata");
    }
    let id = format!("emcp_client_{}", nonce());
    m.client_id = Some(id.clone());
    m.token_endpoint_auth_method = Some("none".into());
    let metadata = m.clone();
    if broker(&rt)
        .db(move |db| db.put_client(&id, &metadata))
        .await
        .is_err()
    {
        return internal();
    }
    (StatusCode::CREATED, Json(m)).into_response()
}

#[derive(Serialize, Deserialize)]
struct Authorization {
    client_id: String,
    redirect_uri: String,
    resource: Option<String>,
    response_type: String,
    scope: Option<String>,
    state: Option<String>,
    code_challenge_method: String,
    code_challenge: String,
}
#[derive(Serialize, Deserialize)]
struct Transaction {
    request: Authorization,
    scopes: Vec<String>,
    cookie: String,
}
#[derive(Serialize, Deserialize)]
struct UpstreamTransaction {
    tx: Transaction,
    proof: UpstreamProof,
}
fn escaped(s: &str) -> String {
    s.replace('&', "&amp;")
        .replace('<', "&lt;")
        .replace('>', "&gt;")
        .replace('"', "&quot;")
        .replace('\'', "&#39;")
}
fn return_destination(client_id: &str) -> &'static str {
    match client_id {
        CLAUDE_CIMD => "Claude Code on this computer",
        ANTIGRAVITY_CIMD => "Google Antigravity",
        _ => "the requesting application on this computer",
    }
}

fn consent_page(
    service: &str,
    name: &str,
    client_id: &str,
    scopes: &[String],
    ticket: &str,
) -> String {
    let service = escaped(service);
    let (client, identity_label) = if client_id == CLAUDE_CIMD {
        ("Claude Code".to_owned(), "Published client ID")
    } else if client_id == ANTIGRAVITY_CIMD {
        ("Google Antigravity".to_owned(), "Published client ID")
    } else {
        let client = if name.trim().is_empty() {
            "Registered application".to_owned()
        } else {
            escaped(name)
        };
        (client, "Registration ID")
    };
    let requested = if scopes.is_empty() {
        "<p>No additional permissions requested.</p>".into()
    } else {
        let items = scopes
            .iter()
            .map(|scope| {
                let description = match scope.as_str() {
                    "openid" => "Confirm your identity",
                    "profile" => "Read your profile",
                    "email" => "Read your email address",
                    "offline_access" => "Maintain access after you leave",
                    _ => "",
                };
                format!("<li><code>{}</code> {description}</li>", escaped(scope))
            })
            .collect::<String>();
        format!("<ul>{items}</ul>")
    };
    let destination = return_destination(client_id);
    let client_id = escaped(client_id);
    format!(
        r#"<!doctype html>
<html lang="en"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width, initial-scale=1">
<title>Authorize access to {service}</title><link rel="stylesheet" href="/oauth/consent.css"></head>
<body><header><span aria-hidden="true">◆</span> {service}</header>
<main><h1>Authorize access to {service}</h1>
<p><strong>{client}</strong> is requesting access to your account.</p>
<details><summary>{identity_label}</summary><code>{client_id}</code></details>
<h2>Requested permissions</h2>{requested}
<p>After signing in, you’ll return to {destination}.</p>
<form method=post action='/oauth/consent'><input type=hidden name=ticket value='{ticket}'>
<button name=decision value=allow>Continue to sign in</button><button name=decision value=deny>Deny</button></form>
</main></body></html>"#
    )
}

fn cookie_name(key: &str) -> String {
    format!("__Host-emcp-{key}")
}
fn browser_matches(headers: &HeaderMap, key: &str, expected: &str) -> bool {
    let name = cookie_name(key);
    headers
        .get_all(header::COOKIE)
        .iter()
        .filter_map(|v| v.to_str().ok())
        .flat_map(|v| v.split(';'))
        .any(|v| v.trim().split_once('=') == Some((name.as_str(), expected)))
}
fn set_cookie(r: &mut Response, key: &str, value: &str) {
    r.headers_mut().append(
        header::SET_COOKIE,
        format!(
            "{}={value}; Path=/; Secure; HttpOnly; SameSite=Lax; Max-Age=600",
            cookie_name(key)
        )
        .parse()
        .unwrap(),
    );
}
async fn authorize(State(rt): Rt, Query(mut q): Query<Authorization>) -> Response {
    let c = &rt.config.framework.auth;
    if q.response_type != "code"
        || q.code_challenge_method != "S256"
        || !valid_challenge(&q.code_challenge)
        || q.resource.as_ref().is_some_and(|s| s != &c.resource)
    {
        return invalid();
    }
    q.resource = Some(c.resource.clone());
    let client = if matches!(q.client_id.as_str(), CLAUDE_CIMD | ANTIGRAVITY_CIMD) {
        fetch_metadata(&q.client_id).await
    } else {
        let id = q.client_id.clone();
        match broker(&rt).db(move |db| db.get_client(&id)).await {
            Ok(m) => m,
            Err(_) => return internal(),
        }
    };
    let Some(client) = client.filter(|m| m.accepts_redirect(&q.redirect_uri)) else {
        return invalid();
    };
    let scopes: Vec<String> = q
        .scope
        .as_ref()
        .map(|s| s.split_ascii_whitespace().map(str::to_owned).collect())
        .unwrap_or_else(|| c.scopes_supported.clone());
    if scopes.iter().any(|s| !c.scopes_supported.contains(s)) {
        return error(StatusCode::BAD_REQUEST, "invalid_scope");
    }
    let key = nonce();
    let cookie = nonce();
    let body = consent_page(
        display_name(&rt),
        &client.client_name,
        &q.client_id,
        &scopes,
        &key,
    );
    let tx = Transaction {
        request: q,
        scopes,
        cookie: cookie.clone(),
    };
    let handle = format!("consent:{key}");
    if broker(&rt)
        .db(move |db| db.put_pending(&handle, &tx, now() + 600, now()))
        .await
        .is_err()
    {
        return internal();
    }
    let mut r = Html(body).into_response();
    set_cookie(&mut r, &key, &cookie);
    r
}
fn finish(q: &Authorization, key: &str, value: &str, issuer: &str) -> Response {
    let mut url = Url::parse(&q.redirect_uri).expect("validated redirect");
    url.query_pairs_mut()
        .append_pair(key, value)
        .append_pair("iss", issuer);
    if let Some(ref s) = q.state {
        url.query_pairs_mut().append_pair("state", s);
    }
    Redirect::to(url.as_str()).into_response()
}
#[derive(Deserialize)]
struct Decision {
    ticket: String,
    decision: String,
}
async fn consent(State(rt): Rt, headers: HeaderMap, Form(d): Form<Decision>) -> Response {
    let b = broker(&rt);
    let handle = format!("consent:{}", d.ticket);
    let tx = match b
        .db(move |db| db.take_pending::<Transaction>(&handle, now()))
        .await
    {
        Ok(Some(tx)) => tx,
        Ok(None) => return invalid(),
        Err(_) => return internal(),
    };
    if !browser_matches(&headers, &d.ticket, &tx.cookie) {
        return invalid();
    }
    if d.decision != "allow" {
        return finish(
            &tx.request,
            "error",
            "access_denied",
            &issuer(&rt.config.framework.auth),
        );
    }
    let key = nonce();
    let cookie = tx.cookie.clone();
    let Ok((location, proof)) = b.upstream.start(&key, &tx.scopes) else {
        return internal();
    };
    let handle = format!("upstream:{key}");
    if b.db(move |db| {
        db.put_pending(
            &handle,
            &UpstreamTransaction { tx, proof },
            now() + 600,
            now(),
        )
    })
    .await
    .is_err()
    {
        return internal();
    }
    let mut r = Redirect::to(location.as_str()).into_response();
    set_cookie(&mut r, &key, &cookie);
    r
}
#[derive(Deserialize)]
struct Callback {
    state: String,
    code: Option<String>,
    iss: Option<String>,
    error: Option<String>,
}
async fn callback(State(rt): Rt, headers: HeaderMap, Query(q): Query<Callback>) -> Response {
    let b = broker(&rt);
    let c = &rt.config.framework.auth;
    let handle = format!("upstream:{}", q.state);
    let p = match b
        .db(move |db| db.take_pending::<UpstreamTransaction>(&handle, now()))
        .await
    {
        Ok(Some(p)) => p,
        Ok(None) => return invalid(),
        Err(_) => return internal(),
    };
    if !browser_matches(&headers, &q.state, &p.tx.cookie)
        || q.iss.as_ref().is_some_and(|s| s != &c.issuer)
    {
        return invalid();
    }
    let req = &p.tx.request;
    if q.error.is_some() {
        return finish(req, "error", "access_denied", &issuer(c));
    }
    let Some(code) = q.code else { return invalid() };
    let Ok(identity) = b
        .upstream
        .exchange(rt.auth.as_ref().unwrap(), c, &code, &p.proof)
        .await
    else {
        return error(StatusCode::BAD_GATEWAY, "upstream_authentication_failed");
    };
    let grant = BrokerGrant {
        client_id: req.client_id.clone(),
        resource: c.resource.clone(),
        subject: identity.subject,
        issuer: identity.issuer,
        scopes: p
            .tx
            .scopes
            .into_iter()
            .filter(|s| identity.scopes.contains(s))
            .collect(),
        claims: identity.claims,
    };
    let code = nonce();
    let response = finish(req, "code", &code, &issuer(c));
    let request = p.tx.request;
    if b.db(move |db| {
        db.put_code(
            &code,
            &grant,
            &request.redirect_uri,
            &request.code_challenge,
            now() + 90,
            now(),
        )
    })
    .await
    .is_err()
    {
        return internal();
    }
    response
}
#[derive(Deserialize)]
struct TokenRequest {
    grant_type: String,
    client_id: String,
    code: Option<String>,
    code_verifier: Option<String>,
    redirect_uri: Option<String>,
    resource: Option<String>,
    refresh_token: Option<String>,
    scope: Option<String>,
}
async fn token(State(rt): Rt, Form(q): Form<TokenRequest>) -> Response {
    let b = broker(&rt);
    let pair = match q.grant_type.as_str() {
        "authorization_code" => {
            let (Some(code), Some(verifier), Some(redirect)) =
                (q.code, q.code_verifier, q.redirect_uri)
            else {
                return invalid();
            };
            b.db(move |store| {
                store.redeem_code(
                    &code,
                    &q.client_id,
                    &redirect,
                    &verifier,
                    q.resource.as_deref(),
                    now(),
                    900,
                    86400 * 30,
                )
            })
            .await
        }
        "refresh_token" => {
            let Some(refresh) = q.refresh_token else {
                return invalid();
            };
            let scopes: Option<Vec<String>> = q
                .scope
                .map(|s| s.split_ascii_whitespace().map(str::to_owned).collect());
            b.db(move |store| {
                store.rotate_refresh(
                    &refresh,
                    &q.client_id,
                    q.resource.as_deref(),
                    scopes.as_deref(),
                    now(),
                    900,
                    86400 * 30,
                )
            })
            .await
        }
        _ => return error(StatusCode::BAD_REQUEST, "unsupported_grant_type"),
    };
    match pair {
        Ok(Some(p)) => {
            let mut v = json!({"access_token":p.access_token,"token_type":"Bearer","scope":p.scopes.join(" "),"expires_in":p.expires_in});
            if let Some(refresh) = p.refresh_token {
                v["refresh_token"] = refresh.into()
            }
            Json(v).into_response()
        }
        Ok(None) => error(StatusCode::BAD_REQUEST, "invalid_grant"),
        Err(_) => internal(),
    }
}

#[cfg(test)]
mod consent_tests {
    use super::*;

    #[test]
    fn only_the_verified_claude_client_is_described_as_the_claude_destination() {
        let agy = consent_page("Parts Catalog", "", ANTIGRAVITY_CIMD, &[], "ticket");
        assert!(agy.contains("return to Google Antigravity"));
        assert!(agy.contains("Published client ID") && agy.contains(ANTIGRAVITY_CIMD));
        let official = consent_page("Parts Catalog", "Claude Code", CLAUDE_CIMD, &[], "ticket");
        assert!(official.contains("return to Claude Code on this computer"));
        assert!(official.contains("Published client ID") && official.contains(CLAUDE_CIMD));
        let registered = consent_page("A & B", "Claude Code", "emcp_client_123", &[], "ticket");
        assert!(registered.contains("A &amp; B") && registered.contains("emcp_client_123"));
        assert!(registered.contains("return to the requesting application on this computer"));
        assert!(!registered.contains("Published client ID"));
    }
}
