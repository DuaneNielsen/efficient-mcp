//! Resource-server discovery, access-token verification and application authorization.
use crate::{
    AppError, AuthConfig, ErrorCode, RequestId, handler::Entry, rest::error_response,
    runtime::Runtime,
};
use axum::{
    Json,
    extract::{Request, State},
    middleware::Next,
    response::{IntoResponse, Response},
};
use http::{HeaderMap, StatusCode, header};
use jsonwebtoken::{
    Algorithm, DecodingKey, Validation, decode, decode_header,
    jwk::{Jwk, JwkSet, KeyOperations, PublicKeyUse},
};
use serde_json::{Value, json};
use std::{
    sync::Arc,
    time::{Duration, Instant},
};
use tokio::sync::Mutex;
use url::Url;

#[derive(Debug, Clone)]
pub struct ApiTokenIdentity { pub id: String, pub label: String }

#[derive(Clone)]
pub struct Principal {
    pub api_token: Option<ApiTokenIdentity>,
    pub authenticated: bool,
    pub subject: String,
    pub issuer: String,
    pub scopes: Vec<String>,
    pub claims: Value,
}

impl Principal {
    pub fn local(subject: impl Into<String>) -> Self {
        Self { api_token: None, authenticated: false, subject: subject.into(), issuer: String::new(), scopes: vec![], claims: json!({}) }
    }
    pub fn has_scope(&self, scope: &str) -> bool {
        !self.authenticated || self.scopes.iter().any(|s| s == scope)
    }
}

pub struct ToolCall<'a> {
    pub name: &'a str,
    pub input: &'a Value,
}

pub enum AuthDecision {
    Allow,
    /// Deny with the standard FORBIDDEN code.
    Deny(String),
    /// Deny with a validated application code and optional redaction-safe wire details.
    DenyWithCode { code: ErrorCode, message: String, details: Option<Value> },
}

/// Result of an application-provided fallback REST authenticator (`AppBuilder::rest_authenticator`).
pub enum RestAuthOutcome {
    /// No fallback credential was present or valid; proceed with standard anonymous/challenge handling.
    Anonymous,
    /// Request authenticated as the returned [`Principal`].
    Authenticated(Principal),
    /// Reject the request immediately with the given HTTP status, error code and message.
    Reject { status: StatusCode, code: &'static str, message: String },
}

pub(crate) type RestAuthenticator = Arc<
    dyn Fn(http::Method, http::Uri, HeaderMap) -> futures::future::BoxFuture<'static, RestAuthOutcome>
        + Send
        + Sync,
>;

pub(crate) type McpObserver = Arc<
    dyn Fn(Arc<Principal>, &'static str) -> futures::future::BoxFuture<'static, ()>
        + Send
        + Sync,
>;

pub(crate) type Authorizer = Arc<dyn Fn(&Principal, &ToolCall) -> AuthDecision + Send + Sync>;
pub(crate) fn authorize(
    rt: &Runtime,
    principal: &Principal,
    entry: &Entry,
    input: &Value,
) -> Option<AppError> {
    let call = ToolCall {
        name: entry.tool_name.as_deref().unwrap_or(entry.name),
        input,
    };
    let error = match rt.authorizer.as_ref()?(principal, &call) {
        AuthDecision::Allow => return None,
        AuthDecision::Deny(message) => AppError::domain(ErrorCode::new("FORBIDDEN"), message),
        AuthDecision::DenyWithCode { code, message, details } => {
            let error = AppError::domain(code, message);
            match details {
                Some(details) => error.with_details(details),
                None => error,
            }
        }
    };
    Some(error.with_http_status(StatusCode::FORBIDDEN))
}

// Custom HTTP handlers can build their context using only their shared state and headers.
// Scope identity to the current HTTP future. MCP dispatch runs in rmcp's own task and uses Parts.
tokio::task_local! { pub(crate) static HTTP_PRINCIPAL: Arc<Principal>; }

const METADATA: &str = "/.well-known/oauth-protected-resource";
const COOLDOWN: Duration = Duration::from_secs(30);

pub(crate) fn endpoint(value: &str) -> bool {
    Url::parse(value).is_ok_and(|u| {
        u.has_host()
            && matches!(u.scheme(), "http" | "https")
            && u.username().is_empty()
            && u.password().is_none()
            && u.fragment().is_none()
    })
}

pub(crate) fn config_errors(c: &AuthConfig) -> Vec<(&'static str, &'static str)> {
    let mut errors = Vec::new();
    for (key, value) in [
        ("auth.issuer", &c.issuer),
        ("auth.resource", &c.resource),
        ("auth.jwks_url", &c.jwks_url),
    ] {
        if (key == "auth.issuer" || !value.is_empty())
            && (!endpoint(value) || (key != "auth.jwks_url" && value.contains('?')))
        {
            errors.push((key, "expected an absolute HTTP(S) endpoint"));
        }
    }
    if c.audience.iter().any(|s| s.trim().is_empty()) {
        errors.push(("auth.audience", "expected a token audience"));
    }
    if c.algorithms.is_empty()
        || c.algorithms
            .iter()
            .any(|s| s.starts_with("HS") || s.parse::<Algorithm>().is_err())
    {
        errors.push((
            "auth.algorithms",
            "expected asymmetric JWT signing algorithms",
        ));
    }
    if c.protect
        .iter()
        .any(|s| !matches!(s.as_str(), "rest" | "mcp"))
    {
        errors.push(("auth.protect", "expected rest or mcp"));
    }
    for (key, scopes) in [
        ("auth.required_scopes", &c.required_scopes),
        ("auth.scopes_supported", &c.scopes_supported),
    ] {
        if scopes.iter().any(|s| {
            s.is_empty()
                || !s
                    .bytes()
                    .all(|b| matches!(b, 0x21 | 0x23..=0x5b | 0x5d..=0x7e))
        }) {
            errors.push((key, "scope names must be OAuth scope tokens"));
        }
    }
    if c.clock_skew_secs > 86400 {
        errors.push(("auth.clock_skew_secs", "expected at most one day"));
    }
    if c.jwks_cache_secs == 0 {
        errors.push(("auth.jwks_cache_secs", "expected a positive cache lifetime"));
    }
    errors
}

#[derive(Default)]
struct Cache {
    keys: Option<(Instant, JwkSet)>,
    last_miss: Option<Instant>,
    last_failure: Option<Instant>,
}

#[derive(Default)]
pub(crate) struct Verifier {
    client: reqwest::Client,
    cache: Mutex<Cache>,
}

impl Verifier {
    async fn fetch<T: serde::de::DeserializeOwned>(&self, url: &str) -> Option<T> {
        self.client
            .get(url)
            .timeout(Duration::from_secs(5))
            .send()
            .await
            .ok()?
            .error_for_status()
            .ok()?
            .json()
            .await
            .ok()
    }

    async fn discovery(&self, c: &AuthConfig) -> Option<Value> {
        let issuer = Url::parse(&c.issuer).ok()?;
        let oidc = format!(
            "{}/.well-known/openid-configuration",
            c.issuer.trim_end_matches('/')
        );
        let oauth = format!(
            "{}/.well-known/oauth-authorization-server{}",
            issuer.origin().ascii_serialization(),
            issuer.path().trim_end_matches('/')
        );
        for url in [oauth, oidc] {
            if let Some(doc) = self.fetch::<Value>(&url).await
                && doc["issuer"].as_str() == Some(&c.issuer)
            {
                return Some(doc);
            }
        }
        None
    }

    async fn keys(&self, c: &AuthConfig) -> Option<JwkSet> {
        if !c.jwks_url.is_empty() { return self.fetch(&c.jwks_url).await; }
        let doc = self.discovery(c).await?;
        self.fetch(doc["jwks_uri"].as_str().filter(|s| endpoint(s))?).await
    }

    async fn key(&self, c: &AuthConfig, kid: &str) -> Option<Jwk> {
        // Serialize cache misses, including initial discovery, so concurrent requests share a fetch.
        let mut cache = self.cache.lock().await;
        if let Some((at, keys)) = &cache.keys
            && at.elapsed().as_secs() < c.jwks_cache_secs.min(86400)
        {
            if let Some(key) = keys.find(kid) {
                return Some(key.clone());
            }
            if cache.last_miss.is_some_and(|t| t.elapsed() < COOLDOWN) {
                return None;
            }
            cache.last_miss = Some(Instant::now());
        }
        if cache.last_failure.is_some_and(|t| t.elapsed() < COOLDOWN) {
            return None;
        }
        let Some(keys) = self.keys(c).await else {
            cache.last_failure = Some(Instant::now());
            return None;
        };
        let key = keys.find(kid).cloned();
        if key.is_none() {
            cache.last_miss = Some(Instant::now());
        }
        cache.keys = Some((Instant::now(), keys));
        key
    }

    pub(crate) async fn verify(&self, c: &AuthConfig, token: &str, headers: &HeaderMap) -> Option<Principal> {
        let header = decode_header(token).ok()?;
        if !c
            .algorithms
            .iter()
            .any(|s| s.parse::<Algorithm>().ok() == Some(header.alg))
        {
            return None;
        }
        let key = self.key(c, header.kid.as_deref()?).await?;
        if key
            .common
            .public_key_use
            .as_ref()
            .is_some_and(|u| *u != PublicKeyUse::Signature)
            || key
                .common
                .key_operations
                .as_ref()
                .is_some_and(|ops| !ops.contains(&KeyOperations::Verify))
            || key
                .common
                .key_algorithm
                .is_some_and(|alg| alg.to_string().parse::<Algorithm>().ok() != Some(header.alg))
        {
            return None;
        }
        let mut v = Validation::new(header.alg);
        v.set_required_spec_claims(&["exp", "iss", "aud", "sub"]);
        v.set_issuer(&[&c.issuer]);
        if c.audience.is_empty() {
            v.set_audience(&[resource(c, headers)]);
        } else {
            v.set_audience(&c.audience);
        }
        v.validate_nbf = true;
        v.leeway = c.clock_skew_secs;
        let claims = decode::<Value>(token, &DecodingKey::from_jwk(&key).ok()?, &v)
            .ok()?
            .claims;
        if claims["iss"].as_str()? != c.issuer {
            return None;
        }
        let subject = c.subject(&claims)?.to_owned();
        let scopes = if let Some(s) = claims["scope"].as_str() {
            s.split_ascii_whitespace().map(str::to_owned).collect()
        } else {
            claims["scp"]
                .as_array()
                .into_iter()
                .flatten()
                .filter_map(Value::as_str)
                .map(str::to_owned)
                .collect()
        };
        Some(Principal {
            api_token: None,
            authenticated: true,
            subject,
            issuer: c.identity_issuer().to_owned(),
            scopes,
            claims,
        })
    }
}

fn resource(c: &AuthConfig, headers: &HeaderMap) -> String {
    if !c.resource.is_empty() {
        return c.resource.clone();
    }
    let host = headers
        .get(header::HOST)
        .and_then(|s| s.to_str().ok())
        .and_then(|s| s.parse::<http::uri::Authority>().ok())
        .filter(|s| !s.as_str().contains('@'));
    format!(
        "http://{}",
        host.as_ref().map_or("localhost", |h| h.as_str())
    )
}

pub(crate) async fn metadata(State(rt): State<Arc<Runtime>>, headers: HeaderMap) -> Json<Value> {
    let c = &rt.config.framework.auth;
    Json(
        json!({"resource": resource(c, &headers), "authorization_servers": [c.issuer],
        "scopes_supported": c.scopes_supported, "bearer_methods_supported": ["header"]}),
    )
}

pub(crate) fn metadata_path(resource: &str) -> String {
    let path = Url::parse(resource)
        .ok()
        .map(|u| u.path().trim_end_matches('/').to_owned())
        .unwrap_or_default();
    format!("{METADATA}{path}")
}

pub(crate) fn anonymous_request(req: &Request) -> bool {
    req.extensions().get::<Arc<Principal>>().is_some_and(|p| !p.authenticated)
}

pub(crate) fn handler_challenge(rt: &Runtime, headers: &HeaderMap, name: &str) -> Response {
    challenge(rt, headers, None, Some(name))
}

fn challenge(rt: &Runtime, headers: &HeaderMap, error: Option<&str>, handler: Option<&str>) -> Response {
    let c = &rt.config.framework.auth;
    let resource = resource(c, headers);
    let origin = Url::parse(&resource)
        .map(|u| u.origin().ascii_serialization())
        .unwrap_or_else(|_| "http://localhost".into());
    let mut value = format!(
        "Bearer resource_metadata=\"{origin}{}\"",
        metadata_path(&resource)
    );
    if !c.required_scopes.is_empty() {
        value.push_str(&format!(", scope=\"{}\"", c.required_scopes.join(" ")));
    }
    if let Some(e) = error {
        value.push_str(&format!(", error=\"{e}\""));
    }
    let e = match error {
        Some("insufficient_scope") => AppError::domain(
            ErrorCode::new("INSUFFICIENT_SCOPE"),
            "required scope missing",
        )
        .with_http_status(StatusCode::FORBIDDEN),
        Some(_) => AppError::domain(ErrorCode::new("INVALID_TOKEN"), "invalid bearer token")
            .with_http_status(StatusCode::UNAUTHORIZED),
        None => AppError::domain(ErrorCode::new("UNAUTHORIZED"), "bearer token required")
            .with_http_status(StatusCode::UNAUTHORIZED),
    };
    let e = match handler {
        Some(name) => e.with_details(json!({"handler": name})),
        None => e,
    };
    let rid = headers
        .get("x-request-id")
        .and_then(|h| h.to_str().ok())
        .map(RequestId::supplied)
        .unwrap_or_else(RequestId::generate);
    let mut response = error_response(rt, &e, rid.as_str(), None);
    response.headers_mut().insert(
        header::WWW_AUTHENTICATE,
        value.parse().expect("validated OAuth challenge"),
    );
    response
}

pub(crate) async fn authenticate_rest(
    State(rt): State<Arc<Runtime>>,
    req: Request,
    next: Next,
) -> Response {
    authenticate_inner(rt, req, next, true).await
}

pub(crate) async fn authenticate(
    State(rt): State<Arc<Runtime>>,
    req: Request,
    next: Next,
) -> Response {
    authenticate_inner(rt, req, next, false).await
}

async fn authenticate_inner(
    rt: Arc<Runtime>,
    mut req: Request,
    next: Next,
    allow_rest_fallback: bool,
) -> Response {
    let c = &rt.config.framework.auth;
    if req.headers().get_all(header::AUTHORIZATION).iter().count() > 1 {
        return challenge(&rt, req.headers(), Some("invalid_token"), None);
    }
    let Some(raw) = req.headers_mut().remove(header::AUTHORIZATION) else {
        if allow_rest_fallback
            && let Some(fallback) = &rt.rest_authenticator
        {
            match fallback(req.method().clone(), req.uri().clone(), req.headers().clone()).await {
                RestAuthOutcome::Authenticated(p) => {
                    match crate::gateway::revoked(c, &p).await {
                        Ok(false) => {}
                        Ok(true) => return challenge(&rt, req.headers(), Some("invalid_token"), None),
                        Err(()) => return StatusCode::SERVICE_UNAVAILABLE.into_response(),
                    }
                    let principal = Arc::new(p);
                    req.extensions_mut().insert(principal.clone());
                    return HTTP_PRINCIPAL.scope(principal, next.run(req)).await;
                }
                RestAuthOutcome::Reject { status, code, message } => {
                    let e = AppError::domain(ErrorCode::new(code), message).with_http_status(status);
                    let rid = req
                        .headers()
                        .get("x-request-id")
                        .and_then(|h| h.to_str().ok())
                        .map(RequestId::supplied)
                        .unwrap_or_else(RequestId::generate);
                    return error_response(&rt, &e, rid.as_str(), None);
                }
                RestAuthOutcome::Anonymous => {}
            }
        }
        if c.mode == crate::AuthMode::Optional {
            let principal = Arc::new(Principal::local(&c.default_user));
            req.extensions_mut().insert(principal.clone());
            return HTTP_PRINCIPAL.scope(principal, next.run(req)).await;
        }
        return challenge(&rt, req.headers(), None, None);
    };
    let token = raw
        .to_str()
        .ok()
        .and_then(|v| v.split_once(' '))
        .filter(|(scheme, _)| scheme.eq_ignore_ascii_case("Bearer"));
    let principal = match token.map(|(_, t)| t.trim_start()) {
        Some(t) if c.api_tokens.enabled && t.starts_with(crate::api_tokens::PREFIX) => {
            let verified = crate::api_tokens::verify(&rt,t).await;
            if verified.is_none() { rt.metrics.cached_counter("emcp.auth.api_tokens.failed").add(1,&[]); }
            verified
        }
        Some(t) => rt.auth.as_ref().expect("protected route").verify(c,t,req.headers()).await,
        None => None,
    };
    if let Some(p) = principal {
        match crate::gateway::revoked(c, &p).await {
            Ok(false) => {}
            Ok(true) => return challenge(&rt, req.headers(), Some("invalid_token"), None),
            Err(()) => return StatusCode::SERVICE_UNAVAILABLE.into_response(),
        }
        if !c.required_scopes.iter().all(|s| p.scopes.contains(s)) {
            return challenge(&rt, req.headers(), Some("insufficient_scope"), None);
        }
        let principal = Arc::new(p);
        req.extensions_mut().insert(principal.clone());
        return HTTP_PRINCIPAL.scope(principal, next.run(req)).await;
    }
    challenge(&rt, req.headers(), Some("invalid_token"), None)
}


pub(crate) async fn doctor(c: &AuthConfig) -> bool {
    let verifier = Verifier::default();
    let doc = verifier.discovery(c).await;
    let metadata = doc.is_some();
    let doc = doc.unwrap_or(Value::Null);
    let jwks = if c.jwks_url.is_empty() {
        doc["jwks_uri"].as_str().filter(|s| endpoint(s))
    } else {
        Some(c.jwks_url.as_str())
    };
    let keys = match jwks {
        Some(uri) => verifier.fetch::<JwkSet>(uri).await.is_some_and(|set| !set.keys.is_empty()),
        None => false,
    };
    let registration = doc["registration_endpoint"].as_str().is_some_and(endpoint)
        || doc["client_id_metadata_document_supported"] == true;
    for (passed, label) in [(metadata, "issuer metadata"), (keys, "jwks_uri has signing keys"), (registration, "client registration")] {
        println!("{} {label}", if passed { "PASS" } else { "FAIL" });
    }
    if !registration {
        println!("clients cannot register themselves; enable CIMD and DCR at the provider (for WorkOS: Connect -> Configuration in the dashboard, dashboard-only)");
    }
    if c.gateway.enabled {
        println!("Gateway admission enabled for all HTTP routes");
        println!("Authorization server: {}", c.issuer);
        println!("Identity issuer: {}", c.identity_issuer());
        println!("Subject claim: {}", c.gateway.subject_claim);
        println!("Revocation snapshot configured: {}", !c.gateway.revocations_file.is_empty());
    } else { println!("Reminder: tokens must carry aud equal to a configured audience. For WorkOS, register the MCP URL as a Resource Indicator and set it as default."); }
    metadata && keys && registration
}
