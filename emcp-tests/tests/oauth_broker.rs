//! Exercise both browser redirects and both code exchanges against a local WorkOS issuer.
//! Browser requests to the configured public ledger origin are delivered to the test listener.
use aws_lc_rs::{
    digest::{SHA256, digest},
    rand::SystemRandom,
    signature::{ECDSA_P256_SHA256_FIXED_SIGNING, EcdsaKeyPair, KeyPair},
};
use axum::{
    Json, Router,
    extract::{Form, Query, State},
    response::Redirect,
    routing::{get, post},
};
use base64::{Engine, engine::general_purpose::URL_SAFE_NO_PAD as B64};
use emcp::*;
use emcp_testkit::{TestConfig, TestServer};
use jsonwebtoken::{Algorithm, EncodingKey, Header, encode, get_current_timestamp};
use reqwest::{Client, Response};
use std::{
    collections::HashMap,
    sync::{Arc, Mutex},
};

const ORIGIN: &str = "https://ledger.example.org";
const RESOURCE: &str = "https://ledger.example.org/mcp";
const CALLBACK: &str = "https://ledger.example.org/oauth/workos/callback";
const METADATA_ID: &str = "https://ledger.example.org/oauth/workos/client-metadata.json";
const NATIVE_REDIRECT: &str = "http://localhost:54321/callback";
const VERIFIER: &str = "dBjftJeZ4CVP-mB92K27uhbUJU1p1r_wW1gFWFOEjXk";

type Fields = HashMap<String, String>;

fn challenge(value: &str) -> String {
    B64.encode(digest(&SHA256, value.as_bytes()).as_ref())
}

struct WhoAmI;
impl Handler for WhoAmI {
    type Input = Value;
    type Output = Value;
    const NAME: &'static str = "whoami";
    const DESCRIPTION: &'static str = "Return the signed-in user";
    const SESSION: SessionUse = SessionUse::None;
    async fn call(&self, ctx: &RequestContext, _: Value) -> AppResult<Value> {
        let p = ctx.principal();
        Ok(json!({"subject":p.subject,"scopes":p.scopes,"email":p.claims["email"]}))
    }
}

fn app() -> App {
    AppBuilder::new(AppIdentity {
        name: "ledger",
        version: "1",
        env_prefix: "LEDGER",
        config_file: "test.yaml",
        data_dir: "./data",
    })
    .handler(WhoAmI)
    .build()
    .unwrap()
}

struct Provider {
    url: String,
    signing_key: EncodingKey,
    jwks: Value,
    pending: Mutex<Fields>,
    wrong_nonce: bool,
}

impl Provider {
    async fn start(wrong_nonce: bool) -> Arc<Self> {
        let key =
            EcdsaKeyPair::generate_pkcs8(&ECDSA_P256_SHA256_FIXED_SIGNING, &SystemRandom::new())
                .unwrap();
        let pk = EcdsaKeyPair::from_pkcs8(&ECDSA_P256_SHA256_FIXED_SIGNING, key.as_ref()).unwrap();
        let point = pk.public_key().as_ref();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let provider = Arc::new(Self {
            url: format!("http://{}", listener.local_addr().unwrap()),
            signing_key: EncodingKey::from_ec_der(key.as_ref()),
            jwks: json!({"keys":[{"kty":"EC","kid":"k1","crv":"P-256","alg":"ES256","x":B64.encode(&point[1..33]),"y":B64.encode(&point[33..])}]}),
            pending: Mutex::new(Fields::new()),
            wrong_nonce,
        });
        let routes = Router::new()
            .route("/oauth2/authorize", get(authorize))
            .route("/oauth2/token", post(exchange))
            .route(
                "/jwks",
                get(|State(p): State<Arc<Self>>| async move { Json(p.jwks.clone()) }),
            )
            .with_state(provider.clone());
        tokio::spawn(async move { axum::serve(listener, routes).await.unwrap() });
        provider
    }

    fn config(&self, broker_settings: &str) -> TestConfig {
        TestConfig::default().yaml(&format!(
            "auth:\n  enabled: true\n  provider: workos\n  issuer: {0}\n  jwks_url: {0}/jwks\n  resource: {RESOURCE}\n  broker:\n    enabled: true\n{broker_settings}", self.url
        ))
    }

    async fn ledger(&self) -> TestServer {
        TestServer::start(app(), self.config("    display_name: Parts Catalog\n")).await
    }
}

async fn authorize(State(p): State<Arc<Provider>>, Query(q): Query<Fields>) -> Redirect {
    assert_eq!(q["redirect_uri"], CALLBACK);
    assert_eq!(q["client_id"], METADATA_ID);
    assert_eq!(q["code_challenge_method"], "S256");
    assert!(q["scope"].split(' ').any(|s| s == "openid"));
    assert_ne!(q["state"], "native-state");
    assert_ne!(q["code_challenge"], challenge(VERIFIER));
    let mut cb = Url::parse(CALLBACK).unwrap();
    cb.query_pairs_mut().extend_pairs([
        ("code", "workos-code"),
        ("state", &q["state"]),
        ("iss", &p.url),
    ]);
    *p.pending.lock().unwrap() = q;
    Redirect::to(cb.as_str())
}

async fn exchange(State(p): State<Arc<Provider>>, Form(form): Form<Fields>) -> Json<Value> {
    let q = std::mem::take(&mut *p.pending.lock().unwrap());
    assert_eq!(form["code"], "workos-code");
    assert_eq!(form["redirect_uri"], CALLBACK);
    assert_eq!(form["client_id"], METADATA_ID);
    assert!(!form.contains_key("client_secret"));
    assert_eq!(challenge(&form["code_verifier"]), q["code_challenge"]);
    let now = get_current_timestamp();
    let nonce = if p.wrong_nonce {
        "unrelated-transaction"
    } else {
        &q["nonce"]
    };
    let claims = json!({"iss":p.url,"sub":"alice","aud":METADATA_ID,"nonce":nonce,
        "iat":now,"exp":now+300,"email":"alice@example.org"});
    let mut h = Header::new(Algorithm::ES256);
    h.kid = Some("k1".into());
    Json(
        json!({"access_token":"workos-access","id_token":encode(&h,&claims,&p.signing_key).unwrap(),
        "scope":"openid email offline_access","token_type":"Bearer"}),
    )
}

fn fields(url: &Url) -> Fields {
    url.query_pairs().into_owned().collect()
}

fn location(r: &Response) -> Url {
    assert!(
        r.status().is_redirection(),
        "expected browser redirect, got {}",
        r.status()
    );
    Url::parse(r.headers()["location"].to_str().unwrap()).unwrap()
}

fn local(s: &TestServer, public_url: &str) -> String {
    format!("{}{}", s.base_url, public_url.strip_prefix(ORIGIN).unwrap())
}

async fn post_form(http: &Client, target: &str, fields: &[(&str, &str)]) -> Response {
    let body = url::form_urlencoded::Serializer::new(String::new())
        .extend_pairs(fields.iter().copied())
        .finish();
    http.post(target)
        .header("content-type", "application/x-www-form-urlencoded")
        .body(body)
        .send()
        .await
        .unwrap()
}

struct Browser {
    client_id: String,
    authorize: Url,
    token: String,
}

async fn discover(http: &Client, s: &TestServer) -> Browser {
    let get = |path: &str| http.get(format!("{}{path}", s.base_url));
    let prm: Value = get("/.well-known/oauth-protected-resource/mcp")
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(prm["resource"], RESOURCE);
    assert_eq!(prm["authorization_servers"], json!([ORIGIN]));
    let supported = prm["scopes_supported"].as_array().unwrap();
    for name in ["openid", "profile", "email", "offline_access"] {
        assert!(supported.contains(&json!(name)));
    }
    let md: Value = get("/.well-known/oauth-authorization-server")
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(md["issuer"], ORIGIN);
    let upstream_doc: Value = http
        .get(local(s, METADATA_ID))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(upstream_doc["client_id"], METADATA_ID);
    assert_eq!(upstream_doc["client_name"], "Parts Catalog");
    assert_eq!(upstream_doc["redirect_uris"], json!([CALLBACK]));
    let registered = http.post(local(s,md["registration_endpoint"].as_str().unwrap())).json(&json!({
        "client_name":"Trial client","grant_types":["authorization_code","refresh_token"],"response_types":["code"],
        "token_endpoint_auth_method":"none","redirect_uris":[NATIVE_REDIRECT]
    })).send().await.unwrap();
    assert!(registered.status().is_success());
    let client_id = registered.json::<Value>().await.unwrap()["client_id"]
        .as_str()
        .unwrap()
        .to_owned();
    let mut target = Url::parse(&local(s, md["authorization_endpoint"].as_str().unwrap())).unwrap();
    target.query_pairs_mut().extend_pairs([
        ("response_type", "code"),
        ("client_id", &client_id),
        ("redirect_uri", NATIVE_REDIRECT),
        ("state", "native-state"),
        ("scope", "openid email profile offline_access"),
        ("resource", RESOURCE),
        ("code_challenge", &challenge(VERIFIER)),
        ("code_challenge_method", "S256"),
    ]);
    Browser {
        client_id,
        authorize: target,
        token: local(s, md["token_endpoint"].as_str().unwrap()),
    }
}

fn browser_cookie(response: &Response) -> String {
    let cookie = response.headers()["set-cookie"].to_str().unwrap();
    assert!(cookie.starts_with("__Host-"));
    for attribute in ["Secure", "HttpOnly", "SameSite=Lax", "Path=/"] {
        assert!(cookie.contains(attribute));
    }
    cookie.split(';').next().unwrap().to_string()
}

async fn complete_signin(http: &Client, ledger: &TestServer, browser: &Browser) -> Response {
    let consent = http.get(browser.authorize.clone()).send().await.unwrap();
    assert_eq!(consent.status(), 200);
    let policy = consent.headers()["content-security-policy"]
        .to_str()
        .unwrap();
    assert!(policy.contains("style-src 'self'") && policy.contains("frame-ancestors 'none'"));
    assert!(!policy.contains("unsafe-inline"));
    let css = http
        .get(format!("{}/oauth/consent.css", ledger.base_url))
        .send()
        .await
        .unwrap();
    assert_eq!(css.status(), 200);
    assert!(
        css.headers()["content-type"]
            .to_str()
            .unwrap()
            .starts_with("text/css")
    );
    assert!(css.text().await.unwrap().contains(":focus-visible"));
    let cookie = browser_cookie(&consent);
    let html = consent.text().await.unwrap();
    assert!(
        html.contains("Trial client")
            && html.contains("profile")
            && html.contains("the requesting application on this computer")
    );
    assert!(html.contains("<h1>Authorize access to Parts Catalog</h1>"));
    assert!(html.contains(r#"<link rel="stylesheet" href="/oauth/consent.css">"#));
    assert!(html.contains("Registration ID") && html.contains(&browser.client_id));
    assert!(html.contains("Read your email address") && html.contains("value=deny"));
    assert!(!html.contains("Published client ID"));
    for raw_callback in ["localhost", "127.0.0.1", "[::1]", "54321", NATIVE_REDIRECT] {
        assert!(
            !html.contains(raw_callback),
            "sign-in HTML exposed the native callback"
        );
    }
    let ticket = html
        .split("name=ticket value='")
        .nth(1)
        .unwrap()
        .split('\'')
        .next()
        .unwrap();
    let approve = http
        .post(format!("{}/oauth/consent", ledger.base_url))
        .header("cookie", cookie)
        .header("content-type", "application/x-www-form-urlencoded")
        .body(format!("ticket={ticket}&decision=allow"))
        .send()
        .await
        .unwrap();
    let upstream_browser_cookie = browser_cookie(&approve);
    let workos_login = location(&approve);
    assert_eq!(fields(&workos_login)["redirect_uri"], CALLBACK);
    assert!(!workos_login.as_str().contains("54321"));
    let callback = location(&http.get(workos_login).send().await.unwrap());
    http.get(local(ledger, callback.as_str()))
        .header("cookie", upstream_browser_cookie)
        .send()
        .await
        .unwrap()
}

emcp_testkit::backend_cases!(workos_browser_grant_reaches_rest_and_mcp_then_rotates);
async fn workos_browser_grant_reaches_rest_and_mcp_then_rotates() {
    let p = Provider::start(false).await;
    let ledger = p.ledger().await;
    let http = Client::builder()
        .redirect(reqwest::redirect::Policy::none())
        .build()
        .unwrap();
    let browser = discover(&http, &ledger).await;
    let result = location(&complete_signin(&http, &ledger, &browser).await);
    assert!(result.as_str().starts_with(&format!("{NATIVE_REDIRECT}?")));
    let q = fields(&result);
    assert_eq!(q["state"], "native-state");
    assert_eq!(q["iss"], ORIGIN);
    assert_ne!(q["code"], "workos-code");
    let redeem = [
        ("grant_type", "authorization_code"),
        ("client_id", &browser.client_id),
        ("redirect_uri", NATIVE_REDIRECT),
        ("code", &q["code"]),
        ("code_verifier", VERIFIER),
        ("resource", RESOURCE),
    ];
    let r = post_form(&http, &browser.token, &redeem).await;
    assert_eq!(r.status(), 200);
    let tokens: Value = r.json().await.unwrap();
    let access = tokens["access_token"].as_str().unwrap();
    assert_ne!(access, "workos-access");
    assert_eq!(tokens["scope"], "openid email offline_access");
    let again = post_form(&http, &browser.token, &redeem).await;
    assert_eq!(again.status(), 400);
    let r = http
        .post(format!("{}/v1/whoami", ledger.base_url))
        .bearer_auth(access)
        .json(&json!({}))
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), 200);
    let expected = json!({"subject":"alice","scopes":["openid","email","offline_access"],"email":"alice@example.org"});
    assert_eq!(r.json::<Value>().await.unwrap(), expected);
    let refresh = tokens["refresh_token"].as_str().unwrap();
    let r = post_form(
        &http,
        &browser.token,
        &[
            ("grant_type", "refresh_token"),
            ("client_id", &browser.client_id),
            ("resource", RESOURCE),
            ("refresh_token", refresh),
        ],
    )
    .await;
    assert_eq!(r.status(), 200);
    let rotated: Value = r.json().await.unwrap();
    assert_ne!(rotated["refresh_token"].as_str().unwrap(), refresh);
    let authorization = format!("Bearer {}", rotated["access_token"].as_str().unwrap());
    let mcp = ledger
        .mcp_with_headers(&[("authorization", &authorization)])
        .await;
    assert_eq!(
        mcp.call("whoami", json!({}), Default::default()).await["structuredContent"],
        expected
    );
    ledger.stop().await;
}

emcp_testkit::backend_cases!(validly_signed_workos_token_from_another_nonce_is_refused);
async fn validly_signed_workos_token_from_another_nonce_is_refused() {
    let p = Provider::start(true).await;
    let ledger = p.ledger().await;
    let http = Client::builder()
        .redirect(reqwest::redirect::Policy::none())
        .build()
        .unwrap();
    let browser = discover(&http, &ledger).await;
    let result = complete_signin(&http, &ledger, &browser).await;
    assert_eq!(result.status(), 502);
    assert!(result.headers().get("location").is_none());
    assert_eq!(
        result.json::<Value>().await.unwrap()["error"],
        "upstream_authentication_failed"
    );
    ledger.stop().await;
}

#[tokio::test]
async fn empty_display_name_is_refused_and_omitting_it_uses_app_identity() {
    let p = Provider::start(false).await;
    let s = TestServer::start(app(), p.config("")).await;
    let doc = s
        .rest()
        .get("/oauth/workos/client-metadata.json", None)
        .await;
    assert_eq!(doc.0, 200);
    assert_eq!(doc.1["client_name"], "ledger");
    let db = s.db();
    s.stop().await;
    let err = TestServer::try_start_with_db(app(), db, p.config("    display_name: '  '\n"))
        .await
        .err()
        .expect("blank broker name accepted");
    assert!(err.config_errors.iter().any(
        |e| matches!(e, ConfigError::Invalid { key, .. } if key == "auth.broker.display_name")
    ));
}
