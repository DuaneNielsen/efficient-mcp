//! Both HTTP transports use a disposable signing key and a loopback discovery server.
use aws_lc_rs::{
    rand::SystemRandom,
    signature::{ECDSA_P256_SHA256_FIXED_SIGNING, EcdsaKeyPair, KeyPair},
};
use axum::{Json, Router, routing::get};
use base64::{Engine, engine::general_purpose::URL_SAFE_NO_PAD as B64};
use emcp::*;
use emcp_testkit::{TestConfig, TestServer};
use jsonwebtoken::{Algorithm, EncodingKey, Header, encode, get_current_timestamp};
use std::sync::{
    Arc,
    atomic::{AtomicUsize, Ordering},
};

const RESOURCE: &str = "https://catalog.example";
const META: &str = "/.well-known/oauth-protected-resource";
const CHALLENGE: &str =
    "Bearer resource_metadata=\"https://catalog.example/.well-known/oauth-protected-resource\"";

struct Identify;
impl Handler for Identify {
    type Input = Value;
    type Output = Value;
    const NAME: &'static str = "identify";
    const DESCRIPTION: &'static str = "Return verified identity";
    const SESSION: SessionUse = SessionUse::None;
    async fn call(&self, ctx: &RequestContext, _: Value) -> AppResult<Value> {
        let p = ctx.principal();
        Ok(json!({"identity":[p.subject, p.issuer, p.scopes, p.claims["custom"], p.authenticated]}))
    }
}

struct Write;
impl Handler for Write {
    type Input = Value;
    type Output = Value;
    const NAME: &'static str = "write";
    const DESCRIPTION: &'static str = "Return the writer's identity";
    const SESSION: SessionUse = SessionUse::None;
    const REQUIRES_AUTH: bool = true;
    async fn call(&self, ctx: &RequestContext, _: Value) -> AppResult<Value> {
        Ok(json!({"writer": ctx.principal().subject, "authenticated": ctx.principal().authenticated}))
    }
}

struct Job;
impl Handler for Job {
    type Input = Value;
    type Output = Value;
    const NAME: &'static str = "job";
    const DESCRIPTION: &'static str = "Record the calling subject";
    const COMPLETION: Completion = Completion::LongRunning;
    const SESSION: SessionUse = SessionUse::None;
    async fn call(&self, ctx: &RequestContext, input: Value) -> AppResult<Value> {
        if input["large"] == true { return Ok(json!("é€".repeat(40_000))); }
        Ok(json!({"key":ctx.user_key("doc")}))
    }
}

fn app() -> App {
    AppBuilder::new(AppIdentity {
        name: "test",
        version: "1",
        env_prefix: "T",
        config_file: "test.yaml",
        data_dir: "./data",
    })
    .handler(Identify)
    .handler(Job)
    .tool_with_rest(Write, axum::http::Method::PUT, "/records/{id}")
    .http_router(|ctx| {
        Router::new().route(
            "/custom",
            get(move || async move { Json(json!(ctx.context().principal().subject)) }),
        )
    })
    .authorizer(|p, c| {
        if let Some(token) = &p.api_token {
            if token.label != "runner" || token.id.is_empty() || !matches!(c.name,"identify"|"write"|"list_api_tokens") {
                return AuthDecision::DenyWithCode {
                    code: ErrorCode::new("RUNNER_TOKEN_FORBIDDEN"),
                    message: "runner tool policy".into(),
                    details: Some(json!({"tool":c.name})),
                };
            }
        }
        assert!(p.has_scope("read") || p.authenticated);
        if c.input["deny"] == true {
            AuthDecision::Deny("read only".into())
        } else {
            AuthDecision::Allow
        }
    })
    .build()
    .unwrap()
}

struct Issuer {
    url: String,
    key: EncodingKey,
    public: Vec<u8>,
    reads: Arc<AtomicUsize>,
}
impl Issuer {
    async fn start() -> Self {
        let pair =
            EcdsaKeyPair::generate_pkcs8(&ECDSA_P256_SHA256_FIXED_SIGNING, &SystemRandom::new())
                .unwrap();
        let key = EncodingKey::from_ec_der(pair.as_ref());
        let public = EcdsaKeyPair::from_pkcs8(&ECDSA_P256_SHA256_FIXED_SIGNING, pair.as_ref())
            .unwrap()
            .public_key()
            .as_ref()
            .to_vec();
        let jwks = json!({"keys":[{"kid":"test","kty":"EC","alg":"ES256","crv":"P-256","use":"sig",
            "x": B64.encode(&public[1..33]), "y": B64.encode(&public[33..])}]});
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let doc = json!({"issuer":url, "jwks_uri":format!("{url}/jwks.json")});
        let reads = Arc::new(AtomicUsize::new(0));
        let count = reads.clone();
        let routes = Router::new()
            .route(
                "/.well-known/openid-configuration",
                get(move || async move { Json(doc) }),
            )
            .route(
                "/jwks.json",
                get(move || async move {
                    count.fetch_add(1, Ordering::SeqCst);
                    Json(jwks)
                }),
            );
        tokio::spawn(async move {
            axum::serve(listener, routes).await.unwrap();
        });
        Self {
            url,
            key,
            public,
            reads,
        }
    }
    fn claims(&self) -> Value {
        json!({"iss":self.url, "sub":"alice", "aud":["other",RESOURCE], "exp":get_current_timestamp()+600, "scope":"read write", "custom":42})
    }
    fn sign(&self, kid: &str, claims: &Value) -> String {
        let mut h = Header::new(Algorithm::ES256);
        h.kid = Some(kid.into());
        encode(&h, claims, &self.key).unwrap()
    }
    async fn server(&self, extra: &str) -> TestServer {
        TestServer::start(app(),TestConfig::default().yaml(&format!("auth:\n  enabled: true\n  issuer: {}\n  audience: {RESOURCE}\n  resource: {RESOURCE}\n  scopes_supported: [read, write]\n{extra}",self.url))).await
    }
}

async fn identify(s: &TestServer, token: &str, input: Value) -> reqwest::Response {
    reqwest::Client::new()
        .post(format!("{}/v1/identify", s.base_url))
        .bearer_auth(token)
        .json(&input)
        .send()
        .await
        .unwrap()
}

emcp_testkit::backend_cases!(disabled_and_unprotected_requests_use_local_user);
async fn disabled_and_unprotected_requests_use_local_user() {
    let s = TestServer::start(app(), TestConfig::default().yaml("auth: {default_user: developer}")).await;
    assert_eq!(s.rest().get(META, None).await.0, 404);
    assert_eq!(s.rest().get("/_emcp/health", None).await.0, 200);
    assert_eq!(
        s.rest()
            .post("/v1/identify", &json!({}), None)
            .await,
        (200, json!({"identity":["developer","",[],null,false]}))
    );
    let call = s
        .mcp(None)
        .await
        .call("identify", json!({}), Default::default())
        .await;
    assert_eq!(call["structuredContent"], json!({"identity":["developer","",[],null,false]}));
    assert_eq!(s.rest().get("/custom", None).await, (200, json!("developer")));
    assert_eq!(s.rest().post("/v1/identify", &json!({"deny":true}), None).await.0, 403);
    s.stop().await;
    let issuer = Issuer::start().await;
    let s = issuer.server("  protect: [rest]").await;
    let call = s
        .mcp(None)
        .await
        .call("identify", json!({}), Default::default())
        .await;
    assert_eq!(call["structuredContent"], json!({"identity":["local","",[],null,false]}));
    assert_eq!(s.rest().get("/custom", None).await.0, 401);
    s.stop().await;
}

emcp_testkit::backend_cases!(public_metadata_health_and_missing_token_challenge);
async fn public_metadata_health_and_missing_token_challenge() {
    let issuer = Issuer::start().await;
    let s = issuer.server("").await;
    for path in [META, &format!("{META}/mcp")] {
        assert_eq!(
            s.rest().get(path, None).await,
            (
                200,
                json!({"resource":RESOURCE,"authorization_servers":[issuer.url],"scopes_supported":["read","write"],"bearer_methods_supported":["header"]})
            )
        );
    }
    assert_eq!(s.rest().get("/_emcp/health", None).await.0, 200);
    for path in ["/mcp", "/v1/identify", "/custom"] {
        let r = reqwest::Client::new()
            .get(format!("{}{path}", s.base_url))
            .send()
            .await
            .unwrap();
        assert_eq!(r.status(), 401);
        assert_eq!(r.headers()["www-authenticate"], CHALLENGE);
        assert_eq!(
            r.json::<Value>().await.unwrap()["error"]["code"],
            "UNAUTHORIZED"
        );
    }
    assert_eq!(issuer.reads.load(Ordering::SeqCst), 0);
    s.stop().await;
}

emcp_testkit::backend_cases!(invalid_tokens_are_rejected_and_rotation_checks_are_bounded);
async fn invalid_tokens_are_rejected_and_rotation_checks_are_bounded() {
    let issuer = Issuer::start().await;
    let s = issuer.server("").await;
    let claims = issuer.claims();
    let mut invalid = Vec::new();
    for (field, value) in [
        ("exp", json!(get_current_timestamp() - 120)),
        ("nbf", json!(get_current_timestamp() + 120)),
        ("iss", json!("other")),
        ("aud", json!("wrong")),
    ] {
        let mut changed = claims.clone();
        changed[field] = value;
        invalid.push(issuer.sign("test", &changed));
    }
    invalid.push(Issuer::start().await.sign("test", &claims));
    invalid.push(format!(
        "{}.{}.",
        B64.encode(br#"{"alg":"none","kid":"test"}"#),
        B64.encode(claims.to_string())
    ));
    let mut header = Header::new(Algorithm::HS256);
    header.kid = Some("test".into());
    invalid.push(encode(&header, &claims, &EncodingKey::from_secret(&issuer.public)).unwrap());
    for token in invalid {
        let r = identify(&s, &token, json!({})).await;
        assert_eq!(r.status(), 401);
        assert_eq!(
            r.headers()["www-authenticate"],
            format!("{CHALLENGE}, error=\"invalid_token\"")
        );
        let body = r.json::<Value>().await.unwrap();
        assert_eq!(body["error"]["code"], "INVALID_TOKEN");
        assert!(!body.to_string().contains(&token));
    }
    assert_eq!(issuer.reads.load(Ordering::SeqCst), 1);
    for kid in ["unknown", "another"] {
        assert_eq!(
            identify(&s, &issuer.sign(kid, &claims), json!({}))
                .await
                .status(),
            401
        );
        assert_eq!(issuer.reads.load(Ordering::SeqCst), 2);
    }
    s.stop().await;
}

emcp_testkit::backend_cases!(verified_claims_and_application_policy_reach_both_transports);
async fn verified_claims_and_application_policy_reach_both_transports() {
    let issuer = Issuer::start().await;
    let telemetry = emcp_testkit::TestTelemetry::install().expect("fresh test process");
    let s = issuer.server("  required_scopes: [read]").await;
    let mut claims = issuer.claims();
    let expected = json!({"identity":["alice",issuer.url,["read","write"],42,true]});
    let token = issuer.sign("test", &claims);
    assert_eq!(
        identify(&s, &token, json!({}))
            .await
            .json::<Value>()
            .await
            .unwrap(),
        expected
    );
    let m = s
        .mcp_with_headers(&[("authorization", &format!("Bearer {token}"))])
        .await;
    let call = m.call("identify", json!({}), Default::default()).await;
    assert_eq!(call["structuredContent"], expected);
    let call = m
        .call("identify", json!({"deny":true}), Default::default())
        .await;
    assert_eq!(call["isError"], true);
    assert_eq!(call["structuredContent"]["error"]["message"], "read only");
    assert_eq!(call["structuredContent"]["error"]["code"], "FORBIDDEN");
    assert_eq!(
        identify(&s, &token, json!({"deny":true})).await.status(),
        403
    );
    assert_eq!(
        s.rest()
            .call(
                "GET",
                "/custom",
                None,
                &[("authorization", &format!("Bearer {token}"))]
            )
            .await,
        (200, json!("alice"))
    );
    claims.as_object_mut().unwrap().remove("scope");
    claims["scp"] = json!(["read", "write"]);
    assert_eq!(
        identify(&s, &issuer.sign("test", &claims), json!({}))
            .await
            .json::<Value>()
            .await
            .unwrap(),
        expected
    );
    claims["scp"] = json!(["write"]);
    let r = identify(&s, &issuer.sign("test", &claims), json!({})).await;
    assert_eq!(r.status(), 403);
    assert_eq!(
        r.headers()["www-authenticate"],
        format!("{CHALLENGE}, scope=\"read\", error=\"insufficient_scope\"")
    );
    s.stop().await;
    let spans = telemetry.spans();
    for proto in ["rest", "mcp"] {
        assert!(
            spans
                .iter()
                .any(|(name, attrs, _, _)| name == "emcp.request"
                    && attrs.get("protocol").map(String::as_str) == Some(proto)
                    && attrs.get("subject").map(String::as_str) == Some("alice"))
        );
    }
    assert!(!telemetry.log_text().contains(&token));
    assert!(!format!("{spans:?}").contains(&token));
}

emcp_testkit::backend_cases!(cold_unknown_key_shares_its_refresh_with_following_misses);
async fn cold_unknown_key_shares_its_refresh_with_following_misses() {
    let issuer = Issuer::start().await;
    let s = issuer.server("").await;
    let claims = issuer.claims();
    for kid in ["unknown", "another"] {
        assert_eq!(
            identify(&s, &issuer.sign(kid, &claims), json!({}))
                .await
                .status(),
            401
        );
        assert_eq!(issuer.reads.load(Ordering::SeqCst), 1);
    }
    assert_eq!(
        identify(&s, &issuer.sign("test", &claims), json!({}))
            .await
            .status(),
        200
    );
    s.stop().await;
}

emcp_testkit::backend_cases!(authenticated_tickets_and_events_across_stateless_processes);
async fn authenticated_tickets_and_events_across_stateless_processes() {
    let issuer = Issuer::start().await;
    let cfg = TestConfig::default().yaml(&format!(
        "server: {{mcp: {{session_mode: stateless}}}}\nauth: {{enabled: true, issuer: {}, audience: [blue, {RESOURCE}]}}", issuer.url));
    let a = TestServer::start(app(), cfg.clone()).await;
    let b = TestServer::try_start_with_db(app(), a.db(), cfg).await.unwrap();
    let claims = issuer.claims();
    let alice = format!("Bearer {}", issuer.sign("test", &claims));
    let mut claims = claims;
    claims["sub"] = json!("bob");
    let bob = format!("Bearer {}", issuer.sign("test", &claims));
    let alice = [("authorization", alice.as_str())];
    let bob = [("authorization", bob.as_str())];
    let (status, job) = a.rest().call("POST", "/v1/job", Some(&json!({})), &alice).await;
    assert_eq!(status, 202);
    let ticket = job["ticket"].as_str().unwrap();
    let path = format!("/_emcp/tasks/{ticket}");
    a.db().with_store_sql(|db| {
        let sql = if db.postgres() {"SELECT owner_subject FROM emcp_tasks WHERE ticket=$1"} else {"SELECT owner_subject FROM emcp_tasks WHERE ticket=?1"};
        let owner=db.query(sql,&[ticket.into()]).unwrap()[0].get::<String>(0).unwrap();
        assert_eq!(owner,"alice");
        db.execute("INSERT INTO emcp_tasks(ticket,state,created_ms,updated_ms,owner) VALUES ('legacy','completed',0,0,'old-process')",&[]).unwrap();
    });
    for server in [&b, &a] {
        let m = server.mcp_with_headers(&alice).await;
        assert!(m.mcp_session_id().is_none());
        assert_eq!(m.call("identify", json!({}), Default::default()).await["structuredContent"]["identity"][0], "alice");
        let result = server.rest().call("GET", &format!("{path}/result?wait_ms=2000"), None, &alice).await;
        assert_eq!(result.0, 200, "{result:?}");
        assert_eq!(result.1["result"]["output"]["key"], "user:5:alice:doc");
        assert_eq!(server.rest().call("GET", "/_emcp/tasks/legacy", None, &bob).await.0, 200);
        for (method, suffix) in [("GET",""),("DELETE",""),("GET","/result")] {
            let (status, err) = server.rest().call(method, &format!("{path}{suffix}"), None, &bob).await;
            assert_eq!(status, 404);
            assert_eq!(err["error"]["message"], "unknown or expired task ticket");
        }
        let other = server.mcp_with_headers(&bob).await;
        assert_eq!(other.task_get(ticket).await["jsonrpc_error"], other.task_get("absent").await["jsonrpc_error"]);
        assert_eq!(other.task_cancel(ticket).await["error"], other.task_cancel("absent").await["error"]);
    }
    let events = a.context().events();
    events.publish_to("bob", "private", "", json!(0)).await.unwrap();
    events.publish_to("alice", "addressed", "", json!(1)).await.unwrap();
    let mut stream = reqwest::Client::new().get(format!("{}/_emcp/events", b.base_url))
        .header("authorization", alice[0].1).header("last-event-id", "0").send().await.unwrap();
    assert_eq!(stream.status(), 200);
    events.publish_to("bob", "private", "", json!(2)).await.unwrap();
    events.publish("global", "", json!(3)).await.unwrap();
    let received = tokio::time::timeout(std::time::Duration::from_secs(5), async {
        let mut text = String::new();
        while !text.contains("event: global") {
            text.push_str(&String::from_utf8(stream.chunk().await.unwrap().unwrap().to_vec()).unwrap());
        }
        text
    }).await.unwrap();
    assert!(received.contains("event: addressed") && !received.contains("event: private"), "{received}");
}

#[test]
fn provider_preset_preserves_explicit_settings_and_rejects_invalid_config() {
    let resolve = |yaml: &str| emcp::resolve_config(&app(), &ConfigSource {
        base_yaml: Some(yaml.into()), ..Default::default()
    });
    let preset = resolve("auth: {enabled: true, provider: workos, authkit_domain: example.authkit.app, resource: 'https://catalog.example/mcp'}").unwrap();
    assert_eq!(preset.framework.auth.issuer, "https://example.authkit.app");
    assert_eq!(preset.framework.auth.audience, ["https://catalog.example/mcp"]);
    let explicit = resolve("auth: {enabled: true, provider: workos, issuer: 'https://other', audience: [blue, green], jwks_url: 'https://other/keys'}").unwrap();
    assert_eq!(explicit.framework.auth.issuer, "https://other");
    assert_eq!(explicit.framework.auth.audience, ["blue", "green"]);
    for (yaml, field) in [
        ("auth: {provider: unknown}", "auth.provider"),
        ("auth: {enabled: true, provider: workos, authkit_domain: 'bad/path'}", "auth.authkit_domain"),
        ("auth: {default_user: ' '}", "auth.default_user"),
        ("auth: {enabled: true, issuer: 'https://example', audience: [' ']}", "auth.audience"),
        ("auth: {enabled: true, issuer: 'https://example', algorithms: [HS256]}", "auth.algorithms"),
    ] {
        let errors = resolve(yaml).err().expect("invalid config");
        assert!(errors.iter().any(|e| e.to_string().contains(field)), "{errors:?}");
    }
}

emcp_testkit::backend_cases!(implicit_audience_matches_the_advertised_request_origin);
async fn implicit_audience_matches_the_advertised_request_origin() {
    let issuer = Issuer::start().await;
    let config = TestConfig::default().yaml(&format!("auth: {{enabled: true, issuer: {}}}", issuer.url));
    let s = TestServer::start(app(), config).await;
    assert_eq!(s.rest().get(META, None).await.1["resource"], s.base_url);
    let mut claims = issuer.claims();
    assert_eq!(identify(&s, &issuer.sign("test", &claims), json!({})).await.status(), 401);
    claims["aud"] = json!(s.base_url);
    assert_eq!(identify(&s, &issuer.sign("test", &claims), json!({})).await.status(), 200);
}

emcp_testkit::backend_cases!(optional_auth_challenges_only_protected_calls_and_verifies_every_token);
async fn optional_auth_challenges_only_protected_calls_and_verifies_every_token() {
    let issuer = Issuer::start().await;
    let s = issuer.server("  mode: optional\n  required_scopes: [read]").await;
    let http = reqwest::Client::new();
    let url = |path: &str| format!("{}{path}", s.base_url);
    let local = json!({"identity":["local","",[],null,false]});
    assert_eq!(s.rest().post("/v1/identify", &json!({}), None).await, (200, local.clone()));
    assert_eq!(s.rest().get("/custom", None).await, (200, json!("local")));
    assert_eq!(s.rest().get(META, None).await.0, 200);
    assert_eq!(http.get(url("/_emcp/events")).send().await.unwrap().status(), 200);

    let m = s.mcp(None).await;
    assert!(m.list_tools().await.iter().any(|tool| tool["name"] == "write"));
    assert_eq!(m.call("identify", json!({}), Default::default()).await["structuredContent"], local);
    let write_rpc = || http.post(url("/mcp"))
        .header("accept", "application/json, text/event-stream")
        .header("mcp-session-id", m.mcp_session_id().unwrap())
        .header("mcp-protocol-version", "2025-11-25")
        .json(&json!({"jsonrpc":"2.0","id":100,"method":"tools/call","params":{"name":"write","arguments":{}}}));
    for req in [http.put(url("/records/1")), write_rpc()] {
        let r = req.send().await.unwrap();
        assert_eq!(r.status(), 401);
        assert_eq!(r.headers()["www-authenticate"], format!("{CHALLENGE}, scope=\"read\""));
        assert_eq!(r.json::<Value>().await.unwrap()["error"]["details"]["handler"], "write");
    }
    let mut claims = issuer.claims();
    let token = issuer.sign("test", &claims);
    let writer = json!({"writer":"alice","authenticated":true});
    let r = write_rpc().bearer_auth(&token).send().await.unwrap();
    assert_eq!(r.status(), 200);
    let text = r.text().await.unwrap();
    let data = text.lines().filter_map(|l| l.strip_prefix("data:")).last().unwrap_or(&text);
    assert_eq!(serde_json::from_str::<Value>(data).unwrap()["result"]["structuredContent"], writer);
    assert_eq!(write_rpc().send().await.unwrap().status(), 401);
    let auth = format!("Bearer {token}");
    assert_eq!(s.rest().call("PUT", "/records/1", None, &[("authorization", &auth)]).await, (200, writer));
    assert_eq!(s.rest().call("PUT", "/records/1", Some(&json!({"deny":true})), &[("authorization", &auth)]).await.0, 403);
    claims["scope"] = json!("write");
    assert_eq!(identify(&s, &issuer.sign("test", &claims), json!({})).await.status(), 403);
    for (field, value) in [("aud", json!("wrong")), ("exp", json!(get_current_timestamp() - 120))] {
        let mut invalid = issuer.claims();
        invalid[field] = value;
        let r = identify(&s, &issuer.sign("test", &invalid), json!({})).await;
        assert_eq!(r.status(), 401);
        assert!(r.headers()["www-authenticate"].to_str().unwrap().contains("error=\"invalid_token\""));
    }
    assert_eq!(http.get(url("/custom")).header("authorization", "").send().await.unwrap().status(), 401);
    s.stop().await;
}

emcp_testkit::backend_cases!(handler_flag_respects_auth_disabled_and_surface_selection);
async fn handler_flag_respects_auth_disabled_and_surface_selection() {
    let local = json!({"writer":"developer","authenticated":false});
    let s = TestServer::start(app(), TestConfig::default().yaml("auth: {enabled: false, mode: optional, default_user: developer}")).await;
    assert_eq!(s.rest().call("PUT", "/records/1", None, &[]).await, (200, local.clone()));
    assert_eq!(s.mcp(None).await.call("write", json!({}), Default::default()).await["structuredContent"], local);
    s.stop().await;

    let issuer = Issuer::start().await;
    let s = issuer.server("  mode: optional\n  protect: [rest]\n  default_user: developer").await;
    assert_eq!(s.rest().call("PUT", "/records/1", None, &[]).await.0, 401);
    assert_eq!(s.mcp(None).await.call("write", json!({}), Default::default()).await["structuredContent"], local);
    s.stop().await;
}

emcp_testkit::backend_cases!(personal_access_tokens);
async fn personal_access_tokens() {
    let telemetry = emcp_testkit::TestTelemetry::install().unwrap();
    let issuer = Issuer::start().await;
    let cfg = TestConfig::default().yaml(&format!("auth: {{enabled: true, issuer: {}, audience: {RESOURCE}, mode: optional, api_tokens: {{enabled: true, max_lifetime: 600}}}}",issuer.url));
    let a = TestServer::start(app(), cfg.clone()).await;
    let b = TestServer::start_with_db(app(), a.db(), cfg).await;
    let claims = issuer.claims();
    let mut bclaims = claims.clone();
    bclaims["sub"] = json!("bob");
    let alice = format!("Bearer {}", issuer.sign("test", &claims));
    let bob = format!("Bearer {}", issuer.sign("test", &bclaims));
    let alice = [("authorization", alice.as_str())];
    let bob = [("authorization", bob.as_str())];
    let signed = a.mcp_with_headers(&alice).await;
    let tools = signed.list_tools().await;
    assert!(
        tools
            .iter()
            .any(|t| t["name"] == "create_api_token" && t["description"].as_str().unwrap().contains("stored immediately"))
    );
    let minted = signed.call("create_api_token", json!({"label":"runner","expires_in":800}), Default::default()).await;
    let t = &minted["structuredContent"];
    assert_eq!(t.as_object().unwrap().len(), 5);
    let token = t["token"].as_str().expect("MCP returns a flat token");
    let id = t["id"].as_str().unwrap();
    assert_eq!(t["scopes"], json!(["read", "write"]));
    let bearer = format!("Bearer {token}");
    let pat = [("authorization", bearer.as_str())];
    let list = |server: &TestServer| server.rest();
    let before = list(&a).call("POST", "/v1/list_api_tokens", Some(&json!({})), &alice).await.1;
    let info = &before["tokens"][0];
    assert_eq!(info["expires_at"].as_i64().unwrap() - info["created_at"].as_i64().unwrap(), 600);
    assert!(info["last_used_at"].is_null());
    let digest = a.db().with_store_sql(|db| {
        let rows = db.query("SELECT * FROM emcp_api_tokens", &[]).unwrap();
        assert_eq!(rows.len(), 1);
        let row = &rows[0];
        let secret = token.rsplit('_').next().unwrap();
        for index in 0.. {
            let Ok(value) = row.value(index) else { break };
            if let db::Value::Text(text) = value {
                assert!(!text.contains(secret), "persisted token plaintext");
            }
        }
        row.get::<String>("secret_hash").unwrap()
    });
    assert_eq!(digest.len(), 64);
    assert!(!digest.contains(token.rsplit('_').next().unwrap()));
    assert!(!before.to_string().contains(token) && !before.to_string().contains(&digest));
    assert!(!a.server().config().render().contains(token));
    let result = b.rest().call("PUT", "/records/1", Some(&json!({})), &pat).await;
    assert_eq!(result, (200, json!({"writer":"alice","authenticated":true})));
    let m = b.mcp_with_headers(&pat).await;
    assert_eq!(m.call("write", json!({}), Default::default()).await["structuredContent"]["writer"], "alice");
    let denied = m.call("job", json!({}), Default::default()).await;
    assert_eq!(denied["isError"], true);
    let (status, body) = b.rest().call("POST", "/v1/job", Some(&json!({})), &pat).await;
    assert_eq!(status, 403);
    for error in [&denied["structuredContent"]["error"], &body["error"]] {
        assert_eq!(error["code"], "RUNNER_TOKEN_FORBIDDEN");
        assert_eq!(error["message"], "runner tool policy");
        assert_eq!(error["details"], json!({"tool":"job"}));
    }
    let (_, job) = a.rest().call("POST", "/v1/job", Some(&json!({})), &alice).await;
    let ticket = format!("/_emcp/tasks/{}", job["ticket"].as_str().unwrap());
    assert_eq!(b.rest().call("GET", &ticket, None, &pat).await.0, 200);
    let events = a.context().events();
    events.publish_to("bob", "private-bob", "", json!(0)).await.unwrap();
    events.publish_to("alice", "private-alice", "", json!(1)).await.unwrap();
    let mut stream = reqwest::Client::new()
        .get(format!("{}/_emcp/events", b.base_url))
        .bearer_auth(token)
        .header("last-event-id", "0")
        .send()
        .await
        .unwrap();
    let received = tokio::time::timeout(std::time::Duration::from_secs(5), async {
        let mut body = String::new();
        while !body.contains("private-alice") {
            body.push_str(&String::from_utf8_lossy(&stream.chunk().await.unwrap().unwrap()));
        }
        body
    })
    .await
    .unwrap();
    assert!(!received.contains("private-bob"));
    drop(stream);
    let http = reqwest::Client::new();
    for auth in [None, Some(bearer.as_str())] {
        let mut request=http.post(&b.mcp_url).header("accept","application/json, text/event-stream")
           .header("mcp-session-id",m.mcp_session_id().unwrap()).json(&json!({"jsonrpc":"2.0","id":2,"method":"tools/call","params":{"name":"create_api_token","arguments":{"label":"bad"}}}));
        if let Some(auth) = auth {
            request = request.header("authorization", auth);
        }
        let response = request.send().await.unwrap();
        assert_eq!(response.status(), 403);
        assert!(response.text().await.unwrap().contains("user JWT"));
    }
    assert_eq!(b.rest().call("POST", "/v1/revoke_api_token", Some(&json!({"id":id})), &pat).await.0, 403);
    assert_eq!(b.rest().call("POST", "/v1/revoke_api_token", Some(&json!({"id":id})), &bob).await.0, 404);
    assert_eq!(b.rest().call("POST", "/v1/list_api_tokens", Some(&json!({})), &bob).await.1["tokens"], json!([]));
    let list_used = || async {
        a.rest().call("POST", "/v1/list_api_tokens", Some(&json!({})), &alice).await.1["tokens"][0]["last_used_at"].clone()
    };
    let used = list_used().await;
    assert!(used.is_number());
    tokio::time::sleep(std::time::Duration::from_millis(1100)).await;
    let statuses = futures::future::join_all((0..12).map(|_| identify(&b, token, json!({})))).await;
    assert!(statuses.iter().all(|r| r.status() == 200));
    assert_eq!(used, list_used().await);
    let server = &a;
    let create = |input| async move { server.rest().call("POST", "/v1/create_api_token", Some(&input), &alice).await };
    assert_eq!(create(json!({"label":"runner","scopes":["admin"]})).await.0, 403);
    let (_, limited) = create(json!({"label":"runner","scopes":["read"]})).await;
    let limited = identify(&b, limited["token"].as_str().unwrap(), json!({})).await.json::<Value>().await.unwrap();
    assert_eq!(limited["identity"][2], json!(["read"]));
    let (_, expired) = create(json!({"label":"runner","expires_in":0})).await;
    for invalid in [
        expired["token"].as_str().unwrap(),
        &format!("emcp_pat_{id}_{}", "0".repeat(64)),
        &format!("emcp_pat_{}_{}", "0".repeat(24), "1".repeat(64)),
        "emcp_pat_bad",
    ] {
        let response = identify(&b, invalid, json!({})).await;
        assert_eq!(response.status(), 401);
        assert!(response.headers()["www-authenticate"].to_str().unwrap().contains("invalid_token"));
    }
    assert_eq!(a.rest().call("POST", "/v1/revoke_api_token", Some(&json!({"id":id})), &alice).await.0, 200);
    assert_eq!(identify(&b, token, json!({})).await.status(), 401);
    let traces = format!("{:?} {:?}", telemetry.spans(), telemetry.logs());
    assert!(!traces.contains(token) && !traces.contains(token.rsplit('_').next().unwrap()));
    let disabled = issuer.server("  mode: optional").await;
    assert_eq!(identify(&disabled, token, json!({})).await.status(), 401);
    assert!(!disabled.mcp(None).await.list_tools().await.iter().any(|t| t["name"] == "create_api_token"));
    assert!(!disabled.server().config().render().contains("auth.api_tokens"));
    disabled.stop().await;
    let local = TestServer::start(app(), TestConfig::default().yaml("auth: {api_tokens: {enabled: true}}")).await;
    let (status, body) = local.rest().post("/v1/create_api_token", &json!({"label":"runner"}), None).await;
    assert_eq!(status, 403);
    assert!(body["error"]["message"].as_str().unwrap().contains("user JWT"));
    local.stop().await;
    b.stop().await;
    a.stop().await;
}

emcp_testkit::backend_cases!(remote_spill_chunks_are_bounded_and_owner_scoped);
async fn remote_spill_chunks_are_bounded_and_owner_scoped() {
    let issuer = Issuer::start().await;
    let cfg = TestConfig::default().yaml(&format!(
        "auth: {{enabled: true, issuer: {}, audience: {RESOURCE}}}\ntasks: {{spill: {{threshold_bytes: 1024}}}}", issuer.url));
    let server = TestServer::start(app(), cfg.clone()).await;
    let mut claims = issuer.claims();
    let alice = format!("Bearer {}", issuer.sign("test", &claims));
    claims["sub"] = json!("bob");
    let bob = format!("Bearer {}", issuer.sign("test", &claims));
    let headers = [("authorization", alice.as_str()), ("x-emcp-session", "shared")];
    let client = server.mcp_with_headers(&headers).await;
    let payload = json!("é€".repeat(40_000));
    let expected = serde_json::to_vec(&payload).unwrap();
    let call = client.call("job", json!({"large": true}), Default::default()).await;
    let ticket = call["taskId"].as_str().unwrap_or_else(|| panic!("expected a native task: {call}"));
    let task = client.task_result(ticket).await;
    let first = format!("emcp-task://chunk/{ticket}/0");
    assert!(task["result"]["content"].as_array().unwrap().iter().any(|item| item["uri"] == first),
        "spilled task must advertise a remotely readable first chunk");

    let live = client.read_resource(&first).await;
    let live_chunk: Value = serde_json::from_str(live["result"]["contents"][0]["text"].as_str().unwrap()).unwrap();
    assert_eq!(live_chunk["total_bytes"], expected.len());
    assert_eq!(live_chunk["next_uri"], format!("emcp-task://chunk/{ticket}/65536"));
    let past_end = format!("emcp-task://chunk/{ticket}/{}", expected.len());
    assert_eq!(client.read_resource(&past_end).await["error"]["code"], -32602);

    let db = server.db();
    server.stop().await;
    let reader = TestServer::start_with_db(app(), db, cfg).await;
    let owner = reader.mcp_with_headers(&headers).await;
    for (token, session) in [(&bob, "shared"), (&alice, "other")] {
        let other = reader.mcp_with_headers(&[("authorization", token), ("x-emcp-session", session)]).await;
        assert_eq!(other.read_resource(&first).await["error"]["code"], -32002);
    }
    let mut uri = first;
    let mut bytes = Vec::new();
    loop {
        let response = owner.read_resource(&uri).await;
        let chunk: Value = serde_json::from_str(response["result"]["contents"][0]["text"].as_str().unwrap()).unwrap();
        let part = base64::engine::general_purpose::STANDARD.decode(chunk["data"].as_str().unwrap()).unwrap();
        assert_eq!(chunk["offset"], bytes.len());
        assert!((1..=65536).contains(&part.len()));
        bytes.extend(part);
        assert!(bytes.len() <= expected.len());
        let Some(next) = chunk["next_uri"].as_str() else { break };
        uri = next.to_owned();
    }
    assert_eq!(bytes, expected);
}

emcp_testkit::backend_cases!(marketplace_publication_and_live_catalog);
async fn marketplace_publication_and_live_catalog() {
    let issuer = Issuer::start().await;
    let http = reqwest::Client::new();
    let token = issuer.sign("test", &issuer.claims());
    let plain = TestServer::start(app(), TestConfig::default()).await;
    assert_eq!(
        plain
            .rest()
            .get("/marketplace/marketplace.json", None)
            .await
            .0,
        404
    );
    plain.stop().await;
    let db = emcp_testkit::TestDb::new("plugins");
    let root = db.root().join("plugins");
    std::fs::create_dir_all(&root).unwrap();
    let cfg = format!(
        "auth:\n  enabled: true\n  issuer: {}\n  audience: {RESOURCE}\n  resource: {RESOURCE}\n  mode: optional\n",
        issuer.url
    );
    let build = |visibility| {
        AppBuilder::new(AppIdentity {
            name: "market",
            version: "1",
            env_prefix: "MKT",
            config_file: "market.yaml",
            data_dir: "./data",
        })
        .marketplace(
            Marketplace::from_directory(&root)
                .visibility(visibility)
                .public_origin("https://plugins.example")
                .publish_scope("write"),
        )
        .build()
        .unwrap()
    };
    let s = TestServer::start(build(Visibility::Public), TestConfig::default().yaml(&cfg)).await;
    let catalog = format!("{}/marketplace/marketplace.json", s.base_url);
    let list = || async {
        http.get(&catalog)
            .send()
            .await
            .unwrap()
            .json::<Value>()
            .await
            .unwrap()
    };
    assert_eq!(list().await["plugins"], json!([]));
    let plugin = root.join("source");
    let meta = plugin.join(".claude-plugin");
    std::fs::create_dir_all(&meta).unwrap();
    std::fs::write(
        meta.join("plugin.json"),
        r#"{"name":"demo","version":"1.0.0","description":"Example"}"#,
    )
    .unwrap();
    std::fs::create_dir_all(plugin.join("skills/demo")).unwrap();
    std::fs::write(
        plugin.join("skills/demo/SKILL.md"),
        "---\nname: demo\ndescription: A demo\n---\nHello",
    )
    .unwrap();
    assert_eq!(list().await["plugins"][0]["name"], "demo");
    let general = root.join("helper");
    std::fs::create_dir_all(general.join(".claude-plugin")).unwrap();
    std::fs::write(
        general.join(".claude-plugin/plugin.json"),
        r#"{"name":"helper","version":"1.0.0"}"#,
    )
    .unwrap();
    std::fs::write(general.join("helper.py"), "print(42)").unwrap();
    assert_eq!(list().await["plugins"][1]["name"], "helper");
    let archive = "/marketplace/archives/demo/1.0.0.zip";
    let bundle = "/marketplace/bundle.zip";
    for endpoint in [archive, bundle, "/marketplace/archives/helper/1.0.0.zip"] {
        let res = http
            .get(format!("{}{endpoint}", s.base_url))
            .send()
            .await
            .unwrap();
        assert_eq!(res.status(), 200);
        assert_eq!(res.headers()["content-type"], "application/zip");
        assert!(res.bytes().await.unwrap().starts_with(b"PK"));
    }
    for name in ["1.2.3.zip", "1.0.0"] {
        let res = http
            .get(format!("{}/marketplace/archives/demo/{name}", s.base_url))
            .send()
            .await
            .unwrap();
        assert_eq!(res.status(), 404);
    }
    for target in ["claude", "antigravity"] {
        let info = http
            .get(format!(
                "{}/marketplace/{target}/marketplace.json",
                s.base_url
            ))
            .send()
            .await
            .unwrap()
            .json::<Value>()
            .await
            .unwrap();
        let src = &info["plugins"][0]["source"];
        assert_eq!(src["url"], format!("https://plugins.example{archive}"));
        let data = http
            .get(format!("{}{archive}", s.base_url))
            .send()
            .await
            .unwrap()
            .bytes()
            .await
            .unwrap();
        let hash = aws_lc_rs::digest::digest(&aws_lc_rs::digest::SHA256, &data);
        assert_eq!(
            src["sha256"],
            hash.as_ref()
                .iter()
                .map(|b| format!("{b:02x}"))
                .collect::<String>()
        );
    }
    std::fs::remove_dir_all(general).unwrap();
    let path = "/marketplace/plugins/demo/1.0.0";
    let url = format!("{}{path}", s.base_url);
    let zip = http
        .get(&url)
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .bytes()
        .await
        .unwrap();
    assert_eq!(
        http.put(&url)
            .body(zip.clone())
            .send()
            .await
            .unwrap()
            .status(),
        401
    );
    let mut claims = issuer.claims();
    claims["scope"] = json!("read");
    let reader = issuer.sign("test", &claims);
    assert_eq!(
        http.put(&url)
            .bearer_auth(&reader)
            .body(zip.clone())
            .send()
            .await
            .unwrap()
            .status(),
        403
    );
    let publish = || http.put(&url).bearer_auth(&token).body(zip.clone());
    assert_eq!(publish().send().await.unwrap().status(), 409);
    std::fs::remove_dir_all(&plugin).unwrap();
    assert_eq!(list().await["plugins"], json!([]));
    assert_eq!(
        http.put(&url)
            .bearer_auth(&token)
            .body("broken")
            .send()
            .await
            .unwrap()
            .status(),
        400
    );
    let (a, b) = tokio::join!(publish().send(), publish().send());
    let mut codes = [a.unwrap().status().as_u16(), b.unwrap().status().as_u16()];
    codes.sort();
    assert_eq!(codes, [201, 409]);
    assert_eq!(list().await["plugins"][0]["name"], "demo");
    assert_eq!(publish().send().await.unwrap().status(), 409);
    s.stop().await;
    let s = TestServer::start(
        build(Visibility::Authenticated),
        TestConfig::default().yaml(&cfg),
    )
    .await;
    for endpoint in [
        "/marketplace/marketplace.json",
        path,
        archive,
        bundle,
        "/marketplace/claude/marketplace.json",
        "/marketplace/antigravity/marketplace.json",
    ] {
        let url = format!("{}{endpoint}", s.base_url);
        assert_eq!(http.get(&url).send().await.unwrap().status(), 401);
        assert_eq!(
            http.get(&url)
                .bearer_auth(&reader)
                .send()
                .await
                .unwrap()
                .status(),
            200
        );
    }
    s.stop().await;
}

emcp_testkit::backend_cases!(external_gateway);
async fn external_gateway() {
    use std::fs;
    const HOP: &str = "x-emcp-gateway-hop";
    const SECRET: &str = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef";
    let old = Issuer::start().await;
    let new = Issuer::start().await;
    let before = old.server("  api_tokens: {enabled: true}").await;
    let jwt = format!("Bearer {}", old.sign("test", &old.claims()));
    let signed = before.mcp_with_headers(&[("authorization", &jwt)]).await;
    let created = signed
        .call(
            "create_api_token",
            json!({"label":"runner"}),
            Default::default(),
        )
        .await;
    let runner = format!(
        "Bearer {}",
        created["structuredContent"]["token"].as_str().unwrap()
    );
    let db = before.db();
    let hop = db.root().join("hop");
    let revoked = db.root().join("revoked");
    fs::write(&hop, SECRET).unwrap();
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        fs::set_permissions(&hop, fs::Permissions::from_mode(0o600)).unwrap();
    }
    fs::write(&revoked, r#"{"subjects":[],"session_ids":[]}"#).unwrap();
    let cfg = TestConfig::default().yaml(&format!(
        "auth:
  enabled: true
  issuer: {}
  resource: {RESOURCE}
  mode: optional
  api_tokens: {{enabled: true}}
  gateway:
    enabled: true
    hop_token_file: {}
    subject_claim: workos_id
    identity_issuer: {}
    revocations_file: {}",
        new.url,
        hop.display(),
        old.url,
        revoked.display()
    ));
    let s = TestServer::start_with_db(app(), db, cfg).await;
    let rest = s.rest();
    let mut claims = new.claims();
    claims["sub"] = json!("realm-id");
    claims["workos_id"] = json!("alice");
    claims["sid"] = json!("login");
    let bearer = format!("Bearer {}", new.sign("test", &claims));
    let auth = [(HOP, SECRET), ("authorization", bearer.as_str())];
    let pat = [(HOP, SECRET), ("authorization", runner.as_str())];
    // Realms cannot authenticate with the old issuer's JWT, even for an existing owner.
    assert_eq!(
        rest.call("GET", "/custom", None, &[auth[0], ("authorization", &jwt)])
            .await
            .0,
        401
    );
    assert_eq!(
        rest.call("GET", "/custom", None, &[auth[0], auth[0]])
            .await
            .0,
        403
    );
    assert_eq!(
        rest.call("GET", "/custom", None, &[auth[0], auth[1], pat[1]])
            .await
            .0,
        401
    );
    assert_eq!(
        rest.call(
            "GET",
            "/custom",
            None,
            &[auth[0], ("authorization", "Bearer emcp_pat_invalid")]
        )
        .await
        .0,
        401
    );
    for path in [META, "/custom", "/_emcp/health", "/mcp"] {
        assert_eq!(
            rest.call("GET", path, None, &[("authorization", &bearer)])
                .await
                .0,
            403
        );
    }
    assert_eq!(
        rest.call("GET", "/custom", None, &[(HOP, "bad")]).await.0,
        403
    );
    assert_eq!(
        rest.call("GET", META, None, &[(HOP, SECRET)]).await.1["authorization_servers"],
        json!([new.url])
    );
    assert_eq!(
        rest.call("GET", "/custom", None, &[(HOP, SECRET)]).await.1,
        "local"
    );
    assert_eq!(
        rest.call("PUT", "/records/x", Some(&json!({})), &[(HOP, SECRET)])
            .await
            .0,
        401
    );
    for h in [&auth, &pat] {
        let (status, v) = rest.call("POST", "/v1/identify", Some(&json!({})), h).await;
        assert_eq!(status, 200, "{v}");
        assert_eq!(v["identity"][0], "alice");
        assert_eq!(v["identity"][1], old.url);
    }
    let m = s.mcp_with_headers(&auth).await;
    assert_eq!(
        m.call("identify", json!({}), Default::default()).await["structuredContent"]["identity"][0],
        "alice"
    );
    let minted = m
        .call(
            "create_api_token",
            json!({"label":"runner"}),
            Default::default(),
        )
        .await;
    let after = minted["structuredContent"]["token"].as_str().unwrap();
    // Tokens issued on the new colour must still work on rollback.
    assert_eq!(identify(&before, after, json!({})).await.status(), 200);
    let mut second = claims.clone();
    second["workos_id"] = json!("bob");
    second["sub"] = json!("other-realm-id");
    second["sid"] = json!("other-login");
    let second = format!("Bearer {}", new.sign("test", &second));
    let bob = [auth[0], ("authorization", second.as_str())];
    assert_eq!(rest.call("GET", "/custom", None, &bob).await.1, "bob");
    assert_eq!(
        rest.call("POST", "/v1/list_api_tokens", Some(&json!({})), &bob)
            .await
            .1["tokens"],
        json!([])
    );
    for value in [
        json!(null),
        json!(42),
        json!(" "),
        json!(" alice"),
        json!("local"),
    ] {
        claims["workos_id"] = value;
        let bad = format!("Bearer {}", new.sign("test", &claims));
        assert_eq!(
            rest.call(
                "GET",
                "/custom",
                None,
                &[(HOP, SECRET), ("authorization", &bad)]
            )
            .await
            .0,
            401
        );
    }
    fs::write(&revoked, r#"{"subjects":[],"session_ids":["login"]}"#).unwrap();
    assert_eq!(rest.call("GET", "/custom", None, &auth).await.0, 401);
    assert_eq!(
        rest.call(
            "POST",
            "/mcp",
            Some(&json!({})),
            &[
                auth[0],
                auth[1],
                ("mcp-session-id", m.mcp_session_id().unwrap())
            ]
        )
        .await
        .0,
        401
    );
    assert_eq!(rest.call("GET", "/custom", None, &pat).await.0, 200);
    fs::write(&revoked, r#"{"subjects":["alice"],"session_ids":[]}"#).unwrap();
    assert_eq!(rest.call("GET", "/custom", None, &pat).await.0, 401);
    assert_eq!(rest.call("GET", "/custom", None, &bob).await.0, 200);
    fs::write(&revoked, "invalid").unwrap();
    assert_eq!(rest.call("GET", "/custom", None, &auth).await.0, 503);
    assert_eq!(
        rest.call("GET", "/custom", None, &[(HOP, SECRET)]).await.0,
        200
    );
    fs::remove_file(hop).unwrap();
    assert_eq!(rest.call("GET", META, None, &auth).await.0, 503);
}

#[test]
fn gateway_requires_complete_configuration() {
    for (extra, field) in [
        ("enabled: true", "hop_token_file"),
        ("subject_claim: workos_id", "enabled"),
        (
            "enabled: true, identity_issuer: 'https://identity.example'",
            "identity_issuer",
        ),
        ("enabled: true, subject_claim: ' '", "subject_claim"),
    ] {
        let source = ConfigSource {
            base_yaml: Some(format!(
                "auth: {{enabled: true, issuer: 'https://issuer.example', resource: '{RESOURCE}', gateway: {{{extra}}}}}"
            )),
            ..Default::default()
        };
        let errors = emcp::resolve_config(&app(), &source)
            .err()
            .expect("incomplete gateway configuration");
        assert!(
            errors
                .iter()
                .any(|e| e.to_string().contains(&format!("auth.gateway.{field}"))),
            "{errors:?}"
        );
    }
}

#[test]
fn retired_broker_fails_closed() {
    let source = |enabled| ConfigSource {
        base_yaml: Some(format!(
            "auth: {{enabled: true, provider: workos, issuer: 'https://issuer.example', resource: 'https://ledger.example/mcp', broker: {{enabled: {enabled}}}}}"
        )),
        ..Default::default()
    };
    assert!(emcp::resolve_config(&app(), &source(false)).is_ok());
    let errors = emcp::resolve_config(&app(), &source(true))
        .err()
        .expect("embedded broker must not start");
    assert!(errors.iter().any(|e| matches!(e, ConfigError::Invalid { key, reason, .. }
        if key == "auth.broker.enabled" && reason.contains("retired"))));
}

#[tokio::test]
async fn retired_broker_routes_are_absent() {
    let issuer = Issuer::start().await;
    let server = issuer.server("  mode: optional\n  broker: {enabled: false}").await;
    let rest = server.rest();
    for (method, path) in [
        ("GET", "/.well-known/oauth-authorization-server"),
        ("GET", "/oauth/authorize"),
        ("POST", "/oauth/register"),
        ("POST", "/oauth/token"),
        ("GET", "/oauth/workos/callback"),
        ("GET", "/oauth/workos/client-metadata.json"),
    ] {
        assert_eq!(rest.call(method, path, None, &[]).await.0, 404, "{path}");
    }
    let (status, metadata) = rest.get(META, None).await;
    assert_eq!(status, 200);
    assert_eq!(metadata["authorization_servers"], json!([issuer.url]));
}

#[tokio::test]
async fn rest_authenticator_handles_cookie_auth_and_csrf_without_affecting_bearer_or_mcp() {
    let issuer = Issuer::start().await;
    let calls = Arc::new(AtomicUsize::new(0));
    let calls_cb = calls.clone();
    let app = AppBuilder::new(AppIdentity {
        name: "test",
        version: "1",
        env_prefix: "T",
        config_file: "test.yaml",
        data_dir: "./data",
    })
    .handler(Identify)
    .tool_with_rest(Write, axum::http::Method::PUT, "/records/{id}")
    .rest_authenticator(move |method, _uri, headers| {
        let calls_cb = calls_cb.clone();
        async move {
            calls_cb.fetch_add(1, Ordering::SeqCst);
            let cookie = headers
                .get(axum::http::header::COOKIE)
                .and_then(|v| v.to_str().ok())
                .unwrap_or("");
            if cookie != "tc_session=valid-sid" {
                return RestAuthOutcome::Anonymous;
            }
            if matches!(method, axum::http::Method::PUT | axum::http::Method::POST) {
                let sfs = headers.get("sec-fetch-site").and_then(|v| v.to_str().ok());
                if sfs != Some("same-origin") {
                    return RestAuthOutcome::Reject {
                        status: axum::http::StatusCode::FORBIDDEN,
                        code: "CSRF_REJECTED",
                        message: "cross-site cookie write refused".into(),
                    };
                }
            }
            RestAuthOutcome::Authenticated(Principal {
                api_token: None,
                authenticated: true,
                subject: "browser-alice".into(),
                issuer: "https://auth.example".into(),
                scopes: vec![],
                claims: json!({"custom": "from-cookie", "sub": "oidc-alice"}),
            })
        }
    })
    .build()
    .unwrap();

    let cfg = TestConfig::default().yaml(&format!(
        "auth:\n  enabled: true\n  mode: optional\n  issuer: {}\n  resource: {RESOURCE}\n",
        issuer.url
    ));
    let s = TestServer::start(app, cfg).await;
    let rest = s.rest();

    // 1. Cookie on optional read route authenticates Principal.
    let (status, body) = rest
        .call("POST", "/v1/identify", Some(&json!({})), &[("cookie", "tc_session=valid-sid"), ("sec-fetch-site", "same-origin")])
        .await;
    assert_eq!(status, 200, "{body}");
    assert_eq!(body["identity"][0], "browser-alice");
    assert_eq!(body["identity"][3], "from-cookie");
    assert_eq!(body["identity"][4], true);

    // 2. Cookie on REQUIRES_AUTH route with same-origin succeeds.
    let (status, body) = rest
        .call("PUT", "/records/r1", Some(&json!({})), &[("cookie", "tc_session=valid-sid"), ("sec-fetch-site", "same-origin")])
        .await;
    assert_eq!(status, 200, "{body}");
    assert_eq!(body["writer"], "browser-alice");
    assert_eq!(body["authenticated"], true);

    // 3. Cookie on REQUIRES_AUTH write without same-origin returns 403 CSRF_REJECTED.
    let (status, body) = rest
        .call("PUT", "/records/r1", Some(&json!({})), &[("cookie", "tc_session=valid-sid"), ("sec-fetch-site", "cross-site")])
        .await;
    assert_eq!(status, 403, "{body}");
    assert_eq!(body["error"]["code"], "CSRF_REJECTED");

    // 4. Bearer token bypasses rest_authenticator completely.
    let before = calls.load(Ordering::SeqCst);
    let tok = issuer.sign("test", &issuer.claims());
    let auth_hdr = format!("Bearer {tok}");
    let (status, body) = rest
        .call("PUT", "/records/r1", Some(&json!({})), &[("authorization", auth_hdr.as_str())])
        .await;
    assert_eq!(status, 200, "{body}");
    assert_eq!(body["writer"], "alice");
    assert_eq!(calls.load(Ordering::SeqCst), before, "Bearer must bypass rest_authenticator");

    // 5. MCP without Authorization does NOT invoke rest_authenticator.
    let before_mcp = calls.load(Ordering::SeqCst);
    let resp = reqwest::Client::new()
        .post(&s.mcp_url)
        .header("cookie", "tc_session=valid-sid")
        .header("accept", "application/json, text/event-stream")
        .header("mcp-protocol-version", "2025-11-25")
        .json(&json!({"jsonrpc": "2.0", "id": 1, "method": "tools/call", "params": {"name": "write", "arguments": {}}}))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 401);
    assert_eq!(calls.load(Ordering::SeqCst), before_mcp, "MCP must not invoke rest_authenticator");

    s.stop().await;
}

#[tokio::test]
async fn mcp_observer_fires_on_successful_tools_list_and_tools_call_only() {
    let issuer = Issuer::start().await;
    let events = Arc::new(std::sync::Mutex::new(Vec::<(String, bool, &'static str)>::new()));
    let ev_cb = events.clone();
    let app = AppBuilder::new(AppIdentity {
        name: "test",
        version: "1",
        env_prefix: "T",
        config_file: "test.yaml",
        data_dir: "./data",
    })
    .handler(Identify)
    .tool_with_rest(Write, axum::http::Method::PUT, "/records/{id}")
    .mcp_observer(move |p, method| {
        let ev_cb = ev_cb.clone();
        async move {
            ev_cb.lock().unwrap().push((p.subject.clone(), p.authenticated, method));
        }
    })
    .build()
    .unwrap();

    let cfg = TestConfig::default().yaml(&format!(
        "auth:\n  enabled: true\n  mode: optional\n  issuer: {}\n  resource: {RESOURCE}\n",
        issuer.url
    ));
    let s = TestServer::start(app, cfg).await;

    let tok = issuer.sign("test", &issuer.claims());
    let auth_hdr = format!("Bearer {tok}");

    // 1. REST calls must NOT invoke mcp_observer.
    let (status, _) = s.rest().call("PUT", "/records/r1", Some(&json!({})), &[("authorization", auth_hdr.as_str())]).await;
    assert_eq!(status, 200);
    assert!(events.lock().unwrap().is_empty(), "REST must not trigger mcp_observer");

    // 2. Authenticated MCP tools/list and tools/call invoke mcp_observer with authenticated principal.
    let mcp = s.mcp_with_headers(&[("authorization", auth_hdr.as_str())]).await;
    let _tools = mcp.list_tools().await;
    let _call = mcp.call("identify", json!({}), Default::default()).await;
    {
        let log = events.lock().unwrap();
        assert!(
            log.iter().any(|(sub, auth, m)| sub == "alice" && *auth && *m == "tools/list"),
            "expected authenticated tools/list observation, got {log:?}"
        );
        assert!(
            log.iter().any(|(sub, auth, m)| sub == "alice" && *auth && *m == "tools/call"),
            "expected authenticated tools/call observation, got {log:?}"
        );
    }

    // 3. Unauthenticated MCP call to REQUIRES_AUTH tool returns 401 and must NOT trigger observer.
    let before_unauth = events.lock().unwrap().len();
    let resp = reqwest::Client::new()
        .post(&s.mcp_url)
        .header("accept", "application/json, text/event-stream")
        .header("mcp-protocol-version", "2025-11-25")
        .json(&json!({"jsonrpc": "2.0", "id": 1, "method": "tools/call", "params": {"name": "write", "arguments": {}}}))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 401);
    assert_eq!(events.lock().unwrap().len(), before_unauth);

    s.stop().await;
}
