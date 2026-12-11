//! WorkOS Connect is the upstream OpenID Provider. Its redirect URI is derived
//! exclusively from the configured public resource and never from the MCP client.
use crate::{AuthConfig, Principal, auth::Verifier};
use base64::{Engine, engine::general_purpose::URL_SAFE_NO_PAD};
use http::HeaderMap;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::time::Duration;
use url::{Host, Url, form_urlencoded};

pub(crate) const CALLBACK_PATH: &str = "/oauth/workos/callback";
pub(crate) const METADATA_PATH: &str = "/oauth/workos/client-metadata.json";

fn local_host(url: &Url) -> bool {
    match url.host() {
        Some(Host::Domain(host)) => {
            let host = host.trim_end_matches('.');
            host == "localhost" || host.ends_with(".localhost")
        }
        Some(Host::Ipv4(ip)) => ip.is_loopback() || ip.is_unspecified(),
        Some(Host::Ipv6(ip)) => {
            ip.is_loopback()
                || ip.is_unspecified()
                || ip
                    .to_ipv4_mapped()
                    .is_some_and(|ip| ip.is_loopback() || ip.is_unspecified())
        }
        None => true,
    }
}

fn public_origin(c: &AuthConfig) -> Option<Url> {
    let resource = Url::parse(&c.resource).ok()?;
    if resource.scheme() != "https"
        || local_host(&resource)
        || !resource.username().is_empty()
        || resource.password().is_some()
        || resource.query().is_some()
        || resource.fragment().is_some()
    {
        return None;
    }
    resource.join("/").ok()
}

pub(crate) fn metadata_document(c: &AuthConfig, name: &str) -> Option<Value> {
    let origin = public_origin(c)?;
    Some(json!({
        "client_id": origin.join(METADATA_PATH).ok()?.as_str(),
        "client_name": name,
        "client_uri": origin.as_str(),
        "redirect_uris": [origin.join(CALLBACK_PATH).ok()?.as_str()],
        "response_types": ["code"],
        "grant_types": ["authorization_code", "refresh_token"],
        "token_endpoint_auth_method": "none"
    }))
}

// Persisted with the expiring authorization transaction. The verifier stays
// server-side until the upstream code exchange; never serialize this for a client.
#[derive(Deserialize, Serialize)]
pub(crate) struct UpstreamProof {
    verifier: String,
    nonce: String,
    scopes: Vec<String>,
}

pub(crate) struct WorkosUpstream {
    http: reqwest::Client,
    authorize: Url,
    token: Url,
    callback: Url,
    client_id: String,
    client_secret: Option<String>,
}

impl WorkosUpstream {
    pub(crate) fn new(
        c: &AuthConfig,
        client_id: Option<&str>,
        client_secret: Option<&str>,
    ) -> Result<Self, &'static str> {
        let origin = public_origin(c).ok_or("broker requires a public HTTPS resource")?;
        let callback = origin
            .join(CALLBACK_PATH)
            .map_err(|_| "invalid callback URL")?;
        let client_id = match (client_id, client_secret) {
            (None, None) => origin
                .join(METADATA_PATH)
                .map_err(|_| "invalid metadata URL")?
                .into(),
            (Some(id), Some(secret)) if !id.trim().is_empty() && !secret.trim().is_empty() => {
                id.to_owned()
            }
            _ => return Err("configure both the WorkOS client ID and secret, or omit both"),
        };
        let issuer = Url::parse(&c.issuer).map_err(|_| "invalid WorkOS issuer")?;
        if (issuer.scheme() != "https" && !(issuer.scheme() == "http" && local_host(&issuer)))
            || !issuer.has_host()
            || !issuer.username().is_empty()
            || issuer.password().is_some()
            || issuer.query().is_some()
            || issuer.fragment().is_some()
            || issuer.path() != "/"
        {
            return Err("expected a WorkOS HTTPS issuer origin");
        }
        let http = reqwest::Client::builder()
            .timeout(Duration::from_secs(8))
            .redirect(reqwest::redirect::Policy::none())
            .build()
            .map_err(|_| "could not initialize WorkOS HTTP client")?;
        Ok(Self {
            http,
            authorize: issuer
                .join("/oauth2/authorize")
                .map_err(|_| "invalid authorize URL")?,
            token: issuer
                .join("/oauth2/token")
                .map_err(|_| "invalid token URL")?,
            callback,
            client_id,
            client_secret: client_secret.map(str::to_owned),
        })
    }

    pub(crate) fn start(
        &self,
        state: &str,
        scopes: &[String],
    ) -> Result<(Url, UpstreamProof), &'static str> {
        let random = || {
            let mut bytes = [0; 32];
            getrandom::fill(&mut bytes).map_err(|_| "could not generate OAuth transaction")?;
            Ok::<_, &'static str>(URL_SAFE_NO_PAD.encode(bytes))
        };
        let verifier = random()?;
        let nonce = random()?;
        let mut scopes = scopes.to_owned();
        if !scopes.iter().any(|s| s == "openid") {
            scopes.push("openid".to_owned());
        }
        let challenge = URL_SAFE_NO_PAD.encode(Sha256::digest(verifier.as_bytes()));
        let mut url = self.authorize.clone();
        url.query_pairs_mut().extend_pairs([
            ("client_id", self.client_id.as_str()),
            ("redirect_uri", self.callback.as_str()),
            ("response_type", "code"),
            ("scope", &scopes.join(" ")),
            ("state", state),
            ("nonce", &nonce),
            ("code_challenge", &challenge),
            ("code_challenge_method", "S256"),
        ]);
        Ok((
            url,
            UpstreamProof {
                verifier,
                nonce,
                scopes,
            },
        ))
    }

    pub(crate) async fn exchange(
        &self,
        verifier: &Verifier,
        c: &AuthConfig,
        code: &str,
        proof: &UpstreamProof,
    ) -> Result<Principal, &'static str> {
        #[derive(Deserialize)]
        struct Tokens {
            id_token: String,
            scope: Option<String>,
        }

        let body = {
            let mut form = form_urlencoded::Serializer::new(String::new());
            form.extend_pairs([
                ("grant_type", "authorization_code"),
                ("code", code),
                ("redirect_uri", self.callback.as_str()),
                ("client_id", &self.client_id),
                ("code_verifier", &proof.verifier),
            ]);
            if let Some(secret) = &self.client_secret {
                form.append_pair("client_secret", secret);
            }
            form.finish()
        };
        let response = self
            .http
            .post(self.token.clone())
            .header(
                http::header::CONTENT_TYPE,
                "application/x-www-form-urlencoded",
            )
            .body(body)
            .send()
            .await
            .map_err(|_| "WorkOS token exchange unavailable")?;
        if !response.status().is_success() {
            return Err("WorkOS declined the code exchange");
        }
        let tokens: Tokens = response
            .json()
            .await
            .map_err(|_| "invalid WorkOS token response")?;
        let mut oidc_config = c.clone();
        oidc_config.audience = vec![self.client_id.clone()];
        let mut principal = verifier
            .verify(&oidc_config, &tokens.id_token, &HeaderMap::new())
            .await
            .ok_or("invalid WorkOS ID token")?;
        let claims = &principal.claims;
        if principal.subject.is_empty()
            || claims["nonce"].as_str() != Some(&proof.nonce)
            || claims["iat"].as_u64().is_none()
            || claims
                .get("azp")
                .is_some_and(|azp| azp.as_str() != Some(&self.client_id))
            || claims["aud"]
                .as_array()
                .is_some_and(|a| a.len() > 1 && claims["azp"].as_str() != Some(&self.client_id))
        {
            return Err("invalid WorkOS ID token claims");
        }
        // RFC 6749 allows omission of scope when the full requested set was granted.
        principal.scopes = proof
            .scopes
            .iter()
            .filter(|s| {
                tokens
                    .scope
                    .as_ref()
                    .is_none_or(|granted| granted.split_ascii_whitespace().any(|g| g == s.as_str()))
            })
            .cloned()
            .collect();
        Ok(principal)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::{Router, response::Redirect, routing::post};
    use std::{
        collections::HashMap,
        sync::Arc,
        sync::atomic::{AtomicUsize, Ordering},
    };

    fn auth() -> AuthConfig {
        AuthConfig {
            resource: "https://ledger.example.org/mcp".into(),
            issuer: "https://tenant.authkit.app".into(),
            ..Default::default()
        }
    }

    #[test]
    fn cimd_names_only_the_resource_domain_and_server_callback() {
        let auth = auth();
        let doc = metadata_document(&auth, "My Ledger").unwrap();
        let callback = "https://ledger.example.org/oauth/workos/callback";
        assert_eq!(doc["redirect_uris"], json!([callback]));
        assert_eq!(doc["token_endpoint_auth_method"], "none");
        let upstream = WorkosUpstream::new(&auth, None, None).unwrap();
        let (target, proof) = upstream.start("upstream-state", &["email".into()]).unwrap();
        assert_eq!(target.host_str(), Some("tenant.authkit.app"));
        let query: HashMap<_, _> = target.query_pairs().collect();
        assert_eq!(query["client_id"], doc["client_id"].as_str().unwrap());
        assert_eq!(query["redirect_uri"], callback);
        assert_eq!(query["scope"], "email openid");
        assert_eq!(query["nonce"], proof.nonce);
        assert_eq!(query["state"], "upstream-state");
        assert_eq!(query["code_challenge_method"], "S256");
        assert_eq!(
            query["code_challenge"],
            URL_SAFE_NO_PAD.encode(Sha256::digest(proof.verifier.as_bytes()))
        );
        assert!(!query.contains_key("code_verifier"));
        let (_, other) = upstream.start("another-state", &[]).unwrap();
        assert_ne!(proof.nonce, other.nonce);
        assert_ne!(proof.verifier, other.verifier);
    }

    #[test]
    fn callback_requires_a_public_https_origin_and_credentials_are_paired() {
        for resource in [
            "https://localhost:54321/mcp",
            "https://foo.localhost/mcp",
            "https://127.0.0.1/mcp",
            "https://[::1]/mcp",
            "https://[::ffff:127.0.0.1]/mcp",
            "http://ledger.example.org/mcp",
            "https://user@ledger.example.org/mcp",
        ] {
            let c = AuthConfig {
                resource: resource.into(),
                ..auth()
            };
            assert!(metadata_document(&c, "App").is_none(), "{resource}");
            assert!(WorkosUpstream::new(&c, None, None).is_err(), "{resource}");
        }
        assert!(WorkosUpstream::new(&auth(), Some("client"), None).is_err());
        assert!(WorkosUpstream::new(&auth(), None, Some("secret")).is_err());
    }

    #[tokio::test]
    async fn confidential_exchange_uses_same_callback_and_does_not_forward_credentials_on_redirect()
    {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let issuer = format!("http://{}", listener.local_addr().unwrap());
        let c = AuthConfig { issuer, ..auth() };
        let upstream = WorkosUpstream::new(&c, Some("server-id"), Some("test-only")).unwrap();
        let (authorization, proof) = upstream.start("state", &[]).unwrap();
        assert!(!authorization.as_str().contains("test-only"));
        let expected_verifier = proof.verifier.clone();
        let redirects = Arc::new(AtomicUsize::new(0));
        let recorded = redirects.clone();
        let app = Router::new()
            .route(
                "/oauth2/token",
                post(move |body: String| async move {
                    let form: HashMap<_, _> = form_urlencoded::parse(body.as_bytes()).collect();
                    assert_eq!(
                        form["redirect_uri"],
                        "https://ledger.example.org/oauth/workos/callback"
                    );
                    assert_eq!(form["code"], "upstream-code");
                    assert_eq!(form["client_secret"], "test-only");
                    assert_eq!(form["client_id"], "server-id");
                    assert_eq!(form["code_verifier"], expected_verifier);
                    Redirect::temporary("/unexpected")
                }),
            )
            .route(
                "/unexpected",
                post(move || async move {
                    recorded.fetch_add(1, Ordering::Relaxed);
                }),
            );
        let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        let result = upstream
            .exchange(&Verifier::default(), &c, "upstream-code", &proof)
            .await;
        assert_eq!(result.err(), Some("WorkOS declined the code exchange"));
        assert_eq!(redirects.load(Ordering::Relaxed), 0);
        server.abort();
    }
}
