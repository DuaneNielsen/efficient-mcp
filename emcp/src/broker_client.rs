use base64::{Engine, engine::general_purpose::URL_SAFE_NO_PAD};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use url::Url;

pub(crate) const CLAUDE_CIMD: &str = "https://claude.ai/oauth/claude-code-client-metadata";

#[derive(Serialize, Deserialize, Clone)]
pub(crate) struct ClientMetadata {
    #[serde(default)]
    pub client_name: String,
    pub redirect_uris: Vec<String>,
    pub token_endpoint_auth_method: Option<String>,
    pub grant_types: Option<Vec<String>>,
    pub response_types: Option<Vec<String>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub client_id: Option<String>,
}

fn loopback(s: &str) -> Option<Url> {
    let url = Url::parse(s).ok()?;
    (url.scheme() == "http"
        && matches!(url.host_str(), Some("localhost" | "127.0.0.1" | "[::1]"))
        && url.username().is_empty()
        && url.password().is_none()
        && url.fragment().is_none()
        && !url
            .query_pairs()
            .any(|(k, _)| matches!(k.as_ref(), "code" | "state" | "error")))
    .then_some(url)
}

pub(crate) fn validate_registration(m: &ClientMetadata) -> bool {
    (1..=16).contains(&m.redirect_uris.len())
        && m.client_name.len() <= 128
        && m.token_endpoint_auth_method
            .as_deref()
            .is_none_or(|s| s == "none")
        && m.response_types.as_ref().is_none_or(|v| v == &["code"])
        && m.grant_types.as_ref().is_none_or(|v| {
            v.iter()
                .all(|s| matches!(s.as_str(), "authorization_code" | "refresh_token"))
        })
        && m.redirect_uris
            .iter()
            .all(|s| s.len() <= 2048 && loopback(s).is_some())
}
impl ClientMetadata {
    pub fn accepts_redirect(&self, redirect: &str) -> bool {
        let Some(mut incoming) = loopback(redirect) else {
            return false;
        };
        let _ = incoming.set_port(None);
        self.redirect_uris.iter().any(|r| {
            loopback(r).is_some_and(|mut u| {
                let _ = u.set_port(None);
                u == incoming
            })
        })
    }
}
pub(crate) async fn claude_metadata() -> Option<ClientMetadata> {
    use std::time::Duration;
    let client = reqwest::Client::builder()
        .redirect(reqwest::redirect::Policy::none())
        .timeout(Duration::from_secs(5))
        .build()
        .ok()?;
    let mut response = client
        .get(CLAUDE_CIMD)
        .send()
        .await
        .ok()?
        .error_for_status()
        .ok()?;
    let mut bytes = Vec::new();
    while let Some(chunk) = response.chunk().await.ok()? {
        if bytes.len() + chunk.len() > 16384 {
            return None;
        }
        bytes.extend_from_slice(&chunk);
    }
    let m: ClientMetadata = serde_json::from_slice(&bytes).ok()?;
    (m.client_id.as_deref() == Some(CLAUDE_CIMD) && validate_registration(&m)).then_some(m)
}
pub(crate) fn valid_challenge(challenge: &str) -> bool {
    challenge.len() == 43
        && URL_SAFE_NO_PAD
            .decode(challenge)
            .is_ok_and(|b| b.len() == 32)
}
pub(crate) fn verify_pkce(challenge: &str, verifier: &str) -> bool {
    (43..=128).contains(&verifier.len())
        && verifier
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b"-._~".contains(&b))
        && URL_SAFE_NO_PAD.encode(Sha256::digest(verifier.as_bytes())) == challenge
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn native_redirects_match_registered_host_path_and_query_with_ephemeral_port() {
        let m: ClientMetadata = serde_json::from_value(serde_json::json!({
            "client_name": "Native", "redirect_uris":["http://localhost/callback"]
        }))
        .unwrap();
        assert!(validate_registration(&m));
        assert!(m.accepts_redirect("http://localhost:51234/callback"));
        for uri in [
            "http://example.com/callback",
            "http://127.0.0.1:51234/callback",
            "http://localhost/other",
            "http://localhost/callback?code=x",
            "http://localhost/callback#test",
        ] {
            assert!(!m.accepts_redirect(uri));
        }
    }

    #[test]
    fn rfc7636_example_matches_s256() {
        let challenge = "E9Melhoa2OwvFrEMTJguCHaoeK1t8URWbuGJSstw-cM";
        assert!(valid_challenge(challenge));
        assert!(verify_pkce(
            challenge,
            "dBjftJeZ4CVP-mB92K27uhbUJU1p1r_wW1gFWFOEjXk"
        ));
        assert!(!verify_pkce(challenge, "short"));
    }
}
