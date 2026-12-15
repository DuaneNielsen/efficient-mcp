use base64::{Engine, engine::general_purpose::URL_SAFE_NO_PAD};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use url::Url;

pub(crate) const CLAUDE_CIMD: &str = "https://claude.ai/oauth/claude-code-client-metadata";

pub(crate) const ANTIGRAVITY_CIMD: &str = "https://antigravity.google/oauth/client-metadata.json";
const ANTIGRAVITY_CALLBACK: &str = "https://antigravity.google/oauth-callback";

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

fn valid_public_client(m: &ClientMetadata) -> bool {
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
}

pub(crate) fn validate_registration(m: &ClientMetadata) -> bool {
    valid_public_client(m)
        && m.redirect_uris
            .iter()
            .all(|s| s.len() <= 2048 && loopback(s).is_some())
}
impl ClientMetadata {
    pub fn accepts_redirect(&self, redirect: &str) -> bool {
        if self.client_id.as_deref() == Some(ANTIGRAVITY_CIMD) {
            return redirect == ANTIGRAVITY_CALLBACK
                && self.redirect_uris == [ANTIGRAVITY_CALLBACK];
        }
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

fn published_metadata(id: &str, bytes: &[u8]) -> Option<ClientMetadata> {
    let m: ClientMetadata = serde_json::from_slice(bytes).ok()?;
    if m.client_id.as_deref() != Some(id) {
        return None;
    }
    match id {
        CLAUDE_CIMD if validate_registration(&m) => Some(m),
        ANTIGRAVITY_CIMD if valid_public_client(&m) && m.accepts_redirect(ANTIGRAVITY_CALLBACK) => {
            Some(m)
        }
        _ => None,
    }
}

pub(crate) async fn fetch_metadata(id: &str) -> Option<ClientMetadata> {
    let url = match id {
        CLAUDE_CIMD => CLAUDE_CIMD,
        ANTIGRAVITY_CIMD => ANTIGRAVITY_CIMD,
        _ => return None,
    };
    use std::time::Duration;
    let client = reqwest::Client::builder()
        .redirect(reqwest::redirect::Policy::none())
        .timeout(Duration::from_secs(5))
        .build()
        .ok()?;
    let mut response = client.get(url).send().await.ok()?.error_for_status().ok()?;
    let mut bytes = Vec::new();
    while let Some(chunk) = response.chunk().await.ok()? {
        if bytes.len() + chunk.len() > 16384 {
            return None;
        }
        bytes.extend_from_slice(&chunk);
    }
    published_metadata(id, &bytes)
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
    fn antigravity_requires_its_exact_published_https_callback() {
        let callback = "https://antigravity.google/oauth-callback";
        let mut m: ClientMetadata = serde_json::from_value(serde_json::json!({
            "client_id": "https://antigravity.google/oauth/client-metadata.json",
            "client_name": "Google Antigravity", "redirect_uris": [callback],
            "grant_types": ["authorization_code", "refresh_token"],
            "response_types": ["code"], "token_endpoint_auth_method": "none"
        }))
        .unwrap();
        let bytes = serde_json::to_vec(&m).unwrap();
        assert!(
            published_metadata(ANTIGRAVITY_CIMD, &bytes)
                .unwrap()
                .accepts_redirect(callback)
        );
        assert!(published_metadata(CLAUDE_CIMD, &bytes).is_none());
        assert!(m.accepts_redirect(callback));
        assert!(!validate_registration(&m));
        for other in [
            "https://antigravity.google/oauth-callback/",
            "https://antigravity.google/oauth-callback?state=other",
            "https://antigravity.google:444/oauth-callback",
            "http://localhost:54321/callback",
        ] {
            assert!(!m.accepts_redirect(other));
        }
        m.redirect_uris.push("http://localhost/callback".to_owned());
        assert!(published_metadata(ANTIGRAVITY_CIMD, &serde_json::to_vec(&m).unwrap()).is_none());
        m.redirect_uris.pop();
        m.client_id = None;
        assert!(!m.accepts_redirect(callback));
        assert!(!validate_registration(&m));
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
