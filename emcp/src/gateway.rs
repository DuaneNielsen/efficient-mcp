//! Optional gateway boundary. Only the signed issuer can supply an application identity.
use crate::{AuthConfig, Principal, runtime::Runtime};
use axum::{
    extract::{Request, State},
    middleware::Next,
    response::{IntoResponse, Response},
};
use http::StatusCode;
use std::{io::Read, sync::Arc};
use subtle::ConstantTimeEq;

const HEADER: &str = "x-emcp-gateway-hop";

#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct Revocations {
    subjects: Vec<String>,
    session_ids: Vec<String>,
}

fn secret(path: &str) -> Option<Vec<u8>> {
    let file = std::fs::File::open(path).ok()?;
    let meta = file.metadata().ok()?;
    if !meta.is_file() || meta.len() > 128 {
        return None;
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        if meta.permissions().mode() & 0o077 != 0 {
            return None;
        }
    }
    let mut value = String::new();
    file.take(129).read_to_string(&mut value).ok()?;
    let value = value.trim_end_matches(['\r', '\n']);
    (value.len() == 64 && value.bytes().all(|b| b.is_ascii_hexdigit()))
        .then(|| value.as_bytes().to_vec())
}

fn revocations(path: &str) -> Option<Revocations> {
    let file = std::fs::File::open(path).ok()?;
    if !file.metadata().ok()?.is_file() {
        return None;
    }
    let mut data = Vec::new();
    file.take(1048577).read_to_end(&mut data).ok()?;
    if data.len() > 1048576 {
        return None;
    }
    let r: Revocations = serde_json::from_slice(&data).ok()?;
    r.subjects
        .iter()
        .chain(&r.session_ids)
        .all(|s| valid_id(s))
        .then_some(r)
}

fn valid_id(s: &str) -> bool {
    !s.is_empty() && s.trim() == s && !s.chars().any(char::is_control)
}

pub(crate) fn validate(c: &AuthConfig) -> Result<(), (&'static str, &'static str)> {
    let g = &c.gateway;
    if !g.enabled {
        if g != &Default::default() {
            return Err((
                "auth.gateway.enabled",
                "enable the gateway or remove its settings",
            ));
        }
        return Ok(());
    }
    if !c.enabled
        || c.broker.enabled
        || c.resource.is_empty()
        || !["mcp", "rest"]
            .iter()
            .all(|p| c.protect.iter().any(|v| v == p))
    {
        return Err((
            "auth.gateway.enabled",
            "requires enabled auth, explicit resource, protected MCP and REST and disabled embedded broker",
        ));
    }
    if !valid_id(&g.subject_claim) {
        return Err((
            "auth.gateway.subject_claim",
            "expected a signed top-level subject claim",
        ));
    }
    if !g.identity_issuer.is_empty()
        && (g.subject_claim == "sub"
            || !crate::auth::endpoint(&g.identity_issuer)
            || g.identity_issuer.contains('?'))
    {
        return Err((
            "auth.gateway.identity_issuer",
            "requires an absolute issuer and explicit upstream subject claim",
        ));
    }
    if secret(&g.hop_token_file).is_none() {
        return Err((
            "auth.gateway.hop_token_file",
            "expected a private file containing a 64-character hexadecimal secret",
        ));
    }
    if !g.revocations_file.is_empty() && revocations(&g.revocations_file).is_none() {
        return Err((
            "auth.gateway.revocations_file",
            "expected a readable revocation snapshot",
        ));
    }
    Ok(())
}

impl AuthConfig {
    pub(crate) fn identity_issuer(&self) -> &String {
        if self.gateway.enabled && !self.gateway.identity_issuer.is_empty() {
            &self.gateway.identity_issuer
        } else {
            &self.issuer
        }
    }
    pub(crate) fn subject<'a>(&self, claims: &'a serde_json::Value) -> Option<&'a str> {
        let sub = claims["sub"].as_str()?;
        if !self.gateway.enabled {
            return Some(sub);
        }
        let mapped = claims.get(&self.gateway.subject_claim)?.as_str()?;
        (valid_id(sub) && valid_id(mapped) && mapped != self.default_user).then_some(mapped)
    }
}

// Check before route-specific middleware, including public discovery, health and custom routes.
// Remove the hop secret before populating request metadata.
pub(crate) async fn enforce(
    State(rt): State<Arc<Runtime>>,
    mut req: Request,
    next: Next,
) -> Response {
    let path = rt.config.framework.auth.gateway.hop_token_file.clone();
    let Ok(Some(expected)) = tokio::task::spawn_blocking(move || secret(&path)).await else {
        return StatusCode::SERVICE_UNAVAILABLE.into_response();
    };
    if req.headers().get_all(HEADER).iter().count() != 1
        || !req
            .headers_mut()
            .remove(HEADER)
            .is_some_and(|v| bool::from(expected.ct_eq(v.as_bytes())))
    {
        return StatusCode::FORBIDDEN.into_response();
    }
    next.run(req).await
}

pub(crate) async fn revoked(c: &AuthConfig, p: &Principal) -> Result<bool, ()> {
    if !c.gateway.enabled || c.gateway.revocations_file.is_empty() {
        return Ok(false);
    }
    let path = c.gateway.revocations_file.clone();
    let snapshot = tokio::task::spawn_blocking(move || revocations(&path))
        .await
        .map_err(|_| ())?
        .ok_or(())?;
    Ok(snapshot.subjects.contains(&p.subject)
        || p.claims["sid"]
            .as_str()
            .is_some_and(|sid| snapshot.session_ids.iter().any(|v| v == sid)))
}
