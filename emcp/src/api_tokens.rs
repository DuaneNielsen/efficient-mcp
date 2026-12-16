use crate::handler::{Entry, Registry};
use crate::runtime::Runtime;
use crate::{
    ApiTokenIdentity, AppError, AppResult, ErrorCode, Handler, Principal, RequestContext,
    SessionUse,
};
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::any::TypeId;
use subtle::ConstantTimeEq;

pub(crate) const PREFIX: &str = "emcp_pat_";

#[derive(Serialize, JsonSchema)]
pub(crate) struct TokenInfo {
    pub id: String,
    pub label: String,
    pub scopes: Vec<String>,
    pub created_at: i64,
    pub expires_at: Option<i64>,
    pub last_used_at: Option<i64>,
    pub revoked_at: Option<i64>,
}

pub(crate) struct TokenRecord {
    pub info: TokenInfo,
    pub hash: String,
    pub issuer: String,
    pub subject: String,
}
pub(crate) fn now() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs() as i64
}
pub(crate) fn forbidden() -> AppError {
    AppError::domain(
        ErrorCode::new("FORBIDDEN"),
        "API token management requires sign-in with a user JWT",
    )
    .with_http_status(http::StatusCode::FORBIDDEN)
}
pub(crate) fn jwt_only(name: &str) -> bool {
    matches!(name, "create_api_token" | "revoke_api_token")
}
fn require_jwt(p: &Principal) -> AppResult<()> {
    if p.authenticated && p.api_token.is_none() {
        Ok(())
    } else {
        Err(forbidden())
    }
}
pub(crate) async fn verify(rt: &Runtime, bearer: &str) -> Option<Principal> {
    let (id, secret) = bearer.strip_prefix(PREFIX)?.split_once('_')?;
    if id.len() != 24
        || secret.len() != 64
        || !id
            .bytes()
            .chain(secret.bytes())
            .all(|c| c.is_ascii_hexdigit())
    {
        return None;
    }
    let record = rt.store.api_token(id.to_owned()).await.ok()??;
    let hash = Sha256::digest(secret.as_bytes());
    let mut expected = [0u8; 32];
    hex::decode_to_slice(&record.hash, &mut expected).ok()?;
    let t = record.info;
    let at = now();
    if !bool::from(expected.ct_eq(hash.as_slice()))
        || record.issuer != *rt.config.framework.auth.identity_issuer()
        || t.revoked_at.is_some()
        || t.expires_at.is_some_and(|e| e <= at)
    {
        return None;
    }
    if t.last_used_at.is_none_or(|last| last <= at - 60) {
        rt.store.touch_api_token(t.id.clone(), at).await.ok()?;
    }
    Some(Principal {
        api_token: Some(ApiTokenIdentity {
            id: t.id,
            label: t.label,
        }),
        authenticated: true,
        subject: record.subject,
        issuer: record.issuer,
        scopes: t.scopes,
        claims: serde_json::json!({}),
    })
}
pub(crate) fn install(reg: &mut Registry) -> Result<(), String> {
    fn add<H: Handler>(reg: &mut Registry, h: H) -> Result<(), String> {
        let entry = Entry::new_default(h);
        if reg.entries.iter().any(|e| {
            e.name == entry.name
                || e.rest_route == entry.rest_route
                || e.tool_name == entry.tool_name
        }) {
            return Err(format!(
                "API token handler {} conflicts with an application handler",
                entry.name
            ));
        }
        reg.push(TypeId::of::<H>(), entry);
        Ok(())
    }
    add(reg, Create)?;
    add(reg, List)?;
    add(reg, Revoke)
}

#[derive(Deserialize, JsonSchema)]
struct CreateInput {
    label: String,
    expires_in: Option<u64>,
    scopes: Option<Vec<String>>,
}
#[derive(Serialize, JsonSchema)]
pub(crate) struct Minted {
    id: String,
    label: String,
    expires_at: Option<i64>,
    scopes: Vec<String>,
    pub(crate) token: String,
}
struct Create;
impl Handler for Create {
    type Input = CreateInput;
    type Output = Minted;
    const NAME: &'static str = "create_api_token";
    const DESCRIPTION: &'static str = "Create an API token for the signed-in user. The plaintext is shown once and must be stored immediately.";
    const SESSION: SessionUse = SessionUse::None;
    async fn call(&self, ctx: &RequestContext, i: CreateInput) -> AppResult<Minted> {
        let p = ctx.principal();
        require_jwt(p)?;
        let scopes = i.scopes.unwrap_or_else(|| p.scopes.clone());
        if !scopes.iter().all(|s| p.scopes.contains(s)) {
            return Err(AppError::domain(
                ErrorCode::new("FORBIDDEN"),
                "requested scope exceeds the minting JWT",
            )
            .with_http_status(http::StatusCode::FORBIDDEN));
        }
        let (record, minted) = prepare(
            &ctx.rt.config.framework.auth.api_tokens,
            &p.issuer,
            &p.subject,
            i.label,
            scopes,
            i.expires_in,
        )?;
        ctx.store().insert_api_token(record, None).await?;
        ctx.rt
            .metrics
            .cached_counter("emcp.auth.api_tokens.created")
            .add(1, &[]);
        Ok(minted)
    }
}
#[derive(Deserialize, JsonSchema)]
struct Empty {}
#[derive(Serialize, JsonSchema)]
struct Listed {
    tokens: Vec<TokenInfo>,
}
struct List;
impl Handler for List {
    type Input = Empty;
    type Output = Listed;
    const NAME: &'static str = "list_api_tokens";
    const DESCRIPTION: &'static str = "List your API tokens and their metadata.";
    const SESSION: SessionUse = SessionUse::None;
    async fn call(&self, ctx: &RequestContext, _: Empty) -> AppResult<Listed> {
        let p = ctx.principal();
        if !p.authenticated {
            return Err(forbidden());
        }
        Ok(Listed {
            tokens: ctx
                .store()
                .list_api_tokens(p.issuer.clone(), p.subject.clone())
                .await?,
        })
    }
}
#[derive(Deserialize, JsonSchema)]
struct TokenId {
    id: String,
}
#[derive(Serialize, JsonSchema)]
struct Revoked {
    id: String,
}
struct Revoke;
impl Handler for Revoke {
    type Input = TokenId;
    type Output = Revoked;
    const NAME: &'static str = "revoke_api_token";
    const DESCRIPTION: &'static str = "Revoke one of your API tokens.";
    const SESSION: SessionUse = SessionUse::None;
    async fn call(&self, ctx: &RequestContext, i: TokenId) -> AppResult<Revoked> {
        let p = ctx.principal();
        require_jwt(p)?;
        ctx.store()
            .revoke_api_token(i.id.clone(), p.issuer.clone(), p.subject.clone(), now())
            .await?;
        ctx.rt
            .metrics
            .cached_counter("emcp.auth.api_tokens.revoked")
            .add(1, &[]);
        Ok(Revoked { id: i.id })
    }
}

pub(crate) fn prepare(
    cfg: &crate::config::ApiTokenConfig,
    issuer: &str,
    subject: &str,
    label: String,
    mut scopes: Vec<String>,
    expires_in: Option<u64>,
) -> AppResult<(TokenRecord, Minted)> {
    if label.trim().is_empty() || label.len() > 256 {
        return Err(AppError::invalid_input("label must contain 1 to 256 bytes"));
    }
    scopes.sort();
    scopes.dedup();
    let ttl = match (expires_in.or(cfg.default_lifetime), cfg.max_lifetime) {
        (Some(a), Some(b)) => Some(a.min(b)),
        (a, b) => a.or(b),
    };
    let at = now();
    let expires_at = ttl
        .map(|v| {
            i64::try_from(v)
                .ok()
                .and_then(|v| v.checked_add(at))
                .ok_or_else(|| AppError::invalid_input("lifetime out of range"))
        })
        .transpose()?;
    let mut bytes = [0u8; 44];
    getrandom::fill(&mut bytes)
        .map_err(|_| AppError::unavailable("secure randomness unavailable"))?;
    let id = hex::encode(&bytes[..12]);
    let secret = hex::encode(&bytes[12..]);
    let hash = hex::encode(Sha256::digest(secret.as_bytes()));
    let info = TokenInfo {
        id: id.clone(),
        label: label.clone(),
        scopes: scopes.clone(),
        created_at: at,
        expires_at,
        last_used_at: None,
        revoked_at: None,
    };
    let record = TokenRecord {
        info,
        hash,
        issuer: issuer.into(),
        subject: subject.into(),
    };
    let minted = Minted {
        token: format!("{PREFIX}{id}_{secret}"),
        id,
        label,
        expires_at,
        scopes,
    };
    Ok((record, minted))
}
