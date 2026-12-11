use super::*;
use crate::api_tokens::{TokenInfo, TokenRecord};

pub(super) const DDL: &str = "CREATE TABLE IF NOT EXISTS emcp_api_tokens (
    id TEXT PRIMARY KEY, issuer TEXT NOT NULL, subject TEXT NOT NULL, label TEXT NOT NULL,
    secret_hash TEXT NOT NULL, scopes TEXT NOT NULL, created_at BIGINT NOT NULL,
    expires_at BIGINT, last_used_at BIGINT, revoked_at BIGINT);
    CREATE INDEX IF NOT EXISTS emcp_api_tokens_owner ON emcp_api_tokens(issuer,subject,created_at);
    CREATE TABLE IF NOT EXISTS emcp_api_token_operators (token_id TEXT PRIMARY KEY, minted_by TEXT NOT NULL)";

impl Store {
    pub(crate) async fn insert_api_token(
        &self,
        record: TokenRecord,
        minted_by: Option<String>,
    ) -> AppResult<()> {
        let t = record.info;
        let scopes = serde_json::to_string(&t.scopes).map_err(AppError::internal)?;
        self.write(move |s| {
            s.execute("INSERT INTO emcp_api_tokens(id,issuer,subject,label,secret_hash,scopes,created_at,expires_at) VALUES (?,?,?,?,?,?,?,?)",
                binds![t.id,record.issuer,record.subject,t.label,record.hash,scopes,t.created_at,t.expires_at])?;
            if let Some(operator) = &minted_by {
                s.execute("INSERT INTO emcp_api_token_operators(token_id,minted_by) VALUES (?,?)", binds![t.id,operator.as_str()])?;
            }
            Ok(())
        }).await
    }

    pub(crate) async fn api_token(&self, id: String) -> AppResult<Option<TokenRecord>> {
        self.read(move |s,_| Ok(s.optional(
            "SELECT id,label,scopes,created_at,expires_at,last_used_at,revoked_at,issuer,subject,secret_hash FROM emcp_api_tokens WHERE id=?",
            binds![id], |r| Ok(TokenRecord { info: decode(r)?, issuer:r.get(7)?, subject:r.get(8)?, hash:r.get(9)? }))?)).await
    }
    pub(crate) async fn list_api_tokens(
        &self,
        issuer: String,
        subject: String,
    ) -> AppResult<Vec<TokenInfo>> {
        self.read(move |s,_| Ok(s.rows("SELECT id,label,scopes,created_at,expires_at,last_used_at,revoked_at FROM emcp_api_tokens WHERE issuer=? AND subject=? ORDER BY created_at,id",
            binds![issuer,subject])?.iter().map(decode).collect::<emcp_db::DbResult<_>>()?)).await
    }
    pub(crate) async fn operator_list_tokens(
        &self,
        issuer: String,
        subject: Option<String>,
    ) -> AppResult<Vec<serde_json::Value>> {
        self.read(move |s, _| {
            let rows = s.rows(
                "SELECT t.id,t.label,t.scopes,t.created_at,t.expires_at,t.last_used_at,t.revoked_at,t.subject,a.minted_by
                 FROM emcp_api_tokens t LEFT JOIN emcp_api_token_operators a ON a.token_id=t.id
                 WHERE t.issuer=? AND t.subject=COALESCE(?,t.subject) ORDER BY t.created_at,t.id",
                binds![issuer,subject])?;
            rows.iter().map(|r| {
                let mut item = serde_json::to_value(decode(r)?).map_err(AppError::internal)?;
                item["subject"] = r.get::<String>(7)?.into();
                item["minted_by"] = r.get::<Option<String>>(8)?.into();
                Ok(item)
            }).collect()
        }).await
    }

    pub(crate) async fn touch_api_token(&self, id: String, now: i64) -> AppResult<()> {
        self.write(move |s| {
            s.execute("UPDATE emcp_api_tokens SET last_used_at=? WHERE id=? AND revoked_at IS NULL AND (last_used_at IS NULL OR last_used_at<=?)",binds![now,id,now-60])?;
            Ok(())
        }).await
    }
    pub(crate) async fn revoke_api_token(
        &self,
        id: String,
        issuer: String,
        subject: String,
        now: i64,
    ) -> AppResult<()> {
        self.write(move |s| {
            if s.execute("UPDATE emcp_api_tokens SET revoked_at=COALESCE(revoked_at,?) WHERE id=? AND issuer=? AND subject=?",binds![now,id,issuer,subject])? == 0 {
                return Err(AppError::not_found("API token not found"));
            }
            Ok(())
        }).await
    }
}
fn decode(r: &emcp_db::Row) -> emcp_db::DbResult<TokenInfo> {
    Ok(TokenInfo {
        id: r.get(0)?,
        label: r.get(1)?,
        scopes: serde_json::from_str(&r.get::<String>(2)?)
            .map_err(|e| DbError::Other(e.to_string()))?,
        created_at: r.get(3)?,
        expires_at: r.get(4)?,
        last_used_at: r.get(5)?,
        revoked_at: r.get(6)?,
    })
}
