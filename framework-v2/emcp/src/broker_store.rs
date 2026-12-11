//! Durable state for the authorization broker's downstream grants.
use crate::{
    Principal,
    broker_client::{ClientMetadata, verify_pkce},
};
use emcp_db::{Db, DbError, DbResult, DbTx, Migration, MigrationTx};
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use sha2::{Digest, Sha256};

pub(crate) const ACCESS_PREFIX: &str = "emcp_bat_";
const REFRESH_PREFIX: &str = "emcp_brt_";

#[derive(Serialize, Deserialize, Clone)]
pub(crate) struct BrokerGrant {
    pub client_id: String,
    pub resource: String,
    pub subject: String,
    pub issuer: String,
    pub scopes: Vec<String>,
    pub claims: serde_json::Value,
}

pub(crate) struct TokenPair {
    pub access_token: String,
    pub refresh_token: Option<String>,
    pub scopes: Vec<String>,
    pub expires_in: i64,
}

#[derive(Clone)]
pub(crate) struct BrokerStore {
    db: Db,
}

fn init(tx: &mut MigrationTx<'_>) -> DbResult<()> {
    tx.execute(
        "CREATE TABLE broker_clients (id TEXT PRIMARY KEY, metadata TEXT NOT NULL)",
        &[],
    )?;
    tx.execute("CREATE TABLE broker_pending (handle TEXT PRIMARY KEY, payload TEXT NOT NULL, expires_at INTEGER NOT NULL)", &[])?;
    tx.execute("CREATE TABLE broker_codes (handle TEXT PRIMARY KEY, payload TEXT NOT NULL, redirect_uri TEXT NOT NULL, challenge TEXT NOT NULL, expires_at INTEGER NOT NULL)", &[])?;
    tx.execute("CREATE TABLE broker_tokens (handle TEXT PRIMARY KEY, kind TEXT NOT NULL, family TEXT NOT NULL, spent INTEGER NOT NULL, payload TEXT NOT NULL, expires_at INTEGER NOT NULL)", &[])?;
    tx.execute(
        "CREATE INDEX broker_tokens_family ON broker_tokens (family)",
        &[],
    )?;
    tx.execute(
        "CREATE INDEX broker_tokens_expiry ON broker_tokens (expires_at)",
        &[],
    )?;
    tx.execute(
        "CREATE INDEX broker_codes_expiry ON broker_codes (expires_at)",
        &[],
    )?;
    tx.execute(
        "CREATE INDEX broker_pending_expiry ON broker_pending (expires_at)",
        &[],
    )?;
    Ok(())
}

fn encode<T: Serialize>(value: &T) -> DbResult<String> {
    serde_json::to_string(value).map_err(|_| DbError::Other("cannot encode broker record".into()))
}

fn decode<T: DeserializeOwned>(value: String) -> DbResult<T> {
    serde_json::from_str(&value).map_err(|_| DbError::Other("invalid broker record".into()))
}

fn hash(handle: &str) -> String {
    hex::encode(Sha256::digest(handle.as_bytes()))
}

fn handle(prefix: &str) -> DbResult<String> {
    let mut bytes = [0; 32];
    getrandom::fill(&mut bytes)
        .map_err(|_| DbError::Other("broker token generation failed".into()))?;
    Ok(format!("{prefix}{}", hex::encode(bytes)))
}

fn expiry(now: i64, ttl: i64) -> DbResult<i64> {
    now.checked_add(ttl)
        .filter(|end| *end > now)
        .ok_or_else(|| DbError::Other("invalid broker token lifetime".into()))
}

impl BrokerStore {
    pub(crate) fn new(db: Db) -> DbResult<Self> {
        db.migrate(&[Migration::new(1, "broker_grants", init)])?;
        Ok(Self { db })
    }

    pub(crate) fn put_client(&self, id: &str, metadata: &ClientMetadata) -> DbResult<()> {
        self.db.execute(
            "INSERT INTO broker_clients (id, metadata) VALUES (?, ?)",
            &[id.into(), encode(metadata)?.into()],
        )?;
        Ok(())
    }

    pub(crate) fn get_client(&self, id: &str) -> DbResult<Option<ClientMetadata>> {
        self.db
            .query_optional(
                "SELECT metadata FROM broker_clients WHERE id = ?",
                &[id.into()],
            )?
            .map(|row| decode(row.get(0)?))
            .transpose()
    }

    pub(crate) fn put_pending<T: Serialize>(
        &self,
        state: &str,
        payload: &T,
        expires_at: i64,
        now: i64,
    ) -> DbResult<()> {
        let payload = encode(payload)?;
        self.db.transaction(|tx| {
            tx.execute(
                "DELETE FROM broker_pending WHERE expires_at <= ?",
                &[now.into()],
            )?;
            tx.execute(
                "INSERT INTO broker_pending (handle,payload,expires_at) VALUES (?, ?, ?)",
                &[hash(state).into(), (&payload).into(), expires_at.into()],
            )?;
            Ok(())
        })
    }

    pub(crate) fn take_pending<T: DeserializeOwned>(
        &self,
        state: &str,
        now: i64,
    ) -> DbResult<Option<T>> {
        let key = hash(state);
        self.db.transaction(|tx| {
            let Some(row) = tx.query_optional(
                "SELECT payload FROM broker_pending WHERE handle = ? AND expires_at > ?",
                &[(&key).into(), now.into()],
            )?
            else {
                return Ok(None);
            };
            if tx.execute(
                "DELETE FROM broker_pending WHERE handle = ?",
                &[(&key).into()],
            )? != 1
            {
                return Ok(None);
            }
            decode(row.get(0)?).map(Some)
        })
    }

    pub(crate) fn put_code(
        &self,
        code: &str,
        grant: &BrokerGrant,
        redirect_uri: &str,
        challenge: &str,
        expires_at: i64,
        now: i64,
    ) -> DbResult<()> {
        let payload = encode(grant)?;
        self.db.transaction(|tx| {
            tx.execute("DELETE FROM broker_codes WHERE expires_at <= ?", &[now.into()])?;
            tx.execute(
                "INSERT INTO broker_codes (handle,payload,redirect_uri,challenge,expires_at) VALUES (?, ?, ?, ?, ?)",
                &[hash(code).into(), (&payload).into(), redirect_uri.into(), challenge.into(), expires_at.into()])?;
            Ok(())
        })
    }

    #[allow(clippy::too_many_arguments)]
    pub(crate) fn redeem_code(
        &self,
        code: &str,
        client_id: &str,
        redirect_uri: &str,
        verifier: &str,
        resource: Option<&str>,
        now: i64,
        access_ttl: i64,
        refresh_ttl: i64,
    ) -> DbResult<Option<TokenPair>> {
        let key = hash(code);
        self.db.transaction(|tx| {
            let Some(row) = tx.query_optional(
                "SELECT payload, redirect_uri, challenge FROM broker_codes WHERE handle = ? AND expires_at > ?",
                &[(&key).into(), now.into()],
            )? else {
                return Ok(None);
            };
            let grant: BrokerGrant = decode(row.get(0)?)?;
            if grant.client_id != client_id || resource.is_some_and(|r| r != grant.resource)
                || redirect_uri != row.get::<String>(1)? || !verify_pkce(&row.get::<String>(2)?, verifier) {
                return Ok(None);
            }
            if tx.execute("DELETE FROM broker_codes WHERE handle = ?", &[(&key).into()])? != 1 {
                return Ok(None);
            }
            issue(tx, &grant, None, now, access_ttl, expiry(now, refresh_ttl)?).map(Some)
        })
    }

    #[allow(clippy::too_many_arguments)]
    pub(crate) fn rotate_refresh(
        &self,
        refresh: &str,
        client_id: &str,
        resource: Option<&str>,
        scopes: Option<&[String]>,
        now: i64,
        access_ttl: i64,
        refresh_ttl: i64,
    ) -> DbResult<Option<TokenPair>> {
        if !refresh.starts_with(REFRESH_PREFIX) {
            return Ok(None);
        }
        let key = hash(refresh);
        self.db.transaction(|tx| {
            let Some(row) = tx.query_optional(
                "SELECT payload, family, spent, expires_at FROM broker_tokens WHERE handle = ? AND kind = 'refresh' AND expires_at > ?",
                &[(&key).into(), now.into()],
            )? else {
                return Ok(None);
            };
            let mut grant: BrokerGrant = decode(row.get(0)?)?;
            if grant.client_id != client_id || resource.is_some_and(|r| r != grant.resource) {
                return Ok(None);
            }
            let family: String = row.get(1)?;
            if row.get::<i64>(2)? != 0 {
                tx.execute("DELETE FROM broker_tokens WHERE family = ?", &[family.into()])?;
                return Ok(None);
            }
            if let Some(scopes) = scopes {
                if scopes.iter().any(|s| !grant.scopes.contains(s)) {
                    return Ok(None);
                }
                grant.scopes = scopes.to_vec();
            }
            if tx.execute("UPDATE broker_tokens SET spent = 1 WHERE handle = ? AND spent = 0", &[(&key).into()])? != 1 {
                return Ok(None);
            }
            let refresh_end = row.get::<i64>(3)?.min(expiry(now, refresh_ttl)?);
            issue(tx, &grant, Some(&family), now, access_ttl, refresh_end).map(Some)
        })
    }

    pub(crate) fn lookup_access(
        &self,
        token: &str,
        resource: &str,
        now: i64,
    ) -> DbResult<Option<Principal>> {
        if !token.starts_with(ACCESS_PREFIX) {
            return Ok(None);
        }
        let Some(row) = self.db.query_optional("SELECT payload FROM broker_tokens WHERE handle = ? AND kind = 'access' AND expires_at > ?", &[hash(token).into(),now.into()])? else {
                return Ok(None);
            };
        let grant: BrokerGrant = decode(row.get(0)?)?;
        if grant.resource != resource {
            return Ok(None);
        }
        Ok(Some(Principal {
            api_token: None,
            authenticated: true,
            subject: grant.subject,
            issuer: grant.issuer,
            scopes: grant.scopes,
            claims: grant.claims,
        }))
    }
}

fn issue(
    tx: &DbTx<'_>,
    grant: &BrokerGrant,
    family: Option<&str>,
    now: i64,
    access_ttl: i64,
    refresh_end: i64,
) -> DbResult<TokenPair> {
    tx.execute(
        "DELETE FROM broker_tokens WHERE expires_at <= ?",
        &[now.into()],
    )?;
    let access_token = handle(ACCESS_PREFIX)?;
    let access_key = hash(&access_token);
    let family = family.unwrap_or(&access_key);
    let access_end = expiry(now, access_ttl)?.min(refresh_end);
    let payload = encode(grant)?;
    let insert = "INSERT INTO broker_tokens (handle,kind,family,spent,payload,expires_at) VALUES (?, ?, ?, 0, ?, ?)";
    tx.execute(
        insert,
        &[
            access_key.as_str().into(),
            "access".into(),
            family.into(),
            (&payload).into(),
            access_end.into(),
        ],
    )?;
    let refresh_token = if grant.scopes.iter().any(|s| s == "offline_access") {
        let token = handle(REFRESH_PREFIX)?;
        tx.execute(
            insert,
            &[
                hash(&token).into(),
                "refresh".into(),
                family.into(),
                payload.into(),
                refresh_end.into(),
            ],
        )?;
        Some(token)
    } else {
        None
    };
    Ok(TokenPair {
        access_token,
        refresh_token,
        expires_in: access_end - now,
        scopes: grant.scopes.clone(),
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::{path::Path, time::Duration};

    const VERIFIER: &str = "dBjftJeZ4CVP-mB92K27uhbUJU1p1r_wW1gFWFOEjXk";
    const CHALLENGE: &str = "E9Melhoa2OwvFrEMTJguCHaoeK1t8URWbuGJSstw-cM";
    const RESOURCE: &str = "https://ledger.example/mcp";
    const REDIRECT: &str = "http://127.0.0.1:2030/callback";

    fn open(path: &Path) -> BrokerStore {
        BrokerStore::new(Db::open_sqlite(path, Duration::from_secs(4)).unwrap()).unwrap()
    }
    fn grant(offline: bool) -> BrokerGrant {
        let mut scopes = vec!["read".to_owned(), "write".to_owned()];
        if offline {
            scopes.push("offline_access".into());
        }
        BrokerGrant {
            client_id: "client".into(),
            resource: RESOURCE.into(),
            subject: "subject1".into(),
            issuer: "issuer1".into(),
            scopes,
            claims: serde_json::json!({"email":"person@example.org"}),
        }
    }
    fn redeem(store: &BrokerStore, now: i64) -> Option<TokenPair> {
        store
            .redeem_code(
                "code",
                "client",
                REDIRECT,
                VERIFIER,
                Some(RESOURCE),
                now,
                10,
                100,
            )
            .unwrap()
    }

    #[test]
    fn pending_survives_restart_and_has_one_winner() {
        let temp = tempfile::tempdir().unwrap();
        let path = temp.path().join("db");
        let first = open(&path);
        first
            .put_pending("random state", &String::from("transaction"), 110, 100)
            .unwrap();
        let stored: String = first
            .db
            .query_one("SELECT handle FROM broker_pending", &[])
            .unwrap()
            .get(0)
            .unwrap();
        assert_eq!(stored, hash("random state"));
        drop(first);
        let a = open(&path);
        let b = open(&path);
        let gate = std::sync::Arc::new(std::sync::Barrier::new(2));
        let threads = [a, b].map(|store| {
            let gate = gate.clone();
            std::thread::spawn(move || {
                gate.wait();
                store.take_pending::<String>("random state", 109).unwrap()
            })
        });
        let results: Vec<_> = threads
            .into_iter()
            .filter_map(|t| t.join().unwrap())
            .collect();
        assert_eq!(results, ["transaction"]);
        let store = open(&path);
        store.put_pending("another", &true, 110, 109).unwrap();
        assert_eq!(store.take_pending::<bool>("another", 110).unwrap(), None);
    }

    #[test]
    fn code_binds_client_redirect_resource_and_pkce_then_expires() {
        let temp = tempfile::tempdir().unwrap();
        let store = open(&temp.path().join("db"));
        store
            .put_code("code", &grant(false), REDIRECT, CHALLENGE, 110, 100)
            .unwrap();
        for (client, redirect, verifier, resource) in [
            ("other", REDIRECT, VERIFIER, RESOURCE),
            ("client", "wrong", VERIFIER, RESOURCE),
            ("client", REDIRECT, "invalid verifier", RESOURCE),
            ("client", REDIRECT, VERIFIER, "different resource"),
        ] {
            assert!(
                store
                    .redeem_code(
                        "code",
                        client,
                        redirect,
                        verifier,
                        Some(resource),
                        100,
                        10,
                        100
                    )
                    .unwrap()
                    .is_none()
            );
        }
        let pair = redeem(&store, 109).unwrap();
        assert!(pair.refresh_token.is_none());
        assert!(redeem(&store, 109).is_none());
        assert!(
            store
                .lookup_access(&pair.access_token, "other", 109)
                .unwrap()
                .is_none()
        );
        let who = store
            .lookup_access(&pair.access_token, RESOURCE, 118)
            .unwrap()
            .unwrap();
        assert_eq!(who.subject, "subject1");
        assert_eq!(who.scopes, ["read", "write"]);
        assert!(
            store
                .lookup_access(&pair.access_token, RESOURCE, 119)
                .unwrap()
                .is_none()
        );
        store
            .put_code("code", &grant(false), REDIRECT, CHALLENGE, 110, 109)
            .unwrap();
        assert!(redeem(&store, 110).is_none());
    }

    #[test]
    fn rotation_narrows_scopes_and_replay_revokes_family() {
        let temp = tempfile::tempdir().unwrap();
        let path = temp.path().join("db");
        let store = open(&path);
        store
            .put_code("code", &grant(true), REDIRECT, CHALLENGE, 110, 100)
            .unwrap();
        let pair = redeem(&store, 100).unwrap();
        let refresh = pair.refresh_token.unwrap();
        drop(store);
        let store = open(&path);
        let rotate = |token: &str, client: &str, scopes: Option<&[String]>| {
            store.rotate_refresh(token, client, Some(RESOURCE), scopes, 101, 10, 100)
        };
        assert!(rotate(&refresh, "other", None).unwrap().is_none());
        assert!(
            rotate(&refresh, "client", Some(&["admin".into()]))
                .unwrap()
                .is_none()
        );
        let narrower = vec!["read".to_owned(), "offline_access".to_owned()];
        let next = rotate(&refresh, "client", Some(&narrower))
            .unwrap()
            .unwrap();
        let next_refresh = next.refresh_token.unwrap();
        assert_eq!(next.scopes, narrower);
        assert!(
            rotate(&next_refresh, "client", Some(&["write".into()]))
                .unwrap()
                .is_none()
        );
        assert!(rotate(&refresh, "client", None).unwrap().is_none());
        assert!(rotate(&next_refresh, "client", None).unwrap().is_none());
        for token in [pair.access_token, next.access_token] {
            assert!(
                store
                    .lookup_access(&token, RESOURCE, 101)
                    .unwrap()
                    .is_none()
            );
        }
    }

    #[test]
    fn rotated_refresh_keeps_absolute_expiry() {
        let temp = tempfile::tempdir().unwrap();
        let store = open(&temp.path().join("db"));
        store
            .put_code("code", &grant(true), REDIRECT, CHALLENGE, 110, 100)
            .unwrap();
        let first = redeem(&store, 100).unwrap().refresh_token.unwrap();
        let second = store
            .rotate_refresh(&first, "client", None, None, 199, 10, 100)
            .unwrap()
            .unwrap();
        assert_eq!(second.expires_in, 1);
        assert!(
            store
                .rotate_refresh(
                    &second.refresh_token.unwrap(),
                    "client",
                    None,
                    None,
                    200,
                    10,
                    100
                )
                .unwrap()
                .is_none()
        );
    }

    #[test]
    fn postgres_code_exchange_has_one_winner_across_pools() {
        let fixture = std::env::var_os("EMCP_TEST_PG_FILE").expect("nextest postgres fixture");
        let url = std::fs::read_to_string(fixture).unwrap();
        let database = handle("broker-test-").unwrap();
        let open_pool = || {
            BrokerStore::new(
                Db::open_postgres(url.trim(), &database, 2, Duration::from_secs(5)).unwrap(),
            )
            .unwrap()
        };
        let first = open_pool();
        let second = open_pool();
        first
            .put_code("code", &grant(true), REDIRECT, CHALLENGE, 110, 100)
            .unwrap();
        let gate = std::sync::Arc::new(std::sync::Barrier::new(2));
        let threads = [first, second].map(|store| {
            let gate = gate.clone();
            std::thread::spawn(move || {
                gate.wait();
                redeem(&store, 100)
            })
        });
        let mut results: Vec<_> = threads
            .into_iter()
            .filter_map(|t| t.join().unwrap())
            .collect();
        assert_eq!(results.len(), 1);
        let pair = results.pop().unwrap();
        let reopened = open_pool();
        let who = reopened
            .lookup_access(&pair.access_token, RESOURCE, 101)
            .unwrap()
            .unwrap();
        assert_eq!(who.subject, "subject1");
        let refreshed = reopened
            .rotate_refresh(
                &pair.refresh_token.unwrap(),
                "client",
                None,
                None,
                101,
                10,
                100,
            )
            .unwrap()
            .unwrap();
        assert_eq!(refreshed.scopes, who.scopes);
    }
}
