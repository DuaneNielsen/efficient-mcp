//! Per-session key/value data.
//!
//! Memory: no in-memory session state; rows live in the store and persist until the application
//! deletes them. Values are request-scoped once read.

use crate::context::SessionId;
use crate::error::AppResult;
use crate::store::Store;
use serde_json::Value;

/// Session data, separate per caller session; documents and links are shared by all sessions.
#[derive(Clone)]
pub struct Sessions {
    pub(crate) store: Store,
}

impl Sessions {
    pub async fn get(&self, s: &SessionId, key: &str) -> AppResult<Option<Value>> {
        self.store.session_get(s, key).await
    }
    pub async fn put(&self, s: &SessionId, key: &str, value: Value) -> AppResult<()> {
        self.store.session_write(s, key, Some(value)).await
    }
    pub async fn delete(&self, s: &SessionId, key: &str) -> AppResult<()> {
        self.store.session_write(s, key, None).await
    }
    pub async fn keys(&self, s: &SessionId) -> AppResult<Vec<String>> {
        self.store.session_keys(s).await
    }
}
