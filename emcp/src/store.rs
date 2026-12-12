//! The SQLite document store: schema-validated JSON documents in application-named collections,
//! index-backed field queries, typed links with optional acyclicity, all-or-nothing transactions.
//!
//! Memory and ownership:
//! - one writer connection and `storage.readers` reader connections, owned by the store for the
//!   process lifetime and closed (WAL checkpoint) at shutdown;
//! - compiled schemas are built once at open and live for the process;
//! - the document cache is a byte-bounded LRU (`storage.cache.max_bytes`, 0 disables it);
//! - a transaction's change list becomes one `Arc<ChangeSet>`, freed after the last hook drops it.

use crate::context::{RequestContext, SessionId};
use crate::error::{AppError, AppResult, ErrorCode, ErrorKind};
use crate::hooks::{Change, ChangeSet, CommitCause, HookDispatcher};
use crate::metrics::Counters;
mod relational;
use relational::{db_err, Session};
use emcp_db::{DbError, Value as Bind};
use emcp_db::pg::PgPool;
impl From<DbError> for AppError { fn from(e: DbError) -> Self { db_err(e) } }

macro_rules! binds { ($($v:expr),* $(,)?) => { &[$(Bind::from(($v).clone())),*] }; }
mod api_tokens;
use rusqlite::{Connection, OpenFlags, OptionalExtension, TransactionBehavior, params};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, HashMap, HashSet, VecDeque};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU8, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::Duration;

/// Data-file layout version (`PRAGMA user_version`). Raised only when framework tables change.
pub const LAYOUT_VERSION: i64 = 1;

pub type DocumentId = String;

/// An application document type: its collection, JSON Schema (2020-12) and queryable fields.
#[derive(Debug, Clone)]
pub struct DocumentType {
    pub name: &'static str,
    pub collection: &'static str,
    pub schema: Value,
    pub indexed_fields: &'static [&'static str],
}

/// A link type between two collections; `acyclic` keeps its graph a DAG.
#[derive(Debug, Clone)]
pub struct LinkType {
    pub name: &'static str,
    pub from: &'static str,
    pub to: &'static str,
    pub acyclic: bool,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, schemars::JsonSchema)]
pub struct Document {
    pub collection: String,
    pub id: DocumentId,
    pub doc_type: String,
    pub rev: u64,
    pub body: Value,
}

#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize, schemars::JsonSchema)]
pub struct DocRef {
    pub collection: String,
    pub id: DocumentId,
}
impl DocRef {
    pub fn new(collection: impl Into<String>, id: impl Into<String>) -> DocRef {
        DocRef { collection: collection.into(), id: id.into() }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
pub struct Link {
    pub link_type: String,
    pub from: DocRef,
    pub to: DocRef,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
pub enum Direction {
    Outgoing,
    Incoming,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
pub enum FilterOp {
    Eq,
    Ne,
    Lt,
    Le,
    Gt,
    Ge,
    In,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, schemars::JsonSchema)]
pub struct Filter {
    pub field: String,
    pub op: FilterOp,
    pub value: Value,
}
impl Filter {
    pub fn new(field: impl Into<String>, op: FilterOp, value: impl Into<Value>) -> Filter {
        Filter { field: field.into(), op, value: value.into() }
    }
    pub fn eq(field: impl Into<String>, value: impl Into<Value>) -> Filter {
        Filter::new(field, FilterOp::Eq, value)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
pub enum Order {
    Asc,
    Desc,
}

/// Opaque page cursor, produced only by `Page.next`; valid for the same collection, filters and
/// order.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
pub struct Cursor(pub String);

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, schemars::JsonSchema)]
pub struct Page<T> {
    pub items: Vec<T>,
    pub next: Option<Cursor>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Query {
    pub filters: Vec<Filter>,
    /// A declared indexed field; default is id ascending.
    pub order_by: Option<(String, Order)>,
    /// 1..=`storage.query.max_limit`.
    pub limit: u32,
    pub after: Option<Cursor>,
}
impl Default for Query {
    fn default() -> Self {
        Query { filters: vec![], order_by: None, limit: 100, after: None }
    }
}
impl Query {
    pub fn new() -> Query {
        Query::default()
    }
    pub fn filter(mut self, f: Filter) -> Query {
        self.filters.push(f);
        self
    }
    pub fn order_by(mut self, field: impl Into<String>, o: Order) -> Query {
        self.order_by = Some((field.into(), o));
        self
    }
    pub fn limit(mut self, n: u32) -> Query {
        self.limit = n;
        self
    }
    pub fn after(mut self, c: Option<Cursor>) -> Query {
        self.after = c;
        self
    }
}

/// The result of a committed transaction.
#[derive(Debug, Clone)]
pub struct Committed<T> {
    pub value: T,
    pub commit_seq: u64,
    pub changes: Arc<ChangeSet>,
}

/// Why the store refused to open (exit 3).
#[derive(Debug)]
pub enum StoreError {
    Open(String),
    IncompatibleVersion { found: i64, supported: i64 },
    SchemaDigestChanged { invalid: Vec<DocRef> },
    Schema(String),
}
impl std::fmt::Display for StoreError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            StoreError::Open(s) => write!(f, "store open failed: {s}"),
            StoreError::IncompatibleVersion { found, supported } => {
                write!(f, "data file layout version {found} is newer than supported {supported}")
            }
            StoreError::SchemaDigestChanged { invalid } => {
                write!(f, "schema changed and {} stored documents no longer validate: ", invalid.len())?;
                for d in invalid.iter().take(20) {
                    write!(f, "{{collection: {}, id: {}}} ", d.collection, d.id)?;
                }
                Ok(())
            }
            StoreError::Schema(s) => write!(f, "invalid document schema: {s}"),
        }
    }
}
impl std::error::Error for StoreError {}

pub(crate) struct DocTypeRt {
    pub collection: String,
    pub validator: jsonschema::Validator,
}

#[derive(Default)]
pub(crate) struct CollectionRt {
    pub indexed: HashSet<String>,
    pub types: Vec<String>,
    pub schemas: Vec<(String, Value)>,
    filter_types: HashMap<String, jsonschema::Validator>,
}

/// Compiled document and link declarations.
#[derive(Default)]
pub(crate) struct Schemas {
    pub types: HashMap<String, DocTypeRt>,
    pub collections: BTreeMap<String, CollectionRt>,
    pub links: HashMap<String, LinkType>,
}

impl Schemas {
    pub(crate) fn compile(types: &[DocumentType], links: &[LinkType]) -> Result<Schemas, StoreError> {
        let mut s = Schemas::default();
        for t in types {
            let validator = jsonschema::validator_for(&t.schema).map_err(|e| StoreError::Schema(format!("{}: {e}", t.name)))?;
            s.types.insert(t.name.to_string(), DocTypeRt { collection: t.collection.to_string(), validator });
            let c = s.collections.entry(t.collection.to_string()).or_default();
            c.types.push(t.name.to_string());
            c.schemas.push((t.name.to_string(), t.schema.clone()));
            c.indexed.extend(t.indexed_fields.iter().map(|f| f.to_string()));
        }
        // Query thresholds need only a compatible type (e.g. a numeric threshold outside
        // a field's minimum/maximum is still meaningful). A collection may contain several
        // document types. When any one leaves the field unconstrained, keep it queryable
        // with any scalar.
        for collection in s.collections.values_mut() {
            for field in &collection.indexed {
                let mut types = std::collections::BTreeSet::new();
                let constrained = collection.schemas.iter().all(|(_, schema)| {
                    let property = field.split('.').try_fold(schema, |s, name| s.get("properties")?.get(name));
                    match property.and_then(|s| s.get("type")) {
                        Some(Value::String(t)) => { types.insert(t.as_str()); }
                        Some(Value::Array(ts)) => types.extend(ts.iter().filter_map(Value::as_str)),
                        _ => return false,
                    }
                    true
                });
                if constrained {
                    let validator = jsonschema::validator_for(&json!({"type": types}))
                        .map_err(|e| StoreError::Schema(format!("indexed field {field}: {e}")))?;
                    collection.filter_types.insert(field.clone(), validator);
                }
            }
        }
        for l in links {
            s.links.insert(l.name.to_string(), l.clone());
        }
        Ok(s)
    }
    fn collection(&self, c: &str) -> AppResult<&CollectionRt> {
        self.collections.get(c).ok_or_else(|| {
            AppError::invalid_input(format!("unknown collection {c}")).with_details(json!({"collection": c}))
        })
    }
    fn digest(c: &CollectionRt) -> String {
        let mut h = Sha256::new();
        let mut s = c.schemas.clone();
        s.sort_by(|a, b| a.0.cmp(&b.0));
        h.update(serde_json::to_vec(&s).unwrap_or_default());
        hex::encode(h.finalize())
    }
    fn violations(&self, doc_type: &str, body: &Value) -> Vec<Value> {
        let Some(t) = self.types.get(doc_type) else { return vec![] };
        t.validator
            .iter_errors(body)
            .take(50)
            .map(|e| {
                json!({
                    "instance_path": e.instance_path().to_string(),
                    "schema_path": e.schema_path().to_string(),
                    "message": format!("violates keyword {}", e.kind().keyword()),
                })
            })
            .collect()
    }
}

#[derive(Default)]
struct CacheInner {
    map: HashMap<(String, String), (Arc<Document>, u64, usize)>,
    order: BTreeMap<u64, (String, String)>,
    tick: u64,
    bytes: usize,
}

/// Byte-bounded LRU of committed documents.
struct DocCache {
    max: usize,
    inner: Mutex<CacheInner>,
}

impl DocCache {
    fn size_of(d: &Document) -> usize {
        d.collection.len() + d.id.len() + d.doc_type.len() + d.body.to_string().len() + 96
    }
    fn get(&self, c: &str, id: &str) -> Option<Arc<Document>> {
        if self.max == 0 {
            return None;
        }
        let mut g = self.inner.lock().unwrap();
        g.tick += 1;
        let tick = g.tick;
        let key = (c.to_string(), id.to_string());
        let (doc, old) = {
            let e = g.map.get_mut(&key)?;
            let old = e.1;
            e.1 = tick;
            (e.0.clone(), old)
        };
        g.order.remove(&old);
        g.order.insert(tick, key);
        Some(doc)
    }
    fn insert(&self, d: Arc<Document>, counters: &Counters) {
        let size = Self::size_of(&d);
        if self.max == 0 || size > self.max {
            return;
        }
        let mut g = self.inner.lock().unwrap();
        let key = (d.collection.clone(), d.id.clone());
        if let Some((_, t, s)) = g.map.remove(&key) {
            g.order.remove(&t);
            g.bytes -= s;
        }
        while g.bytes + size > self.max {
            let Some((&t, _)) = g.order.iter().next() else { break };
            let k = g.order.remove(&t).unwrap();
            if let Some((_, _, s)) = g.map.remove(&k) {
                g.bytes -= s;
            }
        }
        g.tick += 1;
        let tick = g.tick;
        g.order.insert(tick, key.clone());
        g.map.insert(key, (d, tick, size));
        g.bytes += size;
        counters.cache_bytes.store(g.bytes as i64, Ordering::Relaxed);
    }
    fn clear(&self, counters: &Counters) {
        let mut g = self.inner.lock().unwrap();
        g.map.clear();
        g.order.clear();
        g.bytes = 0;
        counters.cache_bytes.store(0, Ordering::Relaxed);
    }
    fn invalidate(&self, keys: &[(String, String)], counters: &Counters) {
        if self.max == 0 {
            return;
        }
        let mut g = self.inner.lock().unwrap();
        for k in keys {
            if let Some((_, t, s)) = g.map.remove(k) {
                g.order.remove(&t);
                g.bytes -= s;
            }
        }
        counters.cache_bytes.store(g.bytes as i64, Ordering::Relaxed);
    }
}

/// Store faults for negative-control tests (`fault-injection` feature).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StoreFault {
    /// Store open fails: startup exits 3.
    Open,
    /// get/query/links return `UNAVAILABLE`.
    Read,
    /// Every transaction fails before commit with `UNAVAILABLE`.
    Write,
    /// Commit fails after validation; the transaction is rolled back.
    Commit,
    /// Writer busy timeout (`UNAVAILABLE`).
    Busy,
}
impl StoreFault {
    pub(crate) fn bit(self) -> u8 {
        match self {
            StoreFault::Open => 1,
            StoreFault::Read => 2,
            StoreFault::Write => 4,
            StoreFault::Commit => 8,
            StoreFault::Busy => 16,
        }
    }
}

/// Process-wide "open fails" switch (tests run one process each under nextest).
pub(crate) static OPEN_FAULT: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(false);

pub(crate) struct StoreConfig {
    pub path: PathBuf,
    pub postgres_url: Option<crate::config::StorageUrl>,
    pub readers: usize,
    pub busy_timeout_ms: u64,
    pub cache_max_bytes: usize,
    pub sqlite_cache_kib: i64,
    pub max_limit: u32,
}

/// One task ticket as stored (see `tasks.rs`).
#[derive(Debug, Clone)]
pub(crate) struct TaskRow {
    pub ticket: String,
    pub session: Option<String>,
    pub state: String,
    pub created_ms: i64,
    pub updated_ms: i64,
    pub expires_ms: Option<i64>,
    pub outcome: Option<String>,
    pub spill_path: Option<String>,
    pub owner: String,
    pub owner_subject: Option<String>,
}

struct Probe {
    conn: Connection,
    data_version: i64,
}

struct SqliteStore {
    writer: Mutex<Connection>,
    readers: Mutex<Vec<Connection>>,
    /// Detects commits by another process on the same data file (blue-green overlap).
    probe: Mutex<Probe>,
    reader_sem: Arc<tokio::sync::Semaphore>,
}

enum Storage { Sqlite(SqliteStore), Postgres(PgPool) }

struct StoreInner {
    path: PathBuf,
    storage: Storage,
    cache_seq: Mutex<u64>,
    schemas: Schemas,
    cache: DocCache,
    commit_seq: AtomicU64,
    read_ops: AtomicU64,
    write_ops: AtomicU64,
    max_limit: u32,
    faults: AtomicU8,
    hooks: OnceLock<Arc<HookDispatcher>>,
    counters: Arc<Counters>,
}

/// Handle to the document store. Cheap to clone.
#[derive(Clone)]
pub struct Store {
    inner: Arc<StoreInner>,
}

fn sql_err(e: rusqlite::Error) -> AppError {
    if let rusqlite::Error::SqliteFailure(f, _) = &e {
        if matches!(f.code, rusqlite::ErrorCode::DatabaseBusy | rusqlite::ErrorCode::DatabaseLocked) {
            return AppError::unavailable("store busy").with_details(json!({"reason": "busy_timeout"}));
        }
        if matches!(f.code, rusqlite::ErrorCode::DiskFull) {
            return AppError::unavailable("store disk full").with_details(json!({"reason": "disk_full"}));
        }
    }
    AppError::internal(e)
}

fn open_conn(cfg: &StoreConfig, write: bool) -> Result<Connection, rusqlite::Error> {
    let flags = if write {
        OpenFlags::SQLITE_OPEN_READ_WRITE | OpenFlags::SQLITE_OPEN_CREATE | OpenFlags::SQLITE_OPEN_NO_MUTEX
    } else {
        OpenFlags::SQLITE_OPEN_READ_ONLY | OpenFlags::SQLITE_OPEN_NO_MUTEX
    };
    let c = Connection::open_with_flags(&cfg.path, flags)?;
    let busy_ms = if cfg.busy_timeout_ms == 0 { 5000 } else { cfg.busy_timeout_ms };
    c.busy_timeout(Duration::from_millis(busy_ms))?;
    let cache_kib = if cfg.sqlite_cache_kib <= 0 { 2000 } else { cfg.sqlite_cache_kib };
    c.pragma_update(None, "cache_size", -cache_kib)?;
    if write {
        emcp_db::enable_sqlite_wal(&c, Duration::from_millis(busy_ms))?;
        c.pragma_update(None, "synchronous", "NORMAL")?;
        c.pragma_update(None, "foreign_keys", "OFF")?;
    }
    Ok(c)
}

fn ident(s: &str) -> String {
    s.chars().map(|c| if c.is_ascii_alphanumeric() { c } else { '_' }).collect()
}
fn json_path(field: &str) -> String {
    format!("$.{field}")
}
fn quote_lit(s: &str) -> String {
    format!("'{}'", s.replace('\'', "''"))
}

impl SqliteStore {
    fn open(cfg: &StoreConfig, schemas: &Schemas) -> Result<(Self, u64), StoreError> {
        if let Some(parent) = cfg.path.parent() {
            if !parent.as_os_str().is_empty() {
                std::fs::create_dir_all(parent).map_err(|e| StoreError::Open(format!("{}: {e}", parent.display())))?;
            }
        }
        let mut writer = open_conn(cfg, true).map_err(|e| StoreError::Open(e.to_string()))?;
        let w = writer.transaction_with_behavior(TransactionBehavior::Immediate).map_err(|e| StoreError::Open(e.to_string()))?;
        let version: i64 = w.pragma_query_value(None, "user_version", |r| r.get(0)).map_err(|e| StoreError::Open(e.to_string()))?;
        if version > LAYOUT_VERSION {
            return Err(StoreError::IncompatibleVersion { found: version, supported: LAYOUT_VERSION });
        }
        w.execute_batch(api_tokens::DDL).map_err(|e| StoreError::Open(e.to_string()))?;
        w.execute_batch(
            "CREATE TABLE IF NOT EXISTS emcp_docs(collection TEXT NOT NULL, id TEXT NOT NULL, doc_type TEXT NOT NULL,
                 rev INTEGER NOT NULL, body TEXT NOT NULL, PRIMARY KEY(collection, id)) WITHOUT ROWID;
             CREATE TABLE IF NOT EXISTS emcp_links(link_type TEXT NOT NULL, from_c TEXT NOT NULL, from_id TEXT NOT NULL,
                 to_c TEXT NOT NULL, to_id TEXT NOT NULL, PRIMARY KEY(link_type, from_c, from_id, to_c, to_id)) WITHOUT ROWID;
             CREATE INDEX IF NOT EXISTS emcp_links_to ON emcp_links(link_type, to_c, to_id);
             CREATE INDEX IF NOT EXISTS emcp_links_any_from ON emcp_links(from_c, from_id);
             CREATE INDEX IF NOT EXISTS emcp_links_any_to ON emcp_links(to_c, to_id);
             CREATE TABLE IF NOT EXISTS emcp_sessions(session TEXT NOT NULL, key TEXT NOT NULL, value TEXT NOT NULL,
                 PRIMARY KEY(session, key)) WITHOUT ROWID;
             CREATE TABLE IF NOT EXISTS emcp_webhooks(id TEXT PRIMARY KEY, url TEXT NOT NULL, topics TEXT NOT NULL,
                 events TEXT NOT NULL, secret TEXT, created_at TEXT NOT NULL) WITHOUT ROWID;
             CREATE TABLE IF NOT EXISTS emcp_meta(key TEXT PRIMARY KEY, value TEXT NOT NULL);
             -- Added without raising LAYOUT_VERSION: an older process ignores this table (expand-only rule for blue-green).
             CREATE TABLE IF NOT EXISTS emcp_tasks(ticket TEXT PRIMARY KEY, session TEXT, state TEXT NOT NULL, created_ms INTEGER NOT NULL,
                 updated_ms INTEGER NOT NULL, expires_ms INTEGER, outcome TEXT, spill_path TEXT, owner TEXT NOT NULL) WITHOUT ROWID;
             CREATE INDEX IF NOT EXISTS emcp_tasks_expires ON emcp_tasks(expires_ms);
             CREATE TABLE IF NOT EXISTS emcp_events(seq INTEGER PRIMARY KEY AUTOINCREMENT, ts_ms INTEGER NOT NULL, kind TEXT NOT NULL,
                 key TEXT NOT NULL, data TEXT NOT NULL);",
        )
        .map_err(|e| StoreError::Open(e.to_string()))?;
        let layout: Option<String> = w.query_row(
            "SELECT value FROM emcp_meta WHERE key = 'layout_version'", [], |row| row.get(0)
        ).optional().map_err(|e| StoreError::Open(e.to_string()))?;
        if let Some(layout) = layout {
            let found = layout.parse().map_err(|_| StoreError::Open("invalid layout_version".into()))?;
            if found > LAYOUT_VERSION {
                return Err(StoreError::IncompatibleVersion { found, supported: LAYOUT_VERSION });
            }
        }
        w.execute("INSERT INTO emcp_meta(key, value) VALUES ('layout_version', ?1)
            ON CONFLICT(key) DO UPDATE SET value = excluded.value", [LAYOUT_VERSION.to_string()])
            .map_err(|e| StoreError::Open(e.to_string()))?;
        for (table, column) in [("emcp_tasks", "owner_subject"), ("emcp_events", "owner")] {
            let exists: bool = w.query_row(
                "SELECT EXISTS(SELECT 1 FROM pragma_table_info(?1) WHERE name = ?2)",
                [table, column], |row| row.get(0),
            ).map_err(|e| StoreError::Open(e.to_string()))?;
            if !exists {
                w.execute_batch(&format!("ALTER TABLE {table} ADD COLUMN {column} TEXT"))
                    .map_err(|e| StoreError::Open(e.to_string()))?;
            }
        }
        w.pragma_update(None, "user_version", LAYOUT_VERSION).map_err(|e| StoreError::Open(e.to_string()))?;
        // One partial expression index per declared indexed field.
        for (coll, c) in &schemas.collections {
            for f in &c.indexed {
                let sql = format!(
                    "CREATE INDEX IF NOT EXISTS \"emcp_ix_{}__{}\" ON emcp_docs(json_extract(body, {}), id) WHERE collection = {}",
                    ident(coll),
                    ident(f),
                    quote_lit(&json_path(f)),
                    quote_lit(coll)
                );
                w.execute_batch(&sql).map_err(|e| StoreError::Open(e.to_string()))?;
            }
        }
        // Schema digests: revalidate a collection whose declared schemas changed.
        for (coll, c) in &schemas.collections {
            let key = format!("digest:{coll}");
            let digest = Schemas::digest(c);
            let stored: Option<String> = w
                .query_row("SELECT value FROM emcp_meta WHERE key = ?1", [&key], |r| r.get(0))
                .optional()
                .map_err(|e| StoreError::Open(e.to_string()))?;
            if stored.as_deref() == Some(digest.as_str()) {
                continue;
            }
            if stored.is_some() {
                let mut invalid = vec![];
                let mut st = w.prepare("SELECT id, doc_type, body FROM emcp_docs WHERE collection = ?1").map_err(|e| StoreError::Open(e.to_string()))?;
                let rows = st
                    .query_map([coll], |r| Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?, r.get::<_, String>(2)?)))
                    .map_err(|e| StoreError::Open(e.to_string()))?;
                for row in rows {
                    let (id, t, body) = row.map_err(|e| StoreError::Open(e.to_string()))?;
                    let body: Value = serde_json::from_str(&body).unwrap_or(Value::Null);
                    let ok = schemas.types.get(&t).map(|rt| rt.validator.is_valid(&body)).unwrap_or(false);
                    if !ok {
                        invalid.push(DocRef::new(coll.clone(), id));
                    }
                }
                if !invalid.is_empty() {
                    return Err(StoreError::SchemaDigestChanged { invalid });
                }
            }
            w.execute("INSERT OR REPLACE INTO emcp_meta(key, value) VALUES (?1, ?2)", params![key, digest])
                .map_err(|e| StoreError::Open(e.to_string()))?;
        }
        let seq: u64 = w
            .query_row("SELECT value FROM emcp_meta WHERE key = 'commit_seq'", [], |r| r.get::<_, String>(0))
            .optional()
            .map_err(|e| StoreError::Open(e.to_string()))?
            .and_then(|s| s.parse().ok())
            .unwrap_or(0);
        w.commit().map_err(|e| StoreError::Open(e.to_string()))?;
        let probe_conn = open_conn(cfg, false).map_err(|e| StoreError::Open(e.to_string()))?;
        let probe_dv: i64 = probe_conn.pragma_query_value(None, "data_version", |r| r.get(0)).map_err(|e| StoreError::Open(e.to_string()))?;
        let mut readers = vec![];
        for _ in 0..cfg.readers.max(1) {
            readers.push(open_conn(cfg, false).map_err(|e| StoreError::Open(e.to_string()))?);
        }
        Ok((Self {
            writer: Mutex::new(writer),
            reader_sem: Arc::new(tokio::sync::Semaphore::new(readers.len())),
            readers: Mutex::new(readers),
            probe: Mutex::new(Probe { conn: probe_conn, data_version: probe_dv }),
        }, seq))
    }
}

const PG_DDL: &str = "CREATE TABLE IF NOT EXISTS emcp_docs(collection TEXT COLLATE \"C\" NOT NULL, id TEXT COLLATE \"C\" NOT NULL, doc_type TEXT COLLATE \"C\" NOT NULL,
                 rev BIGINT NOT NULL, body TEXT COLLATE \"C\" NOT NULL, PRIMARY KEY(collection, id));
             CREATE TABLE IF NOT EXISTS emcp_links(link_type TEXT COLLATE \"C\" NOT NULL, from_c TEXT COLLATE \"C\" NOT NULL, from_id TEXT COLLATE \"C\" NOT NULL,
                 to_c TEXT COLLATE \"C\" NOT NULL, to_id TEXT COLLATE \"C\" NOT NULL, PRIMARY KEY(link_type, from_c, from_id, to_c, to_id));
             CREATE INDEX IF NOT EXISTS emcp_links_to ON emcp_links(link_type, to_c, to_id);
             CREATE INDEX IF NOT EXISTS emcp_links_any_from ON emcp_links(from_c, from_id);
             CREATE INDEX IF NOT EXISTS emcp_links_any_to ON emcp_links(to_c, to_id);
             CREATE TABLE IF NOT EXISTS emcp_sessions(session TEXT COLLATE \"C\" NOT NULL, key TEXT COLLATE \"C\" NOT NULL, value TEXT COLLATE \"C\" NOT NULL,
                 PRIMARY KEY(session, key));
             CREATE TABLE IF NOT EXISTS emcp_webhooks(id TEXT COLLATE \"C\" PRIMARY KEY, url TEXT COLLATE \"C\" NOT NULL, topics TEXT COLLATE \"C\" NOT NULL,
                 events TEXT COLLATE \"C\" NOT NULL, secret TEXT COLLATE \"C\", created_at TEXT COLLATE \"C\" NOT NULL);
             CREATE TABLE IF NOT EXISTS emcp_meta(key TEXT COLLATE \"C\" PRIMARY KEY, value TEXT COLLATE \"C\" NOT NULL);
             -- Added without raising LAYOUT_VERSION: an older process ignores this table (expand-only rule for blue-green).
             CREATE TABLE IF NOT EXISTS emcp_tasks(ticket TEXT COLLATE \"C\" PRIMARY KEY, session TEXT COLLATE \"C\", state TEXT COLLATE \"C\" NOT NULL, created_ms BIGINT NOT NULL,
                 updated_ms BIGINT NOT NULL, expires_ms BIGINT, outcome TEXT COLLATE \"C\", spill_path TEXT COLLATE \"C\", owner TEXT COLLATE \"C\" NOT NULL);
             CREATE INDEX IF NOT EXISTS emcp_tasks_expires ON emcp_tasks(expires_ms);
             CREATE TABLE IF NOT EXISTS emcp_events(seq BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY, ts_ms BIGINT NOT NULL, kind TEXT COLLATE \"C\" NOT NULL,
                 key TEXT COLLATE \"C\" NOT NULL, data TEXT COLLATE \"C\" NOT NULL); CREATE TABLE IF NOT EXISTS emcp_task_spills(ticket TEXT PRIMARY KEY REFERENCES emcp_tasks(ticket) ON DELETE CASCADE, body BYTEA NOT NULL);";

fn read_seq(s: &Session) -> AppResult<u64> {
    let seq = s.optional("SELECT value FROM emcp_meta WHERE key='commit_seq'", &[], |r| r.get::<String>(0))?;
    seq.as_deref().unwrap_or("0").parse().map_err(AppError::internal)
}

fn index_expr(pg: bool, field: &str) -> String {
    if pg {
        let path = field.split('.').map(quote_lit).collect::<Vec<_>>().join(",");
        format!("emcp_index_key(body::json #> ARRAY[{path}])")
    } else {
        format!("json_extract(body, {})", quote_lit(&json_path(field)))
    }
}

pub(crate) fn open_postgres(capacity: usize, timeout: Duration, schemas: &Schemas, url: &str) -> Result<(PgPool, u64), StoreError> {
    let open = |e: DbError| StoreError::Open(e.to_string());
    let pool = PgPool::from_url(
        url, "emcp_store", capacity, timeout,
    )
    .map_err(|e| open(e.into()))?;
    let mut c = pool.checkout().map_err(|e| open(e.into()))?;
    c.begin(false).map_err(|e| open(e.into()))?;
    c.batch("SELECT pg_advisory_xact_lock(325558001); CREATE SCHEMA IF NOT EXISTS emcp_store".into()).map_err(|e| open(e.into()))?;
    c.batch(api_tokens::DDL.into()).map_err(|e| open(e.into()))?;
    c.batch(PG_DDL.into()).map_err(|e| open(e.into()))?;
    let exists = Session(&c).one("SELECT to_regtype('emcp_key') IS NOT NULL", &[], |r| r.get::<bool>(0)).map_err(open)?;
    if !exists {
        c.batch("CREATE TYPE emcp_key AS (kind integer, number numeric, string text COLLATE \"C\")".into()).map_err(|e| open(e.into()))?;
    }
    c.batch(
        "CREATE OR REPLACE FUNCTION emcp_index_key(v json) RETURNS emcp_key LANGUAGE sql IMMUTABLE STRICT AS $f$
        SELECT CASE json_typeof(v)
            WHEN 'number' THEN ROW(0, v::text::numeric, '')::emcp_store.emcp_key
            WHEN 'boolean' THEN ROW(0, CASE WHEN v::text='true' THEN 1 ELSE 0 END, '')::emcp_store.emcp_key
            WHEN 'null' THEN NULL::emcp_store.emcp_key
            WHEN 'string' THEN ROW(1,0,v #>> '{}')::emcp_store.emcp_key
            ELSE ROW(1,0,v::text)::emcp_store.emcp_key END $f$;
        INSERT INTO emcp_meta(key,value) VALUES ('layout_version','1'),('commit_seq','0'),('event_lock','0') ON CONFLICT DO NOTHING"
            .into(),
    )
    .map_err(|e| open(e.into()))?;
    let tx = Session(&c);
    let version = tx
        .one("SELECT value FROM emcp_meta WHERE key='layout_version'", &[], |r| r.get::<String>(0))
        .map_err(open)?
        .parse::<i64>()
        .map_err(|_| StoreError::Open("invalid layout_version".into()))?;
    if version > LAYOUT_VERSION {
        return Err(StoreError::IncompatibleVersion { found: version, supported: LAYOUT_VERSION });
    }
    for (table, col) in [("emcp_tasks", "owner_subject"), ("emcp_events", "owner")] {
        if tx
            .rows(
                "SELECT 1 FROM information_schema.columns WHERE table_schema=current_schema() AND table_name=?1 AND column_name=?2",
                binds![table, col],
            )
            .map_err(open)?
            .is_empty()
        {
            tx.execute(&format!("ALTER TABLE {table} ADD COLUMN {col} TEXT"), &[]).map_err(open)?;
        }
    }
    for (coll, desc) in &schemas.collections {
        for field in &desc.indexed {
            let digest = Sha256::digest(format!("{coll}\0{field}").as_bytes());
            let sql = format!(
                "CREATE INDEX IF NOT EXISTS emcp_ix_{} ON emcp_docs(({}),id) WHERE collection={}",
                hex::encode(&digest[..16]),
                index_expr(true, field),
                quote_lit(coll)
            );
            tx.execute(&sql, &[]).map_err(open)?;
        }
        let key = format!("digest:{coll}");
        let digest = Schemas::digest(desc);
        let prior = tx.optional("SELECT value FROM emcp_meta WHERE key=?1", binds![key], |r| r.get::<String>(0)).map_err(open)?;
        if prior.as_ref() == Some(&digest) {
            continue;
        }
        if prior.is_some() {
            let mut invalid = vec![];
            for row in tx.rows("SELECT id,doc_type,body FROM emcp_docs WHERE collection=?1", binds![coll]).map_err(open)? {
                let name = row.get::<String>(1).map_err(open)?;
                let body = serde_json::from_str(&row.get::<String>(2).map_err(open)?).map_err(|e| StoreError::Open(e.to_string()))?;
                if !schemas.types.get(&name).is_some_and(|t| t.validator.is_valid(&body)) {
                    invalid.push(DocRef::new(coll.clone(), row.get::<String>(0).map_err(open)?));
                }
            }
            if !invalid.is_empty() {
                return Err(StoreError::SchemaDigestChanged { invalid });
            }
        }
        tx.execute(
            "INSERT INTO emcp_meta(key,value) VALUES (?1,?2) ON CONFLICT(key) DO UPDATE SET value=excluded.value",
            binds![key, digest],
        )
        .map_err(open)?;
    }
    let seq = read_seq(&tx).map_err(|e| StoreError::Open(e.to_string()))?;
    c.commit().map_err(|e| open(e.into()))?;
    Ok((pool, seq))
}

impl Store {
    pub(crate) fn open(cfg: StoreConfig, schemas: Schemas, counters: Arc<Counters>) -> Result<Store, StoreError> {
        if OPEN_FAULT.load(Ordering::Relaxed) {
            return Err(StoreError::Open("injected open fault".into()));
        }
        let (storage, seq) = match &cfg.postgres_url {
            Some(url) => {
                let (pool, seq) = open_postgres(cfg.readers.max(1)+1, Duration::from_millis(if cfg.busy_timeout_ms == 0 { 5000 } else { cfg.busy_timeout_ms }), &schemas, url.as_str())?;
                (Storage::Postgres(pool), seq)
            }
            None => {
                let (sqlite, seq) = SqliteStore::open(&cfg, &schemas)?;
                (Storage::Sqlite(sqlite), seq)
            }
        };
        Ok(Store {
            inner: Arc::new(StoreInner {
                path: cfg.path.clone(),
                storage,
                cache_seq: Mutex::new(seq),
                schemas,
                cache: DocCache { max: cfg.cache_max_bytes, inner: Mutex::new(CacheInner::default()) },
                commit_seq: AtomicU64::new(seq),
                read_ops: AtomicU64::new(0),
                write_ops: AtomicU64::new(0),
                max_limit: cfg.max_limit,
                faults: AtomicU8::new(0),
                hooks: OnceLock::new(),
                counters,
            }),
        })
    }

    pub(crate) fn set_hooks(&self, d: Arc<HookDispatcher>) {
        let _ = self.inner.hooks.set(d);
    }
    pub(crate) fn set_fault(&self, f: StoreFault, on: bool) {
        if on {
            self.inner.faults.fetch_or(f.bit(), Ordering::SeqCst);
        } else {
            self.inner.faults.fetch_and(!f.bit(), Ordering::SeqCst);
        }
    }
    fn fault(&self, f: StoreFault) -> bool {
        self.inner.faults.load(Ordering::SeqCst) & f.bit() != 0
    }
    /// The data file path.
    pub fn path(&self) -> &Path {
        &self.inner.path
    }
    /// The last committed sequence number.
    pub fn commit_seq(&self) -> u64 {
        self.inner.commit_seq.load(Ordering::SeqCst)
    }

    pub(crate) fn is_postgres(&self) -> bool { matches!(self.inner.storage, Storage::Postgres(_)) }

    async fn read<T: Send + 'static>(&self, f: impl FnOnce(&Session, &Store) -> AppResult<T> + Send + 'static) -> AppResult<T> {
        if self.fault(StoreFault::Read) { return Err(AppError::unavailable("store read unavailable (injected fault)")); }
        let store = self.clone();
        match &self.inner.storage {
            Storage::Postgres(_) => tokio::task::spawn_blocking(move || {
                let Storage::Postgres(pg) = &store.inner.storage else { unreachable!() };
                let conn = pg.checkout().map_err(DbError::from)?;
                f(&Session(&conn), &store)
            }).await.map_err(AppError::internal)?,
            Storage::Sqlite(db) => {
                let permit = db.reader_sem.clone().acquire_owned().await.map_err(|_| AppError::unavailable("store closed"))?;
                tokio::task::spawn_blocking(move || {
                    let _permit = permit;
                    let Storage::Sqlite(db) = &store.inner.storage else { unreachable!() };
                    let conn = db.readers.lock().unwrap().pop().expect("reader pool sized by semaphore");
                    let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| f(&Session(&conn), &store)));
                    if store.inner.read_ops.fetch_add(1, Ordering::Relaxed) % 64 == 63 { let _ = conn.execute_batch("PRAGMA shrink_memory;"); }
                    db.readers.lock().unwrap().push(conn);
                    result.unwrap_or_else(|panic| std::panic::resume_unwind(panic))
                }).await.map_err(AppError::internal)?
            }
        }
    }

    fn with_write<T>(&self, lock_documents: bool, f: impl FnOnce(&Session) -> AppResult<T>) -> AppResult<T> {
        match &self.inner.storage {
            Storage::Sqlite(db) => {
                let mut w = db.writer.lock().unwrap_or_else(|e| e.into_inner());
                let tx = w.transaction_with_behavior(TransactionBehavior::Immediate).map_err(sql_err)?;
                let value = f(&Session(&*tx))?;
                tx.commit().map_err(sql_err)?;
                if self.inner.write_ops.fetch_add(1, Ordering::Relaxed) % 64 == 63 { let _ = w.execute_batch("PRAGMA shrink_memory;"); }
                Ok(value)
            }
            Storage::Postgres(pool) => {
                let mut conn = self.write_retry(|| {
                    let mut conn = pool.checkout().map_err(DbError::from)?;
                    conn.begin(false).map_err(DbError::from)?;
                    if lock_documents {
                        Session(&conn).rows("SELECT value FROM emcp_meta WHERE key='commit_seq' FOR UPDATE", &[])?;
                    }
                    Ok(conn)
                })?;
                let value = f(&Session(&conn))?;
                conn.commit().map_err(DbError::from)?;
                Ok(value)
            }
        }
    }

    async fn write<T: Send + 'static>(&self, f: impl Fn(&Session) -> AppResult<T> + Send + 'static) -> AppResult<T> {
        let store = self.clone();
        tokio::task::spawn_blocking(move || store.write_retry(|| store.with_write(false, &f))).await.map_err(AppError::internal)?
    }

    fn observe_commit(&self, cached: &mut u64, seq: u64) {
        if seq > *cached {
            self.inner.cache.clear(&self.inner.counters);
            *cached = seq;
            self.inner.commit_seq.fetch_max(seq, Ordering::SeqCst);
        }
    }

    fn cached_read(&self, conn: &Session, c: &str, id: &str) -> AppResult<Option<Document>> {
        if let Some(doc) = self.inner.cache.get(c, id) {
            self.inner.counters.cache_hits.fetch_add(1, Ordering::Relaxed);
            return Ok(Some((*doc).clone()));
        }
        if self.fault(StoreFault::Read) {
            return Err(AppError::unavailable("store read unavailable (injected fault)"));
        }
        self.inner.counters.cache_misses.fetch_add(1, Ordering::Relaxed);
        let doc = get_doc(conn, c, id)?;
        if let Some(d) = &doc {
            self.inner.cache.insert(Arc::new(d.clone()), &self.inner.counters);
        }
        Ok(doc)
    }

    /// Reads one committed document; `None` if absent.
    pub async fn get(&self, collection: &str, id: &str) -> AppResult<Option<Document>> {
        self.inner.schemas.collection(collection)?;
        let (c,i)=(collection.to_owned(),id.to_owned());
        if self.inner.cache.max==0 {
            return self.read(move |conn,_| get_doc(conn,&c,&i)).await;
        }
        let store=self.clone();
        tokio::task::spawn_blocking(move || {
            let mut cached=store.inner.cache_seq.lock().unwrap_or_else(|p|p.into_inner());
            match &store.inner.storage {
                Storage::Postgres(pool) => {
                    let lease=pool.checkout().map_err(DbError::from)?;
                    let conn=Session(&lease);
                    store.observe_commit(&mut cached,read_seq(&conn)?);
                    store.cached_read(&conn,&c,&i)
                }
                Storage::Sqlite(db) => {
                    let mut p=db.probe.lock().unwrap();
                    let version=p.conn.pragma_query_value(None,"data_version",|r|r.get::<_,i64>(0)).map_err(sql_err)?;
                    if version!=p.data_version {
                        store.observe_commit(&mut cached,read_seq(&Session(&p.conn))?);
                        p.data_version=version;
                    }
                    store.cached_read(&Session(&p.conn),&c,&i)
                }
            }
        }).await.map_err(AppError::internal)?
    }

    /// Field query over one collection (declared indexed fields only), cursor-paged.
    pub async fn query(&self, collection: &str, q: Query) -> AppResult<Page<Document>> {
        let span = tracing::info_span!("emcp.store.query");
        let _e = span.enter();
        drop(_e);
        let c = collection.to_string();
        self.read(move |conn, store| {
            let res = run_query(conn, &store.inner.schemas, &c, &q, store.inner.max_limit);
            if !conn.0.postgres() && res.as_ref().is_ok_and(|p| p.items.len() >= 100) {
                let _ = conn.execute("PRAGMA shrink_memory", &[]);
            }
            res
        })
        .await
    }

    /// Unbounded field query over one collection (declared indexed fields only), returning every
    /// matching document without a `storage.query.max_limit` cap.
    ///
    /// Pass `Query::new()` to read the entire collection, or chain `.filter(...)` / `.order_by(...)`
    /// as with [`Self::query`]. Any `limit` on `q` is ignored.
    pub async fn query_all(&self, collection: &str, q: Query) -> AppResult<Vec<Document>> {
        let span = tracing::info_span!("emcp.store.query_all");
        let _e = span.enter();
        drop(_e);
        let c = collection.to_string();
        self.read(move |conn, store| {
            let res = run_query_all(conn, &store.inner.schemas, &c, &q);
            if !conn.0.postgres() { let _ = conn.execute("PRAGMA shrink_memory", &[]); }
            res
        })
        .await
    }

    /// Every link of a type with `from` as source (`Outgoing`) or target (`Incoming`).
    pub async fn links(&self, link_type: &str, from: &DocRef, dir: Direction) -> AppResult<Vec<Link>> {
        let lt = link_type.to_string();
        let from = from.clone();
        self.read(move |conn, store| {
            if !store.inner.schemas.links.contains_key(&lt) {
                return Err(AppError::invalid_input(format!("unknown link type {lt}")).with_details(json!({"link_type": lt})));
            }
            list_links(conn, &lt, &from, dir)
        })
        .await
    }

    /// All-or-nothing write. Transactions are serialised on one writer; any error rolls back the
    /// whole transaction. On success the `ChangeSet` is dispatched to commit hooks.
    pub async fn transaction<F, T>(&self, ctx: &RequestContext, f: F) -> AppResult<Committed<T>>
    where
        F: FnOnce(&mut Tx) -> AppResult<T> + Send + 'static,
        T: Send + 'static,
    {
        if self.fault(StoreFault::Write) {
            return Err(AppError::unavailable("store write unavailable (injected fault)"));
        }
        if self.fault(StoreFault::Busy) {
            return Err(AppError::unavailable("store busy").with_details(json!({"reason": "busy_timeout"})));
        }
        let span = tracing::info_span!("emcp.store.tx", collections = tracing::field::Empty, changes = tracing::field::Empty, outcome = tracing::field::Empty);
        let store = self.clone();
        let fail_commit = self.fault(StoreFault::Commit);
        let res = tokio::task::spawn_blocking(move || -> AppResult<_> {
            let mut cached = store.inner.cache_seq.lock().unwrap_or_else(|p|p.into_inner());
            let (value, changes, seq) = store.with_write(true, |t| {
                let mut tx = Tx { conn: t, schemas: &store.inner.schemas, max_limit: store.inner.max_limit, changes: vec![] };
                let value = f(&mut tx)?;
                let changes = std::mem::take(&mut tx.changes);
                drop(tx);
                if fail_commit {
                    return Err(AppError::unavailable("store commit failed (injected fault)"));
                }
                // The sequence lives in the data file and is advanced inside this write transaction, never
                // from an in-process counter: another process may have committed since we last did.
                let current = read_seq(t)?;
                let seq = if changes.is_empty() { current } else {
                    let seq = current + 1;
                    t.execute("INSERT INTO emcp_meta(key,value) VALUES ('commit_seq', ?1) ON CONFLICT(key) DO UPDATE SET value=excluded.value", binds![seq.to_string()])?;
                    seq
                };
                Ok((value,changes,seq))
            })?;
            let keys: Vec<(String, String)> = changes.iter().filter_map(|change| match change {
                Change::DocumentPut { collection, id, .. } | Change::DocumentDeleted { collection, id, .. } => Some((collection.clone(),id.clone())),
                _ => None,
            }).collect();
            if seq > *cached + u64::from(!changes.is_empty()) { store.inner.cache.clear(&store.inner.counters); }
            store.inner.cache.invalidate(&keys, &store.inner.counters);
            *cached = (*cached).max(seq);
            store.inner.commit_seq.fetch_max(seq, Ordering::SeqCst);
            Ok((value, changes, seq, keys))

        })
        .await
        .map_err(AppError::internal)?;
        let (value, changes, seq, keys) = match res {
            Ok(v) => v,
            Err(e) => {
                span.record("outcome", e.code.as_str());
                return Err(e);
            }
        };
        let colls: BTreeMap<&str, ()> = keys.iter().map(|k| (k.0.as_str(), ())).collect();
        span.record("collections", colls.keys().cloned().collect::<Vec<_>>().join(",").as_str());
        span.record("changes", changes.len() as u64);
        span.record("outcome", "committed");
        let cause = ctx.hook_origin.as_ref().map(|o| CommitCause { hook: o.hook, parent_commit_seq: o.parent_commit_seq, depth: o.depth + 1 });
        let empty = changes.is_empty();
        let cs = Arc::new(ChangeSet {
            commit_seq: seq,
            session: ctx.session.clone(),
            request_id: ctx.request_id.clone(),
            correlation_id: ctx.correlation_id.clone(),
            trace: ctx.trace.clone(),
            metadata: ctx.metadata.clone(),
            changes,
            gap_before: false,
            cause,
        });
        if !empty {
            if let Some(h) = self.inner.hooks.get() {
                h.dispatch(ctx, cs.clone());
            }
        }
        Ok(Committed { value, commit_seq: seq, changes: cs })
    }

    // ---- sessions (used by Sessions) ----
    pub(crate) async fn session_get(&self, s: &SessionId, key: &str) -> AppResult<Option<Value>> {
        let (s, k) = (s.as_str().to_string(), key.to_string());
        self.read(move |conn, _| {
            let v: Option<String> = conn
                .optional("SELECT value FROM emcp_sessions WHERE session = ?1 AND key = ?2", binds![s, k], |r| r.get(0))
                .map_err(db_err)?;
            Ok(v.and_then(|v| serde_json::from_str(&v).ok()))
        })
        .await
    }
    pub(crate) async fn session_keys(&self, s: &SessionId) -> AppResult<Vec<String>> {
        let s = s.as_str().to_string();
        self.read(move |conn, _| {
            conn.rows("SELECT key FROM emcp_sessions WHERE session = ?1 ORDER BY key", binds![s])?
                .iter().map(|r| r.get(0)).collect::<Result<_, _>>().map_err(db_err)
        })
        .await
    }
    /// Session writes go through the writer but are not document changes: no hooks.
    pub(crate) async fn session_write(&self, s: &SessionId, key: &str, v: Option<Value>) -> AppResult<()> {
        if self.fault(StoreFault::Write) {
            return Err(AppError::unavailable("store write unavailable (injected fault)"));
        }
        let (s, k) = (s.as_str().to_string(), key.to_string());
        self.write(move |w| {
            match &v {
                Some(v) => w
                    .execute("INSERT INTO emcp_sessions(session, key, value) VALUES (?1, ?2, ?3) ON CONFLICT(session,key) DO UPDATE SET value=excluded.value", binds![s, k, v.to_string()])
                    .map_err(db_err)?,
                None => w.execute("DELETE FROM emcp_sessions WHERE session = ?1 AND key = ?2", binds![s, k]).map_err(db_err)?,
            };
            Ok(())
        })
        .await
    }

    // ---- task tickets (used by Tasks): records survive a restart and are readable by any process on the file ----
    pub(crate) async fn task_save(&self, r: TaskRow) -> AppResult<()> {
        if self.fault(StoreFault::Write) {
            return Err(AppError::unavailable("store write unavailable (injected fault)"));
        }
        let bytes = if self.is_postgres() {
            match r.spill_path.as_deref() {
                Some(path) => Some(tokio::fs::read(path).await.map_err(AppError::internal)?),
                None => None,
            }
        } else { None };
        self.write(move |w| {
            w.execute(
                "INSERT INTO emcp_tasks(ticket, session, state, created_ms, updated_ms, expires_ms, outcome, spill_path, owner, owner_subject) VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9,?10) ON CONFLICT(ticket) DO UPDATE SET session=excluded.session, state=excluded.state, created_ms=excluded.created_ms, updated_ms=excluded.updated_ms, expires_ms=excluded.expires_ms, outcome=excluded.outcome, spill_path=excluded.spill_path, owner=excluded.owner, owner_subject=excluded.owner_subject",
                binds![r.ticket, r.session, r.state, r.created_ms, r.updated_ms, r.expires_ms, r.outcome, r.spill_path, r.owner, r.owner_subject],
            )
            .map_err(db_err)?;
            if let Some(body) = bytes.as_ref() {
                w.execute("INSERT INTO emcp_task_spills(ticket,body) VALUES (?1,?2) ON CONFLICT(ticket) DO UPDATE SET body=excluded.body", binds![r.ticket,body])?;
            }
            Ok(())
        })
        .await
    }
    pub(crate) async fn task_load(&self, ticket: &str) -> AppResult<Option<TaskRow>> {
        let t = ticket.to_string();
        self.read(move |conn, _| {
            conn.optional(
                "SELECT ticket, session, state, created_ms, updated_ms, expires_ms, outcome, spill_path, owner, owner_subject FROM emcp_tasks WHERE ticket = ?1",
                binds![t],
                |r| {
                    Ok(TaskRow {
                        ticket: r.get(0)?,
                        session: r.get(1)?,
                        state: r.get(2)?,
                        created_ms: r.get(3)?,
                        updated_ms: r.get(4)?,
                        expires_ms: r.get(5)?,
                        outcome: r.get(6)?,
                        spill_path: r.get(7)?,
                        owner: r.get(8)?,
                        owner_subject: r.get(9)?,
                    })
                },
            )
            .map_err(db_err)
        })
        .await
    }
    pub(crate) async fn task_spill_body(&self, ticket: &str) -> AppResult<Vec<u8>> {
        let ticket = ticket.to_owned();
        self.read(move |c,_| c.one("SELECT body FROM emcp_task_spills WHERE ticket=?1",binds![ticket],|r|r.get(0)).map_err(db_err)).await
    }

    /// PostgreSQL BYTEA ranges are one-based and use 32-bit indices.
    pub(crate) async fn task_spill_slice(&self, ticket: &str, offset: u64, length: usize) -> AppResult<Vec<u8>> {
        let start = i32::try_from(offset + 1).map_err(AppError::internal)?;
        let ticket = ticket.to_owned();
        self.read(move |c, _| {
            c.one("SELECT substring(body, CAST(?2 AS INTEGER), CAST(?3 AS INTEGER)) FROM emcp_task_spills WHERE ticket=?1",
                binds![ticket, i64::from(start), length as i64], |row| row.get(0)).map_err(db_err)
        }).await
    }

    /// Deletes expired rows (any owner); returns their spill files.
    pub(crate) async fn task_sweep(&self, now_ms: i64) -> AppResult<Vec<String>> {
        self.write(move |w| {
            let paths = w.rows("SELECT spill_path FROM emcp_tasks WHERE expires_ms <= ?1 AND spill_path IS NOT NULL", binds![now_ms])?
                .iter().map(|r| r.get(0)).collect::<Result<_,_>>()?;
            w.execute("DELETE FROM emcp_tasks WHERE expires_ms <= ?1", binds![now_ms])?;
            Ok(paths)
        })
        .await
    }
    /// A process that is stopping marks the tickets it still runs as failed (nobody else will).
    pub(crate) async fn task_interrupt_owned(&self, owner: &str, outcome: String, now_ms: i64, expires_ms: i64) -> AppResult<()> {
        let owner = owner.to_string();
        self.write(move |w| {
            w.execute(
                "UPDATE emcp_tasks SET state = 'failed', outcome = ?2, updated_ms = ?3, expires_ms = ?4 WHERE owner = ?1 AND state = 'working'",
                binds![owner, outcome, now_ms, expires_ms],
            )
            .map_err(db_err)?;
            Ok(())
        })
        .await
    }
    pub(crate) async fn task_spill_paths(&self) -> AppResult<Vec<String>> {
        self.read(move |conn, _| {
            conn.rows("SELECT spill_path FROM emcp_tasks WHERE spill_path IS NOT NULL", &[])?
                .iter().map(|r| r.get(0)).collect::<Result<_, _>>().map_err(db_err)
        })
        .await
    }

    // ---- event stream rows (used by stream.rs) ----
    /// Appends one event and trims the log to `max_events` rows / `max_age_ms`; returns the sequence number.
    pub(crate) async fn event_append(&self, owner: Option<&str>, kind: &str, key: &str, data: &Value, now_ms: i64, max_events: i64, max_age_ms: i64) -> AppResult<i64> {
        if self.fault(StoreFault::Write) {
            return Err(AppError::unavailable("store write unavailable (injected fault)"));
        }
        let owner = owner.map(str::to_owned);
        let (kind, key, data) = ( kind.to_string(), key.to_string(), data.to_string());
        self.write(move |w| {
            if w.0.postgres() { w.rows("SELECT 1 FROM emcp_meta WHERE key='event_lock' FOR UPDATE", &[])?; }
            let seq: i64 = w.one("INSERT INTO emcp_events(ts_ms, kind, key, data, owner) VALUES (?1,?2,?3,?4,?5) RETURNING seq", binds![now_ms, kind, key, data, owner], |r| r.get(0))?;
            if seq % 64 == 0 {
                w.execute("DELETE FROM emcp_events WHERE seq <= ?1 OR ts_ms < ?2", binds![seq - max_events, now_ms - max_age_ms]).map_err(db_err)?;
            }
            Ok(seq)
        })
        .await
    }
    /// Events with `seq > after`, oldest first, at most `limit`.
    pub(crate) async fn event_after(&self, after: i64, limit: i64) -> AppResult<Vec<(i64, i64, String, String, String, Option<String>)>> {
        self.read(move |conn, _| {
            conn.rows("SELECT seq, ts_ms, kind, key, data, owner FROM emcp_events WHERE seq > ?1 ORDER BY seq LIMIT ?2", binds![after,limit])?
                .iter().map(|r| Ok((r.get(0)?,r.get(1)?,r.get(2)?,r.get(3)?,r.get(4)?,r.get(5)?))).collect::<Result<_, DbError>>().map_err(db_err)
        })
        .await
    }
    /// The lowest and highest retained sequence numbers.
    pub(crate) async fn event_bounds(&self) -> AppResult<(i64, i64)> {
        self.read(move |conn, _| {
            conn.one("SELECT COALESCE(MIN(seq),0), COALESCE(MAX(seq),0) FROM emcp_events", &[], |r| Ok((r.get(0)?, r.get(1)?))).map_err(db_err)
        })
        .await
    }

    // ---- durable webhook subscriptions (used by events) ----
    pub(crate) async fn webhook_insert(
        &self,
        id: &str,
        url: &str,
        topics: &[String],
        events: &[String],
        secret: Option<&str>,
        created_at: &str,
    ) -> AppResult<()> {
        if self.fault(StoreFault::Write) {
            return Err(AppError::unavailable("store write unavailable (injected fault)"));
        }
        let id = id.to_string();
        let url = url.to_string();
        let topics_json = serde_json::to_string(topics).map_err(AppError::internal)?;
        let events_json = serde_json::to_string(events).map_err(AppError::internal)?;
        let secret = secret.map(str::to_string);
        let created_at = created_at.to_string();
        self.write(move |w| {
            w.execute(
                "INSERT INTO emcp_webhooks(id, url, topics, events, secret, created_at) VALUES (?1, ?2, ?3, ?4, ?5, ?6)",
                binds![id, url, topics_json, events_json, secret, created_at],
            )
            .map_err(db_err)?;
            Ok(())
        })
        .await
    }

    pub(crate) async fn webhook_list(&self, topic: Option<&str>) -> AppResult<Vec<crate::events::StoredWebhook>> {
        let topic = topic.map(str::to_string);
        self.read(move |conn, _| {
            let rows = conn.rows("SELECT id, url, topics, events, secret, created_at FROM emcp_webhooks ORDER BY created_at, id", &[])?;
            let all = rows.iter().map(|r| {
                    let id: String = r.get(0)?;
                    let url: String = r.get(1)?;
                    let topics_s: String = r.get(2)?;
                    let events_s: String = r.get(3)?;
                    let secret: Option<String> = r.get(4)?;
                    let created_at: String = r.get(5)?;
                    let topics: Vec<String> = serde_json::from_str(&topics_s).unwrap_or_default();
                    let events: Vec<String> = serde_json::from_str(&events_s).unwrap_or_default();
                    Ok(crate::events::StoredWebhook {
                        sub: crate::events::WebhookSubscription {
                            id,
                            url,
                            topics,
                            events,
                            has_secret: secret.is_some(),
                            created_at,
                        },
                        secret,
                    })
                }).collect::<Result<Vec<_>, DbError>>().map_err(db_err)?;
            Ok(match topic {
                Some(ref t) if !t.trim().is_empty() => all.into_iter().filter(|w| w.matches_topic(t.trim())).collect(),
                _ => all,
            })
        })
        .await
    }

    pub(crate) async fn webhook_matching(&self, topic: &str, event_type: &str) -> AppResult<Vec<crate::events::StoredWebhook>> {
        let all = self.webhook_list(None).await?;
        Ok(all.into_iter().filter(|w| w.matches(topic, event_type)).collect())
    }

    pub(crate) async fn webhook_delete(&self, id: &str) -> AppResult<bool> {
        if self.fault(StoreFault::Write) {
            return Err(AppError::unavailable("store write unavailable (injected fault)"));
        }
        let id = id.to_string();
        self.write(move |w| {
            let n = w.execute("DELETE FROM emcp_webhooks WHERE id = ?1", binds![id]).map_err(db_err)?;
            Ok(n > 0)
        })
        .await
    }

    /// Atomically increments and returns the next crash-safe monotonic sequence value (`1, 2, ...`)
    /// for `name`, persisted in SQLite (`emcp_meta`). Concurrent callers never collide.
    pub async fn next_seq(&self, name: &str) -> AppResult<u64> {
        if self.fault(StoreFault::Write) {
            return Err(AppError::unavailable("store write unavailable (injected fault)"));
        }
        if self.fault(StoreFault::Busy) {
            return Err(AppError::unavailable("store busy").with_details(json!({"reason": "busy_timeout"})));
        }
        let name = name.to_string();
        self.write(move |w| {
            next_seq_on_conn(w, &name)
        })
        .await
    }

    /// Atomically allocates the next formatted ID (`"{prefix}{seq}"`, e.g. `"t-1"`, `"t-2"`) for
    /// sequence `name`, persisted in SQLite. Concurrent callers never collide and it scales past
    /// any query `limit`.
    pub async fn next_id(&self, name: &str, prefix: &str) -> AppResult<String> {
        let n = self.next_seq(name).await?;
        Ok(format!("{prefix}{n}"))
    }

    /// Executes `f`, retrying up to 5 times with 5–20 ms backoff when `f` returns
    /// [`ErrorCode::Conflict`] (e.g. optimistic-concurrency revision mismatch) or a transient
    /// SQLite busy timeout.
    pub fn write_retry<F, T>(&self, mut f: F) -> Result<T, AppError>
    where
        F: FnMut() -> Result<T, AppError>,
    {
        const MAX_RETRIES: u32 = 5;
        let mut attempt = 0;
        loop {
            match f() {
                Ok(v) => return Ok(v),
                Err(e) if attempt < MAX_RETRIES && is_retryable_write_error(&e) => {
                    std::thread::sleep(retry_backoff(attempt));
                    attempt += 1;
                }
                Err(e) => return Err(e),
            }
        }
    }

    /// Async counterpart to [`Self::write_retry`]: executes `f`, retrying up to 5 times with
    /// 5–20 ms non-blocking backoff when `f` returns [`ErrorCode::Conflict`] or a transient
    /// SQLite busy timeout.
    pub async fn write_retry_async<F, Fut, T>(&self, mut f: F) -> Result<T, AppError>
    where
        F: FnMut() -> Fut,
        Fut: std::future::Future<Output = Result<T, AppError>>,
    {
        const MAX_RETRIES: u32 = 5;
        let mut attempt = 0;
        loop {
            match f().await {
                Ok(v) => return Ok(v),
                Err(e) if attempt < MAX_RETRIES && is_retryable_write_error(&e) => {
                    tokio::time::sleep(retry_backoff(attempt)).await;
                    attempt += 1;
                }
                Err(e) => return Err(e),
            }
        }
    }

    /// WAL checkpoint; called at shutdown.
    pub(crate) fn checkpoint(&self) {
        if let Storage::Sqlite(db) = &self.inner.storage {
            let w = db.writer.lock().unwrap_or_else(|e| e.into_inner());
            let _ = w.execute_batch("PRAGMA wal_checkpoint(TRUNCATE);");
        } else if let Storage::Postgres(pool) = &self.inner.storage { pool.close(); }
    }
}

fn is_retryable_write_error(err: &AppError) -> bool {
    if err.code == ErrorCode::CONFLICT {
        return true;
    }
    if err.code == ErrorCode::UNAVAILABLE
        && err.details.get("reason").and_then(|v| v.as_str()) == Some("busy_timeout")
    {
        return true;
    }
    false
}

fn retry_backoff(attempt: u32) -> Duration {
    static JITTER: AtomicU64 = AtomicU64::new(0);
    let base = match attempt {
        0 => 5,
        1 => 8,
        2 => 11,
        3 => 14,
        _ => 17,
    };
    let spread = JITTER.fetch_add(1, Ordering::Relaxed) % 4; // 0..=3 ms => total 5..=20 ms
    Duration::from_millis((base + spread).min(20))
}

fn row_doc(collection: &str, id: String, doc_type: String, rev: i64, body: String) -> Document {
    Document { collection: collection.to_string(), id, doc_type, rev: rev as u64, body: serde_json::from_str(&body).unwrap_or(Value::Null) }
}

fn get_doc(conn: &Session, c: &str, id: &str) -> AppResult<Option<Document>> {
    conn.optional("SELECT doc_type, rev, body FROM emcp_docs WHERE collection=?1 AND id=?2", binds![c,id],
        |r| Ok(row_doc(c, id.into(), r.get(0)?, r.get(1)?, r.get(2)?))).map_err(db_err)
}

fn list_links(conn: &Session, lt: &str, from: &DocRef, dir: Direction) -> AppResult<Vec<Link>> {
    let sql = match dir {
        Direction::Outgoing => "SELECT to_c, to_id FROM emcp_links WHERE link_type = ?1 AND from_c = ?2 AND from_id = ?3 ORDER BY to_c, to_id",
        Direction::Incoming => "SELECT from_c, from_id FROM emcp_links WHERE link_type = ?1 AND to_c = ?2 AND to_id = ?3 ORDER BY from_c, from_id",
    };
    let rows = conn.rows(sql, binds![lt, from.collection, from.id])?;
    rows.iter().map(|r| {
        let other = DocRef { collection: r.get(0)?, id: r.get(1)? };
        Ok(match dir {
            Direction::Outgoing => Link { link_type: lt.into(), from: from.clone(), to: other },
            Direction::Incoming => Link { link_type: lt.into(), from: other, to: from.clone() },
        })
    }).collect()
}

fn scalar(v: &Value) -> Option<Bind> {
    Some(match v {
        Value::Null => Bind::Null,
        Value::Bool(b) => Bind::Integer(*b as i64),
        Value::Number(n) => {
            if let Some(i) = n.as_i64() {
                Bind::Integer(i)
            } else {
                Bind::Real(n.as_f64()?)
            }
        }
        Value::String(s) => Bind::Text(s.clone()),
        _ => return None,
    })
}

#[derive(Serialize, Deserialize)]
struct CursorBody {
    f: String,
    k: Value,
    i: String,
}

fn fingerprint(c: &str, q: &Query) -> String {
    let mut h = Sha256::new();
    h.update(serde_json::to_vec(&(c, &q.filters, &q.order_by)).unwrap_or_default());
    hex::encode(&h.finalize()[..8])
}

fn run_query(conn: &Session, schemas: &Schemas, c: &str, q: &Query, max_limit: u32) -> AppResult<Page<Document>> {
    run_query_inner(conn, schemas, c, q, Some(max_limit))
}

fn run_query_all(conn: &Session, schemas: &Schemas, c: &str, q: &Query) -> AppResult<Vec<Document>> {
    Ok(run_query_inner(conn, schemas, c, q, None)?.items)
}

fn run_query_inner(conn: &Session, schemas: &Schemas, c: &str, q: &Query, max_limit: Option<u32>) -> AppResult<Page<Document>> {
    let coll = schemas.collection(c)?;
    if let Some(max_limit) = max_limit {
        if q.limit == 0 || q.limit > max_limit {
            return Err(AppError::invalid_input(format!("limit must be 1..={max_limit}")).with_details(json!({"field": "limit", "max_limit": max_limit})));
        }
    }
    let field_expr = |f: &str| -> AppResult<String> {
        if !coll.indexed.contains(f) {
            return Err(AppError::invalid_input(format!("field {f} is not a declared indexed field of {c}"))
                .with_details(json!({"field": f, "collection": c})));
        }
        Ok(index_expr(conn.0.postgres(), f))
    };
    let pg=conn.0.postgres();
    let key_param=if pg { "emcp_index_key(CAST(CAST(? AS TEXT) AS JSON))" } else { "?" };
    let bind_key=|v:&Value| -> Option<Bind> {
        let key=scalar(v)?;
        Some(if pg && !v.is_null() { Bind::Text(v.to_string()) } else { key })
    };
    let mut sql=format!("SELECT id, doc_type, rev, body FROM emcp_docs WHERE collection = {}",quote_lit(c));
    let mut args: Vec<Bind> = vec![];
    for f in &q.filters {
        let e = field_expr(&f.field)?;
        let bad = || AppError::invalid_input(format!("filter value for {} must be a scalar (an array of scalars for In)", f.field)).with_details(json!({"field": f.field}));
        let bind_filter = |value: &Value| -> AppResult<Bind> {
            let key = bind_key(value).ok_or_else(bad)?;
            // Eq/Ne null also query for absent fields, including optional non-null fields.
            let checks_presence = value.is_null() && matches!(f.op, FilterOp::Eq | FilterOp::Ne);
            if !checks_presence && coll.filter_types.get(&f.field).is_some_and(|t| !t.is_valid(value)) {
                return Err(AppError::invalid_input(format!("filter value for {} has an incompatible JSON type", f.field))
                    .with_details(json!({"field": f.field, "collection": c})));
            }
            Ok(key)
        };
        match f.op {
            FilterOp::In => {
                let arr = f.value.as_array().ok_or_else(bad)?;
                if arr.is_empty() {
                    sql.push_str(" AND FALSE");
                    continue;
                }
                let ph: Vec<&str> = arr.iter().map(|_| key_param).collect();
                sql.push_str(&format!(" AND {e} IN ({})", ph.join(",")));
                for v in arr {
                    args.push(bind_filter(v)?);
                }
            }
            op => {
                let v = bind_filter(&f.value)?;
                if v == Bind::Null {
                    match op {
                        FilterOp::Eq => sql.push_str(&format!(" AND {e} IS NULL")),
                        FilterOp::Ne => sql.push_str(&format!(" AND {e} IS NOT NULL")),
                        _ => return Err(bad()),
                    }
                    continue;
                }
                let o = match op {
                    FilterOp::Eq => "=",
                    FilterOp::Ne => "<>",
                    FilterOp::Lt => "<",
                    FilterOp::Le => "<=",
                    FilterOp::Gt => ">",
                    FilterOp::Ge => ">=",
                    FilterOp::In => unreachable!(),
                };
                sql.push_str(&format!(" AND {e} {o} {key_param}"));
                args.push(v);
            }
        }
    }
    let fp = fingerprint(c, q);
    if let Some(cur) = &q.after {
        let bad = || AppError::invalid_input("cursor is not valid for this query").with_details(json!({"cursor": "invalid"}));
        let bytes = hex::decode(&cur.0).map_err(|_| bad())?;
        let cb: CursorBody = serde_json::from_slice(&bytes).map_err(|_| bad())?;
        if cb.f != fp {
            return Err(bad());
        }
        match &q.order_by {
            None => {
                sql.push_str(" AND id > ?");
                args.push(Bind::Text(cb.i));
            }
            Some((f, o)) => {
                let e = field_expr(f)?;
                let k = bind_key(&cb.k).ok_or_else(bad)?;
                match (o, k == Bind::Null) {
                    (Order::Asc, true) => {
                        sql.push_str(&format!(" AND (({e} IS NULL AND id > ?) OR {e} IS NOT NULL)"));
                        args.push(Bind::Text(cb.i));
                    }
                    (Order::Desc, true) => {
                        sql.push_str(&format!(" AND ({e} IS NULL AND id < ?)"));
                        args.push(Bind::Text(cb.i));
                    }
                    (Order::Asc, false) => {
                        sql.push_str(&format!(" AND ({e} > {key_param} OR ({e} = {key_param} AND id > ?))"));
                        args.extend([k.clone(), k, Bind::Text(cb.i)]);
                    }
                    (Order::Desc, false) => {
                        sql.push_str(&format!(" AND ({e} < {key_param} OR ({e} = {key_param} AND id < ?) OR {e} IS NULL)"));
                        args.extend([k.clone(), k, Bind::Text(cb.i)]);
                    }
                }
            }
        }
    }
    match &q.order_by {
        None => sql.push_str(" ORDER BY id ASC"),
        Some((f, Order::Asc)) => sql.push_str(&format!(" ORDER BY {} ASC NULLS FIRST, id ASC", field_expr(f)?)),
        Some((f, Order::Desc)) => sql.push_str(&format!(" ORDER BY {} DESC NULLS LAST, id DESC", field_expr(f)?)),
    }
    if max_limit.is_some() {
        sql.push_str(&format!(" LIMIT {}", q.limit as u64 + 1));
    }
    let rows = conn.rows(&sql, &args)?;
    let mut items = vec![];
    for r in rows {
        items.push(row_doc(c, r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?));
    }
    let next = if max_limit.is_some() && items.len() > q.limit as usize {
        items.truncate(q.limit as usize);
        let last = items.last().unwrap();
        let key=q.order_by.as_ref().and_then(|(field,_)| field.split('.').try_fold(&last.body, |v,k|v.get(k)));
        let k=match key {
            Some(Value::Bool(b)) => json!(i64::from(*b)),
            Some(v @ (Value::Array(_) | Value::Object(_))) => Value::String(v.to_string()),
            v=>v.cloned().unwrap_or(Value::Null),
        };
        let body = CursorBody { f: fp, k, i: last.id.clone() };
        Some(Cursor(hex::encode(serde_json::to_vec(&body).unwrap_or_default())))
    } else {
        None
    };
    Ok(Page { items, next })
}

/// A writing transaction. Reads see committed state plus this transaction's own writes.
pub struct Tx<'a> {
    conn: &'a Session<'a>,
    schemas: &'a Schemas,
    max_limit: u32,
    changes: Vec<Change>,
}

impl Tx<'_> {
    fn check_id(id: &str) -> AppResult<()> {
        if id.is_empty() || id.len() > 1024 {
            return Err(AppError::invalid_input("document id must be 1..=1024 bytes").with_details(json!({"field": "id"})));
        }
        Ok(())
    }

    /// Creates a new document, returning CONFLICT if the id already exists.
    pub fn insert(&mut self, collection: &str, id: &str, doc_type: &str, body: Value) -> AppResult<u64> {
        self.put(collection, id, doc_type, body, Some(0))
    }

    /// Creates a document or replaces its body regardless of the current revision.
    pub fn upsert(&mut self, collection: &str, id: &str, doc_type: &str, body: Value) -> AppResult<u64> {
        self.put(collection, id, doc_type, body, None)
    }

    /// Replaces an existing document at the supplied revision. Revisions start at one.
    pub fn replace_if_rev(&mut self, collection: &str, id: &str, doc_type: &str, body: Value, rev: u64) -> AppResult<u64> {
        if rev == 0 {
            return Err(AppError::invalid_input("replace_if_rev requires a positive document revision")
                .with_details(json!({"expected_rev": rev})));
        }
        self.put(collection, id, doc_type, body, Some(rev))
    }

    /// Creates or replaces a document after validating the whole body; returns the new rev.
    /// `expected_rev`: `Some(0)` means "must not exist", `Some(n)` must match the current rev.
    pub fn put(&mut self, collection: &str, id: &str, doc_type: &str, body: Value, expected_rev: Option<u64>) -> AppResult<u64> {
        self.schemas.collection(collection)?;
        Self::check_id(id)?;
        let Some(t) = self.schemas.types.get(doc_type) else {
            return Err(AppError::invalid_input(format!("unknown document type {doc_type}")).with_details(json!({"doc_type": doc_type})));
        };
        if t.collection != collection {
            return Err(AppError::invalid_input(format!("document type {doc_type} belongs to collection {}", t.collection))
                .with_details(json!({"doc_type": doc_type, "collection": collection})));
        }
        let v = self.schemas.violations(doc_type, &body);
        if !v.is_empty() {
            return Err(AppError::new(ErrorKind::SchemaViolation, ErrorCode::SCHEMA_VIOLATION, format!("document does not match the {doc_type} schema"))
                .with_details(json!({"collection": collection, "id": id, "violations": v})));
        }
        let prev: Option<i64> = self.conn.optional("SELECT rev FROM emcp_docs WHERE collection=?1 AND id=?2", binds![collection,id], |r| r.get(0))?;
        let current = prev.unwrap_or(0) as u64;
        if let Some(exp) = expected_rev {
            if exp != current {
                return Err(AppError::conflict("revision mismatch")
                    .with_details(json!({"collection": collection, "id": id, "expected_rev": exp, "current_rev": current})));
            }
        }
        let rev = current + 1;
        self.conn.execute("INSERT INTO emcp_docs(collection,id,doc_type,rev,body) VALUES (?1,?2,?3,?4,?5)
            ON CONFLICT(collection,id) DO UPDATE SET doc_type=excluded.doc_type,rev=excluded.rev,body=excluded.body",
            binds![collection,id,doc_type,rev as i64,body.to_string()])?;
        self.changes.push(Change::DocumentPut {
            collection: collection.to_string(),
            id: id.to_string(),
            doc_type: doc_type.to_string(),
            rev,
            previous_rev: prev.map(|p| p as u64),
        });
        Ok(rev)
    }

    /// Deletes a document. A link endpoint cannot be deleted unless this transaction unlinks it
    /// first (CONFLICT with `details.links`).
    pub fn delete(&mut self, collection: &str, id: &str) -> AppResult<()> {
        self.schemas.collection(collection)?;
        let Some(doc) = get_doc(self.conn, collection, id)? else {
            return Err(AppError::not_found(format!("no document {id} in {collection}")).with_details(json!({"collection": collection, "id": id})));
        };
        let rows = self.conn.rows("SELECT link_type,from_c,from_id,to_c,to_id FROM emcp_links WHERE (from_c=?1 AND from_id=?2) OR (to_c=?1 AND to_id=?2) LIMIT 50", binds![collection,id])?;
        let links: Vec<Value> = rows.iter().map(|r| Ok(json!({"link_type":r.get::<String>(0)?,
            "from":{"collection":r.get::<String>(1)?, "id":r.get::<String>(2)?},
            "to":{"collection":r.get::<String>(3)?, "id":r.get::<String>(4)?}}))).collect::<Result<_, DbError>>()?;
        if !links.is_empty() {
            return Err(AppError::conflict("document is linked; unlink it in the same transaction first")
                .with_details(json!({"collection": collection, "id": id, "links": links})));
        }
        self.conn.execute("DELETE FROM emcp_docs WHERE collection = ?1 AND id = ?2", binds![collection, id]).map_err(db_err)?;
        self.changes.push(Change::DocumentDeleted { collection: collection.to_string(), id: id.to_string(), last_rev: doc.rev });
        Ok(())
    }

    fn check_link(&self, link_type: &str, from: &DocRef, to: &DocRef) -> AppResult<&LinkType> {
        let Some(lt) = self.schemas.links.get(link_type) else {
            return Err(AppError::invalid_input(format!("unknown link type {link_type}")).with_details(json!({"link_type": link_type})));
        };
        if from.collection != lt.from || to.collection != lt.to {
            return Err(AppError::invalid_input(format!("link type {link_type} links {} to {}", lt.from, lt.to))
                .with_details(json!({"link_type": link_type, "from": from, "to": to})));
        }
        Ok(lt)
    }

    /// Adds a link; endpoints must exist; acyclic types reject a link whose target reaches its source.
    pub fn link(&mut self, link_type: &str, from: DocRef, to: DocRef) -> AppResult<()> {
        let lt = self.check_link(link_type, &from, &to)?.clone();
        for end in [&from, &to] {
            if get_doc(self.conn, &end.collection, &end.id)?.is_none() {
                return Err(AppError::new(ErrorKind::LinkTargetMissing, ErrorCode::LINK_TARGET_MISSING, "link endpoint does not exist")
                    .with_details(json!({"link_type": link_type, "from": from, "to": to, "missing": end})));
            }
        }
        if lt.acyclic {
            if let Some(path) = self.path_between(link_type, &to, &from)? {
                let mut full = vec![from.clone()];
                full.extend(path);
                return Err(AppError::new(ErrorKind::LinkCycle, ErrorCode::LINK_CYCLE, "link would create a cycle")
                    .with_details(json!({"link_type": link_type, "from": from, "to": to, "path": full})));
            }
        }
        let n = self
            .conn
            .execute(
                "INSERT INTO emcp_links(link_type, from_c, from_id, to_c, to_id) VALUES (?1, ?2, ?3, ?4, ?5) ON CONFLICT DO NOTHING",
                binds![link_type, from.collection, from.id, to.collection, to.id],
            )
            .map_err(db_err)?;
        if n > 0 {
            self.changes.push(Change::LinkAdded { link_type: link_type.to_string(), from, to });
        }
        Ok(())
    }

    /// Removes a link (no error if absent).
    pub fn unlink(&mut self, link_type: &str, from: DocRef, to: DocRef) -> AppResult<()> {
        self.check_link(link_type, &from, &to)?;
        let n = self
            .conn
            .execute(
                "DELETE FROM emcp_links WHERE link_type = ?1 AND from_c = ?2 AND from_id = ?3 AND to_c = ?4 AND to_id = ?5",
                binds![link_type, from.collection, from.id, to.collection, to.id],
            )
            .map_err(db_err)?;
        if n > 0 {
            self.changes.push(Change::LinkRemoved { link_type: link_type.to_string(), from, to });
        }
        Ok(())
    }

    /// Path start..=goal following outgoing links of one type (BFS), if any.
    fn path_between(&self, lt: &str, start: &DocRef, goal: &DocRef) -> AppResult<Option<Vec<DocRef>>> {
        let mut parent: HashMap<DocRef, Option<DocRef>> = HashMap::new();
        let mut q = VecDeque::new();
        parent.insert(start.clone(), None);
        q.push_back(start.clone());
        while let Some(n) = q.pop_front() {
            if &n == goal {
                let mut path = vec![n.clone()];
                let mut cur = n;
                while let Some(Some(p)) = parent.get(&cur) {
                    path.push(p.clone());
                    cur = p.clone();
                }
                path.reverse();
                return Ok(Some(path));
            }
            for l in list_links(self.conn, lt, &n, Direction::Outgoing)? {
                if !parent.contains_key(&l.to) {
                    parent.insert(l.to.clone(), Some(n.clone()));
                    q.push_back(l.to);
                }
            }
        }
        Ok(None)
    }

    pub fn get(&self, collection: &str, id: &str) -> AppResult<Option<Document>> {
        self.schemas.collection(collection)?;
        get_doc(self.conn, collection, id)
    }
    pub fn query(&self, collection: &str, q: Query) -> AppResult<Page<Document>> {
        run_query(self.conn, self.schemas, collection, &q, self.max_limit)
    }
    /// Unbounded field query inside this transaction (declared indexed fields only), returning
    /// every matching document without a `storage.query.max_limit` cap. Sees uncommitted writes
    /// made earlier in this transaction.
    pub fn query_all(&self, collection: &str, q: Query) -> AppResult<Vec<Document>> {
        run_query_all(self.conn, self.schemas, collection, &q)
    }
    pub fn links(&self, link_type: &str, from: &DocRef, dir: Direction) -> AppResult<Vec<Link>> {
        list_links(self.conn, link_type, from, dir)
    }
    /// Writes session data atomically with the document changes.
    pub fn session_put(&mut self, s: &SessionId, key: &str, v: Value) -> AppResult<()> {
        self.conn
            .execute("INSERT INTO emcp_sessions(session, key, value) VALUES (?1, ?2, ?3) ON CONFLICT(session,key) DO UPDATE SET value=excluded.value", binds![s.as_str(), key, v.to_string()])
            .map_err(db_err)?;
        Ok(())
    }

    /// Atomically increments and returns the next monotonic sequence value (`1, 2, ...`) for
    /// `name` inside this SQLite transaction. Rolls back cleanly if the transaction fails.
    pub fn next_seq(&mut self, name: &str) -> AppResult<u64> {
        next_seq_on_conn(self.conn, name)
    }

    /// Atomically allocates the next formatted ID (`"{prefix}{seq}"`, e.g. `"t-1"`, `"t-2"`)
    /// inside this SQLite transaction. Concurrent transactions never collide.
    pub fn next_id(&mut self, name: &str, prefix: &str) -> AppResult<String> {
        let n = self.next_seq(name)?;
        Ok(format!("{prefix}{n}"))
    }
}

fn next_seq_on_conn(conn: &Session, name: &str) -> AppResult<u64> {
    if name.is_empty()
        || name.len() > 256
        || !name.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-' || b == b'.')
    {
        return Err(
            AppError::invalid_input("sequence name must be 1..=256 bytes of [A-Za-z0-9_.-]")
                .with_details(json!({"field": "sequence"})),
        );
    }
    let key = format!("seq:{name}");
    let next: i64 = conn.one("INSERT INTO emcp_meta(key,value) VALUES (?1,'1')
        ON CONFLICT(key) DO UPDATE SET value=CAST(CAST(emcp_meta.value AS BIGINT)+1 AS TEXT)
        RETURNING CAST(value AS BIGINT)", binds![key], |r| r.get(0))?;
    Ok(next as u64)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::AtomicUsize;

    fn sqlite(store: &Store) -> &SqliteStore {
        let Storage::Sqlite(db) = &store.inner.storage else { panic!("SQLite fixture expected") };
        db
    }

    fn test_store(dir: &Path) -> Store {
        let doc_type = DocumentType {
            name: "counter",
            collection: "counters",
            schema: json!({
                "$schema": "https://json-schema.org/draft/2020-12/schema",
                "type": "object",
                "required": ["n"],
                "properties": { "n": { "type": "integer" } }
            }),
            indexed_fields: &["n"],
        };
        let schemas = Schemas::compile(&[doc_type], &[]).unwrap();
        let cfg = StoreConfig {
            path: dir.join("test.db"),
            postgres_url: None,
            readers: 8,
            busy_timeout_ms: 5000,
            cache_max_bytes: 0,
            sqlite_cache_kib: 2000,
            max_limit: 1000,
        };
        Store::open(cfg, schemas, Arc::new(Counters::default())).unwrap()
    }

    #[test]
    fn sqlite_pragmas_set_busy_timeout_and_bounded_cache() {
        let dir = tempfile::tempdir().unwrap();
        let store = test_store(dir.path());
        {
            let w = sqlite(&store).writer.lock().unwrap();
            let bt: i64 = w.pragma_query_value(None, "busy_timeout", |r| r.get(0)).unwrap();
            let cs: i64 = w.pragma_query_value(None, "cache_size", |r| r.get(0)).unwrap();
            assert_eq!(bt, 5000);
            assert_eq!(cs, -2000);
        }
        {
            let readers = sqlite(&store).readers.lock().unwrap();
            for r in readers.iter() {
                let bt: i64 = r.pragma_query_value(None, "busy_timeout", |row| row.get(0)).unwrap();
                let cs: i64 = r.pragma_query_value(None, "cache_size", |row| row.get(0)).unwrap();
                assert_eq!(bt, 5000);
                assert_eq!(cs, -2000);
            }
        }
    }

    #[test]
    fn write_retry_retries_conflict_and_busy_but_not_invalid_input() {
        let dir = tempfile::tempdir().unwrap();
        let store = test_store(dir.path());

        let calls = AtomicUsize::new(0);
        let ok = store
            .write_retry(|| {
                let n = calls.fetch_add(1, Ordering::SeqCst);
                if n < 2 {
                    Err(AppError::conflict("revision mismatch"))
                } else if n == 2 {
                    Err(AppError::unavailable("store busy").with_details(json!({"reason": "busy_timeout"})))
                } else {
                    Ok(42)
                }
            })
            .unwrap();
        assert_eq!(ok, 42);
        assert_eq!(calls.load(Ordering::SeqCst), 4);

        let bad_calls = AtomicUsize::new(0);
        let err = store
            .write_retry(|| -> Result<(), AppError> {
                bad_calls.fetch_add(1, Ordering::SeqCst);
                Err(AppError::invalid_input("bad"))
            })
            .unwrap_err();
        assert_eq!(err.code, ErrorCode::INVALID_INPUT);
        assert_eq!(bad_calls.load(Ordering::SeqCst), 1);
    }

    #[test]
    fn write_retry_concurrent_updates_on_same_document_succeed_without_conflict() {
        let dir = tempfile::tempdir().unwrap();
        let store = test_store(dir.path());
        // Seed counter doc at rev 1 with n = 0.
        {
            let mut w = sqlite(&store).writer.lock().unwrap();
            let t = w.transaction_with_behavior(TransactionBehavior::Immediate).unwrap();
            let mut tx = Tx { conn: &Session(&*t), schemas: &store.inner.schemas, max_limit: store.inner.max_limit, changes: vec![] };
            tx.put("counters", "c1", "counter", json!({"n": 0}), Some(0)).unwrap();
            t.commit().unwrap();
        }

        // 5 threads contend on the exact same document using read-outside-tx + optimistic-rev put.
        let barrier = Arc::new(std::sync::Barrier::new(5));
        let mut handles = Vec::new();
        for _ in 0..5 {
            let store = store.clone();
            let barrier = barrier.clone();
            handles.push(std::thread::spawn(move || {
                barrier.wait();
                store
                    .write_retry(|| {
                        // Read current rev from a reader connection (outside writer lock) so
                        // threads genuinely observe the same rev and collide on write!
                        let cur = {
                            let conn = sqlite(&store).readers.lock().unwrap().pop().unwrap();
                            let r = get_doc(&Session(&conn), "counters", "c1");
                            sqlite(&store).readers.lock().unwrap().push(conn);
                            r?.unwrap()
                        };
                        let next_n = cur.body["n"].as_i64().unwrap() + 1;
                        let mut w = sqlite(&store).writer.lock().unwrap();
                        let t = w.transaction_with_behavior(TransactionBehavior::Immediate).map_err(sql_err)?;
                        let mut tx = Tx {
                            conn: &Session(&*t),
                            schemas: &store.inner.schemas,
                            max_limit: store.inner.max_limit,
                            changes: vec![],
                        };
                        let rev = tx.put("counters", "c1", "counter", json!({"n": next_n}), Some(cur.rev))?;
                        t.commit().map_err(sql_err)?;
                        Ok(rev)
                    })
                    .expect("write_retry should resolve contention without 409 Conflict");
            }));
        }
        for h in handles {
            h.join().unwrap();
        }
        let final_doc = {
            let conn = sqlite(&store).readers.lock().unwrap().pop().unwrap();
            let r = get_doc(&Session(&conn), "counters", "c1").unwrap().unwrap();
            sqlite(&store).readers.lock().unwrap().push(conn);
            r
        };
        assert_eq!(final_doc.body["n"], 5);
        assert_eq!(final_doc.rev, 6);
    }
}
