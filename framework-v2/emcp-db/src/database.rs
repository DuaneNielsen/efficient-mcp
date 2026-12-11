use crate::{DbError, DbResult, Executor, Row, Value, pg::PgPool, sql::prepare};
use rusqlite::{Connection, TransactionBehavior};
use sha2::{Digest, Sha256};
use std::{
    path::Path,
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};

#[derive(Clone, Copy)]
pub(crate) enum TransactionKind {
    ReadSnapshot,
    Write,
    Migration,
}

enum Storage {
    Sqlite(Mutex<Option<Connection>>),
    Postgres(PgPool),
}

#[derive(Clone)]
pub struct Db {
    storage: Arc<Storage>,
    timeout: Duration,
}
pub struct DbTx<'a> {
    pub(crate) conn: &'a dyn Executor,
}

/// Set WAL during first open. Simultaneous journal-mode changes can return BUSY
/// immediately even with a busy handler installed.
#[doc(hidden)]
pub fn enable_sqlite_wal(conn: &Connection, timeout: Duration) -> rusqlite::Result<()> {
    let deadline = Instant::now() + timeout;
    loop {
        match conn.pragma_update(None, "journal_mode", "WAL") {
            Err(err)
                if err.sqlite_error_code().is_some_and(|code| {
                    matches!(
                        code,
                        rusqlite::ErrorCode::DatabaseBusy | rusqlite::ErrorCode::DatabaseLocked
                    )
                }) && Instant::now() < deadline =>
            {
                std::thread::sleep(
                    Duration::from_millis(5)
                        .min(deadline.saturating_duration_since(Instant::now())),
                );
            }
            result => return result,
        }
    }
}

impl Db {
    pub fn open_sqlite(path: &Path, timeout: Duration) -> DbResult<Self> {
        if let Some(dir) = path.parent().filter(|d| !d.as_os_str().is_empty()) {
            std::fs::create_dir_all(dir).map_err(|e| DbError::Other(e.to_string()))?;
        }
        let c = Connection::open(path)?;
        c.busy_timeout(timeout)?;
        enable_sqlite_wal(&c, timeout)?;
        c.execute_batch(
            "PRAGMA synchronous=NORMAL; PRAGMA case_sensitive_like=ON; PRAGMA foreign_keys=ON;",
        )?;
        Ok(Self {
            storage: Arc::new(Storage::Sqlite(Mutex::new(Some(c)))),
            timeout,
        })
    }

    /// PostgreSQL schema for the logical app database, shared by startup and offline copy.
    pub fn postgres_schema(name: &str) -> String {
        let digest = hex::encode(Sha256::digest(name.as_bytes()));
        format!("emcp_app_{}", &digest[..48])
    }

    pub fn open_postgres(
        url: &str,
        name: &str,
        capacity: usize,
        timeout: Duration,
    ) -> DbResult<Self> {
        let schema = Self::postgres_schema(name);
        let pool = PgPool::from_url(url, &schema, capacity, timeout)?;
        let mut c = pool.checkout()?;
        c.begin(false)?;
        c.batch(format!(
            "SELECT pg_advisory_xact_lock(325558002); CREATE SCHEMA IF NOT EXISTS {schema};
            CREATE TABLE IF NOT EXISTS emcp_database(id BIGINT PRIMARY KEY, name TEXT NOT NULL)"
        ))?;
        c.execute(
            "INSERT INTO emcp_database(id,name) VALUES(1,$1) ON CONFLICT(id) DO NOTHING",
            &[name.into()],
        )?;
        let rows = c.query("SELECT name FROM emcp_database WHERE id=1", &[])?;
        if rows
            .first()
            .map(|r| r.get::<String>(0))
            .transpose()?
            .as_deref()
            != Some(name)
        {
            return Err(DbError::Other("app database schema name collision".into()));
        }
        c.commit()?;
        Ok(Self {
            storage: Arc::new(Storage::Postgres(pool)),
            timeout,
        })
    }

    pub fn close(&self) {
        match &*self.storage {
            Storage::Sqlite(m) => {
                if let Some(c) = m.lock().unwrap_or_else(|e| e.into_inner()).take() {
                    let _ = c.execute_batch("PRAGMA wal_checkpoint(TRUNCATE)");
                }
            }
            Storage::Postgres(pool) => pool.close(),
        }
    }

    fn read<T>(&self, f: impl FnOnce(&DbTx<'_>) -> DbResult<T>) -> DbResult<T> {
        match &*self.storage {
            Storage::Sqlite(m) => {
                let guard = m.lock().unwrap_or_else(|e| e.into_inner());
                f(&DbTx {
                    conn: guard.as_ref().ok_or_else(closed)?,
                })
            }
            Storage::Postgres(pool) => f(&DbTx {
                conn: &pool.checkout()?,
            }),
        }
    }
    pub fn query(&self, sql: &str, args: &[Value]) -> DbResult<Vec<Row>> {
        self.read(|db| db.query(sql, args))
    }
    pub fn query_one(&self, sql: &str, args: &[Value]) -> DbResult<Row> {
        self.read(|db| db.query_one(sql, args))
    }
    pub fn query_optional(&self, sql: &str, args: &[Value]) -> DbResult<Option<Row>> {
        self.read(|db| db.query_optional(sql, args))
    }
    /// Count and page a filtered SELECT in a single snapshot. See [`DbTx::query_page`]
    /// for the SQL contract. A SQLite reader does not reserve the writer slot.
    pub fn query_page(
        &self,
        filtered_select: &'static str,
        order_by: &'static str,
        filters: &[Value],
        limit: u64,
        offset: u64,
    ) -> DbResult<(Vec<Row>, u64)> {
        self.retrying(TransactionKind::ReadSnapshot, |tx| {
            tx.query_page(filtered_select, order_by, filters, limit, offset)
        })
    }

    pub fn execute(&self, sql: &str, args: &[Value]) -> DbResult<u64> {
        self.transaction(|db| db.execute(sql, args))
    }

    pub fn transaction<T>(&self, f: impl FnMut(&mut DbTx<'_>) -> DbResult<T>) -> DbResult<T> {
        self.transaction_with(f)
    }

    /// Preserve the caller's domain error. Its source chain carries retryable database errors.
    pub fn transaction_with<T, E>(
        &self,
        f: impl FnMut(&mut DbTx<'_>) -> Result<T, E>,
    ) -> Result<T, E>
    where
        E: From<DbError> + std::error::Error + 'static,
    {
        self.retrying(TransactionKind::Write, f)
    }

    pub(crate) fn retrying<T, E>(
        &self,
        kind: TransactionKind,
        mut f: impl FnMut(&mut DbTx<'_>) -> Result<T, E>,
    ) -> Result<T, E>
    where
        E: From<DbError> + std::error::Error + 'static,
    {
        const MAX_RETRIES: u32 = 8;
        let deadline = Instant::now() + self.timeout;
        // Spread eight exponential delays over the configured budget. A fixed 32 ms
        // ceiling exhausted all attempts while a competing writer was still making progress.
        let initial_delay = self.timeout / ((1 << MAX_RETRIES) - 1);
        for attempt in 0.. {
            let result = self.attempt(kind, &mut f);
            if !result.as_ref().is_err_and(|e| retryable(e))
                || attempt >= MAX_RETRIES
                || Instant::now() >= deadline
            {
                return result;
            }
            let jitter = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap_or_default()
                .subsec_micros()
                % 1000;
            let delay =
                initial_delay * (1 << attempt) + Duration::from_micros(jitter.into());
            std::thread::sleep(delay.min(deadline.saturating_duration_since(Instant::now())));
        }
        unreachable!()
    }
    fn attempt<T, E: From<DbError>>(
        &self,
        kind: TransactionKind,
        f: impl FnOnce(&mut DbTx<'_>) -> Result<T, E>,
    ) -> Result<T, E> {
        match &*self.storage {
            Storage::Sqlite(m) => {
                let mut guard = m.lock().unwrap_or_else(|e| e.into_inner());
                let behavior = match kind {
                    TransactionKind::ReadSnapshot => TransactionBehavior::Deferred,
                    TransactionKind::Write | TransactionKind::Migration => TransactionBehavior::Immediate,
                };
                let tx = guard
                    .as_mut()
                    .ok_or_else(closed)?
                    .transaction_with_behavior(behavior)
                    .map_err(DbError::from)?;
                let value = f(&mut DbTx { conn: &*tx })?;
                tx.commit().map_err(DbError::from)?;
                Ok(value)
            }
            Storage::Postgres(pool) => {
                let mut lease = pool.checkout().map_err(DbError::from)?;
                lease.begin(!matches!(kind, TransactionKind::Migration))
                    .map_err(DbError::from)?;
                let value = f(&mut DbTx { conn: &lease })?;
                lease.commit().map_err(DbError::from)?;
                Ok(value)
            }
        }
    }


}

fn retryable(mut e: &(dyn std::error::Error + 'static)) -> bool {
    loop {
        if let Some(db) = e.downcast_ref::<DbError>() {
            return matches!(db, DbError::Retryable);
        }
        match e.source() {
            Some(source) => e = source,
            None => return false,
        }
    }
}

fn closed() -> DbError {
    DbError::Other("database closed".into())
}

impl DbTx<'_> {
    pub fn query(&self, sql: &str, args: &[Value]) -> DbResult<Vec<Row>> {
        let sql = prepare(sql, self.conn.postgres(), Some(args.len()))?;
        self.conn.query(&sql, args)
    }
    pub fn query_one(&self, sql: &str, args: &[Value]) -> DbResult<Row> {
        self.query_optional(sql, args)?
            .ok_or_else(|| DbError::Other("expected one row, found none".into()))
    }
    pub fn query_optional(&self, sql: &str, args: &[Value]) -> DbResult<Option<Row>> {
        let mut rows = self.query(sql, args)?;
        if rows.len() > 1 {
            return Err(DbError::Other("expected at most one row".into()));
        }
        Ok(rows.pop())
    }
    /// Return (page rows, total matches) using the same filtered SELECT for both.
    /// Supply a SELECT without a trailing semicolon, ORDER BY, LIMIT or OFFSET.
    /// `order_by` is a static SQL expression list with a stable tie-breaker
    /// (for example, `"created_at DESC, id DESC"`). Bind filter values with `?`.
    /// A zero limit requests only the count, and an out-of-range offset returns
    /// an empty page with the full filtered total.
    pub fn query_page(
        &self,
        filtered_select: &'static str,
        order_by: &'static str,
        filters: &[Value],
        limit: u64,
        offset: u64,
    ) -> DbResult<(Vec<Row>, u64)> {
        let count_sql = format!("SELECT COUNT(*) FROM (\n{filtered_select}\n) AS emcp_page");
        let total = self.query_one(&count_sql, filters)?.get::<i64>(0)?;
        let total = u64::try_from(total).map_err(|_| DbError::Other("negative row count".into()))?;
        if limit == 0 || offset >= total {
            return Ok((Vec::new(), total));
        }

        let page_sql = format!("{filtered_select}\nORDER BY {order_by}\nLIMIT ? OFFSET ?");
        let mut args = filters.to_vec();
        // COUNT(*) is signed on both backends, so the bounded values fit in i64.
        args.push(Value::Integer(limit.min(total - offset) as i64));
        args.push(Value::Integer(offset as i64));
        Ok((self.query(&page_sql, &args)?, total))
    }

    pub fn execute(&self, sql: &str, args: &[Value]) -> DbResult<u64> {
        let sql = prepare(sql, self.conn.postgres(), Some(args.len()))?;
        self.conn.execute(&sql, args)
    }
    pub fn upsert(
        &self,
        table: &str,
        cols: &[&str],
        values: &[Value],
        key: &[&str],
        updates: &[&str],
    ) -> DbResult<u64> {
        if updates.is_empty() {
            return Err(DbError::Other("upsert requires update columns".into()));
        }
        let updates = updates
            .iter()
            .map(|c| ident(c).map(|c| format!("{c}=excluded.{c}")))
            .collect::<DbResult<Vec<_>>>()?;
        self.insert_conflict(
            table,
            cols,
            values,
            key,
            &format!("UPDATE SET {}", updates.join(",")),
        )
    }
    pub fn insert_ignore(
        &self,
        table: &str,
        cols: &[&str],
        values: &[Value],
        key: &[&str],
    ) -> DbResult<u64> {
        self.insert_conflict(table, cols, values, key, "NOTHING")
    }
    fn insert_conflict(
        &self,
        table: &str,
        cols: &[&str],
        values: &[Value],
        key: &[&str],
        action: &str,
    ) -> DbResult<u64> {
        if cols.is_empty() || cols.len() != values.len() || key.is_empty() {
            return Err(DbError::Other(
                "invalid insert columns or conflict target".into(),
            ));
        }
        let names = |xs: &[&str]| {
            xs.iter()
                .map(|s| ident(s))
                .collect::<DbResult<Vec<_>>>()
                .map(|v| v.join(","))
        };
        let sql = format!(
            "INSERT INTO {} ({}) VALUES ({}) ON CONFLICT ({}) DO {action}",
            ident(table)?,
            names(cols)?,
            vec!["?"; cols.len()].join(","),
            names(key)?
        );
        self.execute(&sql, values)
    }

    pub fn add_column_if_missing(&self, table: &str, col: &str, definition: &str) -> DbResult<()> {
        let sql = if self.conn.postgres() {
            "SELECT data_type::text FROM information_schema.columns WHERE table_schema=current_schema() AND table_name=$1 AND column_name=$2"
        } else {
            "SELECT type FROM pragma_table_info(?1) WHERE name=?2"
        };
        let ddl = format!(
            "ALTER TABLE {} ADD COLUMN {} {definition}",
            ident(table)?,
            ident(col)?
        );
        let ddl = prepare(&ddl, self.conn.postgres(), Some(0))?;
        let found = self.conn.query(sql, &[table.into(), col.into()])?;
        match found.first() {
            None => {
                self.conn.execute(&ddl, &[])?;
            }
            Some(row) => {
                let declared = definition
                    .split_whitespace()
                    .next()
                    .unwrap_or("")
                    .to_ascii_uppercase();
                let expected = match (self.conn.postgres(), declared.as_str()) {
                    (true, "REAL") => "DOUBLE PRECISION",
                    (true, "INTEGER") => "BIGINT",
                    (true, "BLOB") => "BYTEA",
                    (_, ty) => ty,
                };
                if !row.get::<String>(0)?.eq_ignore_ascii_case(expected) {
                    return Err(DbError::Other(format!(
                        "incompatible existing type for {table}.{col}"
                    )));
                }
            }
        }
        Ok(())
    }
}
pub fn ident(name: &str) -> DbResult<String> {
    if !name.starts_with(|c: char| c.is_ascii_alphabetic() || c == '_')
        || !name.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_')
        || name.len() > 63
    {
        Err(DbError::Other(format!("invalid SQL identifier {name}")))
    } else {
        Ok(format!("\"{name}\""))
    }
}
