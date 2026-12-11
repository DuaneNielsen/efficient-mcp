//! Share-safe id allocation and collision checks inside the caller's portable database transaction.
//! The sequence table retains the existing (name, next_val) layout. Put resolution and insertion
//! in one Db::transaction_with closure so a retry includes both operations.
pub use crate::{Entity, Existing, IdFormat, IdRequest};
use emcp_db::{DbError, DbTx, Row};
use std::fmt;

/// Failure of an id operation.
#[derive(Debug)]
pub enum IdError {
    /// The id exists and the guard did not allow replacing it. Map to HTTP 409.
    Conflict {
        collection: String,
        id: String,
        hint: String,
    },
    /// The request named an id that does not match the entity's format.
    BadId {
        id: String,
        reason: String,
    },
    Database(DbError),
}

impl fmt::Display for IdError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            IdError::Conflict {
                collection,
                id,
                hint,
            } => write!(f, "{collection} id '{id}' already exists ({hint})"),
            IdError::BadId { id, reason } => write!(f, "bad id '{id}': {reason}"),
            IdError::Database(e) => write!(f, "{e}"),
        }
    }
}
impl std::error::Error for IdError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Database(e) => Some(e),
            _ => None,
        }
    }
}
impl From<DbError> for IdError {
    fn from(e: DbError) -> Self {
        IdError::Database(e)
    }
}
pub type IdResult<T> = Result<T, IdError>;

/// The sequence table: one row per sequence, `name` unique and `next_val` the next number to hand out.
#[derive(Clone, Debug)]
pub struct SequenceTable {
    pub table: &'static str,
    pub name_col: &'static str,
    pub next_col: &'static str,
}

impl Default for SequenceTable {
    /// `id_sequences(name, next_val)`.
    fn default() -> Self {
        SequenceTable {
            table: "id_sequences",
            name_col: "name",
            next_col: "next_val",
        }
    }
}

impl SequenceTable {
    /// Creates the table if absent (compatible with an existing `id_sequences`).
    pub fn ensure(&self, tx: &DbTx) -> IdResult<()> {
        let (t, n, v) = self.identifiers()?;
        tx.execute(
            &format!("CREATE TABLE IF NOT EXISTS {t} ({n} TEXT PRIMARY KEY, {v} INTEGER NOT NULL)"),
            &[],
        )?;
        Ok(())
    }

    fn identifiers(&self) -> IdResult<(String, String, String)> {
        Ok((
            emcp_db::ident(self.table)?,
            emcp_db::ident(self.name_col)?,
            emcp_db::ident(self.next_col)?,
        ))
    }
    fn stored(&self, tx: &DbTx, name: &str) -> IdResult<i64> {
        let (t, n, v) = self.identifiers()?;
        Ok(tx
            .query_optional(&format!("SELECT {v} FROM {t} WHERE {n}=?"), &[name.into()])?
            .map(|row| row.get(0))
            .transpose()?
            .unwrap_or(1))
    }
    fn store(&self, tx: &DbTx, name: &str, next: i64) -> IdResult<()> {
        tx.upsert(
            self.table,
            &[self.name_col, self.next_col],
            &[name.into(), next.into()],
            &[self.name_col],
            &[self.next_col],
        )?;
        Ok(())
    }

    /// Hands out the next number for `name`, never lower than `floor + 1` (`floor` = the highest
    /// number already in use, 0 if none), and advances the sequence.
    pub fn allocate(&self, tx: &DbTx, name: &str, floor: u64) -> IdResult<u64> {
        let n = (self.stored(tx, name)?).max(floor as i64 + 1);
        self.store(tx, name, n + 1)?;
        Ok(n as u64)
    }

    /// Folds an explicit or imported number in: the sequence will never hand out `n` or lower.
    pub fn observe(&self, tx: &DbTx, name: &str, n: u64) -> IdResult<()> {
        if n as i64 + 1 > self.stored(tx, name)? {
            self.store(tx, name, n as i64 + 1)?;
        }
        Ok(())
    }

    /// One-shot migration: raises the sequence to `MAX` of a caller SQL expression + 1. `max_sql`
    /// returns one nullable integer, e.g. `SELECT MAX(CAST(substr(id, 4) AS INTEGER)) FROM t`.
    pub fn reseed(&self, tx: &DbTx, name: &str, max_sql: &str) -> IdResult<()> {
        let max: Option<i64> = tx.query_one(max_sql, &[])?.get(0)?;
        if let Some(m) = max {
            self.observe(tx, name, m.max(0) as u64)?;
        }
        Ok(())
    }
}

/// The highest sequence number among the ids a query returns (first column, text), 0 if none.
pub fn max_parsed(tx: &DbTx, ids_sql: &str, format: &IdFormat) -> IdResult<u64> {
    let mut max = 0;
    for row in tx.query(ids_sql, &[])? {
        if let Some(n) = format.parse(&row.get::<String>(0)?) {
            max = max.max(n);
        }
    }
    Ok(max)
}

/// What a create does when the id already exists.
pub enum Collision<'a> {
    /// 409.
    Reject,
    /// Replace silently (the caller asked for `overwrite`).
    Overwrite,
    /// An idempotent re-post: allowed if the closure says the existing row (the first row of the
    /// entity's `lookup_sql`) is the same thing (same name, same benchmark/arm/model...), else 409.
    SameIdentity(&'a dyn Fn(&Row) -> bool),
}

/// Checks `id` against the guard. `lookup_sql` selects the existing row by `?` = id.
pub fn check_collision(
    tx: &DbTx,
    collection: &str,
    lookup_sql: &str,
    id: &str,
    guard: &Collision,
) -> IdResult<Existing> {
    let Some(row) = tx.query_optional(lookup_sql, &[id.into()])? else {
        return Ok(Existing::No);
    };
    let conflict = |hint: &str| IdError::Conflict {
        collection: collection.into(),
        id: id.into(),
        hint: hint.into(),
    };
    match guard {
        Collision::Overwrite => Ok(Existing::Yes),
        Collision::SameIdentity(same) if same(&row) => Ok(Existing::Yes),
        Collision::SameIdentity(_) => Err(conflict(
            "exists with a different identity; omit the id to auto-allocate or overwrite",
        )),
        Collision::Reject => Err(conflict("omit the id to auto-allocate or overwrite")),
    }
}

/// Resolves the id of a create, inside the caller's transaction. `Auto` allocates the next number
/// (never one already in use) and formats it with `suffix`; `Explicit` runs the collision guard and
/// folds the id's number into the sequence so a later `Auto` never reissues it. The caller then
/// inserts or upserts the row in the same transaction.
pub fn resolve_id(
    tx: &DbTx,
    seq: &SequenceTable,
    e: &Entity,
    req: &IdRequest,
    suffix: &str,
    guard: &Collision,
) -> IdResult<String> {
    match req {
        IdRequest::Auto => {
            let floor = max_parsed(tx, e.ids_sql, &e.format)?;
            let n = seq.allocate(tx, e.sequence, floor)?;
            Ok(e.format.format_with(n, suffix))
        }
        IdRequest::Explicit(id) => {
            check_collision(tx, e.collection, e.lookup_sql, id, guard)?;
            if let Some(n) = e.format.parse(id) {
                seq.observe(tx, e.sequence, n)?;
            }
            Ok(id.clone())
        }
    }
}
