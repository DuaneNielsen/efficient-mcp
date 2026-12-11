//! Database adapters shared by the framework store and application databases.
mod database;
mod migration;
pub mod pg;
pub use migration::{Migration, MigrationTx};
mod sql;
pub use database::*;
pub use sql::lint;

use rusqlite::types::{FromSql, ValueRef};
use tokio_postgres::types::{ToSql, Type};

#[derive(Clone, Debug, PartialEq)]
pub enum Value {
    Null,
    Integer(i64),
    Real(f64),
    Text(String),
    Blob(Vec<u8>),
    Bool(bool),
}

#[derive(Debug)]
pub enum DbError {
    UniqueViolation,
    Retryable,
    Other(String),
}
pub type DbResult<T> = Result<T, DbError>;
impl std::fmt::Display for DbError {
    fn fmt(&self, fmt: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::UniqueViolation => fmt.write_str("unique constraint violated"),
            Self::Retryable => fmt.write_str("transaction contention"),
            Self::Other(reason) => fmt.write_str(reason),
        }
    }
}
impl std::error::Error for DbError {}
impl From<rusqlite::Error> for DbError {
    fn from(err: rusqlite::Error) -> Self {
        match err.sqlite_error() {
            Some(e)
                if matches!(
                    e.extended_code,
                    rusqlite::ffi::SQLITE_CONSTRAINT_UNIQUE
                        | rusqlite::ffi::SQLITE_CONSTRAINT_PRIMARYKEY
                ) =>
            {
                Self::UniqueViolation
            }
            Some(e)
                if matches!(
                    e.code,
                    rusqlite::ErrorCode::DatabaseBusy | rusqlite::ErrorCode::DatabaseLocked
                ) =>
            {
                Self::Retryable
            }
            _ => Self::Other(err.to_string()),
        }
    }
}
impl From<pg::Error> for DbError {
    fn from(err: pg::Error) -> Self {
        match err {
            pg::Error::Driver(e) => match e.code().map(|c| c.code()) {
                Some("23505") => Self::UniqueViolation,
                Some("40001" | "40P01" | "55P03") => Self::Retryable,
                Some(code) => Self::Other(format!("PostgreSQL statement failed ({code})")),
                None => Self::Other("PostgreSQL connection or parameter error".into()),
            },
            pg::Error::Checkout => Self::Other("PostgreSQL checkout failed".into()),
            pg::Error::Closed => Self::Other("database closed".into()),
            pg::Error::Config => Self::Other("invalid PostgreSQL configuration".into()),
        }
    }
}

impl Value {
    fn sqlite_ref(&self) -> ValueRef<'_> {
        match self {
            Self::Null => ValueRef::Null,
            Self::Integer(v) => ValueRef::Integer(*v),
            Self::Bool(v) => ValueRef::Integer(i64::from(*v)),
            Self::Real(v) => ValueRef::Real(*v),
            Self::Text(v) => ValueRef::Text(v.as_bytes()),
            Self::Blob(v) => ValueRef::Blob(v),
        }
    }

    fn from_sqlite(v: ValueRef<'_>) -> DbResult<Self> {
        Ok(match v {
            ValueRef::Null => Self::Null,
            ValueRef::Integer(v) => Self::Integer(v),
            ValueRef::Real(v) => Self::Real(v),
            ValueRef::Text(v) => Self::Text(
                std::str::from_utf8(v)
                    .map_err(|_| DbError::Other("invalid text".into()))?
                    .to_owned(),
            ),
            ValueRef::Blob(v) => Self::Blob(v.to_owned()),
        })
    }

    fn pg_arg(&self, ty: &Type) -> DbResult<Box<dyn ToSql + Sync + Send>> {
        Ok(match (self, ty) {
            (Self::Integer(v), &Type::INT4) => Box::new(
                i32::try_from(*v)
                    .map_err(|_| DbError::Other("integer exceeds column range".into()))?,
            ),
            (Self::Integer(v), _) => Box::new(*v),
            (Self::Real(v), _) => Box::new(*v),
            (Self::Text(v), _) => Box::new(v.clone()),
            (Self::Bool(v), _) => Box::new(*v),
            (Self::Blob(v), _) => Box::new(v.clone()),
            (Self::Null, &Type::INT8) => Box::new(None::<i64>),
            (Self::Null, &Type::INT4) => Box::new(None::<i32>),
            (Self::Null, &Type::FLOAT8) => Box::new(None::<f64>),
            (Self::Null, &Type::BOOL) => Box::new(None::<bool>),
            (Self::Null, &Type::BYTEA) => Box::new(None::<Vec<u8>>),
            (Self::Null, _) => Box::new(None::<String>),
        })
    }
}
impl rusqlite::ToSql for Value {
    fn to_sql(&self) -> rusqlite::Result<rusqlite::types::ToSqlOutput<'_>> {
        Ok(rusqlite::types::ToSqlOutput::Borrowed(self.sqlite_ref()))
    }
}

pub struct Row {
    pub(crate) columns: Vec<(String, Value)>,
}
impl Row {
    pub fn value(&self, i: usize) -> DbResult<&Value> {
        self.columns
            .get(i)
            .map(|(_, v)| v)
            .ok_or_else(|| DbError::Other("column index out of bounds".into()))
    }
    pub fn get<T: FromValue>(&self, column: impl ColumnIndex) -> DbResult<T> {
        T::from_value(self.value(column.index(self)?)?)
    }
}
pub trait ColumnIndex {
    fn index(self, row: &Row) -> DbResult<usize>;
}
impl ColumnIndex for usize {
    fn index(self, _: &Row) -> DbResult<usize> {
        Ok(self)
    }
}
impl ColumnIndex for &str {
    fn index(self, row: &Row) -> DbResult<usize> {
        row.columns
            .iter()
            .position(|(name, _)| name == self)
            .ok_or_else(|| DbError::Other(format!("unknown column {self}")))
    }
}
pub trait FromValue: Sized {
    fn from_value(value: &Value) -> DbResult<Self>;
}
macro_rules! scalar_type {
    ($($t:ty),*) => { $(impl FromValue for $t {
        fn from_value(value: &Value) -> DbResult<Self> {
            <$t>::column_result(value.sqlite_ref()).map_err(|e| DbError::Other(e.to_string()))
        }
    })* }
}
scalar_type!(i64, i32, String, f64, Vec<u8>);
impl FromValue for bool {
    fn from_value(v: &Value) -> DbResult<Self> {
        match v {
            Value::Bool(b) => Ok(*b),
            Value::Integer(0) => Ok(false),
            Value::Integer(1) => Ok(true),
            _ => Err(DbError::Other("expected boolean".into())),
        }
    }
}
impl<T: FromValue> FromValue for Option<T> {
    fn from_value(v: &Value) -> DbResult<Self> {
        if *v == Value::Null {
            Ok(None)
        } else {
            T::from_value(v).map(Some)
        }
    }
}

impl Row {
    fn from_pg(r: tokio_postgres::Row) -> DbResult<Self> {
        let mut columns = Vec::with_capacity(r.len());
        for (i, col) in r.columns().iter().enumerate() {
            macro_rules! get {
                ($t:ty) => {
                    r.try_get::<_, Option<$t>>(i)
                        .map_err(|e| DbError::from(pg::Error::Driver(e)))?
                };
            }
            let value = match *col.type_() {
                Type::INT8 => get!(i64).map(Value::Integer),
                Type::INT4 => get!(i32).map(|v| Value::Integer(v.into())),
                Type::FLOAT8 => get!(f64).map(Value::Real),
                Type::BOOL => get!(bool).map(Value::Bool),
                Type::BYTEA => get!(Vec<u8>).map(Value::Blob),
                Type::TEXT | Type::VARCHAR | Type::NAME => get!(String).map(Value::Text),
                ref ty => {
                    return Err(DbError::Other(format!(
                        "unsupported PostgreSQL column type {ty}"
                    )));
                }
            };
            columns.push((col.name().to_owned(), value.unwrap_or(Value::Null)));
        }
        Ok(Self { columns })
    }
}

pub trait Executor {
    fn query(&self, sql: &str, args: &[Value]) -> DbResult<Vec<Row>>;
    fn execute(&self, sql: &str, args: &[Value]) -> DbResult<u64>;
    fn postgres(&self) -> bool;
}
impl Executor for rusqlite::Connection {
    fn query(&self, sql: &str, args: &[Value]) -> DbResult<Vec<Row>> {
        let mut stmt = self.prepare_cached(sql)?;
        let names: Vec<String> = stmt.column_names().into_iter().map(String::from).collect();
        let mut result = stmt.query(rusqlite::params_from_iter(args))?;
        let mut rows = vec![];
        while let Some(r) = result.next()? {
            let mut columns = Vec::with_capacity(names.len());
            for (i, name) in names.iter().enumerate() {
                columns.push((name.clone(), Value::from_sqlite(r.get_ref(i)?)?));
            }
            rows.push(Row { columns });
        }
        Ok(rows)
    }
    fn execute(&self, sql: &str, args: &[Value]) -> DbResult<u64> {
        Ok(self
            .prepare_cached(sql)?
            .execute(rusqlite::params_from_iter(args))? as u64)
    }
    fn postgres(&self) -> bool {
        false
    }
}

macro_rules! as_value {
    ($t:ty, $variant:ident) => {
        impl From<$t> for Value {
            fn from(v: $t) -> Value {
                Value::$variant(v.into())
            }
        }
    };
}
as_value!(&str, Text);
as_value!(String, Text);
as_value!(&String, Text);
as_value!(i64, Integer);
as_value!(i32, Integer);
as_value!(bool, Bool);
as_value!(f64, Real);
as_value!(Vec<u8>, Blob);
impl<T: Into<Value>> From<Option<T>> for Value {
    fn from(v: Option<T>) -> Self {
        v.map(Into::into).unwrap_or(Value::Null)
    }
}
