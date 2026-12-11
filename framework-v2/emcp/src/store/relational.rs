//! Bound statements shared by the framework schema on both engines.
use super::*;
use emcp_db::{DbError, DbResult, Executor, Row, Value as Bind};

pub(super) struct Session<'a>(pub &'a dyn Executor);
impl Session<'_> {
    fn sql(&self, sql: &str) -> String {
        if !self.0.postgres() {
            return sql.into();
        }
        // Framework statements use ?N or sequential ?. Quoted literals may contain either.
        let mut out = String::with_capacity(sql.len());
        let mut chars = sql.chars().peekable();
        let mut quoted = None;
        let mut next = 1;
        while let Some(ch) = chars.next() {
            if let Some(end) = quoted {
                out.push(ch);
                if ch == end {
                    if chars.next_if_eq(&end).is_some() {
                        out.push(end);
                    } else {
                        quoted = None;
                    }
                }
            } else if ch == '\'' || ch == '"' {
                quoted = Some(ch);
                out.push(ch);
            } else if ch == '?' {
                out.push('$');
                if chars.peek().is_some_and(char::is_ascii_digit) {
                    while let Some(d) = chars.next_if(char::is_ascii_digit) {
                        out.push(d);
                    }
                } else {
                    out.push_str(&next.to_string());
                    next += 1;
                }
            } else {
                out.push(ch);
            }
        }
        out
    }

    pub fn rows(&self, sql: &str, args: &[Bind]) -> DbResult<Vec<Row>> {
        self.0.query(&self.sql(sql), args)
    }
    pub fn execute(&self, sql: &str, args: &[Bind]) -> DbResult<u64> {
        self.0.execute(&self.sql(sql), args)
    }
    pub fn optional<T>(
        &self,
        sql: &str,
        args: &[Bind],
        map: impl FnOnce(&Row) -> DbResult<T>,
    ) -> DbResult<Option<T>> {
        let mut rows = self.rows(sql, args)?;
        match rows.len() {
            0 => Ok(None),
            1 => map(&rows.pop().unwrap()).map(Some),
            _ => Err(DbError::Other(
                "multiple results for single-row query".into(),
            )),
        }
    }
    pub fn one<T>(
        &self,
        sql: &str,
        args: &[Bind],
        map: impl FnOnce(&Row) -> DbResult<T>,
    ) -> DbResult<T> {
        self.optional(sql, args, map)?
            .ok_or_else(|| DbError::Other("missing result row".into()))
    }
}

pub(super) fn db_err(err: DbError) -> AppError {
    match err {
        DbError::Retryable => {
            AppError::unavailable("store busy").with_details(json!({"reason":"busy_timeout"}))
        }
        DbError::UniqueViolation => AppError::conflict("unique constraint violated"),
        e => AppError::internal(e),
    }
}
