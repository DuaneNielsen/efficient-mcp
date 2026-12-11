//! Numbered app migrations executed before startup returns the database handle.
use crate::{Db, DbError, DbResult, DbTx, Row, Value, database::TransactionKind};
use sqlparser::{
    ast::Statement,
    dialect::{Dialect, PostgreSqlDialect, SQLiteDialect},
    parser::Parser,
};

#[derive(Clone, Copy)]
pub struct Migration {
    version: i64,
    name: &'static str,
    apply: fn(&mut MigrationTx<'_>) -> DbResult<()>,
}
impl Migration {
    pub const fn new(
        version: i64,
        name: &'static str,
        apply: fn(&mut MigrationTx<'_>) -> DbResult<()>,
    ) -> Self {
        Self {
            version,
            name,
            apply,
        }
    }
    pub fn identity(&self) -> (i64, &str) {
        (self.version, self.name)
    }

    pub fn validate(steps: &[Self]) -> DbResult<()> {
        let mut previous = 0;
        for step in steps {
            if step.version <= previous || step.name.is_empty() {
                return Err(DbError::Other(
                    "migration versions must be positive and strictly increasing, with a name"
                        .into(),
                ));
            }
            previous = step.version;
        }
        Ok(())
    }
}

pub struct MigrationTx<'a>(DbTx<'a>);
impl<'a> std::ops::Deref for MigrationTx<'a> {
    type Target = DbTx<'a>;
    fn deref(&self) -> &Self::Target {
        &self.0
    }
}
impl MigrationTx<'_> {
    pub fn dialect_sql(&self, sqlite: &str, postgres: &str) -> DbResult<u64> {
        let sql = if self.0.conn.postgres() {
            postgres
        } else {
            sqlite
        };
        for (dialect, variant) in [
            (&SQLiteDialect {} as &dyn Dialect, sqlite),
            (&PostgreSqlDialect {} as &dyn Dialect, postgres),
        ] {
            let stmts =
                Parser::parse_sql(dialect, variant).map_err(|e| DbError::Other(e.to_string()))?;
            if stmts.len() != 1 {
                return Err(DbError::Other(
                    "migration variant requires one statement".into(),
                ));
            }
            match &stmts[0] {
                Statement::Drop { .. } | Statement::RenameTable(_) => {
                    tracing::warn!("DROP/RENAME migration requires retired older colours")
                }
                Statement::AlterTable { operations, .. } => {
                    if operations.iter().any(|op| {
                        matches!(
                            op.to_string().split_whitespace().next(),
                            Some("RENAME" | "DROP")
                        )
                    }) {
                        tracing::warn!("DROP/RENAME migration requires retired older colours");
                    }
                }
                Statement::StartTransaction { .. }
                | Statement::Commit { .. }
                | Statement::Rollback { .. } => {
                    return Err(DbError::Other(
                        "migration runner owns the transaction".into(),
                    ));
                }
                _ => {}
            }
        }
        self.0.conn.execute(sql, &[])
    }
}

impl Db {
    pub fn migrate(&self, steps: &[Migration]) -> DbResult<()> {
        Migration::validate(steps)?;
        loop {
            let finished=self.retrying(TransactionKind::Migration, |tx| -> DbResult<bool> {
                if tx.conn.postgres() {
                    tx.conn.query("SELECT 1 FROM pg_advisory_xact_lock(hashtextextended(current_schema(), 325558003))", &[])?;
                }
                tx.execute("CREATE TABLE IF NOT EXISTS emcp_migrations(version INTEGER PRIMARY KEY, name TEXT NOT NULL)", &[])?;
                let recorded=tx.query("SELECT version,name FROM emcp_migrations ORDER BY version",&[])?;
                let check=|row:&Row,step:&Migration|->DbResult<()> {
                    if row.get::<i64>(0)?!=step.version || row.get::<String>(1)?!=step.name {
                        return Err(DbError::Other(format!("migration journal disagrees with registered step {}",step.version)));
                    }
                    Ok(())
                };
                for (row,step) in recorded.iter().zip(steps) { check(row,step)?; }
                let Some(next)=steps.get(recorded.len()) else { return Ok(true); };
                (next.apply)(&mut MigrationTx(DbTx {conn:tx.conn}))?;
                tx.execute("INSERT INTO emcp_migrations(version,name) VALUES (?,?)", &[Value::Integer(next.version),next.name.into()])?;
                Ok(false)
            })?;
            if finished {
                return Ok(());
            }
        }
    }
}
