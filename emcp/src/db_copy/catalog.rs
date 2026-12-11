use super::*;
use std::collections::BTreeSet;

pub(super) struct Column {
    pub name: String,
    pub ty: String,
    pub nullable: bool,
    pub sequence: Option<String>,
}
pub(super) struct Table {
    pub name: String,
    pub columns: Vec<Column>,
    pub keys: Vec<usize>,
}

pub(super) fn quote(name: &str) -> String {
    format!("\"{}\"", name.replace('"', "\"\""))
}
pub(super) fn source_tables(db: &Connection) -> Result<BTreeSet<String>> {
    Ok(db
        .prepare("SELECT name FROM sqlite_schema WHERE type='table' AND name NOT GLOB 'sqlite_*'")?
        .query_map([], |r| r.get(0))?
        .collect::<rusqlite::Result<_>>()?)
}
pub(super) fn tables(pg: &Lease, schema: &str) -> Result<Vec<Table>> {
    let mut result = Vec::new();
    let table_names = pg.query(
        "SELECT table_name::text FROM information_schema.tables
         WHERE table_schema=$1 AND table_type='BASE TABLE' AND table_name<>'emcp_database'
         ORDER BY table_name COLLATE \"C\"",
        &[schema.into()],
    )?;
    for row in table_names {
        let name = row.get::<String>(0)?;
        let rows=pg.query("SELECT column_name::text,data_type::text,is_nullable='YES',
            pg_get_serial_sequence(format('%I.%I',table_schema,table_name),column_name)
            FROM information_schema.columns WHERE table_schema=$1 AND table_name=$2 ORDER BY ordinal_position",
            &[schema.into(),name.clone().into()])?;
        let columns = rows
            .into_iter()
            .map(|r| {
                Ok(Column {
                    name: r.get(0)?,
                    ty: r.get(1)?,
                    nullable: r.get(2)?,
                    sequence: r.get(3)?,
                })
            })
            .collect::<Result<Vec<_>>>()?;
        let mut keys = Vec::new();
        for r in pg.query("SELECT a.attname::text FROM pg_index i JOIN pg_class c ON c.oid=i.indrelid
            JOIN pg_namespace n ON n.oid=c.relnamespace CROSS JOIN LATERAL unnest(i.indkey) WITH ORDINALITY k(num,ord)
            JOIN pg_attribute a ON a.attrelid=c.oid AND a.attnum=k.num
            WHERE i.indisprimary AND n.nspname=$1 AND c.relname=$2 AND k.ord<=i.indnkeyatts ORDER BY k.ord",&[schema.into(),name.clone().into()])?{
            let col=r.get::<String>(0)?;
            keys.push(columns.iter().position(|c|c.name==col).ok_or("unknown primary key column")?);
        }
        result.push(Table {
            name,
            columns,
            keys,
        });
    }
    Ok(result)
}

/// Make even cyclic references checkable after the final batch. The caller restores
/// the original declarations in the same transaction before publishing these rows.
pub(super) fn defer_foreign_keys(pg: &mut Lease, schema: &str) -> Result<Vec<String>> {
    let mut restore = Vec::new();
    for row in pg.query(
        "SELECT c.relname::text, f.conname::text, pn.nspname::text, f.condeferrable
         FROM pg_constraint f JOIN pg_class c ON c.oid=f.conrelid
         JOIN pg_namespace n ON c.relnamespace=n.oid
         JOIN pg_class p ON p.oid=f.confrelid JOIN pg_namespace pn ON p.relnamespace=pn.oid
         WHERE f.contype='f' AND n.nspname=$1",
        &[schema.into()],
    )? {
        let table = quote(&row.get::<String>(0)?);
        if row.get::<String>(2)? != schema {
            return Err(format!("external foreign key in {table}").into());
        }
        if !row.get::<bool>(3)? {
            let constraint = quote(&row.get::<String>(1)?);
            let alteration = format!("ALTER TABLE {table} ALTER CONSTRAINT {constraint}");
            pg.batch(format!("{alteration} DEFERRABLE"))
                .map_err(DbError::from)?;
            restore.push(format!("{alteration} NOT DEFERRABLE"));
        }
    }
    pg.batch("SET CONSTRAINTS ALL DEFERRED".into())
        .map_err(DbError::from)?;
    Ok(restore)
}
