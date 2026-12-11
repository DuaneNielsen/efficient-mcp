use super::*;
use catalog::{Column, Table, quote};
use checksum::Checksums;
use rusqlite::types::ValueRef;
use std::collections::{BTreeMap, BTreeSet};

fn read(v: ValueRef<'_>) -> Result<Value> {
    Ok(match v {
        ValueRef::Null => Value::Null,
        ValueRef::Integer(n) => Value::Integer(n),
        ValueRef::Real(n) => Value::Real(n),
        ValueRef::Text(t) => Value::Text(std::str::from_utf8(t)?.to_owned()),
        ValueRef::Blob(b) => Value::Blob(b.to_owned()),
    })
}
fn fits(col: &Column, value: Value) -> Option<Value> {
    match (col.ty.as_str(), value) {
        (_, Value::Null) if col.nullable => Some(Value::Null),
        ("boolean", Value::Integer(n @ 0..=1)) => Some(Value::Bool(n == 1)),
        ("boolean", v @ Value::Bool(_)) => Some(v),
        ("bigint", v @ Value::Integer(_)) => Some(v),
        ("integer", Value::Integer(n)) if i32::try_from(n).is_ok() => Some(n.into()),
        ("double precision", Value::Integer(n)) if (n as f64) as i128 == n as i128 => {
            Some(Value::Real(n as f64))
        }
        ("double precision", Value::Real(n)) if n.is_finite() => Some(Value::Real(n)),
        ("text" | "character varying", Value::Text(t)) if !t.contains('\0') => Some(Value::Text(t)),
        ("bytea", v @ Value::Blob(_)) => Some(v),
        _ => None,
    }
}

fn key(table: &Table, values: &[Value], rownum: usize) -> String {
    if table.keys.is_empty() {
        return format!("row {rownum}");
    }
    let parts = table
        .keys
        .iter()
        .map(|&i| {
            let value = match &values[i] {
                Value::Text(s) => s.chars().take(100).collect(),
                Value::Integer(n) => n.to_string(),
                Value::Real(n) => n.to_string(),
                Value::Null => "NULL".into(),
                Value::Bool(b) => b.to_string(),
                Value::Blob(_) => "<binary key>".into(),
            };
            format!("{}={value}", table.columns[i].name)
        })
        .collect::<Vec<_>>();
    parts.join(",")
}
fn insert(pg: &Lease, table: &Table, fields: &str, values: &mut Vec<Value>) -> Result<()> {
    if values.is_empty() {
        return Ok(());
    }
    let width = table.columns.len();
    let groups = (0..values.len() / width)
        .map(|row| {
            let binds = (1..=width)
                .map(|col| format!("${}", row * width + col))
                .collect::<Vec<_>>()
                .join(",");
            format!("({binds})")
        })
        .collect::<Vec<_>>()
        .join(",");
    let sql = format!(
        "INSERT INTO {} ({fields}) OVERRIDING SYSTEM VALUE VALUES {groups}",
        quote(&table.name)
    );
    pg.execute(&sql, values)?;
    values.clear();
    Ok(())
}

pub(super) struct Transfer<'a> {
    pub pg: &'a mut Lease,
    pub db: &'a Connection,
    pub input: &'a Input,
    pub opts: &'a Options,
    pub source_tables: &'a BTreeSet<String>,
    pub spill: &'a Path,
    pub app: &'a App,
}
impl Transfer<'_> {
    fn source_query(&self, t: &Table) -> Result<Option<String>> {
        let fields = t.columns.iter().map(|c| quote(&c.name)).collect::<Vec<_>>();
        if self.input.framework && t.name == "emcp_task_spills" {
            if !self.source_tables.contains("emcp_tasks") {
                return Ok(None);
            }
            return Ok(Some(
                "SELECT ticket,spill_path FROM emcp_tasks WHERE spill_path IS NOT NULL".into(),
            ));
        }
        if !self.source_tables.contains(&t.name) {
            if self.input.framework {
                return Ok(None);
            }
            return Err(format!("table {} is missing in the source", t.name).into());
        }
        let sqlite_cols = self
            .db
            .prepare("SELECT name FROM pragma_table_info(?)")?
            .query_map([&t.name], |r| r.get::<_, String>(0))?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        if sqlite_cols
            .iter()
            .any(|n| !t.columns.iter().any(|c| &c.name == n))
        {
            return Err(format!("source column missing from target table {}", t.name).into());
        }
        let mut source = Vec::new();
        for (c, f) in t.columns.iter().zip(fields) {
            if sqlite_cols.contains(&c.name) {
                source.push(f)
            } else if self.input.framework && c.nullable {
                source.push("NULL".into())
            } else {
                return Err(format!("source column missing: {}.{}", t.name, c.name).into());
            }
        }
        let mut sql = format!("SELECT {} FROM {}", source.join(","), quote(&t.name));
        // PostgreSQL's event appender locks this permanent row. Older SQLite stores do not have it.
        if self.input.framework && t.name == "emcp_meta" {
            sql.push_str(" UNION ALL SELECT 'event_lock','0' WHERE NOT EXISTS (SELECT 1 FROM emcp_meta WHERE key='event_lock') UNION ALL SELECT 'commit_seq','0' WHERE NOT EXISTS (SELECT 1 FROM emcp_meta WHERE key='commit_seq')");
        }
        Ok(Some(sql))
    }
    fn spill_bytes(&self, ticket: &str) -> Result<Value> {
        if ticket.is_empty()
            || !ticket
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_'))
        {
            return Err("invalid task spill ticket".into());
        }
        let path = self.spill.join(format!("{ticket}.json"));
        if !path.symlink_metadata()?.file_type().is_file() {
            return Err("spill must be a regular file".into());
        }
        Ok(Value::Blob(std::fs::read(path)?))
    }
    pub fn table(&mut self, t: &Table) -> Result<TableReport> {
        let hashes = Checksums::new(t.keys.clone())?;
        let fields = t
            .columns
            .iter()
            .map(|c| quote(&c.name))
            .collect::<Vec<_>>()
            .join(",");
        let size = self.opts.batch.min(65535 / t.columns.len());
        let mut batch = Vec::new();
        let mut batch_bytes = 0usize;
        let mut rownum = 0;
        let transform = self
            .app
            .copy_transforms
            .get(&(self.input.name.clone(), t.name.clone()));
        if let Some(sql) = self.source_query(t)? {
            let mut stmt = self.db.prepare(&sql)?;
            let mut rows = stmt.query([])?;
            while let Some(row) = rows.next()? {
                rownum += 1;
                let mut values = (0..t.columns.len())
                    .map(|i| {
                        read(row.get_ref(i)?).map_err(|_| {
                            format!(
                                "{}.{} row {rownum}: invalid SQLite value",
                                t.name, t.columns[i].name
                            )
                            .into()
                        })
                    })
                    .collect::<Result<Vec<_>>>()?;
                if self.input.framework && t.name == "emcp_task_spills" {
                    let Value::Text(ticket) = &values[0] else {
                        return Err("invalid spill ticket".into());
                    };
                    values[1] = self.spill_bytes(ticket)?;
                }
                if let Some(transform) = transform {
                    let mut named: BTreeMap<_, _> = t
                        .columns
                        .iter()
                        .map(|c| c.name.clone())
                        .zip(values)
                        .collect();
                    transform(&mut named).map_err(|_| {
                        format!("{} row {rownum}: application transform failed", t.name)
                    })?;
                    values = t
                        .columns
                        .iter()
                        .map(|c| {
                            named.remove(&c.name).ok_or_else(|| {
                                format!("transform removed {}.{}", t.name, c.name).into()
                            })
                        })
                        .collect::<Result<_>>()?;
                    if !named.is_empty() {
                        return Err(format!("transform added unknown columns to {}", t.name).into());
                    }
                }
                let location = key(t, &values, rownum);
                let typed = t
                    .columns
                    .iter()
                    .zip(values)
                    .map(|(c, v)| {
                        fits(c, v).ok_or_else(|| {
                            format!(
                                "{}.{} at {location}: value does not fit target {}",
                                t.name, c.name, c.ty
                            )
                            .into()
                        })
                    })
                    .collect::<Result<Vec<_>>>()?;
                hashes.row(0, &typed)?;
                if !self.opts.verify {
                    batch_bytes += typed
                        .iter()
                        .map(|v| match v {
                            Value::Blob(b) => b.len(),
                            Value::Text(s) => s.len(),
                            _ => 8,
                        })
                        .sum::<usize>();
                    batch.extend(typed);
                    if batch.len() / t.columns.len() >= size || batch_bytes >= 4 * 1024 * 1024 {
                        insert(self.pg, t, &fields, &mut batch)?;
                        batch_bytes = 0;
                    }
                }
            }
        }
        insert(self.pg, t, &fields, &mut batch)?;
        let cursor = quote(&t.name);
        self.pg
            .batch(format!(
                "DECLARE {cursor} NO SCROLL CURSOR FOR SELECT {fields} FROM {}",
                quote(&t.name)
            ))
            .map_err(DbError::from)?;
        let mut peak_fetch_rows = 0;
        loop {
            let rows = self
                .pg
                .query(&format!("FETCH FORWARD {size} FROM {cursor}"), &[])?;
            peak_fetch_rows = peak_fetch_rows.max(rows.len());
            for row in &rows {
                let values = (0..t.columns.len())
                    .map(|i| row.value(i).cloned())
                    .collect::<emcp_db::DbResult<Vec<_>>>()?;
                hashes.row(1, &values)?;
            }
            if rows.len() < size {
                break;
            }
        }
        self.pg
            .batch(format!("CLOSE {cursor}"))
            .map_err(DbError::from)?;
        let (source_rows, source_checksum) = hashes.finish(0)?;
        let (target_rows, target_checksum) = hashes.finish(1)?;
        Ok(TableReport {
            database: self.input.name.clone(),
            table: t.name.clone(),
            matched: source_rows == target_rows && source_checksum == target_checksum,
            peak_fetch_rows,
            source_rows,
            target_rows,
            source_checksum,
            target_checksum,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn converts_portable_types_without_rounding_or_coercing_text() {
        let convert = |ty: &str, value, nullable| {
            fits(
                &Column {
                    name: "v".into(),
                    ty: ty.into(),
                    nullable,
                    sequence: None,
                },
                value,
            )
        };
        for (input, expected) in [(0, false), (1, true)] {
            assert!(
                matches!(convert("boolean", Value::Integer(input), false), Some(Value::Bool(v)) if v == expected)
            );
        }
        assert!(convert("boolean", Value::Integer(2), false).is_none());
        assert!(convert("integer", Value::Text("1".into()), false).is_none());
        assert!(convert("bigint", Value::Null, true).is_some());
        assert!(convert("bigint", Value::Null, false).is_none());
        assert!(
            matches!(convert("bytea",Value::Blob(vec![0,255]),false),Some(Value::Blob(b)) if b==[0,255])
        );
        assert!(
            matches!(convert("double precision",Value::Real(-0.0),false), Some(Value::Real(f)) if f.to_bits()==(-0.0f64).to_bits())
        );
        assert!(convert("double precision", Value::Integer((1i64 << 54) + 1), false).is_none());
    }
}
