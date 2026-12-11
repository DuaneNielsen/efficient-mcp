//! Sort verification records on disk so memory is independent of table size.
//! SQLite's binary text order gives both sides the same composite-key ordering.
use super::*;
use rusqlite::params_from_iter;
use sha2::{Digest, Sha256};

pub(super) struct Checksums {
    db: Connection,
    insert: String,
    order: String,
    keys: Vec<usize>,
}
impl Checksums {
    pub fn new(keys: Vec<usize>) -> Result<Self> {
        let db = Connection::open("")?;
        let columns = (0..keys.len())
            .map(|i| format!("k{i},"))
            .collect::<String>();
        db.execute_batch(&format!(
            "PRAGMA temp_store=FILE; PRAGMA cache_size=-1024;
            CREATE TABLE fingerprints(side INTEGER,{columns}digest BLOB); BEGIN"
        ))?;
        let insert = format!(
            "INSERT INTO fingerprints VALUES ({})",
            vec!["?"; keys.len() + 2].join(",")
        );
        Ok(Self {
            db,
            insert,
            order: format!("{columns}digest"),
            keys,
        })
    }
    pub fn row(&self, side: i64, values: &[Value]) -> Result<()> {
        let mut hash = Sha256::new();
        for v in values {
            match v {
                Value::Null => hash.update([0]),
                Value::Integer(x) => {
                    hash.update([1]);
                    hash.update(x.to_be_bytes());
                }
                Value::Bool(x) => {
                    hash.update([2, *x as u8]);
                }
                Value::Real(x) => {
                    hash.update([3]);
                    hash.update(x.to_bits().to_be_bytes());
                }
                Value::Text(s) => {
                    hash.update([4]);
                    hash.update((s.len() as u64).to_be_bytes());
                    hash.update(s.as_bytes());
                }
                Value::Blob(b) => {
                    hash.update([5]);
                    hash.update((b.len() as u64).to_be_bytes());
                    hash.update(b);
                }
            }
        }
        let side = Value::Integer(side);
        let digest = Value::Blob(hash.finalize().to_vec());
        let args = std::iter::once(&side)
            .chain(self.keys.iter().map(|&i| &values[i]))
            .chain(std::iter::once(&digest));
        self.db
            .prepare_cached(&self.insert)?
            .execute(params_from_iter(args))?;
        Ok(())
    }
    pub fn finish(&self, side: i64) -> Result<(usize, String)> {
        let mut stmt = self.db.prepare(&format!(
            "SELECT digest FROM fingerprints WHERE side=? ORDER BY {}",
            self.order
        ))?;
        let mut rows = stmt.query([side])?;
        let mut hash = Sha256::new();
        let mut count = 0;
        while let Some(row) = rows.next()? {
            hash.update(row.get_ref(0)?.as_blob()?);
            count += 1;
        }
        Ok((count, hex::encode(hash.finalize())))
    }
}
