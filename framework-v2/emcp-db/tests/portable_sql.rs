use emcp_db::{Db, DbError, Value, lint};
use std::time::Duration;

#[test]
fn lint_reports_dialect_and_preserves_quoted_parameters() {
    for (sql, construct) in [
        ("INSERT OR IGNORE INTO t VALUES (?)", "INSERT OR IGNORE"),
        ("SELECT json_extract(body, '$.v') FROM t", "JSON_EXTRACT"),
        ("SELECT ?1", "?1"),
        ("SELECT data ->> 'name' FROM t", "->>"),
        ("SELECT 1::text", "::"),
    ] {
        assert!(
            lint(sql).unwrap_err().to_string().contains(construct),
            "{sql}"
        );
    }
    let db = Db::open_sqlite(std::path::Path::new(":memory:"), Duration::from_secs(1)).unwrap();
    let row = db
        .query_one("SELECT 'it''s ?' AS phrase, ? AS n /* ? */", &[42.into()])
        .unwrap();
    assert_eq!(row.get::<String>("phrase").unwrap(), "it's ?");
    assert_eq!(row.get::<i64>("n").unwrap(), 42);
    db.execute(
        "CREATE TABLE samples(k TEXT PRIMARY KEY, payload BLOB)",
        &[],
    )
    .unwrap();
    db.transaction(|tx| {
        tx.upsert(
            "samples",
            &["k", "payload"],
            &["a".into(), Value::Blob(vec![42])],
            &["k"],
            &["payload"],
        )?;
        tx.add_column_if_missing("samples", "enabled", "BOOLEAN")?;
        tx.add_column_if_missing("samples", "enabled", "BOOLEAN")?;
        Ok(())
    })
    .unwrap();
    assert!(matches!(
        db.execute("INSERT INTO samples(k) VALUES (?)", &["a".into()]),
        Err(DbError::UniqueViolation)
    ));
    assert_eq!(
        db.query_one("SELECT payload FROM samples WHERE k LIKE 'a'", &[])
            .unwrap()
            .get::<Vec<u8>>(0)
            .unwrap(),
        vec![42]
    );
    assert!(
        db.query_optional("SELECT payload FROM samples WHERE k LIKE 'A'", &[])
            .unwrap()
            .is_none()
    );
}

#[test]
fn query_page_counts_the_filtered_rows_and_handles_empty_windows() {
    const SELECT: &str = "SELECT id FROM messages WHERE channel = ? -- bound filter";
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("pages.sqlite");
    let open = || Db::open_sqlite(&path, Duration::from_secs(1)).unwrap();
    let db = open();
    db.execute(
        "CREATE TABLE messages(id INTEGER PRIMARY KEY, channel TEXT)",
        &[],
    )
    .unwrap();
    for (id, channel) in [(1, "news"), (2, "sport"), (3, "news"), (4, "news")] {
        db.execute(
            "INSERT INTO messages VALUES (?, ?)",
            &[id.into(), channel.into()],
        )
        .unwrap();
    }
    let filters = ["news".into()];
    let (rows, total) = db.query_page(SELECT, "id DESC", &filters, 1, 1).unwrap();
    assert_eq!(total, 3);
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].get::<i64>(0).unwrap(), 3);

    for (limit, offset) in [(0, 0), (4, 3), (u64::MAX, u64::MAX)] {
        let (rows, total) = db
            .query_page(SELECT, "id", &filters, limit, offset)
            .unwrap();
        assert!(rows.is_empty());
        assert_eq!(total, 3);
    }
    let (rows, total) = db
        .query_page(SELECT, "id", &["weather".into()], 50, 0)
        .unwrap();
    assert!(rows.is_empty());
    assert_eq!(total, 0);

    // A reader sees the committed rows while a concurrent writer can page its own insert.
    let reader = open();
    db.transaction(|tx| {
        tx.execute("INSERT INTO messages VALUES (5, 'news')", &[])?;
        let (rows, total) = reader.query_page(SELECT, "id DESC", &filters, u64::MAX, 0)?;
        assert_eq!((rows.len(), total, rows[0].get::<i64>(0)?), (3, 3, 4));
        let (rows, total) = tx.query_page(SELECT, "id DESC", &filters, u64::MAX, 0)?;
        assert_eq!((rows.len(), total, rows[0].get::<i64>(0)?), (4, 4, 5));
        Ok(())
    })
    .unwrap();
}
