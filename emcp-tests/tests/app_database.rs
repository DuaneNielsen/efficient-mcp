use emcp::*;
use emcp_testkit::*;
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

fn id() -> AppIdentity {
    AppIdentity { name: "adb", version: "0.0.1", env_prefix: "ADB", config_file: "adb.yaml", data_dir: "./data" }
}

struct Life;
impl AppLifecycle for Life {
    async fn start(&self, ctx: &StartContext) -> AppResult<()> {
        let ctx = ctx.clone();
        tokio::task::spawn_blocking(move ||ctx.open_db("ledger", "ledger.sqlite3")).await.map_err(AppError::internal)??;
        Ok(())
    }
    async fn shutdown(&self, _ctx: &StartContext) {}
}

#[derive(Deserialize, JsonSchema)]
struct NewRun {}
#[derive(Serialize, Deserialize, JsonSchema)]
struct NewRunOut {
    id: String,
}
struct MakeRun;
impl Handler for MakeRun {
    type Input = NewRun;
    type Output = NewRunOut;
    const NAME: &'static str = "make_run";
    const DESCRIPTION: &'static str = "Allocates a run id in the app database (Immediate transaction across two tables).";
    const SESSION: SessionUse = SessionUse::None;
    async fn call(&self, ctx: &RequestContext, _i: NewRun) -> AppResult<NewRunOut> {
        let db = ctx.db("ledger").ok_or_else(|| AppError::unavailable("no ledger"))?;
        tokio::task::spawn_blocking(move || {
            db.transaction(|tx| {
                tx.execute("UPDATE seq SET v = v + 1 WHERE k = 'run'", &[])?;
                let n: i64 = tx.query_one("SELECT v FROM seq WHERE k = 'run'", &[])?.get(0)?;
                let id = format!("run-{n:04}");
                tx.execute("INSERT INTO runs(id, n) VALUES (?, ?)", &[id.clone().into(), n.into()])?;
                Ok(NewRunOut { id })
            }).map_err(AppError::from)
        })
        .await
        .map_err(AppError::internal)?
    }
}

fn initialize(tx: &mut db::MigrationTx<'_>) -> db::DbResult<()> {
    tx.execute("CREATE TABLE runs(id TEXT PRIMARY KEY, n INTEGER NOT NULL)", &[])?;
    tx.execute("CREATE TABLE seq(k TEXT PRIMARY KEY, v INTEGER NOT NULL)", &[])?;
    tx.insert_ignore("seq", &["k","v"], &["run".into(),0.into()], &["k"])?;
    Ok(())
}

fn app() -> App {
    AppBuilder::new(id()).database_migrations("ledger",&[db::Migration::new(1,"runs",initialize)]).tool_with_rest(MakeRun, Method::POST, "/runs").lifecycle(Life).build().unwrap()
}

emcp_testkit::backend_cases!(app_database_survives_restart_and_is_closed_at_shutdown);
async fn app_database_survives_restart_and_is_closed_at_shutdown() {
    let mut s = TestServer::start(app(), TestConfig::default()).await;
    let (st, a) = s.rest().post("/runs", &json!({}), None).await;
    assert_eq!((st, a["id"].as_str()), (200, Some("run-0001")), "{a}");
    let (_, b) = s.rest().post("/runs", &json!({}), None).await;
    assert_eq!(b["id"], json!("run-0002"));
    let keep = s.db();
    let path = keep.root().join("data").join("ledger.sqlite3");
    s.restart().await;
    let (_, c) = s.rest().post("/runs", &json!({}), None).await;
    assert_eq!(c["id"], json!("run-0003"), "the app's own sequence and rows survive a restart: {c}");
    let handle = s.context().db("ledger").unwrap();
    let count=handle.query_one("SELECT count(*) FROM runs",&[]).unwrap().get::<i64>(0).unwrap();
    assert_eq!(count,3);
    s.stop().await;
    assert!(handle.query_one("SELECT count(*) FROM runs",&[]).is_err());
    if keep.postgres_url().is_some() { return; }
    // Closed and checkpointed: the WAL file is empty or gone and a plain connection sees all rows.
    let wal = std::path::PathBuf::from(format!("{}-wal", path.display()));
    assert!(std::fs::metadata(&wal).map(|m| m.len() == 0).unwrap_or(true), "WAL checkpointed at shutdown");
    let c = rusqlite::Connection::open(&path).unwrap();
    let n: i64 = c.query_row("SELECT count(*) FROM runs", [], |r| r.get(0)).unwrap();
    assert_eq!(n, 3);
}

emcp_testkit::backend_cases!(app_database_is_shared_by_two_processes_one_data_dir);
async fn app_database_is_shared_by_two_processes_one_data_dir() { shared_db(TestDb::new("ledger")).await; }


async fn shared_db(db: TestDb) {
    let a = TestServer::start_with_db(app(), std::sync::Arc::new(db), TestConfig::default()).await;
    let b = TestServer::try_start_with_db(app(), a.db(), TestConfig::default()).await.unwrap();
    let (_, x) = a.rest().post("/runs", &json!({}), None).await;
    let (_, y) = b.rest().post("/runs", &json!({}), None).await;
    assert_ne!(x["id"], y["id"], "Immediate transactions serialise allocation across processes: {x} {y}");
}

async fn migrate_at_overlap(fixture: TestDb) {
    let fixture = std::sync::Arc::new(fixture);
    let (a, b) = tokio::join!(
        TestServer::start_with_db(app(), fixture.clone(), TestConfig::default()),
        TestServer::start_with_db(app(), fixture, TestConfig::default()),
    );
    let db = a.context().db("ledger").unwrap();
    let other = b.context().db("ledger").unwrap();
    fn broken(tx: &mut db::MigrationTx<'_>) -> db::DbResult<()> {
        tx.execute("CREATE TABLE marker(n INTEGER)", &[])?;
        Err(db::DbError::Other("step interrupted".into()))
    }
    fn fixed(tx: &mut db::MigrationTx<'_>) -> db::DbResult<()> {
        tx.execute("CREATE TABLE marker(n INTEGER)", &[])?;
        tx.dialect_sql("INSERT INTO marker VALUES (length('abc'))", "INSERT INTO marker VALUES (char_length('abc'))")?;
        Ok(())
    }
    tokio::task::spawn_blocking(move || {
        let first = db::Migration::new(1, "runs", initialize);
        assert!(db.migrate(&[first, db::Migration::new(2, "marker", broken)]).is_err());
        other.migrate(&[first, db::Migration::new(2, "marker", fixed)]).unwrap();
        db.migrate(&[first]).unwrap();
        assert_eq!(db.query_one("SELECT n FROM marker", &[]).unwrap().get::<i64>(0).unwrap(), 3);
        assert_eq!(db.query_one("SELECT count(*) FROM emcp_migrations", &[]).unwrap().get::<i64>(0).unwrap(), 2);
    })
    .await
    .unwrap();
    a.stop().await;
    b.stop().await;
}
emcp_testkit::backend_cases!(migrations_at_overlap);
async fn migrations_at_overlap() {
    migrate_at_overlap(TestDb::new("migrate")).await;
}

emcp_testkit::backend_cases!(portable_values_and_concurrent_ids);
async fn portable_values_and_concurrent_ids() {
    let a = TestServer::start(app(), TestConfig::default()).await;
    let b = TestServer::start_with_db(app(), a.db(), TestConfig::default()).await;
    let databases = [a.context().db("ledger").unwrap(), b.context().db("ledger").unwrap()];
    databases[0].execute("CREATE TABLE vals(k TEXT PRIMARY KEY, flag BOOLEAN, n INTEGER, x REAL, data BLOB)", &[]).unwrap();
    let projected = databases[0].query_one("SELECT ? AS n", &[42.into()]).unwrap();
    assert_eq!(projected.get::<i64>("n").unwrap(), 42);
    let sql = "INSERT INTO vals(k,flag,n,x,data) VALUES ('it''s ?', ?, ?, ?, ?) /* ? */";
    let values = [true.into(), i64::MAX.into(), 1.25.into(), vec![10, 20].into()];
    databases[0].execute(sql, &values).unwrap();
    assert!(matches!(databases[0].execute(sql, &values), Err(db::DbError::UniqueViolation)));
    assert!(
        databases[0].execute("INSERT OR IGNORE INTO vals(k) VALUES ('bad')", &[]).unwrap_err().to_string().contains("INSERT OR IGNORE")
    );
    let row = databases[1].query_one("SELECT flag,n,x,data FROM vals WHERE k = ?", &["it's ?".into()]).unwrap();
    assert!(row.get::<bool>("flag").unwrap());
    assert_eq!(row.get::<i64>("n").unwrap(), i64::MAX);
    assert_eq!(row.get::<f64>("x").unwrap(), 1.25);
    assert_eq!(row.get::<Vec<u8>>("data").unwrap(), vec![10, 20]);
    databases[0].transaction(|tx| {
        tx.add_column_if_missing("vals", "extra", "INTEGER")?;
        tx.add_column_if_missing("vals", "extra", "INTEGER")?;
        let columns = ["k", "extra"];
        let key = ["k"];
        let data = ["a_b".into(), 8.into()];
        assert_eq!(tx.insert_ignore("vals", &columns, &data, &key)?, 1);
        assert_eq!(tx.insert_ignore("vals", &columns, &data, &key)?, 0);
        tx.upsert("vals", &columns, &["a_b".into(), 9.into()], &key, &["extra"])?;
        assert_eq!(tx.query_one("SELECT extra FROM vals WHERE k LIKE ? ESCAPE '!'", &["a!_%".into()])?.get::<i64>(0)?, 9);
        assert!(tx.query_optional("SELECT k FROM vals WHERE k LIKE ?", &["A_b".into()])?.is_none());
        let nullable = tx.query_one("SELECT flag FROM vals WHERE k = ?", &["a_b".into()])?;
        assert_eq!(nullable.get::<Option<bool>>("flag")?, None);
        Ok(())
    }).unwrap();
    databases[0].transaction_with(|tx| emcp_ids::portable::SequenceTable::default().ensure(tx)).unwrap();
    let barrier = std::sync::Arc::new(std::sync::Barrier::new(2));
    let workers = databases.into_iter().map(|db| {
        let barrier = barrier.clone();
        tokio::task::spawn_blocking(move || {
            barrier.wait();
            (0..25)
                .map(|_| db.transaction_with(|tx| emcp_ids::portable::SequenceTable::default().allocate(tx, "run", 0)).unwrap())
                .collect::<Vec<_>>()
        })
    });
    let collected = futures::future::join_all(workers).await;
    let mut ids: Vec<_> = collected.into_iter().flat_map(|r| r.unwrap()).collect();
    ids.sort_unstable();
    assert_eq!(ids, (1..=50).collect::<Vec<_>>());
}

#[tokio::test]
async fn sqlite_legacy_layout_opens_on_both_colours() {
    let fixture = std::sync::Arc::new(TestDb::new("ledger"));
    {
        let conn = rusqlite::Connection::open(fixture.db_path()).unwrap();
        conn.execute_batch(
            "PRAGMA user_version=1;
            CREATE TABLE emcp_meta(key TEXT PRIMARY KEY, value TEXT NOT NULL);
            INSERT INTO emcp_meta VALUES ('commit_seq','17');
            CREATE TABLE emcp_events(seq INTEGER PRIMARY KEY AUTOINCREMENT, ts_ms INTEGER NOT NULL,
                kind TEXT NOT NULL, key TEXT NOT NULL, data TEXT NOT NULL);
            INSERT INTO emcp_events VALUES (1,0,'legacy','topic','{}');",
        )
        .unwrap();
    }
    let (blue, green) = tokio::join!(
        TestServer::start_with_db(app(), fixture.clone(), TestConfig::default()),
        TestServer::start_with_db(app(), fixture.clone(), TestConfig::default()),
    );
    assert_eq!(blue.store().commit_seq(), 17);
    assert_eq!(green.store().commit_seq(), 17);
    blue.stop().await;
    green.stop().await;
    let conn = rusqlite::Connection::open(fixture.db_path()).unwrap();
    let row = conn
        .query_row("SELECT kind,owner FROM emcp_events WHERE seq=1", [], |r| Ok((r.get::<_, String>(0)?, r.get::<_, Option<String>>(1)?)))
        .unwrap();
    assert_eq!(row, ("legacy".to_owned(), None));
    let version: String = conn.query_row("SELECT value FROM emcp_meta WHERE key='layout_version'", [], |r| r.get(0)).unwrap();
    assert_eq!(version, "1");
    conn.execute("UPDATE emcp_meta SET value='999' WHERE key='layout_version'", []).unwrap();
    assert!(TestServer::try_start_with_db(app(), fixture, TestConfig::default()).await.is_err());
    let version: String = conn.query_row("SELECT value FROM emcp_meta WHERE key='layout_version'", [], |r| r.get(0)).unwrap();
    assert_eq!(version, "999");
}
