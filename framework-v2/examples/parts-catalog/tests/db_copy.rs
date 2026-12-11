use emcp::db::{Executor, pg::PgPool};
use emcp_testkit::{TestConfig, TestDb, TestServer};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::{path::Path, process::Command, sync::Arc, time::Duration};

async fn source() -> (Arc<TestDb>, Arc<TestDb>, u64, u64) {
    let (source, target) = TestDb::copy_pair("parts-catalog");
    let source = Arc::new(source);
    let config = TestConfig::default().yaml(&format!(
        "storage: {{path: '{}' }}",
        source.root().join("data/parts-catalog.sqlite3").display()
    ));
    let server =
        TestServer::start_with_db(parts_catalog::build_app(), source.clone(), config).await;
    let out = server
        .rest()
        .post(
            "/parts",
            &json!({"part":{"id":"test-part","name":"test","category":"c","unit_cost":1.0}}),
            None,
        )
        .await;
    assert_eq!(out.0, 200);
    let event = server
        .context()
        .events()
        .publish("copied-event", "public", json!(17))
        .await
        .unwrap();
    server.stop().await;
    let db = rusqlite::Connection::open_with_flags(
        source.root().join("data/parts-catalog.sqlite3"),
        rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY,
    )
    .unwrap();
    let seq: String = db
        .query_row(
            "SELECT value FROM emcp_meta WHERE key='commit_seq'",
            [],
            |r| r.get(0),
        )
        .unwrap();
    let seq = seq.parse().unwrap();
    (source, Arc::new(target), seq, event)
}
fn copy(path: &Path, url: &str, args: &[&str], success: bool) -> Value {
    let output = Command::new(env!("CARGO_BIN_EXE_parts-catalog"))
        .args(["db", "copy", "--from"])
        .arg(path)
        .args(["--to", url, "--batch", "31", "--json"])
        .args(args)
        .output()
        .unwrap();
    let text = String::from_utf8(output.stdout).unwrap();
    let err = String::from_utf8(output.stderr).unwrap();
    let parsed = url::Url::parse(url).unwrap();
    assert!(
        !text.contains(parsed.password().unwrap()) && !err.contains(parsed.password().unwrap()),
        "database password appeared in command output"
    );
    assert_eq!(output.status.success(), success, "{text} {err}");
    serde_json::from_str(&text).unwrap()
}
fn fingerprint(path: &Path) -> String {
    let mut file = std::fs::File::open(path).unwrap();
    let mut sha = Sha256::new();
    std::io::copy(&mut file, &mut sha).unwrap();
    hex::encode(sha.finalize())
}

#[tokio::test]
async fn postgres_copy_verifies_catalog_and_framework_then_replays_events() {
    let (source, target, seq, event) = source().await;
    let dir = source.root().join("data");
    let store = dir.join("parts-catalog.sqlite3");
    let catalog = dir.join("catalog.sqlite3");
    let url = target.postgres_url().unwrap();
    std::fs::create_dir_all(dir.join("spill")).unwrap();
    std::fs::write(dir.join("spill/copy-ticket.json"), br#"{"value":17}"#).unwrap();
    let seed = rusqlite::Connection::open(&store).unwrap();
    seed.execute_batch("INSERT INTO emcp_api_tokens(id,issuer,subject,label,secret_hash,scopes,created_at) VALUES ('test','issuer','user','runner','test-hash','[]',1);
        INSERT INTO emcp_tasks(ticket,state,created_ms,updated_ms,owner,spill_path) VALUES ('copy-ticket','completed',1,1,'runner','copy-ticket.json');
        INSERT INTO emcp_links VALUES ('related','parts','test-part','parts','test-part');
        INSERT INTO emcp_webhooks(id,url,topics,events,created_at) VALUES ('hook','http://127.0.0.1:1','[]','[]','2026-01-01');
        WITH RECURSIVE n(i) AS (VALUES(1) UNION ALL SELECT i+1 FROM n WHERE i<3200)
        INSERT INTO emcp_sessions(session,key,value) SELECT 'bulk',CAST(i AS TEXT),printf('%016384d',i) FROM n;").unwrap();
    drop(seed);
    let hashes = (fingerprint(&store), fingerprint(&catalog));
    assert!(store.metadata().unwrap().len() > 50_000_000);
    let dry = copy(&dir, url, &["--dry-run"], true);
    assert_eq!(dry["mode"], "dry-run");
    let report = copy(&dir, url, &[], true);
    for table in [
        "emcp_events",
        "emcp_tasks",
        "emcp_task_spills",
        "emcp_links",
        "emcp_webhooks",
        "emcp_docs",
        "emcp_api_tokens",
    ] {
        let item = report["tables"]
            .as_array()
            .unwrap()
            .iter()
            .find(|r| r["table"] == table)
            .unwrap();
        assert!(
            item["source_rows"].as_u64().unwrap() > 0 && item["matched"] == true,
            "{table}"
        );
    }
    let sessions = report["tables"]
        .as_array()
        .unwrap()
        .iter()
        .find(|t| t["table"] == "emcp_sessions")
        .unwrap();
    assert_eq!(sessions["source_rows"], 3200);
    assert_eq!(sessions["matched"], true);
    assert_eq!(sessions["peak_fetch_rows"], 31);
    let verified = copy(&dir, url, &["--verify-only"], true);
    assert_eq!(verified["tables"], report["tables"]);
    assert_eq!(hashes, (fingerprint(&store), fingerprint(&catalog)));
    assert!(
        copy(&dir, url, &[], false)["error"]
            .as_str()
            .unwrap()
            .contains("non-empty")
    );
    let green = TestServer::start_with_db(
        parts_catalog::build_app(),
        target.clone(),
        TestConfig::default(),
    )
    .await;
    assert_eq!(green.store().commit_seq(), seq);
    assert_eq!(
        green
            .context()
            .db("catalog")
            .unwrap()
            .query_one("SELECT starts FROM catalog_startups", &[])
            .unwrap()
            .get::<i64>(0)
            .unwrap(),
        2
    );
    let mut replay = reqwest::Client::new()
        .get(format!("{}/_emcp/events", green.base_url))
        .header("last-event-id", (event - 1).to_string())
        .send()
        .await
        .unwrap();
    let received = tokio::time::timeout(Duration::from_secs(5), async {
        let mut body = String::new();
        while !body.contains("copied-event") {
            body.push_str(&String::from_utf8_lossy(
                &replay.chunk().await.unwrap().unwrap(),
            ));
        }
        body
    })
    .await
    .unwrap();
    assert!(received.contains(&format!("id: {event}")));
    drop(replay);
    let next = green
        .context()
        .events()
        .publish("after", "public", json!(18))
        .await
        .unwrap();
    assert!(next > event);
    let committed = green
        .store()
        .transaction(&green.context(), |tx| {
            tx.put(
                "audit",
                "after-cutover",
                "audit",
                json!({"part_id":"second","rev":1,"commit_seq":0}),
                None,
            )
        })
        .await
        .unwrap();
    assert_eq!(committed.commit_seq, seq + 1);
    green.stop().await;
    target.with_store_sql(|db| {
        db.execute(
            "UPDATE emcp_api_tokens SET label='changed' WHERE id='test'",
            &[],
        )
        .unwrap();
    });
    let mismatch = copy(&dir, url, &["--verify-only"], false);
    assert!(
        mismatch["error"]
            .as_str()
            .unwrap()
            .contains("emcp_api_tokens")
    );
    target.with_store_sql(|db| {
        db.execute("DELETE FROM emcp_api_tokens", &[]).unwrap();
    });
    let mismatch = copy(&dir, url, &["--verify-only"], false);
    let fail = mismatch["tables"].as_array().unwrap().last().unwrap();
    assert_eq!(
        (fail["source_rows"].as_u64(), fail["target_rows"].as_u64()),
        (Some(1), Some(0))
    );
}

#[tokio::test]
async fn postgres_copy_rejects_loose_types_and_recovers_on_fresh_target() {
    let (source, target, _, _) = source().await;
    let file = source.root().join("data/catalog.sqlite3");
    let url = target.postgres_url().unwrap();
    let db = rusqlite::Connection::open(&file).unwrap();
    db.execute(
        "UPDATE catalog_startups SET starts='junk'",
        &[] as &[&dyn rusqlite::ToSql],
    )
    .unwrap();
    let report = copy(
        &file,
        url,
        &["--databases", "catalog", "--framework-store", "skip"],
        false,
    );
    let err = report["error"].as_str().unwrap();
    assert!(
        err.contains("catalog_startups.starts") && err.contains("id=catalog"),
        "{err}"
    );
    db.execute("UPDATE catalog_startups SET starts=11", [])
        .unwrap();
    let pg = PgPool::from_url(url, "public", 1, Duration::from_secs(10)).unwrap();
    pg.checkout()
        .unwrap()
        .batch(format!(
            "DROP SCHEMA {} CASCADE",
            emcp::Db::postgres_schema("catalog")
        ))
        .unwrap();
    let report = copy(
        &file,
        url,
        &["--databases", "catalog", "--framework-store", "skip"],
        true,
    );
    assert!(
        report["tables"]
            .as_array()
            .unwrap()
            .iter()
            .all(|x| x["database"] == "catalog")
    );
    assert_eq!(
        pg.checkout()
            .unwrap()
            .query("SELECT to_regnamespace('emcp_store') IS NULL", &[])
            .unwrap()[0]
            .get::<bool>(0)
            .unwrap(),
        true
    );
    let green = TestServer::start_with_db(
        parts_catalog::build_app(),
        target.clone(),
        TestConfig::default(),
    )
    .await;
    let mut replay = reqwest::Client::new()
        .get(format!("{}/_emcp/events", green.base_url))
        .header("last-event-id", "100")
        .send()
        .await
        .unwrap();
    assert_eq!(replay.status(), 200);
    green
        .context()
        .events()
        .publish("fresh-store-event", "", json!(1))
        .await
        .unwrap();
    let received = tokio::time::timeout(Duration::from_secs(5), async {
        let mut body = String::new();
        while !body.contains("event: fresh-store-event") {
            body.push_str(&String::from_utf8_lossy(
                &replay.chunk().await.unwrap().unwrap(),
            ));
        }
        body
    })
    .await
    .unwrap();
    assert!(received.contains("event: emcp.gap"));
    drop(replay);
    green.stop().await;
    let bad =
        "postgresql://probe:MASK_THIS_SENTINEL_PASSWORD@127.0.0.1:1/postgres?connect_timeout=1";
    copy(&file, bad, &["--framework-store", "skip"], false);
}
