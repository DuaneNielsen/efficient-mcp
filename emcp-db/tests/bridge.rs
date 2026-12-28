use emcp_db::pg::{Error, PgPool};
use std::{
    panic::AssertUnwindSafe,
    process::Command,
    time::{Duration, Instant},
};

struct Container(String);
impl Drop for Container {
    fn drop(&mut self) {
        let _ = Command::new("podman").args(["rm", "-f", &self.0]).output();
    }
}

fn postgres_config() -> (tokio_postgres::Config, Option<Container>) {
    // The isolated CI runner supplies PostgreSQL without exposing a Podman socket.
    if let Some(file) = std::env::var_os("EMCP_TEST_PG_FILE") {
        let url = std::fs::read_to_string(file).expect("read job-local PostgreSQL URL");
        return (url.parse().expect("parse job-local PostgreSQL URL"), None);
    }

    let output = Command::new("podman")
        .args([
            "run",
            "-d",
            "--rm",
            "-p",
            "127.0.0.1::5432",
            "-e",
            "POSTGRES_PASSWORD=bridge-fixture",
            "docker.io/library/postgres:17",
        ])
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let container = Container(String::from_utf8(output.stdout).unwrap().trim().to_owned());
    let output = Command::new("podman")
        .args(["port", &container.0, "5432/tcp"])
        .output()
        .unwrap();
    assert!(output.status.success());
    let address = String::from_utf8(output.stdout).unwrap();
    let port = address
        .trim()
        .strip_prefix("127.0.0.1:")
        .unwrap()
        .parse()
        .unwrap();
    let mut config = tokio_postgres::Config::new();
    config
        .host("127.0.0.1")
        .port(port)
        .user("postgres")
        .password("bridge-fixture");
    (config, Some(container))
}

#[tokio::test]
async fn bounded_checkout_unwind_and_shutdown() {
    let (config, _container) = postgres_config();
    let pool = PgPool::open(config, 1, Duration::from_millis(400)).unwrap();
    let worker_pool = pool.clone();
    tokio::task::spawn_blocking(move || {
        let deadline = Instant::now() + Duration::from_secs(30);
        let mut conn = loop {
            match worker_pool.checkout() {
                Ok(conn) => break conn,
                Err(_) if Instant::now() < deadline => std::thread::sleep(Duration::from_millis(100)),
                Err(err) => panic!("PostgreSQL readiness: {err:?}"),
            }
        };
        assert!(matches!(worker_pool.checkout(), Err(Error::Checkout)));
        conn.batch("CREATE TABLE marker (id bigint)".into()).unwrap();
        let panic = std::panic::catch_unwind(AssertUnwindSafe(move || {
            conn.begin(true).unwrap();
            conn.batch("INSERT INTO marker VALUES (1)".into()).unwrap();
            panic!("deliberate unwind");
        })).unwrap_err();
        assert_eq!(panic.downcast_ref::<&str>(), Some(&"deliberate unwind"));
        let mut next = worker_pool.checkout().unwrap();
        next.batch("DO $$ BEGIN IF EXISTS (SELECT FROM marker) THEN RAISE EXCEPTION 'leaked insert'; END IF; END $$".into()).unwrap();
        next.batch("DROP TABLE marker".into()).unwrap();
    }).await.unwrap();
    pool.close();
    assert!(pool.checkout().is_err());
    drop(pool);
}
