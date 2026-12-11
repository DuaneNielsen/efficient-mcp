//! Each TestDb gets a private database in the nextest run's PostgreSQL container.
use emcp::db::pg::PgPool;
use std::time::Duration;

pub(crate) struct Postgres {
    admin: PgPool,
    name: String,
    pub url: String,
}
impl Postgres {
    pub fn start() -> Self {
        let file = std::env::var_os("EMCP_TEST_PG_FILE")
            .expect("PostgreSQL tests require the nextest ci setup script");
        let url = std::fs::read_to_string(file).expect("read PostgreSQL fixture URL");
        let admin = PgPool::from_url(&url, "public", 1, Duration::from_secs(10))
            .expect("configure fixture admin");
        let name = format!("emcp_test_{}", uuid::Uuid::new_v4().simple());
        admin
            .checkout()
            .expect("connect to PostgreSQL")
            .batch(format!("CREATE DATABASE {name}"))
            .expect("create private test database");
        let prefix = url
            .strip_suffix("/postgres")
            .expect("admin fixture must use postgres database");
        Self {
            admin,
            name: name.clone(),
            url: format!("{prefix}/{name}"),
        }
    }
}
impl Drop for Postgres {
    fn drop(&mut self) {
        if let Err(err) = self
            .admin
            .checkout()
            .and_then(|mut c| c.batch(format!("DROP DATABASE {} WITH (FORCE)", self.name)))
        {
            eprintln!("PostgreSQL fixture cleanup for {}: {err:?}", self.name);
        }
    }
}
