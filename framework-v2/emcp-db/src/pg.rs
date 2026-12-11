//! Blocking access to PostgreSQL on a dedicated Tokio I/O thread.
use deadpool_postgres::{Manager, Object, Pool};
use std::{
    future::Future,
    sync::{Arc, Mutex, OnceLock, Weak, mpsc},
    thread,
    time::Duration,
};
use tokio::{
    runtime::{Builder, Handle},
    sync::oneshot,
};
use tokio_postgres::Config;

#[derive(Debug)]
pub enum Error {
    Closed,
    Checkout,
    Config,
    Driver(tokio_postgres::Error),
}

struct Io {
    handle: Handle,
    stop: Option<oneshot::Sender<()>>,
    thread: Option<thread::JoinHandle<()>>,
}

impl Io {
    fn shared() -> Result<Arc<Self>, Error> {
        static INSTANCE: OnceLock<Mutex<Weak<Io>>> = OnceLock::new();
        let mut weak = INSTANCE.get_or_init(Mutex::default).lock().unwrap();
        if let Some(io) = weak.upgrade() {
            return Ok(io);
        }
        let io = Arc::new(Self::new()?);
        *weak = Arc::downgrade(&io);
        Ok(io)
    }

    fn new() -> Result<Self, Error> {
        let runtime = Builder::new_current_thread()
            .enable_all()
            .build()
            .map_err(|_| Error::Config)?;
        let handle = runtime.handle().clone();
        let (stop, stopped) = oneshot::channel();
        let thread = thread::Builder::new()
            .name("emcp-postgres".into())
            .spawn(move || {
                let _ = runtime.block_on(stopped);
            })
            .map_err(|_| Error::Config)?;
        Ok(Self {
            handle,
            stop: Some(stop),
            thread: Some(thread),
        })
    }

    fn run<T: Send + 'static>(
        &self,
        operation: impl Future<Output = T> + Send + 'static,
    ) -> Result<T, Error> {
        let (reply, result) = mpsc::sync_channel(1);
        self.handle.spawn(async move {
            let _ = reply.send(operation.await);
        });
        result.recv().map_err(|_| Error::Closed)
    }
}

impl Drop for Io {
    fn drop(&mut self) {
        self.stop.take();
        if let Some(thread) = self.thread.take() {
            let _ = thread.join();
        }
    }
}

#[derive(Clone)]
pub struct PgPool {
    pool: Pool,
    io: Arc<Io>,
    timeout: Duration,
}

impl PgPool {
    pub fn open(config: Config, capacity: usize, timeout: Duration) -> Result<Self, Error> {
        if capacity == 0 {
            return Err(Error::Config);
        }
        let tls = native_tls::TlsConnector::new().map_err(|_| Error::Config)?;
        let manager = Manager::new(config, postgres_native_tls::MakeTlsConnector::new(tls));
        let pool = Pool::builder(manager)
            .max_size(capacity)
            .build()
            .map_err(|_| Error::Config)?;
        Ok(Self {
            pool,
            io: Io::shared()?,
            timeout,
        })
    }

    pub fn checkout(&self) -> Result<Lease, Error> {
        let pool = self.pool.clone();
        let timeout = self.timeout;
        let client = self.io.run(async move {
            tokio::time::timeout(timeout, pool.get())
                .await
                .map_err(|_| Error::Checkout)?
                .map_err(|_| Error::Checkout)
        })??;
        Ok(Lease {
            client: Arc::new(Mutex::new(Some(client))),
            io: self.io.clone(),
            transaction: false,
        })
    }

    pub fn close(&self) {
        self.pool.close();
    }
}

pub struct Lease {
    client: Arc<Mutex<Option<Object>>>,
    io: Arc<Io>,
    transaction: bool,
}

impl Lease {
    fn call<T: Send + 'static, F, Fut>(&self, f: F) -> Result<T, Error>
    where
        F: FnOnce(Object) -> Fut + Send + 'static,
        Fut: Future<Output = (Object, Result<T, tokio_postgres::Error>)> + Send + 'static,
    {
        let slot = self.client.clone();
        let client = slot.lock().unwrap().take().ok_or(Error::Closed)?;
        self.io.run(async move {
            let (client, result) = f(client).await;
            *slot.lock().unwrap() = Some(client);
            result.map_err(Error::Driver)
        })?
    }

    pub fn batch(&mut self, sql: String) -> Result<(), Error> {
        self.call(move |client| async move {
            let result = client.batch_execute(&sql).await;
            (client, result)
        })
    }

    pub fn begin(&mut self, serializable: bool) -> Result<(), Error> {
        self.transaction = true;
        self.batch(
            if serializable {
                "BEGIN ISOLATION LEVEL SERIALIZABLE"
            } else {
                "BEGIN"
            }
            .into(),
        )
    }

    pub fn commit(&mut self) -> Result<(), Error> {
        if let Err(error) = self.batch("COMMIT".into()) {
            // A disconnect at commit leaves the outcome unknown. Never recycle that connection.
            if matches!(&error, Error::Driver(e) if e.code().is_none()) {
                if let Some(client) = self.client.lock().unwrap().take() {
                    drop(Object::take(client));
                }
                self.transaction = false;
            }
            return Err(error);
        }
        self.transaction = false;
        Ok(())
    }
}

impl Drop for Lease {
    fn drop(&mut self) {
        if self.transaction && self.batch("ROLLBACK".into()).is_err() {
            if let Some(client) = self.client.lock().unwrap().take() {
                drop(Object::take(client));
            }
        }
    }
}

use super::{DbError, DbResult, Executor, Row, Value};
use tokio_postgres::types::ToSql;

// Lease calls are synchronous, and one connection runs one command at a time.
impl Lease {
    fn statement(&self, sql: &str, args: &[Value], rows: bool) -> DbResult<(u64, Vec<Row>)> {
        let sql = sql.to_owned();
        let args = args.to_vec();
        let result = self.call(move |client| async move {
            let result = async {
                use tokio_postgres::types::Type;
                let types: Vec<_> = args
                    .iter()
                    .map(|v| match v {
                        Value::Null => Type::UNKNOWN,
                        Value::Integer(_) => Type::INT8,
                        Value::Real(_) => Type::FLOAT8,
                        Value::Text(_) => Type::TEXT,
                        Value::Blob(_) => Type::BYTEA,
                        Value::Bool(_) => Type::BOOL,
                    })
                    .collect();
                let stmt = client
                    .prepare_typed_cached(&sql, &types)
                    .await
                    .map_err(Error::Driver)?;
                if stmt.params().len() != args.len() {
                    return Err(DbError::Other("parameter count mismatch".into()));
                }
                let owned = args
                    .iter()
                    .zip(stmt.params())
                    .map(|(v, t)| v.pg_arg(t))
                    .collect::<DbResult<Vec<_>>>()?;
                let refs = owned
                    .iter()
                    .map(|p| &**p as &(dyn ToSql + Sync))
                    .collect::<Vec<_>>();
                if rows {
                    let rows = client
                        .query(&stmt, &refs)
                        .await
                        .map_err(Error::Driver)?
                        .into_iter()
                        .map(Row::from_pg)
                        .collect::<DbResult<Vec<_>>>()?;
                    Ok((rows.len() as u64, rows))
                } else {
                    Ok((
                        client.execute(&stmt, &refs).await.map_err(Error::Driver)?,
                        vec![],
                    ))
                }
            }
            .await;
            (client, Ok(result))
        })?;
        result
    }
}
impl Executor for Lease {
    fn query(&self, sql: &str, args: &[Value]) -> DbResult<Vec<Row>> {
        self.statement(sql, args, true).map(|(_, rows)| rows)
    }
    fn execute(&self, sql: &str, args: &[Value]) -> DbResult<u64> {
        self.statement(sql, args, false).map(|(count, _)| count)
    }
    fn postgres(&self) -> bool {
        true
    }
}

impl PgPool {
    pub fn from_url(
        url: &str,
        schema: &str,
        capacity: usize,
        timeout: Duration,
    ) -> Result<Self, Error> {
        if schema.is_empty()
            || !schema
                .bytes()
                .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'_')
        {
            return Err(Error::Config);
        }
        let mut config: Config = url.parse().map_err(|_| Error::Config)?;
        let opts = config.get_options().unwrap_or_default();
        config.options(&format!(
            "{opts} -c search_path={schema},pg_catalog -c lock_timeout={}",
            timeout.as_millis().max(1)
        ));
        Self::open(config, capacity, timeout)
    }
}
