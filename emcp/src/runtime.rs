//! The shared runtime services and the server lifecycle: startup order, readiness, graceful
//! shutdown and exit codes.
//!
//! Memory: one `Runtime` per process, owned by an `Arc` that every request context clones;
//! released after shutdown when the last context is dropped.

use crate::app::{App, AppIdentity, Skill, StartContext};
use crate::config::{ConfigError, ConfigSource, EffectiveConfig};
use crate::handler::Registry;
use crate::hooks::HookDispatcher;
use crate::http_hooks::HttpHookEntry;
use crate::metrics::{Counters, Metrics};
use crate::notify::{Notifier, Webhooks};
use crate::sessions::Sessions;
use crate::store::{Schemas, Store, StoreConfig};
use crate::tasks::Tasks;
use crate::telemetry::{self, TelemetryGuard};
use std::net::SocketAddr;
use std::process::ExitCode;
use std::sync::{Arc, Mutex};
use std::sync::atomic::{AtomicU8, Ordering};
use std::time::Duration;
use tokio_util::sync::CancellationToken;

pub(crate) const STARTING: u8 = 0;
pub(crate) const READY: u8 = 1;
pub(crate) const STOPPING: u8 = 2;
pub(crate) const DRAINING: u8 = 3;

pub(crate) struct Runtime {
    pub identity: AppIdentity,
    pub registry: Arc<Registry>,
    pub store: Store,
    pub sessions: Sessions,
    pub notifier: Notifier,
    pub webhooks: Webhooks,
    pub metrics: Metrics,
    pub counters: Arc<Counters>,
    pub tasks: Tasks,
    pub config: Arc<EffectiveConfig>,
    pub hooks: Arc<HookDispatcher>,
    pub auth: Option<crate::auth::Verifier>,
    pub authorizer: Option<crate::auth::Authorizer>,
    pub rest_authenticator: Option<crate::auth::RestAuthenticator>,
    pub mcp_observer: Option<crate::auth::McpObserver>,
    pub http_hooks: Arc<Vec<HttpHookEntry>>,
    pub custom_routers: Arc<Vec<crate::app::CustomRouterFn>>,
    pub mcp_push: crate::mcp::McpPushHub,
    pub stop: CancellationToken,
    pub instructions: Option<String>,
    pub marketplace: Option<crate::Marketplace>,
    pub skills: Arc<Vec<Skill>>,
    pub skill_catalog: Option<Arc<crate::skills::Catalog>>,
    pub resources: Arc<Vec<crate::app::Resource>>,
    pub enable_api_discovery: bool,
    pub health: AtomicU8,
    pub events: crate::stream::EventStream,
    pub(crate) migrations: Arc<std::collections::BTreeMap<String, Vec<emcp_db::Migration>>>,
    pub(crate) app_dbs: Mutex<std::collections::HashMap<String, crate::Db>>,
    pub telemetry: TelemetryGuard,
    pub request_duration: opentelemetry::metrics::Histogram<f64>,
    pub request_refusals: opentelemetry::metrics::Counter<u64>,
    pub request_errors: opentelemetry::metrics::Counter<u64>,
}

impl Runtime {
    pub(crate) fn openapi_document(&self) -> serde_json::Value {
        crate::api_discovery::openapi_document(&self.identity, &self.registry)
    }

    pub(crate) fn count_error(&self, outcome: crate::telemetry::RequestOutcome, code: &str) {
        use crate::telemetry::RequestOutcome;
        let (counts, instrument) = match outcome {
            RequestOutcome::Refused => (&self.counters.request_refusals, &self.request_refusals),
            RequestOutcome::Failed => (&self.counters.request_errors, &self.request_errors),
            RequestOutcome::Ok => return,
        };
        *counts.lock().unwrap().entry(code.to_owned()).or_default() += 1;
        instrument.add(1, &[opentelemetry::KeyValue::new("code", code.to_owned())]);
    }

    pub(crate) fn app_config<C: 'static>(&self) -> &C {
        self.config
            .app
            .as_ref()
            .expect("no app configuration declared: call AppBuilder::config_schema::<C>()")
            .downcast_ref::<C>()
            .expect("app_config::<C>() called with a type other than the declared config_schema type")
    }
    pub(crate) fn health_str(&self) -> &'static str {
        match self.health.load(Ordering::SeqCst) {
            READY => "ready",
            STOPPING => "stopping",
            DRAINING => "draining",
            _ => "starting",
        }
    }
}

/// Why startup failed: the phase, a reason and the process exit code.
#[derive(Debug)]
pub struct StartupError {
    pub phase: &'static str,
    pub reason: String,
    pub exit_code: u8,
    pub config_errors: Vec<ConfigError>,
}
impl std::fmt::Display for StartupError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "startup failed in {} (exit {}): {}", self.phase, self.exit_code, self.reason)
    }
}
impl std::error::Error for StartupError {}

/// A running server: REST and MCP on one listener.
pub struct Server {
    pub(crate) rt: Arc<Runtime>,
    addr: SocketAddr,
    stop: CancellationToken,
    serve: tokio::task::JoinHandle<()>,
    lifecycle: Option<Arc<dyn crate::app::ErasedLifecycle>>,
}

/// Resolves configuration only (for `--print-effective-config` and tests).
pub fn resolve_config(app: &App, src: &ConfigSource) -> Result<EffectiveConfig, Vec<ConfigError>> {
    crate::config::resolve(&app.identity, src, app.config.as_ref())
}

pub(crate) async fn open_store(app: &App, cfg: &EffectiveConfig, counters: Arc<Counters>) -> Result<Store, StartupError> {
    let f = &cfg.framework;
    let schemas = Schemas::compile(&app.doc_types, &app.link_types)
        .map_err(|e| StartupError { phase: "store", reason: e.to_string(), exit_code: 3, config_errors: vec![] })?;
    let store_config = StoreConfig {
            postgres_url: (f.storage.backend == crate::config::Backend::Postgres).then(|| f.storage.url.clone()).flatten(),
            path: cfg.storage_path.clone(),
            readers: f.storage.readers as usize,
            busy_timeout_ms: f.storage.busy_timeout,
            cache_max_bytes: f.storage.cache.max_bytes as usize,
            sqlite_cache_kib: f.storage.sqlite.cache_kib as i64,
            max_limit: f.storage.query.max_limit as u32,
        };
    tokio::task::spawn_blocking(move || Store::open(store_config, schemas, counters)).await
    .map_err(|e| StartupError { phase: "store", reason:e.to_string(), exit_code:3, config_errors:vec![] })?
    .map_err(|e| StartupError { phase: "store", reason: e.to_string(), exit_code: 3, config_errors: vec![] })
}

/// Starts the server in the current tokio runtime, in the documented startup order. Returns
/// once health is `ready`.
pub async fn start(mut app: App, src: ConfigSource) -> Result<Server, StartupError> {
    // 1. configuration, validated before anything else.
    let cfg = resolve_config(&app, &src).map_err(|errs| StartupError {
        phase: "config",
        reason: errs.iter().map(|e| e.to_string()).collect::<Vec<_>>().join("; "),
        exit_code: 2,
        config_errors: errs,
    })?;
    let f = cfg.framework.clone();
    if let Some(market) = app.marketplace.clone() {
        let enabled = f.auth.enabled;
        tokio::task::spawn_blocking(move || market.validate(enabled))
            .await.unwrap_or(Err("marketplace validation failed"))
            .map_err(|reason| StartupError { phase: "config", reason: reason.into(), exit_code: 2, config_errors: vec![] })?;
    }
    if f.auth.api_tokens.enabled {
        crate::api_tokens::install(Arc::make_mut(&mut app.registry)).map_err(|reason| StartupError {
            phase:"config",reason,exit_code:2,config_errors:vec![],
        })?;
    }
    // 2. telemetry.
    let guard = telemetry::init(&f, app.identity.name, app.telemetry_fields());
    let counters = Arc::new(Counters { telemetry_dropped: guard.dropped.clone(), ..Counters::default() });
    // 3. store.
    let store = open_store(&app, &cfg, counters.clone()).await?;
    let events = crate::stream::EventStream::new(f.auth.default_user.clone(), store.clone(), f.event_stream.retention.max_events, f.event_stream.retention.max_age, f.event_stream.keep_alive, f.event_stream.poll).await;
    events.start_watcher();
    // 4. hooks and the subscription point.
    let hooks = HookDispatcher::new(
        app.hooks.iter().cloned().collect(),
        f.hooks.queue.capacity as usize,
        Duration::from_millis(f.hooks.callback.timeout),
        f.hooks.max_chain_depth as u8,
    );
    store.set_hooks(hooks.clone());
    let notifier = Notifier { deliver: app.deliver.clone(), counters: counters.clone() };
    let webhooks = Webhooks::new(
        Duration::from_millis(f.webhooks.timeout),
        f.webhooks.max_in_flight as usize,
        f.webhooks.max_body_bytes as usize,
        format!("{}/{}", app.identity.name, app.identity.version),
        counters.clone(),
    );
    // 5. task registry (stale spill files removed).
    let tasks = Tasks::new(
        f.tasks.max_active as usize,
        Duration::from_millis(f.tasks.retention),
        Duration::from_millis(f.tasks.wait.max),
        f.tasks.spill.threshold_bytes as usize,
        cfg.spill_dir.clone(),
        counters.clone(),
        store.clone(),
    )
    .map_err(|e| StartupError { phase: "tasks", reason: e.to_string(), exit_code: 1, config_errors: vec![] })?;
    let meter = telemetry::meter(&guard, app.identity.name);
    register_framework_instruments(&meter, &counters);
    let stop = CancellationToken::new();
    let rt = Arc::new(Runtime {
        identity: app.identity,
        registry: app.registry.clone(),
        sessions: Sessions { store: store.clone() },
        store,
        notifier,
        webhooks,
        metrics: Metrics::new(meter.clone()),
        counters,
        tasks,
        auth: f.auth.enabled.then(crate::auth::Verifier::default),
        authorizer: app.authorizer.clone(),
        rest_authenticator: app.rest_authenticator.clone(),
        mcp_observer: app.mcp_observer.clone(),
        config: Arc::new(cfg),
        hooks,
        http_hooks: app.http_hooks.clone(),
        custom_routers: app.custom_routers.clone(),
        mcp_push: crate::mcp::McpPushHub::default(),
        stop: stop.clone(),
        instructions: app.instructions,
        marketplace: app.marketplace,
        skills: app.skills.clone(),
        skill_catalog: app.skill_catalog.clone(),
        resources: app.resources.clone(),
        enable_api_discovery: app.enable_api_discovery,
        health: AtomicU8::new(STARTING),
        events,
        migrations: app.migrations.clone(),
        app_dbs: Mutex::new(Default::default()),
        telemetry: guard,
        request_duration: meter.f64_histogram("emcp.request.duration").with_unit("ms").build(),
        request_refusals: meter.u64_counter("emcp.request.refusals").build(),
        request_errors: meter.u64_counter("emcp.request.errors").build(),
    });
    rt.hooks.start();
    rt.tasks.start_sweeper();
    // 6. application start.
    if let Some(l) = &app.lifecycle {
        let sc = start_context(&rt);
        if let Err(e) = l.start(sc.clone()).await {
            l.shutdown(sc).await;
            return Err(StartupError { phase: "lifecycle", reason: e.to_string(), exit_code: 5, config_errors: vec![] });
        }
    }
    let unopened = rt.migrations.keys().find(|name| !rt.app_dbs.lock().unwrap().contains_key(*name));
    if let Some(name) = unopened {
        if let Some(l) = &app.lifecycle { l.shutdown(start_context(&rt)).await; }
        return Err(StartupError { phase:"lifecycle",reason:format!("registered database {name} was never opened"),exit_code:5,config_errors:vec![] });
    }
    // 7. bind REST and MCP on one listener.
    let bind = f.server.rest.bind.clone();
    let listener = tokio::net::TcpListener::bind(&bind)
        .await
        .map_err(|e| StartupError { phase: "bind", reason: format!("{bind}: {e}"), exit_code: 4, config_errors: vec![] })?;
    let addr = listener.local_addr().map_err(|e| StartupError { phase: "bind", reason: e.to_string(), exit_code: 4, config_errors: vec![] })?;
    if !addr.ip().is_loopback() && !f.auth.enabled {
        tracing::warn!(target: "emcp", bind = %addr, "server bound to a non-loopback address: there is no authentication");
    }
    let router = crate::rest::router(rt.clone(), crate::mcp::router(rt.clone(), stop.child_token()));
    let s2 = stop.clone();
    let serve = tokio::spawn(async move {
        let _ = axum::serve(listener, router).with_graceful_shutdown(async move { s2.cancelled().await }).await;
    });
    spawn_metrics_line(rt.clone(), stop.clone());
    rt.health.store(READY, Ordering::SeqCst);
    tracing::info!(target: "emcp", event = "ready", app = rt.identity.name, version = rt.identity.version, addr = %addr, "ready");
    Ok(Server { rt, addr, stop, serve, lifecycle: app.lifecycle.clone() })
}

fn start_context(rt: &Arc<Runtime>) -> StartContext {
    StartContext { store: rt.store.clone(), webhooks: rt.webhooks.clone(), metrics: rt.metrics.clone(), rt: rt.clone() }
}

fn register_framework_instruments(meter: &opentelemetry::metrics::Meter, c: &Arc<Counters>) {
    macro_rules! gauge {
        ($name:expr, $f:expr) => {{
            let c = c.clone();
            let _ = meter.i64_observable_gauge($name).with_callback(move |o| o.observe($f(&c), &[])).build();
        }};
    }
    gauge!("emcp.process.rss_bytes", |_c: &Arc<Counters>| crate::metrics::rss_bytes() as i64);
    gauge!("emcp.process.rss_peak_bytes", |_c: &Arc<Counters>| crate::metrics::rss_peak_bytes() as i64);
    gauge!("emcp.store.cache.bytes", |c: &Arc<Counters>| c.cache_bytes.load(Ordering::Relaxed));
    gauge!("emcp.tasks.active", |c: &Arc<Counters>| c.tasks_active.load(Ordering::Relaxed));
    macro_rules! counter {
        ($name:expr, $field:ident) => {{
            let c = c.clone();
            let _ = meter.u64_observable_counter($name).with_callback(move |o| o.observe(c.$field.load(Ordering::Relaxed), &[])).build();
        }};
    }
    counter!("emcp.store.cache.hits", cache_hits);
    counter!("emcp.store.cache.misses", cache_misses);
    counter!("emcp.telemetry.dropped", telemetry_dropped);
    counter!("emcp.hooks.dropped", hooks_dropped);
    counter!("emcp.notify.unhandled", notify_unhandled);
    counter!("emcp.hooks.chain_truncated", chain_truncated);
    counter!("emcp.tasks.spilled", tasks_spilled);
}

fn spawn_metrics_line(rt: Arc<Runtime>, stop: CancellationToken) {
    let every = Duration::from_millis(rt.config.framework.telemetry.metrics.interval);
    tokio::spawn(async move {
        loop {
            tokio::select! {
                _ = tokio::time::sleep(every) => {}
                _ = stop.cancelled() => return,
            }
            let snap = rt.counters.snapshot().to_string();
            tracing::info!(target: "emcp", event = "emcp.metrics", metrics = %snap, "metrics");
        }
    });
}

impl Server {
    pub fn local_addr(&self) -> SocketAddr {
        self.addr
    }
    /// Framework counters (`emcp.*`) as JSON.
    pub fn metrics_snapshot(&self) -> serde_json::Value {
        self.rt.counters.snapshot()
    }
    pub fn store(&self) -> &Store {
        &self.rt.store
    }
    /// A `Direct` request context bound to this server (tests and embedding).
    pub fn context(&self) -> crate::RequestContext {
        crate::RequestContext::new(self.rt.clone(), crate::Protocol::Direct)
    }
    /// The effective configuration.
    pub fn config(&self) -> &EffectiveConfig {
        &self.rt.config
    }
    /// Hook invocations queued or running.
    pub fn hooks_pending(&self) -> usize {
        self.rt.hooks.pending()
    }
    #[allow(dead_code)]
    pub(crate) fn push_mcp_notification(&self, session_id: &str, method: &str, params: serde_json::Value) -> usize {
        self.rt.mcp_push.push(session_id, method, params)
    }
    /// Pushes a JSON-RPC 2.0 notification to all open `GET /mcp` SSE streams matching `session_ids`.
    pub fn push_mcp_to_sessions<S: AsRef<str>>(&self, session_ids: &[S], method: &str, params: serde_json::Value) -> usize {
        self.rt.mcp_push.push_to_sessions(session_ids, method, params)
    }
    /// Subscribes `session_id` to `topic` for MCP SSE event fan-out.
    pub fn subscribe_session_to_topic(&self, session_id: &str, topic: &str) {
        self.rt.mcp_push.subscribe_topic(session_id, topic);
    }
    /// Unsubscribes `session_id` from `topic`.
    pub fn unsubscribe_session_from_topic(&self, session_id: &str, topic: &str) {
        self.rt.mcp_push.unsubscribe_topic(session_id, topic);
    }
    /// Returns the sorted list of session IDs currently subscribed to `topic`.
    pub fn topic_subscribers(&self, topic: &str) -> Vec<String> {
        self.rt.mcp_push.topic_subscribers(topic)
    }
    /// Registers a durable outbound webhook subscription in SQLite.
    pub async fn register_webhook(&self, input: crate::events::RegisterWebhookInput) -> crate::AppResult<crate::events::WebhookSubscription> {
        crate::events::register_webhook(&self.rt, input).await
    }
    /// Lists durable outbound webhook subscriptions (optionally filtered to those matching `topic`).
    pub async fn list_webhooks(&self, topic: Option<&str>) -> crate::AppResult<Vec<crate::events::WebhookSubscription>> {
        crate::events::list_webhooks(&self.rt, topic).await
    }
    /// Deletes a durable outbound webhook subscription by id.
    pub async fn delete_webhook(&self, id: &str) -> crate::AppResult<bool> {
        crate::events::delete_webhook(&self.rt, id).await
    }
    /// Emits an event to all MCP SSE sessions subscribed to `topic` and dispatches non-blocking
    /// async HTTP POST deliveries to all matching durable webhooks.
    pub async fn emit_event(
        &self,
        topic: &str,
        event_type: &str,
        payload: serde_json::Value,
    ) -> crate::AppResult<crate::events::EmitOutcome> {
        self.context().emit_event(topic, event_type, payload).await
    }
    #[doc(hidden)]
    pub fn runtime_registry_entry_names(&self) -> Vec<&'static str> {
        self.rt.registry.entries.iter().map(|e| e.name).collect()
    }

    /// Graceful shutdown within `shutdown.grace`: stop accepting, drain requests, cancel tasks,
    /// drain hooks, application shutdown, WAL checkpoint, telemetry flush.
    pub async fn shutdown(self) {
        let grace = Duration::from_millis(self.rt.config.framework.shutdown.grace);
        let drain = self.rt.config.framework.shutdown.drain;
        let events = self.rt.events.clone();
        if drain > 0 {
            // Still serving every request; only the health answer changes, so traffic can move away.
            self.rt.health.store(DRAINING, Ordering::SeqCst);
            tracing::info!(target: "emcp", event = "draining", drain_ms = drain, "draining");
            tokio::time::sleep(Duration::from_millis(drain)).await;
        }
        // Open event streams tell their clients to reconnect elsewhere and end (otherwise they hold the listener open).
        events.begin_drain();
        let deadline = tokio::time::Instant::now() + grace;
        self.rt.health.store(STOPPING, Ordering::SeqCst);
        self.stop.cancel();
        let _ = tokio::time::timeout_at(deadline, self.serve).await;
        // Working tickets get the rest of the grace period to finish; whatever is left is interrupted.
        self.rt.tasks.finish_working(deadline).await;
        self.rt.tasks.shutdown().await;
        self.rt.hooks.drain(deadline, &self.rt.counters).await;
        if let Some(l) = &self.lifecycle {
            let _ = tokio::time::timeout_at(deadline.max(tokio::time::Instant::now() + Duration::from_millis(1)), l.shutdown(start_context(&self.rt))).await;
        }
        for db in self.rt.app_dbs.lock().unwrap().values() {
            db.close();
        }
        self.rt.store.checkpoint();
        self.rt.telemetry.shutdown();
        tracing::info!(target: "emcp", event = "stopped", "stopped");
    }

    /// Fault injection control for the test kit.
    #[cfg(feature = "fault-injection")]
    #[doc(hidden)]
    pub fn faults(&self) -> FaultControl {
        FaultControl { rt: self.rt.clone() }
    }
}

/// Breaks handlers and store operations of one server (feature `fault-injection`).
#[cfg(feature = "fault-injection")]
#[doc(hidden)]
#[derive(Clone)]
pub struct FaultControl {
    rt: Arc<Runtime>,
}

#[cfg(feature = "fault-injection")]
impl FaultControl {
    pub fn break_store(&self, f: crate::store::StoreFault, on: bool) {
        self.rt.store.set_fault(f, on);
    }
    pub fn replace_handler<H: crate::Handler>(
        &self,
        f: Arc<dyn Fn(&crate::RequestContext, H::Input) -> crate::AppResult<H::Output> + Send + Sync>,
    ) -> bool {
        match self.rt.registry.by_type::<H>() {
            Some(e) => {
                e.set_override::<H>(f);
                true
            }
            None => false,
        }
    }
    pub fn restore_handler<H: crate::Handler>(&self) {
        if let Some(e) = self.rt.registry.by_type::<H>() {
            e.clear_override();
        }
    }
}

/// Parses the command line and runs the server until SIGINT/SIGTERM.
pub fn run(app: App) -> ExitCode {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let mut src = ConfigSource { env: std::env::vars().collect(), cwd: std::env::current_dir().unwrap_or_default(), ..Default::default() };
    let mut print = false;
    let mut doctor = false;
    let mut token_command = None;
    let mut i = 0;
    while i < args.len() {
        match args[i].as_str() {
            "--config" if i + 1 < args.len() => {
                src.explicit_file = Some(args[i + 1].clone().into());
                i += 1;
            }
            "db" if args.get(i + 1).is_some_and(|arg| arg == "copy") => {
                let copy_args = &args[i + 2..];
                if let Some(pair) = copy_args.windows(2).find(|pair| pair[0] == "--config") {
                    src.explicit_file = Some(pair[1].clone().into());
                }
                return crate::db_copy::run(&app, copy_args, &src);
            }
            "api-token" => {
                let mut options = args[i + 1..].to_vec();
                if let Some(pos) = options.iter().position(|s| s == "--config") {
                    if pos + 1 >= options.len() {
                        eprintln!("--config requires a path");
                        return ExitCode::from(2);
                    }
                    src.explicit_file = Some(options.remove(pos + 1).into());
                    options.remove(pos);
                }
                token_command = Some(options);
                break;
            }
            "auth-check" => doctor = true,
            "--print-effective-config" => print = true,
            "--help" | "-h" => {
                println!("usage: {} [--config <path>] [--print-effective-config] [auth-check | db copy --from PATH --to URL | api-token mint|list|revoke --help]", app.identity.name);
                return ExitCode::SUCCESS;
            }
            other => {
                eprintln!("{{\"level\":\"ERROR\",\"event\":\"startup_failed\",\"phase\":\"cli\",\"reason\":\"unknown argument {other}\"}}");
                return ExitCode::from(2);
            }
        }
        i += 1;
    }
    if print && !doctor {
        return match resolve_config(&app, &src) {
            Ok(c) => {
                print!("{}", c.render());
                ExitCode::SUCCESS
            }
            Err(errs) => {
                for e in errs {
                    eprintln!("{}", serde_json::json!({"level": "ERROR", "event": "config_error", "error": e.to_string()}));
                }
                ExitCode::from(2)
            }
        };
    }
    let rt = match tokio::runtime::Builder::new_multi_thread().enable_all().build() {
        Ok(r) => r,
        Err(e) => {
            eprintln!("{}", serde_json::json!({"level": "ERROR", "event": "startup_failed", "phase": "runtime", "reason": e.to_string()}));
            return ExitCode::from(1);
        }
    };
    rt.block_on(async move {
        if let Some(options) = token_command {
            return crate::operator_tokens::run(&app, &src, &options).await;
        }
        if doctor {
            match resolve_config(&app, &src) {
                Ok(c) => {
                    println!("server.mcp.allowed_hosts: {}", c.framework.server.mcp.allowed_hosts.join(", "));
                    println!("server.mcp.allowed_origins: {}", c.framework.server.mcp.allowed_origins.join(", "));
                    if !c.framework.auth.enabled {
                        eprintln!("FAIL auth configuration: auth is disabled");
                        return ExitCode::FAILURE;
                    }
                    println!("PASS auth configuration");
                    println!("API tokens enabled: {}", c.framework.auth.api_tokens.enabled);
                    return if crate::auth::doctor(&c.framework.auth).await { ExitCode::SUCCESS } else { ExitCode::FAILURE };
                }
                Err(_) => eprintln!("FAIL auth configuration: invalid effective configuration"),
            }
            return ExitCode::FAILURE;
        }
        let server = match start(app, src).await {
            Ok(s) => s,
            Err(e) => {
                for ce in &e.config_errors {
                    eprintln!("{}", serde_json::json!({"level": "ERROR", "event": "config_error", "error": ce.to_string()}));
                }
                eprintln!("{}", serde_json::json!({"level": "ERROR", "event": "startup_failed", "phase": e.phase, "reason": e.reason}));
                return ExitCode::from(e.exit_code);
            }
        };
        wait_for_signal().await;
        server.shutdown().await;
        ExitCode::SUCCESS
    })
}

async fn wait_for_signal() {
    #[cfg(unix)]
    {
        use tokio::signal::unix::{SignalKind, signal};
        let mut term = signal(SignalKind::terminate()).expect("SIGTERM handler");
        tokio::select! {
            _ = tokio::signal::ctrl_c() => {}
            _ = term.recv() => {}
        }
    }
    #[cfg(not(unix))]
    {
        let _ = tokio::signal::ctrl_c().await;
    }
}
