//! Application assembly: `AppIdentity`, `AppBuilder`, `App`, lifecycle and skills.

use crate::config::AppConfigDecl;
use crate::error::AppResult;
use crate::handler::{Entry, Handler, Registry, schema_of};
use crate::hooks::{CommitHook, ErasedHook, HookBox};
use crate::http_hooks::{HttpHookEntry, HttpHookRequest, HttpHookResponse};
use crate::metrics::Metrics;
use crate::notify::{erase_delivery, ErasedDeliver, SubscriptionHandlers, Webhooks};
use crate::store::{DocumentType, LinkType, Store};
use crate::handler::Exposure;
use futures::future::BoxFuture;
use schemars::JsonSchema;
use serde::de::DeserializeOwned;
use std::any::TypeId;
use std::collections::HashSet;
use std::future::Future;
use std::sync::Arc;

/// Every application-specific identity the framework uses.
#[derive(Debug, Clone, Copy)]
pub struct AppIdentity {
    /// kebab-case application name: server name, database file `<name>.sqlite3`.
    pub name: &'static str,
    /// Usually `env!("CARGO_PKG_VERSION")`.
    pub version: &'static str,
    /// UPPER_SNAKE prefix for environment overrides `<P>__SECTION__KEY`.
    pub env_prefix: &'static str,
    /// Default config file looked up in the working directory, e.g. `"<name>.yaml"`.
    pub config_file: &'static str,
    /// Default data directory, e.g. `"./data"`.
    pub data_dir: &'static str,
}

/// A named instruction document served over MCP at `skill://<name>/SKILL.md`.
#[derive(Debug, Clone, Copy)]
pub struct Skill {
    /// kebab-case, unique.
    pub name: &'static str,
    pub summary: &'static str,
    /// Markdown body.
    pub body: &'static str,
}

/// A custom MCP resource (listed by `resources/list`, read by `resources/read`). The body is produced on each read.
#[derive(Clone)]
pub struct Resource {
    pub uri: &'static str,
    pub name: &'static str,
    pub description: &'static str,
    pub mime: &'static str,
    pub(crate) read: Arc<dyn Fn() -> String + Send + Sync>,
}

/// Services available to lifecycle callbacks.
#[derive(Clone)]
pub struct StartContext {
    pub store: Store,
    pub webhooks: Webhooks,
    pub metrics: Metrics,
    pub(crate) rt: Arc<crate::runtime::Runtime>,
}
impl StartContext {
    /// Opens the logical app database. SQLite uses `file` relative to `data_dir`; PostgreSQL uses a schema per name.
    /// WAL and `storage.busy_timeout` are set; the framework checkpoints and closes it at shutdown after
    /// requests, hooks and the lifecycle `shutdown` have drained. The app creates its own schema.
    pub fn open_db(&self, name: &str, file: impl AsRef<std::path::Path>) -> crate::AppResult<crate::Db> {
        let mut m = self.rt.app_dbs.lock().unwrap();
        if let Some(d) = m.get(name) {
            return Ok(d.clone());
        }
        let path = self.rt.config.data_dir.join(file);
        let storage = &self.rt.config.framework.storage;
        let timeout = std::time::Duration::from_millis(if storage.busy_timeout == 0 { 5000 } else { storage.busy_timeout });
        let db = match storage.backend {
            crate::config::Backend::Sqlite => crate::Db::open_sqlite(&path, timeout)?,
            crate::config::Backend::Postgres => crate::Db::open_postgres(storage.url.as_ref().expect("validated PostgreSQL URL").as_str(), name, storage.readers as usize, timeout)?,
        };
        if let Some(steps) = self.rt.migrations.get(name) { db.migrate(steps)?; }
        m.insert(name.to_string(), db.clone());
        Ok(db)
    }

    /// The validated `app` configuration. Panics if `C` is not the declared type.
    pub fn app_config<C: 'static>(&self) -> &C {
        self.rt.app_config::<C>()
    }
    /// Writes documents from a lifecycle callback using a fresh Direct request context.
    /// A successful write dispatches commit hooks. An error rolls the transaction back.
    pub async fn transaction<F, T>(&self, f: F) -> AppResult<crate::Committed<T>>
    where
        F: FnOnce(&mut crate::Tx) -> AppResult<T> + Send + 'static,
        T: Send + 'static,
    {
        self.store.transaction(&self.context(), f).await
    }
    /// A `Direct` request context for writes and composed calls made from lifecycle code.
    pub fn context(&self) -> crate::RequestContext {
        crate::RequestContext::new(self.rt.clone(), crate::Protocol::Direct)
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
    pub async fn register_webhook(&self, input: crate::events::RegisterWebhookInput) -> AppResult<crate::events::WebhookSubscription> {
        crate::events::register_webhook(&self.rt, input).await
    }
    /// Lists durable outbound webhook subscriptions.
    pub async fn list_webhooks(&self, topic: Option<&str>) -> AppResult<Vec<crate::events::WebhookSubscription>> {
        crate::events::list_webhooks(&self.rt, topic).await
    }
    /// Deletes a durable outbound webhook subscription by id.
    pub async fn delete_webhook(&self, id: &str) -> AppResult<bool> {
        crate::events::delete_webhook(&self.rt, id).await
    }
    /// Emits an event to subscribed MCP SSE sessions and matching durable webhooks.
    pub async fn emit_event(
        &self,
        topic: &str,
        event_type: &str,
        payload: serde_json::Value,
    ) -> AppResult<crate::events::EmitOutcome> {
        self.context().emit_event(topic, event_type, payload).await
    }
}

/// Application-owned resources created at start and released at shutdown.
pub trait AppLifecycle: Send + Sync + 'static {
    fn start(&self, ctx: &StartContext) -> impl Future<Output = AppResult<()>> + Send;
    fn shutdown(&self, ctx: &StartContext) -> impl Future<Output = ()> + Send;
}

pub(crate) trait ErasedLifecycle: Send + Sync {
    fn start(&self, ctx: StartContext) -> BoxFuture<'static, AppResult<()>>;
    fn shutdown(&self, ctx: StartContext) -> BoxFuture<'static, ()>;
}
struct LifecycleBox<L: AppLifecycle>(Arc<L>);
impl<L: AppLifecycle> ErasedLifecycle for LifecycleBox<L> {
    fn start(&self, ctx: StartContext) -> BoxFuture<'static, AppResult<()>> {
        let l = self.0.clone();
        Box::pin(async move { l.start(&ctx).await })
    }
    fn shutdown(&self, ctx: StartContext) -> BoxFuture<'static, ()> {
        let l = self.0.clone();
        Box::pin(async move { l.shutdown(&ctx).await })
    }
}

/// Registry validation failures.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum BuildError {
    DuplicateHandler(String),
    DuplicateRoute(String),
    DuplicateTool(String),
    DuplicateSkill(String),
    /// Two resources with one URI, or a URI under the reserved `skill://` scheme.
    DuplicateResource(String),
    InvalidResourceUri(String),
    DuplicateHttpHook(String),
    InvalidSkillName(String),
    InvalidSkillDirectory(String),
    UnknownDocumentType(String),
    QueryInputNotFlat { handler: String, field: String },
    ConfigSchemaMissing,
    InvalidTelemetryField(String),
    /// Legacy error previously returned for a long-running output with a top-level `spill` field.
    SpillFieldConflict(String),
    /// A collection, field or link name the store cannot use.
    InvalidName(String),
}
impl std::fmt::Display for BuildError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{self:?}")
    }
}
impl std::error::Error for BuildError {}

pub(crate) type CustomRouterFn = Arc<dyn Fn(crate::rest::CustomHttpContext) -> axum::Router + Send + Sync>;

/// Starts and validates an application definition.
pub struct AppBuilder {
    identity: AppIdentity,
    copy_transforms: std::collections::BTreeMap<(String, String), crate::db_copy::Transform>,
    migrations: std::collections::BTreeMap<String, Vec<emcp_db::Migration>>,
    handlers: Vec<(TypeId, Entry)>,
    doc_types: Vec<DocumentType>,
    link_types: Vec<LinkType>,
    hooks: Vec<Arc<dyn ErasedHook>>,
    authorizer: Option<crate::auth::Authorizer>,
    rest_authenticator: Option<crate::auth::RestAuthenticator>,
    mcp_observer: Option<crate::auth::McpObserver>,
    http_hooks: Vec<HttpHookEntry>,
    custom_routers: Vec<CustomRouterFn>,
    deliver: Option<Arc<ErasedDeliver>>,
    lifecycle: Option<Arc<dyn ErasedLifecycle>>,
    config: Option<AppConfigDecl>,
    instructions: Option<String>,
    marketplace: Option<crate::Marketplace>,
    skills: Vec<Skill>,
    skill_dirs: Option<Vec<(String, std::path::PathBuf)>>,
    resources: Vec<Resource>,
    telemetry_fields: Vec<&'static str>,
    enable_webhooks: bool,
    enable_api_discovery: bool,
}

/// The immutable application passed to `run` or the test server.
#[derive(Clone)]
pub struct App {
    pub(crate) identity: AppIdentity,
    pub(crate) copy_transforms: Arc<std::collections::BTreeMap<(String, String), crate::db_copy::Transform>>,
    pub(crate) migrations: Arc<std::collections::BTreeMap<String,Vec<emcp_db::Migration>>>,
    pub(crate) registry: Arc<Registry>,
    pub(crate) doc_types: Arc<Vec<DocumentType>>,
    pub(crate) link_types: Arc<Vec<LinkType>>,
    pub(crate) hooks: Arc<Vec<Arc<dyn ErasedHook>>>,
    pub(crate) authorizer: Option<crate::auth::Authorizer>,
    pub(crate) rest_authenticator: Option<crate::auth::RestAuthenticator>,
    pub(crate) mcp_observer: Option<crate::auth::McpObserver>,
    pub(crate) http_hooks: Arc<Vec<HttpHookEntry>>,
    pub(crate) custom_routers: Arc<Vec<CustomRouterFn>>,
    pub(crate) deliver: Option<Arc<ErasedDeliver>>,
    pub(crate) lifecycle: Option<Arc<dyn ErasedLifecycle>>,
    pub(crate) config: Option<AppConfigDecl>,
    pub(crate) instructions: Option<String>,
    pub(crate) marketplace: Option<crate::Marketplace>,
    pub(crate) skills: Arc<Vec<Skill>>,
    pub(crate) skill_catalog: Option<Arc<crate::skills::Catalog>>,
    pub(crate) resources: Arc<Vec<Resource>>,
    pub(crate) telemetry_fields: Arc<Vec<&'static str>>,
    pub(crate) enable_api_discovery: bool,
}

/// A typed callee that the application expected to register for direct composition.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MissingHandler {
    pub name: &'static str,
    pub rust_type: &'static str,
}

impl std::fmt::Display for MissingHandler {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "handler {} ({}) must be registered for direct calls", self.name, self.rust_type)
    }
}

impl std::error::Error for MissingHandler {}

impl App {
    pub fn identity(&self) -> &AppIdentity {
        &self.identity
    }
    /// Checks that a known `ctx.call::<H>` target is registered before serving requests.
    /// For a conditional composition, call this only when the feature that uses `H` is enabled.
    pub fn require_handler<H: Handler>(&self) -> Result<(), MissingHandler> {
        self.registry.by_type::<H>().map(|_| ()).ok_or(MissingHandler {
            name: H::NAME,
            rust_type: std::any::type_name::<H>(),
        })
    }

    /// Application telemetry field names declared with `telemetry_fields`.
    pub fn telemetry_fields(&self) -> &[&'static str] {
        &self.telemetry_fields
    }
}

pub(crate) fn is_kebab(s: &str) -> bool {
    !s.is_empty() && !s.starts_with('-') && !s.ends_with('-') && !s.contains("--") && s.bytes().all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-')
}
fn is_snake(s: &str) -> bool {
    !s.is_empty() && s.bytes().next().is_some_and(|b| b.is_ascii_lowercase()) && s.bytes().all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'_')
}
fn is_store_name(s: &str) -> bool {
    !s.is_empty() && s.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-' || b == b'.')
}

impl DocumentType {
    /// Creates a declaration with checked names. Names accept ASCII letters, digits, `_`, `-` and `.`.
    pub fn try_new(name: &'static str, collection: &'static str, schema: serde_json::Value, indexed_fields: &'static [&'static str]) -> Result<Self, BuildError> {
        if !is_store_name(name) {
            return Err(BuildError::InvalidName(format!("document type {name:?}")));
        }
        let declaration = Self { name, collection, schema, indexed_fields };
        declaration.validate_store_fields()?;
        Ok(declaration)
    }

    fn validate_store_fields(&self) -> Result<(), BuildError> {
        if !is_store_name(self.collection) {
            return Err(BuildError::InvalidName(format!("collection {:?}", self.collection)));
        }
        for field in self.indexed_fields {
            if !is_store_name(field) {
                return Err(BuildError::InvalidName(format!("indexed field {field:?}")));
            }
        }
        Ok(())
    }
}

const FRAMEWORK_FIELDS: &[&str] = &["protocol", "handler", "session", "request_id", "correlation_id", "trace_id", "span_id", "name", "commit_seq", "outcome", "ticket", "url_host", "status", "collections", "changes"];

impl AppBuilder {
    /// Applies application policy before a registered REST handler or MCP tool runs, including local requests.
    pub fn authorizer(mut self, check: impl Fn(&crate::Principal, &crate::ToolCall) -> crate::AuthDecision + Send + Sync + 'static) -> Self {
        self.authorizer = Some(Arc::new(check));
        self
    }

    /// Registers a fallback authenticator for REST requests that carry no `Authorization` header
    /// (for example, server-side browser session cookies with CSRF enforcement). Never invoked when
    /// `Authorization` is present or on MCP requests.
    pub fn rest_authenticator<F, Fut>(mut self, f: F) -> Self
    where
        F: Fn(http::Method, http::Uri, http::HeaderMap) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = crate::RestAuthOutcome> + Send + 'static,
    {
        self.rest_authenticator = Some(Arc::new(move |m, u, h| Box::pin(f(m, u, h))));
        self
    }

    /// Registers an observer invoked after a successful MCP `tools/list` or `tools/call` request.
    /// Receives the caller's `Principal` and the MCP method name (`"tools/list"` or `"tools/call"`).
    /// Not invoked on REST requests, auth failures, or tool errors/refusals.
    pub fn mcp_observer<F, Fut>(mut self, f: F) -> Self
    where
        F: Fn(Arc<crate::Principal>, &'static str) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = ()> + Send + 'static,
    {
        self.mcp_observer = Some(Arc::new(move |p, method| Box::pin(f(p, method))));
        self
    }

    pub fn new(identity: AppIdentity) -> AppBuilder {
        AppBuilder {
            identity,
            copy_transforms: Default::default(),
            migrations: Default::default(),
            handlers: vec![],
            doc_types: vec![],
            link_types: vec![],
            hooks: vec![],
            authorizer: None,
            rest_authenticator: None,
            mcp_observer: None,
            http_hooks: vec![],
            custom_routers: vec![],
            deliver: None,
            lifecycle: None,
            config: None,
            instructions: None,
            marketplace: None,
            skills: vec![],
            skill_dirs: None,
            resources: vec![],
            telemetry_fields: vec![],
            enable_webhooks: true,
            enable_api_discovery: true,
        }
    }
    fn register<H: Handler>(mut self, h: H, exposure: Exposure) -> Self {
        self.handlers.push((TypeId::of::<H>(), Entry::new(h, exposure)));
        self
    }
    /// Registers a handler with the Pit-of-Success default exposure: **Both** REST
    /// (`POST /v1/{H::NAME}`) and MCP (tool `{H::NAME}`).
    ///
    /// Use [`Self::tool_with_rest`] for a custom REST method/path (still exposing both REST and
    /// MCP), or [`Self::mcp_only`], [`Self::rest_only`], and [`Self::internal`] when explicitly
    /// opting out of one or both protocols.
    pub fn tool<H: Handler>(mut self, h: H) -> Self {
        self.handlers.push((TypeId::of::<H>(), Entry::new_default(h)));
        self
    }
    /// Identical alias for [`Self::tool`]: registers a handler exposed over **Both** REST
    /// (`POST /v1/{H::NAME}`) and MCP (tool `{H::NAME}`).
    pub fn handler<H: Handler>(self, h: H) -> Self {
        self.tool(h)
    }
    /// Registers a handler exposed over **Both** a custom REST route (`method path`) and MCP
    /// (tool `{H::NAME}`).
    pub fn tool_with_rest<H: Handler>(self, h: H, method: http::Method, path: &'static str) -> Self {
        self.register(h, Exposure::Both { method, path, tool: H::NAME })
    }
    /// Registers a handler exposed **only** as an MCP tool (`H::NAME`), opting out of default
    /// REST exposure.
    pub fn mcp_only<H: Handler>(self, h: H) -> Self {
        self.register(h, Exposure::Mcp { tool: H::NAME })
    }
    /// Registers a handler exposed **only** as an MCP tool with a custom tool name, opting out of
    /// default REST exposure.
    pub fn mcp_only_named<H: Handler>(self, h: H, tool: &'static str) -> Self {
        self.register(h, Exposure::Mcp { tool })
    }
    /// Registers a handler exposed **only** over REST at `method path`, opting out of MCP exposure.
    pub fn rest_only<H: Handler>(self, h: H, method: http::Method, path: &'static str) -> Self {
        self.register(h, Exposure::Rest { method, path })
    }
    /// Registers an internal handler reachable only via in-memory `ctx.call::<H>()`.
    pub fn internal<H: Handler>(self, h: H) -> Self {
        self.register(h, Exposure::Internal)
    }
    pub fn document_type(mut self, t: DocumentType) -> Self {
        self.doc_types.push(t);
        self
    }
    pub fn link_type(mut self, l: LinkType) -> Self {
        self.link_types.push(l);
        self
    }
    pub fn on_commit(mut self, hook: impl CommitHook) -> Self {
        self.hooks.push(Arc::new(HookBox(Arc::new(hook))));
        self
    }
    /// Registers a Claude Code HTTP lifecycle hook served at `POST /v1/hooks/{event}`.
    ///
    /// Returning `Ok(None)` or `Ok(Some(HttpHookResponse::quiet()))` writes `{}`.
    /// Otherwise `HttpHookResponse::to_wire_json(&event, false)` is written directly as JSON
    /// (bypassing any REST success envelope).
    pub fn http_hook<F, Fut>(mut self, event: impl Into<String>, handler: F) -> Self
    where
        F: Fn(crate::RequestContext, HttpHookRequest) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = AppResult<Option<HttpHookResponse>>> + Send + 'static,
    {
        self.http_hooks.push(HttpHookEntry::new(event.into(), false, handler));
        self
    }
    /// Registers an async Claude Code HTTP lifecycle hook served at `POST /v1/hooks/{event}`.
    ///
    /// Same as [`Self::http_hook`], with `async_mode = true` so `block` is omitted on the wire.
    pub fn http_hook_async<F, Fut>(mut self, event: impl Into<String>, handler: F) -> Self
    where
        F: Fn(crate::RequestContext, HttpHookRequest) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = AppResult<Option<HttpHookResponse>>> + Send + 'static,
    {
        self.http_hooks.push(HttpHookEntry::new(event.into(), true, handler));
        self
    }
    /// Mounts a custom Axum [`axum::Router`] onto the server's HTTP listener alongside `/mcp`,
    /// `/v1/hooks/{event}`, and any REST handler routes.
    ///
    /// Use this when implementing a pre-existing external REST API contract (path parameters like
    /// `/api/tasks/{id}`, custom HTTP status codes `201`/`204`/`409`/`422`, custom headers such as
    /// `Authorization: Token <jwt>`, or custom JSON envelopes). Mounted routes run under the
    /// framework's OTLP tracing, structured request logging, metrics, and graceful shutdown.
    pub fn http_router<F>(mut self, build: F) -> Self
    where
        F: Fn(crate::rest::CustomHttpContext) -> axum::Router + Send + Sync + 'static,
    {
        self.custom_routers.push(Arc::new(build));
        self
    }
    pub fn lifecycle(mut self, l: impl AppLifecycle) -> Self {
        self.lifecycle = Some(Arc::new(LifecycleBox(Arc::new(l))));
        self
    }
    /// Registers the callback for [`crate::Notifier::emit`]. Register subscribe and
    /// unsubscribe handler instances with [`Self::tool`] or [`Self::tool_with_rest`].
    /// The callback receives the emitting request's context and the application's event.
    pub fn on_notification<E, F, Fut>(mut self, deliver: F) -> Self
    where
        E: Send + 'static,
        F: Fn(crate::RequestContext, E) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = AppResult<()>> + Send + 'static,
    {
        self.deliver = Some(erase_delivery(deliver));
        self
    }

    fn subscription_delivery<S: SubscriptionHandlers>(self, handlers: S) -> Self {
        let handlers = Arc::new(handlers);
        self.on_notification(move |ctx, event| {
            let handlers = Arc::clone(&handlers);
            async move { handlers.deliver(&ctx, event).await }
        })
    }

    /// Registers the subscribe and unsubscribe handlers (both exposed over REST and MCP with
    /// default routes `POST /v1/{H::NAME}` and MCP tool `{H::NAME}`) and `deliver`.
    pub fn subscriptions<S: SubscriptionHandlers>(mut self, s: S) -> Self {
        let sub = s.subscribe_handler();
        let unsub = s.unsubscribe_handler();
        self = self.tool(sub).tool(unsub);
        self.subscription_delivery(s)
    }
    /// Registers the subscribe and unsubscribe handlers with custom REST routes (still exposed
    /// over both REST and MCP) and `deliver`.
    pub fn subscriptions_with_rest<S: SubscriptionHandlers>(
        mut self,
        s: S,
        subscribe_route: (http::Method, &'static str),
        unsubscribe_route: (http::Method, &'static str),
    ) -> Self {
        let sub = s.subscribe_handler();
        let unsub = s.unsubscribe_handler();
        self = self
            .tool_with_rest(sub, subscribe_route.0, subscribe_route.1)
            .tool_with_rest(unsub, unsubscribe_route.0, unsubscribe_route.1);
        self.subscription_delivery(s)
    }
    /// Enables built-in durable SQLite-backed webhook subscription CRUD handlers
    /// (`register_webhook`, `list_webhooks`, `delete_webhook`), exposed over both REST
    /// (`POST /v1/register_webhook`, `POST /v1/list_webhooks`, `POST /v1/delete_webhook`) and MCP.
    ///
    /// Built-in durable webhooks are enabled **by default** in [`AppBuilder::new`]; this method is
    /// retained as a backwards-compatible idempotent builder call (and re-enables them after
    /// [`Self::without_webhooks`]). Programmatic webhook registration and
    /// [`crate::RequestContext::emit_event`] are always available on `RequestContext`,
    /// `HookContext`, `CustomHttpContext`, `StartContext`, and `Server`.
    pub fn with_webhooks(mut self) -> Self {
        self.enable_webhooks = true;
        self
    }
    /// Disables the built-in durable webhook management handlers (`register_webhook`,
    /// `list_webhooks`, `delete_webhook`) from REST and MCP exposure.
    ///
    /// Use this opt-out when an application intentionally hides webhook management tools or defines
    /// its own handlers with those names.
    pub fn without_webhooks(mut self) -> Self {
        self.enable_webhooks = false;
        self
    }
    /// Declares the type of the `app` configuration section.
    pub fn config_schema<C: DeserializeOwned + JsonSchema + Send + Sync + 'static>(self) -> Self {
        self.register_config::<C>(None)
    }

    /// Include resolved Serde values (including defaults) in `--print-effective-config`.
    /// Display uses fields declared by the input schema. Write-only values and ambiguous
    /// schema branches are masked. The configuration is deserialized exactly as for
    /// [`Self::config_schema`]; serialization is needed only when rendering the report.
    pub fn config_schema_with_effective_values<C>(self) -> Self
    where
        C: DeserializeOwned + serde::Serialize + JsonSchema + Send + Sync + 'static,
    {
        self.register_config::<C>(Some(|app| serde_json::to_value(app.downcast_ref::<C>()?).ok()))
    }

    fn register_config<C: DeserializeOwned + JsonSchema + Send + Sync + 'static>(
        mut self,
        serialize: Option<crate::config::SerializeAppConfig>,
    ) -> Self {
        fn parse<C: DeserializeOwned + Send + Sync + 'static>(v: serde_json::Value) -> Result<Arc<dyn std::any::Any + Send + Sync>, String> {
            serde_json::from_value::<C>(v).map(|c| Arc::new(c) as Arc<dyn std::any::Any + Send + Sync>).map_err(|e| e.to_string())
        }
        self.config = Some(AppConfigDecl { schema: schema_of::<C>(), parse: parse::<C>, serialize });
        self
    }

    /// Send server-wide guidance to MCP clients in the `initialize` result.
    /// The field is omitted by default.
    pub fn instructions(mut self, text: impl Into<String>) -> Self {
        self.instructions = Some(text.into());
        self
    }

    /// Enable the beta skills extension for registered skills. Off by default.
    pub fn skills_over_mcp(mut self) -> Self {
        self.skill_dirs.get_or_insert_with(Vec::new);
        self
    }

    /// Opt in and snapshot a directory containing SKILL.md at build time.
    pub fn skill_directory(self, path: impl Into<std::path::PathBuf>) -> Self {
        self.skill_directory_at("", path)
    }

    /// Publish under a URI prefix, for example "v2" for a second skill version.
    pub fn skill_directory_at(mut self, prefix: impl Into<String>, path: impl Into<std::path::PathBuf>) -> Self {
        self.skill_dirs.get_or_insert_with(Vec::new).push((prefix.into(), path.into()));
        self
    }

    /// Serve the configured plugin marketplace under `/marketplace`.
    pub fn marketplace(mut self, marketplace: crate::Marketplace) -> Self {
        self.marketplace = Some(marketplace);
        self
    }

    pub fn skill(mut self, s: Skill) -> Self {
        self.skills.push(s);
        self
    }
    /// Transform a source row during offline copy and verification, before target type conversion.
    pub fn db_copy_transform(mut self, db: &str, table: &str, transform: crate::db_copy::Transform) -> Self {
        self.copy_transforms.insert((db.to_owned(), table.to_owned()), transform);
        self
    }

    /// Publishes a non-skill MCP resource at `uri` (for example `emcp://openapi`); `read` builds the body on every
    /// `resources/read`. URIs are unique and may not use the `skill://` scheme.
    pub fn resource(mut self, uri: &'static str, name: &'static str, description: &'static str, mime: &'static str, read: impl Fn() -> String + Send + Sync + 'static) -> Self {
        self.resources.push(Resource { uri, name, description, mime, read: Arc::new(read) });
        self
    }
    /// Enables or disables the built-in API discovery tool, MCP resource, and OpenAPI REST document.
    /// Discovery is enabled by default.
    pub fn api_discovery(mut self, enabled: bool) -> Self {
        self.enable_api_discovery = enabled;
        self
    }
    pub fn telemetry_fields(mut self, fields: &[&'static str]) -> Self {
        self.telemetry_fields.extend_from_slice(fields);
        self
    }

    pub fn database_migrations(mut self, name: &str, steps: &[emcp_db::Migration]) -> Self {
        self.migrations.entry(name.to_owned()).or_default().extend_from_slice(steps);
        self
    }

    pub fn build(mut self) -> Result<App, BuildError> {
        for (name,steps) in &self.migrations {
            emcp_db::Migration::validate(steps).map_err(|e|BuildError::InvalidName(format!("database {name}: {e}")))?;
        }
        if self.enable_webhooks {
            self = self
                .tool(crate::events::RegisterWebhookHandler)
                .tool(crate::events::ListWebhooksHandler)
                .tool(crate::events::DeleteWebhookHandler);
        }
        let mut reg = Registry::default();
        let mut names = HashSet::new();
        let mut routes = HashSet::new();
        let mut tools = HashSet::new();
        for (tid, e) in self.handlers {
            if !names.insert(e.name) {
                return Err(BuildError::DuplicateHandler(e.name.into()));
            }
            if let Some((m, p)) = &e.rest_route {
                if p.starts_with("/_emcp") || !p.starts_with('/') || !routes.insert(format!("{m} {p}")) {
                    return Err(BuildError::DuplicateRoute(format!("{m} {p}")));
                }
                if *m == http::Method::GET || *m == http::Method::DELETE {
                    if let Some(field) = non_flat_field(&e.input_schema) {
                        return Err(BuildError::QueryInputNotFlat { handler: e.name.into(), field });
                    }
                }
            }
            if let Some(t) = &e.tool_name {
                if !tools.insert(t.clone()) {
                    return Err(BuildError::DuplicateTool(t.clone()));
                }
            }
            reg.push(tid, e);
        }
        if self.enable_api_discovery {
            if tools.contains("api_spec") {
                return Err(BuildError::DuplicateTool("api_spec".into()));
            }
            if routes.contains("GET /openapi.json") || routes.contains("GET /api/v1/openapi") {
                return Err(BuildError::DuplicateRoute("GET /openapi.json or GET /api/v1/openapi".into()));
            }
        }
        let mut collections = HashSet::new();
        let mut type_names = HashSet::new();
        for t in &self.doc_types {
            t.validate_store_fields()?;
            if !type_names.insert(t.name) {
                return Err(BuildError::InvalidName(format!("duplicate document type {}", t.name)));
            }
            collections.insert(t.collection);
        }
        for l in &self.link_types {
            for c in [l.from, l.to] {
                if !collections.contains(c) {
                    return Err(BuildError::UnknownDocumentType(c.into()));
                }
            }
        }
        let mut skill_names = HashSet::new();
        for s in &self.skills {
            if !is_kebab(s.name) {
                return Err(BuildError::InvalidSkillName(s.name.into()));
            }
            if !skill_names.insert(s.name) {
                return Err(BuildError::DuplicateSkill(s.name.into()));
            }
        }
        let skill_catalog = self.skill_dirs.map(|dirs| crate::skills::Catalog::build(&self.skills, dirs))
            .transpose()?.map(Arc::new);
        let mut resource_uris = HashSet::new();
        if self.enable_api_discovery {
            resource_uris.insert("emcp://openapi");
        }
        for r in &self.resources {
            if r.uri.starts_with("skill://") || !r.uri.contains("://") {
                return Err(BuildError::InvalidResourceUri(r.uri.into()));
            }
            if !resource_uris.insert(r.uri) {
                return Err(BuildError::DuplicateResource(r.uri.into()));
            }
        }
        for f in &self.telemetry_fields {
            if !is_snake(f) || FRAMEWORK_FIELDS.contains(f) {
                return Err(BuildError::InvalidTelemetryField((*f).into()));
            }
        }
        let mut http_hook_events = HashSet::new();
        for h in &self.http_hooks {
            if !is_store_name(&h.event) {
                return Err(BuildError::InvalidName(format!("http hook event {}", h.event)));
            }
            if !http_hook_events.insert(h.event.clone()) {
                return Err(BuildError::DuplicateHttpHook(h.event.clone()));
            }
        }
        Ok(App {
            identity: self.identity,
            copy_transforms: Arc::new(self.copy_transforms),
            migrations: Arc::new(self.migrations),
            registry: Arc::new(reg),
            doc_types: Arc::new(self.doc_types),
            link_types: Arc::new(self.link_types),
            hooks: Arc::new(self.hooks),
            authorizer: self.authorizer,
            rest_authenticator: self.rest_authenticator,
            mcp_observer: self.mcp_observer,
            http_hooks: Arc::new(self.http_hooks),
            custom_routers: Arc::new(self.custom_routers),
            deliver: self.deliver,
            lifecycle: self.lifecycle,
            config: self.config,
            instructions: self.instructions,
            marketplace: self.marketplace,
            skills: Arc::new(self.skills),
            skill_catalog,
            resources: Arc::new(self.resources),
            telemetry_fields: Arc::new(self.telemetry_fields),
            enable_api_discovery: self.enable_api_discovery,
        })
    }
}

/// First property of a GET/DELETE input schema that is not a scalar (or optional scalar).
fn non_flat_field(schema: &serde_json::Value) -> Option<String> {
    let props = schema.get("properties")?.as_object()?;
    for (k, v) in props {
        if !is_scalar_schema(schema, v) {
            return Some(k.clone());
        }
    }
    None
}

fn is_scalar_schema(root: &serde_json::Value, v: &serde_json::Value) -> bool {
    let scalar = |t: &str| matches!(t, "string" | "integer" | "number" | "boolean" | "null");
    if let Some(r) = v.get("$ref").and_then(|r| r.as_str()) {
        let name = r.trim_start_matches("#/$defs/");
        return root.get("$defs").and_then(|d| d.get(name)).is_some_and(|d| is_scalar_schema(root, d));
    }
    match v.get("type") {
        Some(serde_json::Value::String(t)) => scalar(t),
        Some(serde_json::Value::Array(ts)) => ts.iter().all(|t| t.as_str().is_some_and(scalar)),
        _ => {
            if let Some(alts) = v.get("anyOf").or_else(|| v.get("oneOf")).and_then(|a| a.as_array()) {
                return alts.iter().all(|a| is_scalar_schema(root, a));
            }
            v.get("enum").is_some() || v.get("const").is_some()
        }
    }
}
