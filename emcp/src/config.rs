//! Configuration: YAML file + `<P>__SECTION__KEY` environment overrides + built-in defaults,
//! validated as a whole before any listener binds.
//!
//! Memory: the effective configuration is parsed once at startup and shared read-only (`Arc`) for
//! the process lifetime. The typed `app` section is deserialized once into the declared type.

use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};
use std::any::Any;
use std::collections::{BTreeMap, BTreeSet};
use std::path::PathBuf;
use std::sync::Arc;

macro_rules! section {
    ($name:ident { $($(#[$attr:meta])* $field:ident : $ty:ty = $def:expr),* $(,)? }) => {
        #[derive(Debug, Clone, Serialize, Deserialize, PartialEq, schemars::JsonSchema)]
        #[serde(deny_unknown_fields, default)]
        pub struct $name { $( $(#[$attr])* pub $field: $ty),* }
        impl Default for $name { fn default() -> Self { $name { $($field: $def),* } } }
    };
}

fn audience_values<'de, D: serde::Deserializer<'de>>(d: D) -> Result<Vec<String>, D::Error> {
    #[derive(Deserialize)]
    #[serde(untagged)]
    enum Input { One(String), Many(Vec<String>) }
    Ok(match Input::deserialize(d)? {
        Input::One(s) if s.is_empty() => vec![],
        Input::One(s) => vec![s],
        Input::Many(v) => v,
    })
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(rename_all = "lowercase")]
pub enum AuthMode {
    Required,
    Optional,
}

section!(ApiTokenConfig { enabled: bool = false, max_lifetime: Option<u64> = None, default_lifetime: Option<u64> = None, prefix: String = "emcp_pat_".into() });
section!(BrokerConfig { enabled: bool = false, display_name: Option<String> = None, client_id: Option<String> = None, client_secret_env: Option<String> = None });
section!(GatewayConfig {
    enabled: bool = false, hop_token_file: String = String::new(),
    subject_claim: String = "sub".into(), identity_issuer: String = String::new(),
    revocations_file: String = String::new()
});
section!(AuthConfig { gateway: GatewayConfig = Default::default(), broker: BrokerConfig = Default::default(), api_tokens: ApiTokenConfig = Default::default(), mode: AuthMode = AuthMode::Required, default_user: String = "local".into(), enabled: bool = false, issuer: String = String::new(), provider: String = String::new(), authkit_domain: String = String::new(),
    #[serde(deserialize_with = "audience_values")] audience: Vec<String> = vec![],
    jwks_url: String = String::new(), resource: String = String::new(), scopes_supported: Vec<String> = vec![],
    required_scopes: Vec<String> = vec![], algorithms: Vec<String> = vec!["RS256".into(), "ES256".into()],
    clock_skew_secs: u64 = 60, jwks_cache_secs: u64 = 600, protect: Vec<String> = vec!["mcp".into(), "rest".into()] });
section!(RestConfig { bind: String = "127.0.0.1:8080".into() });
section!(ContextConfig { metadata_headers: Vec<String> = vec![] });
// session_mode: "legacy" keeps rmcp transport sessions (Mcp-Session-Id, in memory, needed for GET /mcp push);
// "stateless" serves every request on its own (blue-green prototype, EMCP-T-BLUEGREEN).
section!(McpConfig { path: String = "/mcp".into(), session_mode: String = "legacy".into(),
    allowed_hosts: Vec<String> = vec![], allowed_origins: Vec<String> = vec![] });
section!(ServerConfig { rest: RestConfig = Default::default(), context: ContextConfig = Default::default(),
    mcp: McpConfig = Default::default(), max_body_bytes: u64 = 4 * 1024 * 1024 });
section!(CacheConfig { max_bytes: u64 = 32 * 1024 * 1024 });
section!(SqliteConfig { cache_kib: u64 = 2000 });
section!(QueryConfig { max_limit: u64 = 1000 });
#[derive(Clone, PartialEq, Deserialize, schemars::JsonSchema)]
#[serde(transparent)]
pub struct StorageUrl(String);
impl StorageUrl { pub(crate) fn as_str(&self) -> &str { &self.0 } }
impl std::fmt::Debug for StorageUrl {
    fn fmt(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result { f.write_str("[redacted]") }
}
impl Serialize for StorageUrl {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> { serializer.serialize_str("********") }
}
#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(rename_all="lowercase")]
pub enum Backend { Sqlite, Postgres }
section!(StorageConfig { backend: Backend = Backend::Sqlite, #[schemars(extend("writeOnly" = true))] url: Option<StorageUrl> = None, path: Option<String> = None, readers: u64 = 4, busy_timeout: u64 = 5000,
    cache: CacheConfig = Default::default(), sqlite: SqliteConfig = Default::default(), query: QueryConfig = Default::default() });
section!(LogConfig { level: String = "info".into(), format: String = "json".into() });
section!(OtlpConfig { endpoint: Option<String> = None, headers: Option<BTreeMap<String, String>> = None });
section!(TelemetryQueueConfig { max_spans: u64 = 2048 });
section!(ExportConfig { timeout: u64 = 10000 });
section!(MetricsConfig { interval: u64 = 60000 });
section!(TelemetryConfig { log: LogConfig = Default::default(), otlp: OtlpConfig = Default::default(),
    queue: TelemetryQueueConfig = Default::default(), export: ExportConfig = Default::default(),
    redact_payloads: bool = true, metrics: MetricsConfig = Default::default() });
section!(HookQueueConfig { capacity: u64 = 1024 });
section!(CallbackConfig { timeout: u64 = 30000 });
section!(HooksConfig { queue: HookQueueConfig = Default::default(), callback: CallbackConfig = Default::default(), max_chain_depth: u64 = 4 });
// drain: after SIGTERM, keep serving this long (ms) while /_emcp/health answers 503 "draining", so a proxy or
// the other colour of a blue-green pair can flip traffic away before the listener closes. 0 = no drain.
section!(ShutdownConfig { grace: u64 = 10000, drain: u64 = 0 });
section!(WebhooksConfig { timeout: u64 = 10000, max_in_flight: u64 = 64, max_body_bytes: u64 = 1024 * 1024 });
section!(WaitConfig { max: u64 = 60000 });
section!(SpillConfig { threshold_bytes: u64 = 256 * 1024, dir: Option<String> = None });
section!(EventRetentionConfig { max_events: u64 = 10000, max_age: u64 = 3600000 });
// keep_alive: SSE comment interval (ms); poll: how often a process looks for events another process on the same file wrote (ms).
section!(EventStreamConfig { retention: EventRetentionConfig = Default::default(), keep_alive: u64 = 15000, poll: u64 = 150 });
section!(TasksConfig { max_active: u64 = 64, retention: u64 = 900000, wait: WaitConfig = Default::default(), spill: SpillConfig = Default::default() });

/// The framework sections of the effective configuration.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Default, schemars::JsonSchema)]
#[serde(deny_unknown_fields, default)]
pub struct FrameworkConfig {
    pub auth: AuthConfig,
    pub server: ServerConfig,
    pub storage: StorageConfig,
    pub telemetry: TelemetryConfig,
    pub hooks: HooksConfig,
    pub shutdown: ShutdownConfig,
    pub webhooks: WebhooksConfig,
    pub tasks: TasksConfig,
    pub event_stream: EventStreamConfig,
}

/// One configuration problem, with the key and where its value came from.
#[derive(Debug, Clone, PartialEq)]
pub enum ConfigError {
    FileNotFound { path: String },
    Parse { path: String, line: usize, column: usize, reason: String },
    UnknownKey { key: String, source: String },
    Invalid { key: String, source: String, reason: String },
}
impl std::fmt::Display for ConfigError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            ConfigError::FileNotFound { path } => write!(f, "config file not found: {path}"),
            ConfigError::Parse { path, line, column, reason } => write!(f, "{path}:{line}:{column}: {reason}"),
            ConfigError::UnknownKey { key, source } => write!(f, "unknown key {key} (from {source})"),
            ConfigError::Invalid { key, source, reason } => write!(f, "invalid {key} (from {source}): {reason}"),
        }
    }
}

pub(crate) type SerializeAppConfig = fn(&dyn Any) -> Option<Value>;

/// The declared `app` section type, type-erased.
#[derive(Clone)]
pub(crate) struct AppConfigDecl {
    pub schema: Value,
    pub parse: fn(Value) -> Result<Arc<dyn Any + Send + Sync>, String>,
    pub serialize: Option<SerializeAppConfig>,
}

/// Where configuration comes from: command line, environment and the working directory.
#[derive(Clone, Default)]
pub struct ConfigSource {
    /// `--config <path>`.
    pub explicit_file: Option<PathBuf>,
    /// Environment variables (normally `std::env::vars()`).
    pub env: BTreeMap<String, String>,
    /// Directory used for the default `./<config_file>` and relative data paths.
    pub cwd: PathBuf,
    /// Extra YAML applied below the file (used by the test kit for test defaults).
    pub base_yaml: Option<String>,
}

impl std::fmt::Debug for ConfigSource {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ConfigSource").field("explicit_file", &self.explicit_file)
            .field("cwd", &self.cwd).finish_non_exhaustive()
    }
}

/// The validated effective configuration.
#[derive(Clone)]
pub struct EffectiveConfig {
    pub framework: FrameworkConfig,
    /// The raw `app` section after overrides (`{}` if absent).
    pub app_raw: Value,
    pub(crate) app: Option<Arc<dyn Any + Send + Sync>>,
    /// Dotted key -> source (`default`, `file:<path>`, `env:<VAR>`, `test`).
    pub sources: BTreeMap<String, String>,
    pub storage_path: PathBuf,
    pub spill_dir: PathBuf,
    /// The app's data directory (`AppIdentity::data_dir` under the working directory).
    pub data_dir: PathBuf,
    secret_keys: Vec<String>,
    display_decl: Option<AppConfigDecl>,
}

fn set_path(root: &mut Value, path: &[String], v: Value) {
    let mut cur = root;
    for (i, k) in path.iter().enumerate() {
        if !cur.is_object() {
            *cur = Value::Object(Map::new());
        }
        let m = cur.as_object_mut().unwrap();
        if i == path.len() - 1 {
            m.insert(k.clone(), v);
            return;
        }
        cur = m.entry(k.clone()).or_insert_with(|| Value::Object(Map::new()));
    }
}

fn merge(dst: &mut Value, src: Value) {
    match (dst, src) {
        (Value::Object(d), Value::Object(s)) => {
            for (k, v) in s {
                match d.get_mut(&k) {
                    Some(dv) if dv.is_object() && v.is_object() => merge(dv, v),
                    _ => {
                        d.insert(k, v);
                    }
                }
            }
        }
        (d, s) => *d = s,
    }
}

fn leaves(prefix: &str, v: &Value, out: &mut Vec<(String, Value)>) {
    match v {
        Value::Object(m) if !m.is_empty() => {
            for (k, x) in m {
                let p = if prefix.is_empty() { k.clone() } else { format!("{prefix}.{k}") };
                leaves(&p, x, out);
            }
        }
        _ => out.push((prefix.to_string(), v.clone())),
    }
}

/// Paths in `v` that the known tree `known` does not define. A known leaf (scalar, list, null or
/// empty map) accepts anything below it.
fn unknown_keys(prefix: &str, v: &Value, known: &Value, out: &mut Vec<String>) {
    let (Value::Object(m), Value::Object(k)) = (v, known) else { return };
    if k.is_empty() {
        return;
    }
    for (key, x) in m {
        let p = if prefix.is_empty() { key.clone() } else { format!("{prefix}.{key}") };
        match k.get(key) {
            None => out.push(p),
            Some(kv) => unknown_keys(&p, x, kv, out),
        }
    }
}

fn yaml_to_json(path: &str, text: &str) -> Result<Value, ConfigError> {
    if text.trim().is_empty() {
        return Ok(Value::Object(Map::new()));
    }
    let y: serde_yaml_ng::Value = serde_yaml_ng::from_str(text).map_err(|e| {
        let (line, column) = e.location().map(|l| (l.line(), l.column())).unwrap_or((0, 0));
        ConfigError::Parse { path: path.to_string(), line, column, reason: e.to_string() }
    })?;
    let j = serde_json::to_value(y).map_err(|e| ConfigError::Parse { path: path.to_string(), line: 0, column: 0, reason: e.to_string() })?;
    match j {
        Value::Null => Ok(Value::Object(Map::new())),
        Value::Object(_) => Ok(j),
        _ => Err(ConfigError::Parse { path: path.to_string(), line: 1, column: 1, reason: "top level must be a mapping".into() }),
    }
}

fn range(errs: &mut Vec<ConfigError>, src: &BTreeMap<String, String>, key: &str, v: u64, lo: u64, hi: u64) {
    if v < lo || v > hi {
        errs.push(ConfigError::Invalid { key: key.into(), source: source_of(src, key), reason: format!("must be {lo}..={hi}") });
    }
}
fn source_of(src: &BTreeMap<String, String>, key: &str) -> String {
    src.get(key).cloned().unwrap_or_else(|| "default".into())
}

/// JSON-pointer-ish instance path to dotted key.
fn pointer_to_dotted(p: &str) -> String {
    p.trim_start_matches('/').replace('/', ".")
}

fn write_only_paths(schema: &Value, prefix: &str, out: &mut Vec<String>) {
    let root = schema;
    fn resolve<'a>(root: &'a Value, s: &'a Value) -> &'a Value {
        if let Some(r) = s.get("$ref").and_then(|r| r.as_str()) {
            if let Some(name) = r.strip_prefix("#/$defs/") {
                if let Some(d) = root.get("$defs").and_then(|d| d.get(name)) {
                    return d;
                }
            }
        }
        s
    }
    fn walk(root: &Value, s: &Value, prefix: &str, out: &mut Vec<String>) {
        let s = resolve(root, s);
        if s.get("writeOnly") == Some(&Value::Bool(true)) {
            out.push(prefix.to_string());
        }
        if let Some(props) = s.get("properties").and_then(|p| p.as_object()) {
            for (k, v) in props {
                walk(root, v, &format!("{prefix}.{k}"), out);
            }
        }
    }
    walk(root, root, prefix, out);
}

pub(crate) fn resolve(
    identity: &crate::app::AppIdentity,
    src: &ConfigSource,
    app_decl: Option<&AppConfigDecl>,
) -> Result<EffectiveConfig, Vec<ConfigError>> {
    let mut sources: BTreeMap<String, String> = BTreeMap::new();
    let mut tree = Value::Object(Map::new());
    if let Some(base) = &src.base_yaml {
        let b = yaml_to_json("<test defaults>", base).map_err(|e| vec![e])?;
        let mut ls = vec![];
        leaves("", &b, &mut ls);
        for (k, _) in ls {
            sources.insert(k, "test".into());
        }
        merge(&mut tree, b);
    }
    let prefix = identity.env_prefix;
    let file = match (&src.explicit_file, src.env.get(&format!("{prefix}__CONFIG"))) {
        (Some(p), _) => Some((src.cwd.join(p), true)),
        (None, Some(p)) => Some((src.cwd.join(p), true)),
        (None, None) => {
            let p = src.cwd.join(identity.config_file);
            p.exists().then_some((p, false))
        }
    };
    if let Some((path, explicit)) = &file {
        match std::fs::read_to_string(path) {
            Ok(text) => {
                let shown = path.display().to_string();
                let f = yaml_to_json(&shown, &text).map_err(|e| vec![e])?;
                let mut ls = vec![];
                leaves("", &f, &mut ls);
                for (k, _) in ls {
                    sources.insert(k, format!("file:{shown}"));
                }
                merge(&mut tree, f);
            }
            Err(_) if *explicit => return Err(vec![ConfigError::FileNotFound { path: path.display().to_string() }]),
            Err(_) => {}
        }
    }
    let env_prefix = format!("{prefix}__");
    for (k, v) in &src.env {
        let Some(rest) = k.strip_prefix(&env_prefix) else { continue };
        if rest == "CONFIG" || rest.is_empty() {
            continue;
        }
        let path: Vec<String> = rest.split("__").map(|s| s.to_ascii_lowercase()).collect();
        let parsed: Value = serde_yaml_ng::from_str::<serde_yaml_ng::Value>(v)
            .ok()
            .and_then(|y| serde_json::to_value(y).ok())
            .unwrap_or_else(|| Value::String(v.clone()));
        let dotted = path.join(".");
        sources.insert(dotted, format!("env:{k}"));
        set_path(&mut tree, &path, parsed);
    }

    let mut errs = vec![];
    let mut obj = tree.as_object().cloned().unwrap_or_default();
    let app_raw = obj.remove("app").unwrap_or(Value::Object(Map::new()));
    let fw_raw = Value::Object(obj);
    let known = serde_json::to_value(FrameworkConfig::default()).unwrap();
    let mut unknown = vec![];
    unknown_keys("", &fw_raw, &known, &mut unknown);
    for k in unknown {
        let source = sources.iter().find(|(s, _)| s.starts_with(&k)).map(|(_, v)| v.clone()).unwrap_or_else(|| "file".into());
        errs.push(ConfigError::UnknownKey { key: k, source });
    }
    let mut framework = FrameworkConfig::default();
    if errs.is_empty() {
        match serde_json::from_value::<FrameworkConfig>(fw_raw) {
            Ok(f) => framework = f,
            Err(e) => {
                // Find which leaf failed: try each leaf against the defaults.
                let mut ls = vec![];
                leaves("", &tree, &mut ls);
                let mut found = false;
                for (k, v) in ls.into_iter().filter(|(k, _)| !k.starts_with("app")) {
                    let mut t = serde_json::to_value(FrameworkConfig::default()).unwrap();
                    let path: Vec<String> = k.split('.').map(String::from).collect();
                    set_path(&mut t, &path, v);
                    if let Err(e2) = serde_json::from_value::<FrameworkConfig>(t) {
                        found = true;
                        errs.push(ConfigError::Invalid { key: k.clone(), source: source_of(&sources, &k), reason: e2.to_string() });
                    }
                }
                if !found {
                    errs.push(ConfigError::Invalid { key: "<root>".into(), source: "file".into(), reason: e.to_string() });
                }
            }
        }
    }
    let auth = &mut framework.auth;
    if auth.provider == "workos" && auth.issuer.is_empty() {
        if url::Host::parse(&auth.authkit_domain).is_ok() && auth.authkit_domain.bytes().all(|c| c.is_ascii_alphanumeric() || matches!(c, b'.' | b'-')) {
            auth.issuer = format!("https://{}", auth.authkit_domain);
        } else {
            errs.push(ConfigError::Invalid { key: "auth.authkit_domain".into(), source: source_of(&sources, "auth.authkit_domain"), reason: "expected an AuthKit hostname".into() });
        }
    } else if !matches!(auth.provider.as_str(), "" | "workos") {
        errs.push(ConfigError::Invalid { key: "auth.provider".into(), source: source_of(&sources, "auth.provider"), reason: "unknown provider (supported preset: workos)".into() });
    }
    if let Some(name) = &mut auth.broker.display_name {
        if name.trim().is_empty() {
            errs.push(ConfigError::Invalid { key: "auth.broker.display_name".into(), source: source_of(&sources, "auth.broker.display_name"), reason: "expected a nonempty display name".into() });
        } else {
            *name = name.trim().to_owned();
        }
    }
    if auth.broker.enabled {
        if !auth.enabled || auth.provider != "workos" || crate::broker_upstream::metadata_document(auth, "EMCP").is_none() {
            errs.push(ConfigError::Invalid { key:"auth.broker.enabled".into(), source:source_of(&sources,"auth.broker.enabled"), reason:"requires enabled WorkOS authentication and a public HTTPS resource".into() });
        }
        if auth.scopes_supported.is_empty() {
            auth.scopes_supported = ["openid","profile","email","offline_access"].map(String::from).to_vec();
        }
    }
    if auth.api_tokens.prefix != "emcp_pat_" {
        errs.push(ConfigError::Invalid { key: "auth.api_tokens.prefix".into(), source: source_of(&sources,"auth.api_tokens.prefix"), reason: "prefix must be emcp_pat_".into() });
    }
    if auth.default_user.trim().is_empty() {
        errs.push(ConfigError::Invalid { key: "auth.default_user".into(), source: source_of(&sources, "auth.default_user"), reason: "expected a nonempty subject".into() });
    }
    if auth.audience.is_empty() && !auth.resource.is_empty() {
        auth.audience.push(auth.resource.clone());
    }
    if let Err((key, reason)) = crate::gateway::validate(auth) {
        errs.push(ConfigError::Invalid { key: key.into(), source: source_of(&sources, key), reason: reason.into() });
    }
    if framework.auth.enabled {
        for (key, reason) in crate::auth::config_errors(&framework.auth) {
            errs.push(ConfigError::Invalid { key: key.into(), source: source_of(&sources, key), reason: reason.into() });
        }
    }
    if let Err((key, reason)) = crate::mcp_access::resolve(&mut framework.server.mcp, &framework.auth.resource) {
        errs.push(ConfigError::Invalid { key: key.into(), source: source_of(&sources, key), reason: reason.into() });
    }
    // Ranges.
    let f = &framework;
    let s = &sources;
    if f.server.rest.bind.parse::<std::net::SocketAddr>().is_err() {
        errs.push(ConfigError::Invalid { key: "server.rest.bind".into(), source: source_of(s, "server.rest.bind"), reason: "must be host:port".into() });
    }
    if !matches!(f.server.mcp.session_mode.as_str(), "legacy" | "stateless") {
        errs.push(ConfigError::Invalid { key: "server.mcp.session_mode".into(), source: source_of(s, "server.mcp.session_mode"), reason: "must be \"legacy\" or \"stateless\"".into() });
    }
    if !f.server.mcp.path.starts_with('/') || f.server.mcp.path.starts_with("/_emcp") {
        errs.push(ConfigError::Invalid { key: "server.mcp.path".into(), source: source_of(s, "server.mcp.path"), reason: "must be absolute and not under /_emcp".into() });
    }
    range(&mut errs, s, "server.max_body_bytes", f.server.max_body_bytes, 1, 67108864);
    if f.storage.backend == Backend::Postgres && f.storage.url.as_ref().is_none_or(|u| u.as_str().is_empty()) {
        errs.push(ConfigError::Invalid { key: "storage.url".into(), source: source_of(s,"storage.url"), reason:"required for postgres".into() });
    }
    range(&mut errs, s, "storage.readers", f.storage.readers, 1, 64);
    range(&mut errs, s, "storage.busy_timeout", f.storage.busy_timeout, 0, 60000);
    range(&mut errs, s, "storage.cache.max_bytes", f.storage.cache.max_bytes, 0, 1073741824);
    range(&mut errs, s, "storage.sqlite.cache_kib", f.storage.sqlite.cache_kib, 256, 262144);
    range(&mut errs, s, "storage.query.max_limit", f.storage.query.max_limit, 1, 10000);
    if !["error", "warn", "info", "debug", "trace"].contains(&f.telemetry.log.level.as_str()) {
        errs.push(ConfigError::Invalid { key: "telemetry.log.level".into(), source: source_of(s, "telemetry.log.level"), reason: "error|warn|info|debug|trace".into() });
    }
    if !["json", "text"].contains(&f.telemetry.log.format.as_str()) {
        errs.push(ConfigError::Invalid { key: "telemetry.log.format".into(), source: source_of(s, "telemetry.log.format"), reason: "json|text".into() });
    }
    if let Some(e) = &f.telemetry.otlp.endpoint {
        if !(e.starts_with("http://") || e.starts_with("https://")) || url::Url::parse(e).is_err() {
            errs.push(ConfigError::Invalid { key: "telemetry.otlp.endpoint".into(), source: source_of(s, "telemetry.otlp.endpoint"), reason: "must be an http(s) URL".into() });
        }
    }
    range(&mut errs, s, "telemetry.queue.max_spans", f.telemetry.queue.max_spans, 64, 65536);
    range(&mut errs, s, "telemetry.export.timeout", f.telemetry.export.timeout, 100, 60000);
    range(&mut errs, s, "telemetry.metrics.interval", f.telemetry.metrics.interval, 1000, 3600000);
    if !f.telemetry.redact_payloads && !cfg!(feature = "diagnostics-unredacted") {
        errs.push(ConfigError::Invalid { key: "telemetry.redact_payloads".into(), source: source_of(s, "telemetry.redact_payloads"), reason: "false requires the diagnostics-unredacted feature".into() });
    }
    range(&mut errs, s, "hooks.queue.capacity", f.hooks.queue.capacity, 1, 65536);
    range(&mut errs, s, "hooks.callback.timeout", f.hooks.callback.timeout, 1, 600000);
    range(&mut errs, s, "hooks.max_chain_depth", f.hooks.max_chain_depth, 0, 16);
    range(&mut errs, s, "shutdown.grace", f.shutdown.grace, 0, 300000);
    range(&mut errs, s, "shutdown.drain", f.shutdown.drain, 0, 300000);
    range(&mut errs, s, "event_stream.retention.max_events", f.event_stream.retention.max_events, 64, 10000000);
    range(&mut errs, s, "event_stream.retention.max_age", f.event_stream.retention.max_age, 1000, 604800000);
    range(&mut errs, s, "event_stream.keep_alive", f.event_stream.keep_alive, 100, 600000);
    range(&mut errs, s, "event_stream.poll", f.event_stream.poll, 20, 10000);
    range(&mut errs, s, "webhooks.timeout", f.webhooks.timeout, 100, 120000);
    range(&mut errs, s, "webhooks.max_in_flight", f.webhooks.max_in_flight, 1, 4096);
    range(&mut errs, s, "webhooks.max_body_bytes", f.webhooks.max_body_bytes, 1, 16777216);
    range(&mut errs, s, "tasks.max_active", f.tasks.max_active, 1, 4096);
    range(&mut errs, s, "tasks.retention", f.tasks.retention, 1000, 86400000);
    range(&mut errs, s, "tasks.wait.max", f.tasks.wait.max, 0, 600000);
    range(&mut errs, s, "tasks.spill.threshold_bytes", f.tasks.spill.threshold_bytes, 1024, 67108864);

    // The app section.
    let mut app = None;
    let mut secret_keys = vec!["telemetry.otlp.headers".to_string(), "storage.url".to_string()];
    match app_decl {
        None => {
            if app_raw.as_object().is_some_and(|m| !m.is_empty()) {
                errs.push(ConfigError::UnknownKey { key: "app".into(), source: source_of(s, "app") });
            }
        }
        Some(decl) => {
            write_only_paths(&decl.schema, "app", &mut secret_keys);
            match jsonschema::validator_for(&decl.schema) {
                Err(e) => errs.push(ConfigError::Invalid { key: "app".into(), source: "schema".into(), reason: e.to_string() }),
                Ok(v) => {
                    let mut bad = false;
                    for e in v.iter_errors(&app_raw) {
                        bad = true;
                        let mut key = format!("app{}", if e.instance_path().to_string().is_empty() { String::new() } else { format!(".{}", pointer_to_dotted(&e.instance_path().to_string())) });
                        if let jsonschema::error::ValidationErrorKind::AdditionalProperties { unexpected } = e.kind() {
                            key = format!("{key}.{}", unexpected.join(","));
                        }
                        errs.push(ConfigError::Invalid { key: key.clone(), source: source_of(s, &key), reason: format!("violates {}", e.kind().keyword()) });
                    }
                    if !bad {
                        match (decl.parse)(app_raw.clone()) {
                            Ok(a) => app = Some(a),
                            Err(r) => errs.push(ConfigError::Invalid { key: "app".into(), source: source_of(s, "app"), reason: r }),
                        }
                    }
                }
            }
        }
    }
    if !errs.is_empty() {
        return Err(errs);
    }
    let data_dir = src.cwd.join(identity.data_dir);
    let storage_path = f.storage.path.as_ref().map(|p| src.cwd.join(p)).unwrap_or_else(|| data_dir.join(format!("{}.sqlite3", identity.name)));
    let spill_dir = f.tasks.spill.dir.as_ref().map(|p| src.cwd.join(p)).unwrap_or_else(|| data_dir.join("spill"));
    let display_decl = app_decl.filter(|decl| decl.serialize.is_some()).cloned();
    Ok(EffectiveConfig { framework, app_raw, app, sources, storage_path, spill_dir, data_dir, secret_keys, display_decl })
}

/// Project a serialized configuration onto the input schema. A custom serializer can
/// emit extra properties. Only show declared properties, and apply masking inside arrays too.
fn display_app_value(value: &Value, schema: &Value) -> Value {
    if value.is_null() {
        return Value::Null;
    }
    let masked = || Value::String("********".into());
    if schema.get("writeOnly") == Some(&Value::Bool(true)) {
        return masked();
    }
    // For Option<T>, Schemars may use anyOf(T, null). Ambiguous branches, nested
    // references and conditionals can carry different redaction rules.
    if let Some(options) = schema.get("anyOf").and_then(Value::as_array) {
        let non_null: Vec<_> = options.iter()
            .filter(|s| s.get("type").and_then(Value::as_str) != Some("null"))
            .collect();
        let only_annotations = schema.as_object().is_some_and(|m| {
            m.keys().all(|k| matches!(k.as_str(), "anyOf" | "default" | "description" | "title"))
        });
        return match non_null.as_slice() {
            [branch] if only_annotations => display_app_value(value, branch),
            _ => masked(),
        };
    }
    if ["$ref", "$dynamicRef", "allOf", "oneOf", "if", "then", "else", "not", "dependentSchemas", "patternProperties", "prefixItems", "contains"]
        .iter().any(|k| schema.get(*k).is_some())
    {
        return masked();
    }
    match value {
        Value::Object(fields) => {
            let mut shown = Map::new();
            if let Some(props) = schema.get("properties").and_then(Value::as_object) {
                for (key, child_schema) in props {
                    if let Some(child) = fields.get(key) {
                        shown.insert(key.clone(), display_app_value(child, child_schema));
                    }
                }
            }
            Value::Object(shown)
        }
        Value::Array(items) => match schema.get("items") {
            Some(child_schema) => Value::Array(items.iter().map(|v| display_app_value(v, child_schema)).collect()),
            None => masked(),
        },
        scalar => scalar.clone(),
    }
}

impl EffectiveConfig {
    /// Every effective value with its source, secrets masked (`--print-effective-config`).
    pub fn render(&self) -> String {
        let mut tree = serde_json::to_value(&self.framework).unwrap();
        if self.framework.auth.api_tokens == ApiTokenConfig::default() {
            tree["auth"].as_object_mut().unwrap().remove("api_tokens");
        }
        let mut display_warning = "";
        tree["app"] = match (&self.display_decl, &self.app) {
            (Some(decl), Some(app)) => {
                let value = decl.serialize.and_then(|serialize| serialize(app.as_ref()));
                if value.is_none() {
                    display_warning = "# Could not serialize resolved application configuration; showing supplied app fields.\n";
                }
                display_app_value(value.as_ref().unwrap_or(&self.app_raw), &decl.schema)
            }
            _ => self.app_raw.clone(),
        };
        tree["storage"]["path"] = Value::String(self.storage_path.display().to_string());
        tree["tasks"]["spill"]["dir"] = Value::String(self.spill_dir.display().to_string());
        let mut ls = vec![];
        leaves("", &tree, &mut ls);
        // A file or environment variable may supply an entire object. Only the
        // leaves actually present in that input inherit its source; serde can add
        // sibling fields while deserializing the object.
        let mut supplied = Vec::new();
        if self.display_decl.is_some() {
            leaves("app", &self.app_raw, &mut supplied);
        }
        let supplied: BTreeSet<String> = supplied.into_iter().map(|(key, _)| key).collect();
        let mut out = String::from(display_warning);
        for (k, v) in ls {
            let secret = self.secret_keys.iter().any(|s| k == *s || k.starts_with(&format!("{s}.")));
            let shown = if secret && !v.is_null() { "\"********\"".to_string() } else { v.to_string() };
            let resolved_default = self.display_decl.is_some() && k.starts_with("app.")
                && !supplied.contains(&k);
            let src = if resolved_default { "default" } else {
                self.sources.iter().filter(|(s, _)| k == **s || k.starts_with(&format!("{s}.")))
                    .max_by_key(|(s, _)| s.len()).map(|(_, v)| v.as_str()).unwrap_or("default")
            };
            out.push_str(&format!("{k} = {shown}  # {src}\n"));
        }
        out
    }
    /// Dotted keys treated as secrets (masked; never logged).
    pub fn secret_keys(&self) -> &[String] {
        &self.secret_keys
    }
}
