//! # emcp — the Efficient MCP framework
//!
//! A Rust framework for one-process servers that serve the same typed handlers over REST and MCP
//! on one listener. The application registers handlers, document types, link types, commit hooks,
//! subscriptions, skills and an `app` configuration type on [`AppBuilder`]; the framework supplies
//! request context, one error envelope, a transactional SQLite document store, sessions,
//! post-commit hooks, webhooks, long-running tasks, configuration, telemetry and lifecycle.
//!
//! ```no_run
//! # use emcp::*;
//! fn main() -> std::process::ExitCode {
//!     let app = AppBuilder::new(AppIdentity {
//!         name: "my-app", version: "0.1.0", env_prefix: "MY_APP",
//!         config_file: "my-app.yaml", data_dir: "./data",
//!     }).build().expect("valid app");
//!     emcp::run(app)
//! }
//! ```
//!
//! Memory is managed deliberately (no garbage collector): every component documents what it
//! allocates, who owns it and when it is released, in its module docs.

mod auth;
mod gateway;
mod api_tokens;
mod operator_tokens;
pub mod paging;
pub use auth::{ApiTokenIdentity, Principal, AuthDecision, RestAuthOutcome, ToolCall};
pub use config::{AuthConfig, AuthMode, GatewayConfig};
mod app;
mod marketplace;
pub use marketplace::{Marketplace, Visibility};
mod config;
mod context;
mod error;
mod events;
mod handler;
mod api_discovery;
pub use api_discovery::ApiOperation;
mod hooks;
mod http_hooks;
mod mcp;
mod skills;
mod mcp_access;
mod metrics;
mod notify;
mod rest;
mod runtime;
mod db_copy;
pub use emcp_db as db;
mod sessions;
mod stream;
mod store;
mod tasks;
pub mod telemetry;

pub use stream::{EventFilter, EventStream, StoredEvent};
pub use emcp_db::Db;
pub use app::{App, AppBuilder, AppIdentity, AppLifecycle, BuildError, MissingHandler, Resource, Skill, StartContext};
pub use config::{ConfigError, ConfigSource, EffectiveConfig, FrameworkConfig};
pub use context::{Protocol, RequestContext, RequestId, SessionId, TraceParent};
pub use error::{AppError, AppResult, ErrorBody, ErrorCode, ErrorEnvelope, ErrorKind};
pub use events::{
    DeleteWebhookInput, DeleteWebhookOutput, EmitOutcome, ListWebhooksInput, ListWebhooksOutput, RegisterWebhookInput,
    WebhookSubscription, compute_hmac_sha256, webhook_signature,
};
pub use handler::{Completion, Handler, SessionUse, schema_of};
pub use hooks::{Change, ChangeSet, CommitCause, CommitHook, HookContext, HookError};
pub use http_hooks::{HttpHookRequest, HttpHookResponse};
pub use metrics::{Metrics, rss_bytes, rss_peak_bytes};
pub use notify::{Notifier, SubscriptionHandlers, WebhookResponse, WebhookTarget, Webhooks};
pub use rest::CustomHttpContext;
pub use runtime::{Server, StartupError, resolve_config, run, start};
#[cfg(feature = "fault-injection")]
#[doc(hidden)]
pub use runtime::FaultControl;
pub use sessions::Sessions;
pub use store::{
    Committed, Cursor, DocRef, Direction, Document, DocumentId, DocumentType, Filter, FilterOp, Link, LinkType, Order, Page, Query, Store,
    StoreError, StoreFault, Tx,
};
pub use tasks::{Spill, TaskId, TaskOutcome, TaskResult, TaskState, TaskStatus, TaskTicket};

/// Re-exports for applications: `axum` for custom HTTP routers, `tracing` for spans and events,
/// `http::Method` for exposures, `schemars`/`serde_json` for handler types, `url::Url` for webhook targets.
pub use axum;
pub use http::{self, Method};
pub use schemars::{self, JsonSchema};
pub use serde_json::{self, Value, json};
pub use tracing;
pub use url::{self, Url};

/// Switches the process-wide "store open fails" fault (test kit only).
#[cfg(feature = "fault-injection")]
#[doc(hidden)]
pub fn set_open_fault(on: bool) {
    store::OPEN_FAULT.store(on, std::sync::atomic::Ordering::SeqCst);
}

/// MCP wire result accepted by [`Handler::mcp_result`].
pub use rmcp::model::CallToolResult as McpToolResult;

/// JSON-RPC error accepted by [`Handler::mcp_protocol_error`].
pub use rmcp::ErrorData as McpProtocolError;
