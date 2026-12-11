//! The subscription hook point and outbound webhooks.
//!
//! The framework keeps no subscriber registry, cursor, acknowledgement or replay state. The
//! application owns all of that.
//!
//! Memory: the notifier holds one `Arc` to the registered deliver function for the process
//! lifetime. Webhooks share one HTTP client; at most `webhooks.max_in_flight` request bodies are
//! held at once.

use crate::context::RequestContext;
use crate::error::{AppError, AppResult};
use crate::handler::Handler;
use crate::metrics::Counters;
use futures::future::BoxFuture;
use http::{HeaderName, HeaderValue};
use serde::Serialize;
use serde_json::json;
use std::any::Any;
use std::future::Future;
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::{Duration, Instant};
use tracing::Instrument;

/// The application's subscription implementation: subscribe/unsubscribe handlers (exposed like
/// any handler) and its delivery function.
///
/// The framework asks for the two handler instances once, at `AppBuilder::subscriptions`.
pub trait SubscriptionHandlers: Send + Sync + 'static {
    type Subscribe: Handler;
    type Unsubscribe: Handler;
    type Event: Send + 'static;
    /// The subscribe handler instance to register.
    fn subscribe_handler(&self) -> Self::Subscribe;
    /// The unsubscribe handler instance to register.
    fn unsubscribe_handler(&self) -> Self::Unsubscribe;
    /// Delivers one application event (typically with `ctx.webhooks().post(..)`).
    fn deliver(&self, ctx: &RequestContext, event: Self::Event) -> impl Future<Output = AppResult<()>> + Send;
}

pub(crate) type ErasedDeliver = dyn Fn(RequestContext, Box<dyn Any + Send>) -> BoxFuture<'static, AppResult<()>> + Send + Sync;

pub(crate) fn erase_delivery<E, F, Fut>(deliver: F) -> Arc<ErasedDeliver>
where
    E: Send + 'static,
    F: Fn(RequestContext, E) -> Fut + Send + Sync + 'static,
    Fut: Future<Output = AppResult<()>> + Send + 'static,
{
    Arc::new(move |ctx, event| match event.downcast::<E>() {
        Ok(event) => Box::pin(deliver(ctx, *event)),
        Err(_) => Box::pin(async {
            Err(AppError::internal_msg(format!("emit: event is not the registered event type {}", std::any::type_name::<E>())))
        }),
    })
}

/// Emits application events to the registered `deliver`.
#[derive(Clone)]
pub struct Notifier {
    pub(crate) deliver: Option<Arc<ErasedDeliver>>,
    pub(crate) counters: Arc<Counters>,
}

impl Notifier {
    /// In-memory typed call of the registered `deliver` with the caller's context. `UNAVAILABLE`
    /// when no subscription handlers are registered.
    pub async fn emit<E: Send + 'static>(&self, ctx: &RequestContext, event: E) -> AppResult<()> {
        let Some(d) = &self.deliver else {
            self.counters.notify_unhandled.fetch_add(1, Ordering::Relaxed);
            return Err(AppError::unavailable("no subscription handlers are registered"));
        };
        let span = tracing::info_span!("emcp.notify.emit", outcome = tracing::field::Empty);
        let r = d(ctx.clone(), Box::new(event)).instrument(span.clone()).await;
        span.record("outcome", if r.is_ok() { "ok" } else { "error" });
        r
    }
}

/// A subscriber-registered URL plus application-chosen headers (never logged).
#[derive(Debug, Clone)]
pub struct WebhookTarget {
    pub url: url::Url,
    pub headers: Vec<(HeaderName, HeaderValue)>,
}
impl WebhookTarget {
    pub fn new(url: url::Url) -> WebhookTarget {
        WebhookTarget { url, headers: vec![] }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
pub struct WebhookResponse {
    pub status: u16,
    pub elapsed_ms: u64,
}

pub(crate) struct WebhooksInner {
    pub client: reqwest::Client,
    pub sem: Arc<tokio::sync::Semaphore>,
    pub max_body: usize,
    pub user_agent: String,
    pub counters: Arc<Counters>,
}

/// Outbound HTTP webhooks: one POST per call, no retries.
#[derive(Clone)]
pub struct Webhooks {
    pub(crate) inner: Arc<WebhooksInner>,
}

impl Webhooks {
    pub(crate) fn new(timeout: Duration, max_in_flight: usize, max_body: usize, user_agent: String, counters: Arc<Counters>) -> Webhooks {
        let client = reqwest::Client::builder().timeout(timeout).redirect(reqwest::redirect::Policy::none()).build().expect("http client");
        Webhooks { inner: Arc::new(WebhooksInner { client, sem: Arc::new(tokio::sync::Semaphore::new(max_in_flight)), max_body, user_agent, counters }) }
    }

    /// POSTs `body` as JSON to `target`. 2xx returns the status; anything else is `UNAVAILABLE`
    /// with `details {status?, url_host}`.
    pub async fn post<B: Serialize>(&self, ctx: &RequestContext, target: &WebhookTarget, body: &B) -> AppResult<WebhookResponse> {
        let host = target.url.host_str().unwrap_or("").to_string();
        if !matches!(target.url.scheme(), "http" | "https") {
            return Err(AppError::invalid_input("webhook URL must be http or https").with_details(json!({"url_host": host})));
        }
        let bytes = serde_json::to_vec(body).map_err(AppError::internal)?;
        if bytes.len() > self.inner.max_body {
            return Err(AppError::invalid_input("webhook body too large")
                .with_details(json!({"bytes": bytes.len(), "max_body_bytes": self.inner.max_body})));
        }
        let Ok(_permit) = self.inner.sem.try_acquire() else {
            self.inner.counters.webhook("saturated");
            return Err(AppError::unavailable("too many webhook posts in flight").with_details(json!({"url_host": host})));
        };
        let span = tracing::info_span!("emcp.webhook.post", url_host = %host, status = tracing::field::Empty);
        let mut req = self
            .inner
            .client
            .post(target.url.clone())
            .header(http::header::CONTENT_TYPE, "application/json")
            .header(http::header::USER_AGENT, &self.inner.user_agent)
            .header("X-Request-Id", ctx.request_id.as_str());
        if let Some(c) = &ctx.correlation_id {
            req = req.header("X-Correlation-Id", c);
        }
        if let Some(tp) = crate::telemetry::current_traceparent(&span).or_else(|| ctx.trace.as_ref().map(|t| t.to_header())) {
            req = req.header("traceparent", tp);
        }
        for (k, v) in &target.headers {
            req = req.header(k, v);
        }
        let started = Instant::now();
        let res = req.body(bytes).send().instrument(span.clone()).await;
        let elapsed_ms = started.elapsed().as_millis() as u64;
        match res {
            Ok(r) if r.status().is_success() => {
                span.record("status", r.status().as_u16());
                self.inner.counters.webhook("ok");
                Ok(WebhookResponse { status: r.status().as_u16(), elapsed_ms })
            }
            Ok(r) => {
                span.record("status", r.status().as_u16());
                self.inner.counters.webhook("http_error");
                Err(AppError::unavailable("webhook returned a non-2xx status").with_details(json!({"status": r.status().as_u16(), "url_host": host})))
            }
            Err(e) => {
                let outcome = if e.is_timeout() { "timeout" } else { "connect_error" };
                self.inner.counters.webhook(outcome);
                Err(AppError::unavailable(format!("webhook post failed: {outcome}")).with_details(json!({"url_host": host})))
            }
        }
    }
}
