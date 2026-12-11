//! Built-in durable webhook subscriptions, HMAC-SHA256 signing, non-blocking bounded retry
//! delivery, and topic-keyed MCP SSE + webhook event fan-out.
//!
//! Memory:
//! - Webhook subscriptions live in SQLite (`emcp_webhooks`), never cached unboundedly in RAM.
//! - Each async webhook delivery acquires an owned permit from `webhooks.max_in_flight` before
//!   spawning, so at most `webhooks.max_in_flight` delivery tasks and bodies exist at once.
//! - Topic subscriptions live in `McpPushHub` under a fixed cap (`MAX_TOPIC_SUBSCRIPTIONS`).

use crate::context::RequestContext;
use crate::error::{AppError, AppResult};
use crate::handler::{Handler, SessionUse};
use crate::runtime::Runtime;
use crate::tasks::rfc3339;
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::sync::Arc;
use std::time::{Duration, SystemTime};
use tracing::Instrument;
use url::Url;

const MAX_WEBHOOK_ATTEMPTS: usize = 3;
const RETRY_BACKOFF_MS: [u64; 2] = [50, 150];

/// Computes lowercase hex RFC 2104 HMAC-SHA256 over `body` with `secret`.
pub fn compute_hmac_sha256(secret: &[u8], body: &[u8]) -> String {
    const BLOCK_SIZE: usize = 64;
    let mut key_block = [0u8; BLOCK_SIZE];
    if secret.len() > BLOCK_SIZE {
        let digest = Sha256::digest(secret);
        key_block[..digest.len()].copy_from_slice(&digest);
    } else {
        key_block[..secret.len()].copy_from_slice(secret);
    }
    let mut ipad = [0x36u8; BLOCK_SIZE];
    let mut opad = [0x5cu8; BLOCK_SIZE];
    for i in 0..BLOCK_SIZE {
        ipad[i] ^= key_block[i];
        opad[i] ^= key_block[i];
    }
    let mut inner = Sha256::new();
    inner.update(ipad);
    inner.update(body);
    let inner_digest = inner.finalize();

    let mut outer = Sha256::new();
    outer.update(opad);
    outer.update(inner_digest);
    hex::encode(outer.finalize())
}

/// Formats the `X-EMCP-Signature` header value (`sha256=<hex>`) for a webhook payload.
pub fn webhook_signature(secret: &str, body: &[u8]) -> String {
    format!("sha256={}", compute_hmac_sha256(secret.as_bytes(), body))
}

/// Validates a webhook target URL (must be `http` or `https` with a host).
pub(crate) fn validate_webhook_url(raw: &str) -> AppResult<Url> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Err(AppError::invalid_input("webhook url is required"));
    }
    let parsed = Url::parse(trimmed)
        .map_err(|_| AppError::invalid_input("invalid webhook URL").with_details(json!({"field": "url"})))?;
    if !matches!(parsed.scheme(), "http" | "https") {
        return Err(AppError::invalid_input("webhook URL must be http or https")
            .with_details(json!({"scheme": parsed.scheme()})));
    }
    if parsed.host_str().is_none_or(|h| h.is_empty()) {
        return Err(AppError::invalid_input("webhook URL must include a host"));
    }
    Ok(parsed)
}

/// Input for registering a durable webhook subscription.
#[derive(Debug, Clone, Deserialize, Serialize, JsonSchema)]
pub struct RegisterWebhookInput {
    /// Target HTTP(S) endpoint that will receive `POST` JSON event payloads.
    pub url: String,
    /// Optional topic filter(s). Empty or `["*"]` matches all topics.
    #[serde(default)]
    pub topics: Vec<String>,
    /// Optional event type filter(s). Empty or `["*"]` matches all event types.
    #[serde(default)]
    pub events: Vec<String>,
    /// Optional HMAC-SHA256 signing secret (sent as `X-EMCP-Signature: sha256=<hex>`).
    #[serde(default)]
    #[schemars(extend("writeOnly" = true))]
    pub secret: Option<String>,
}

/// Public view of a durable webhook subscription (signing secret is never echoed back).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct WebhookSubscription {
    pub id: String,
    pub url: String,
    pub topics: Vec<String>,
    pub events: Vec<String>,
    pub has_secret: bool,
    pub created_at: String,
}

#[derive(Debug, Clone)]
pub(crate) struct StoredWebhook {
    pub sub: WebhookSubscription,
    pub secret: Option<String>,
}

impl StoredWebhook {
    pub(crate) fn matches_topic(&self, topic: &str) -> bool {
        self.sub.topics.is_empty() || self.sub.topics.iter().any(|t| t == "*" || t == topic)
    }

    pub(crate) fn matches(&self, topic: &str, event_type: &str) -> bool {
        let event_ok = self.sub.events.is_empty() || self.sub.events.iter().any(|e| e == "*" || e == event_type);
        self.matches_topic(topic) && event_ok
    }
}

/// Input for listing durable webhook subscriptions.
#[derive(Debug, Clone, Default, Deserialize, Serialize, JsonSchema)]
pub struct ListWebhooksInput {
    /// Optional topic filter: returns webhooks that match this topic (including wildcards).
    #[serde(default)]
    pub topic: Option<String>,
}

/// Output of `list_webhooks`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct ListWebhooksOutput {
    pub webhooks: Vec<WebhookSubscription>,
}

/// Input for deleting a durable webhook subscription.
#[derive(Debug, Clone, Deserialize, Serialize, JsonSchema)]
pub struct DeleteWebhookInput {
    pub id: String,
}

/// Output of `delete_webhook`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct DeleteWebhookOutput {
    pub deleted: bool,
    pub id: String,
}

/// Summary returned by `emit_event`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct EmitOutcome {
    /// Number of active MCP SSE streams that received the notification.
    pub mcp_delivered: usize,
    /// Number of matching webhook subscriptions queued for non-blocking async delivery.
    pub webhooks_dispatched: usize,
}

fn normalize_filters(values: Vec<String>) -> Vec<String> {
    let mut out = Vec::new();
    for v in values {
        let t = v.trim();
        if !t.is_empty() && !out.iter().any(|existing| existing == t) {
            out.push(t.to_string());
        }
    }
    out
}

pub(crate) async fn register_webhook(rt: &Runtime, input: RegisterWebhookInput) -> AppResult<WebhookSubscription> {
    let url = validate_webhook_url(&input.url)?;
    let topics = normalize_filters(input.topics);
    let events = normalize_filters(input.events);
    let secret = input.secret.filter(|s| !s.is_empty());
    let id = format!("wh-{}", uuid::Uuid::now_v7());
    let created_at = rfc3339(SystemTime::now());
    rt.store
        .webhook_insert(&id, url.as_str(), &topics, &events, secret.as_deref(), &created_at)
        .await?;
    Ok(WebhookSubscription {
        id,
        url: url.into(),
        topics,
        events,
        has_secret: secret.is_some(),
        created_at,
    })
}

pub(crate) async fn list_webhooks(rt: &Runtime, topic: Option<&str>) -> AppResult<Vec<WebhookSubscription>> {
    let stored = rt.store.webhook_list(topic).await?;
    Ok(stored.into_iter().map(|w| w.sub).collect())
}

pub(crate) async fn delete_webhook(rt: &Runtime, id: &str) -> AppResult<bool> {
    let trimmed = id.trim();
    if trimmed.is_empty() {
        return Err(AppError::invalid_input("webhook id is required"));
    }
    rt.store.webhook_delete(trimmed).await
}

/// Fans out one event to:
/// 1. All active MCP `GET /mcp` SSE streams subscribed to `topic` (or `"*"`), and
/// 2. All durable webhook subscriptions matching `(topic, event_type)` via non-blocking async
///    HTTP POST with optional HMAC-SHA256 signing and bounded retry/backoff.
pub(crate) async fn emit_event(
    rt: &Arc<Runtime>,
    request_id: &str,
    correlation_id: Option<&str>,
    traceparent: Option<String>,
    topic: &str,
    event_type: &str,
    payload: Value,
) -> AppResult<EmitOutcome> {
    let topic = topic.trim();
    let event_type = event_type.trim();
    if topic.is_empty() {
        return Err(AppError::invalid_input("topic is required"));
    }
    if event_type.is_empty() {
        return Err(AppError::invalid_input("event_type is required"));
    }

    // 1. Synchronous, non-blocking fan-out to subscribed MCP SSE streams.
    let mcp_params = json!({
        "level": "info",
        "logger": event_type,
        "topic": topic,
        "event": event_type,
        "data": payload,
    });
    let mcp_delivered = rt.mcp_push.push_to_topic(topic, "notifications/message", mcp_params);

    // 2. Query matching durable webhooks and spawn non-blocking async deliveries.
    let matching = rt.store.webhook_matching(topic, event_type).await?;
    let mut webhooks_dispatched = 0usize;
    if !matching.is_empty() {
        let timestamp = rfc3339(SystemTime::now());
        for wh in matching {
            let delivery_id = uuid::Uuid::now_v7().to_string();
            let envelope = json!({
                "id": delivery_id,
                "topic": topic,
                "event": event_type,
                "payload": payload,
                "timestamp": timestamp,
            });
            let bytes = match serde_json::to_vec(&envelope) {
                Ok(b) => b,
                Err(_) => continue,
            };
            if bytes.len() > rt.webhooks.inner.max_body {
                tracing::warn!(
                    target: "emcp",
                    webhook_id = %wh.sub.id,
                    bytes = bytes.len(),
                    max_body_bytes = rt.webhooks.inner.max_body,
                    "webhook delivery skipped: payload exceeds webhooks.max_body_bytes"
                );
                continue;
            }
            let Ok(permit) = rt.webhooks.inner.sem.clone().try_acquire_owned() else {
                rt.webhooks.inner.counters.webhook("saturated");
                tracing::warn!(
                    target: "emcp",
                    webhook_id = %wh.sub.id,
                    "webhook delivery dropped: webhooks.max_in_flight saturated"
                );
                continue;
            };
            webhooks_dispatched += 1;
            let webhooks = rt.webhooks.clone();
            let stop = rt.stop.clone();
            let req_id = request_id.to_string();
            let corr_id = correlation_id.map(str::to_string);
            let tp = traceparent.clone();
            let topic_owned = topic.to_string();
            let event_owned = event_type.to_string();
            tokio::spawn(async move {
                let _permit = permit;
                deliver_with_retry(
                    webhooks,
                    stop,
                    wh,
                    delivery_id,
                    req_id,
                    corr_id,
                    tp,
                    topic_owned,
                    event_owned,
                    bytes,
                )
                .await;
            });
        }
    }

    Ok(EmitOutcome { mcp_delivered, webhooks_dispatched })
}

#[allow(clippy::too_many_arguments)]
async fn deliver_with_retry(
    webhooks: crate::notify::Webhooks,
    stop: tokio_util::sync::CancellationToken,
    wh: StoredWebhook,
    delivery_id: String,
    request_id: String,
    correlation_id: Option<String>,
    traceparent: Option<String>,
    topic: String,
    event_type: String,
    bytes: Vec<u8>,
) {
    let Ok(parsed) = Url::parse(&wh.sub.url) else {
        return;
    };
    let host = parsed.host_str().unwrap_or("").to_string();
    let signature = wh.secret.as_deref().map(|s| webhook_signature(s, &bytes));

    for attempt in 0..MAX_WEBHOOK_ATTEMPTS {
        let span = tracing::info_span!(
            "emcp.webhook.deliver",
            webhook_id = %wh.sub.id,
            delivery_id = %delivery_id,
            url_host = %host,
            topic = %topic,
            event = %event_type,
            attempt = attempt + 1,
            status = tracing::field::Empty
        );
        let mut req = webhooks
            .inner
            .client
            .post(parsed.clone())
            .header(http::header::CONTENT_TYPE, "application/json")
            .header(http::header::USER_AGENT, &webhooks.inner.user_agent)
            .header("X-Request-Id", &request_id)
            .header("X-EMCP-Event", &event_type)
            .header("X-EMCP-Topic", &topic)
            .header("X-EMCP-Delivery-Id", &delivery_id);
        if let Some(c) = &correlation_id {
            req = req.header("X-Correlation-Id", c);
        }
        if let Some(tp) = &traceparent {
            req = req.header("traceparent", tp);
        }
        if let Some(sig) = &signature {
            req = req.header("X-EMCP-Signature", sig);
        }

        let res = req.body(bytes.clone()).send().instrument(span.clone()).await;
        let retryable = match res {
            Ok(r) if r.status().is_success() => {
                span.record("status", r.status().as_u16());
                webhooks.inner.counters.webhook("ok");
                return;
            }
            Ok(r) => {
                let code = r.status().as_u16();
                span.record("status", code);
                webhooks.inner.counters.webhook("http_error");
                r.status().is_server_error()
            }
            Err(e) => {
                let outcome = if e.is_timeout() { "timeout" } else { "connect_error" };
                webhooks.inner.counters.webhook(outcome);
                true
            }
        };

        if !retryable || attempt + 1 >= MAX_WEBHOOK_ATTEMPTS {
            tracing::warn!(
                target: "emcp",
                webhook_id = %wh.sub.id,
                delivery_id = %delivery_id,
                url_host = %host,
                attempts = attempt + 1,
                "webhook delivery failed"
            );
            return;
        }

        let delay = Duration::from_millis(RETRY_BACKOFF_MS[attempt.min(RETRY_BACKOFF_MS.len() - 1)]);
        tokio::select! {
            _ = tokio::time::sleep(delay) => {}
            _ = stop.cancelled() => return,
        }
    }
}

/// Built-in handler (`register_webhook`) enabled by default in `AppBuilder::new()` (opt out via `without_webhooks()`).
pub(crate) struct RegisterWebhookHandler;
impl Handler for RegisterWebhookHandler {
    type Input = RegisterWebhookInput;
    type Output = WebhookSubscription;
    const NAME: &'static str = "register_webhook";
    const DESCRIPTION: &'static str = "Register a durable outbound webhook subscription.";
    const SESSION: SessionUse = SessionUse::Optional;

    async fn call(&self, ctx: &RequestContext, input: RegisterWebhookInput) -> AppResult<WebhookSubscription> {
        ctx.register_webhook(input).await
    }
}

/// Built-in handler (`list_webhooks`) enabled by default in `AppBuilder::new()` (opt out via `without_webhooks()`).
pub(crate) struct ListWebhooksHandler;
impl Handler for ListWebhooksHandler {
    type Input = ListWebhooksInput;
    type Output = ListWebhooksOutput;
    const NAME: &'static str = "list_webhooks";
    const DESCRIPTION: &'static str = "List durable outbound webhook subscriptions.";
    const SESSION: SessionUse = SessionUse::Optional;

    async fn call(&self, ctx: &RequestContext, input: ListWebhooksInput) -> AppResult<ListWebhooksOutput> {
        let webhooks = ctx.list_webhooks(input.topic.as_deref()).await?;
        Ok(ListWebhooksOutput { webhooks })
    }
}

/// Built-in handler (`delete_webhook`) enabled by default in `AppBuilder::new()` (opt out via `without_webhooks()`).
pub(crate) struct DeleteWebhookHandler;
impl Handler for DeleteWebhookHandler {
    type Input = DeleteWebhookInput;
    type Output = DeleteWebhookOutput;
    const NAME: &'static str = "delete_webhook";
    const DESCRIPTION: &'static str = "Delete a durable outbound webhook subscription by id.";
    const SESSION: SessionUse = SessionUse::Optional;

    async fn call(&self, ctx: &RequestContext, input: DeleteWebhookInput) -> AppResult<DeleteWebhookOutput> {
        let deleted = ctx.delete_webhook(&input.id).await?;
        Ok(DeleteWebhookOutput { deleted, id: input.id })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn hmac_sha256_matches_rfc_4231_test_case_2() {
        // RFC 4231 Test Case 2: Key = "Jefe", Data = "what do ya want for nothing?"
        let mac = compute_hmac_sha256(b"Jefe", b"what do ya want for nothing?");
        assert_eq!(mac, "5bdcc146bf60754e6a042426089575c75a003f089d2739839dec58b964ec3843");
        assert_eq!(
            webhook_signature("Jefe", b"what do ya want for nothing?"),
            "sha256=5bdcc146bf60754e6a042426089575c75a003f089d2739839dec58b964ec3843"
        );
    }

    #[test]
    fn hmac_sha256_handles_keys_longer_than_block_size() {
        // RFC 4231 Test Case 6: Key = 0xaa * 131, Data = "Test Using Larger Than Block-Size Key - Hash Key First"
        let key = vec![0xaau8; 131];
        let mac = compute_hmac_sha256(&key, b"Test Using Larger Than Block-Size Key - Hash Key First");
        assert_eq!(mac, "60e431591ee0b67f0d8a26aacbf5b77f8e0bc6213728c5140546040f0ee37f54");
    }

    #[test]
    fn validate_webhook_url_accepts_http_and_rejects_bad_schemes() {
        assert!(validate_webhook_url("http://127.0.0.1:8080/hook").is_ok());
        assert!(validate_webhook_url("https://example.com/events").is_ok());
        assert!(validate_webhook_url("ftp://example.com/hook").is_err());
        assert!(validate_webhook_url("").is_err());
        assert!(validate_webhook_url("not-a-url").is_err());
    }
}
