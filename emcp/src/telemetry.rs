//! Telemetry: JSON logs on stderr, OpenTelemetry spans and metrics over OTLP/HTTP when
//! `telemetry.otlp.endpoint` is set.
//!
//! Memory: the span queue is bounded (`telemetry.queue.max_spans`, excess spans increment
//! `emcp.telemetry.dropped`); metric export is periodic and never retried into memory. The subscriber is
//! process-global and lives for the process.

mod fields;
mod queue;

use fields::{ApplicationFields, Declaration};
use std::sync::atomic::AtomicU64;
use tracing_subscriber::Layer;

use crate::config::FrameworkConfig;
use crate::context::TraceParent;
use opentelemetry::trace::{SpanContext, SpanId, TraceContextExt, TraceFlags, TraceId, TraceState, TracerProvider as _};
use opentelemetry_sdk::error::OTelSdkResult;
use opentelemetry_sdk::metrics::SdkMeterProvider;
use opentelemetry_sdk::trace::{SdkTracerProvider, SpanData, SpanExporter};
use std::io::Write;
use std::sync::{Arc, Mutex, OnceLock};
use std::time::Duration;
use tracing_opentelemetry::OpenTelemetrySpanExt;
use tracing_subscriber::EnvFilter;
use tracing_subscriber::layer::SubscriberExt;
use tracing_subscriber::util::SubscriberInitExt;

/// Providers to flush at shutdown.
#[derive(Clone, Default)]
pub(crate) struct TelemetryGuard {
    pub tracer: Option<SdkTracerProvider>,
    pub meter: Option<SdkMeterProvider>,
    declaration: Declaration,
    pub dropped: Arc<AtomicU64>,
}
impl TelemetryGuard {
    pub(crate) fn shutdown(&self) {
        if let Some(t) = &self.tracer {
            let _ = t.force_flush();
        }
        if let Some(m) = &self.meter {
            let _ = m.force_flush();
        }
    }
}

static INSTALLED: OnceLock<TelemetryGuard> = OnceLock::new();

/// In-memory capture of spans and log lines, for tests (`emcp_testkit::TestTelemetry`).
#[derive(Clone, Default, Debug)]
pub struct Capture {
    pub spans: Arc<Mutex<Vec<SpanData>>>,
    pub logs: Arc<Mutex<Vec<u8>>>,
}

#[derive(Debug, Clone)]
struct MemExporter(Arc<Mutex<Vec<SpanData>>>);
impl SpanExporter for MemExporter {
    async fn export(&self, batch: Vec<SpanData>) -> OTelSdkResult {
        self.0.lock().unwrap().extend(batch);
        Ok(())
    }
}

#[derive(Clone)]
struct BufWriter(Arc<Mutex<Vec<u8>>>);
impl Write for BufWriter {
    fn write(&mut self, b: &[u8]) -> std::io::Result<usize> {
        self.0.lock().unwrap().extend_from_slice(b);
        std::io::stderr().write(b)
    }
    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

fn filter(level: &str) -> EnvFilter {
    // Framework spans must exist at info so OTLP export sees them; app events follow the level.
    EnvFilter::new(format!("{level},h2=warn,hyper=warn,reqwest=warn,rmcp=warn,opentelemetry=warn"))
}

/// Installs a capturing subscriber (spans in memory, log lines in a buffer and on stderr).
/// Returns `None` if a subscriber was already installed in this process.
pub fn install_capture(level: &str) -> Option<Capture> {
    let cap = Capture::default();
    let provider = SdkTracerProvider::builder().with_simple_exporter(MemExporter(cap.spans.clone())).build();
    let tracer = provider.tracer("emcp");
    let w = cap.logs.clone();
    let fmt = tracing_subscriber::fmt::layer().json().with_current_span(false).with_span_list(true).with_writer(move || BufWriter(w.clone()));
    let guard = TelemetryGuard { tracer: Some(provider), ..Default::default() };
    let layers = ApplicationFields {
        declaration: guard.declaration.clone(),
        inner: fmt.and_then(tracing_opentelemetry::layer().with_tracer(tracer)),
    };
    let ok = tracing_subscriber::registry()
        .with(filter(level))
        .with(layers)
        .try_init()
        .is_ok();
    if !ok {
        return None;
    }
    let _ = INSTALLED.set(guard);
    Some(cap)
}

/// Initialises process telemetry from configuration (no-op if already installed).
pub(crate) fn init(cfg: &FrameworkConfig, app_name: &str, fields: &[&'static str]) -> TelemetryGuard {
    if let Some(g) = INSTALLED.get() {
        g.declaration.get_or_init(|| fields.to_vec());
        return g.clone();
    }
    let t = &cfg.telemetry;
    let mut guard = TelemetryGuard::default();
    guard.declaration.get_or_init(|| fields.to_vec());
    let mut otel_layer = None;
    if let Some(endpoint) = &t.otlp.endpoint {
        use opentelemetry_otlp::{WithExportConfig, WithHttpConfig};
        let headers: std::collections::HashMap<String, String> = t.otlp.headers.clone().unwrap_or_default().into_iter().collect();
        let base = endpoint.trim_end_matches('/');
        let export_timeout = Duration::from_millis(t.export.timeout.min(3000));
        let build_client = || -> Option<reqwest::blocking::Client> {
            // `reqwest::blocking::Client` creates an internal tokio runtime; build it on a plain
            // OS thread so calling `telemetry::init` from inside an async runtime never panics.
            std::thread::spawn(move || {
                reqwest::blocking::Client::builder()
                    .connect_timeout(Duration::from_millis(1500))
                    .timeout(export_timeout)
                    .pool_idle_timeout(Duration::from_secs(2))
                    .pool_max_idle_per_host(0)
                    .build()
                    .ok()
            })
            .join()
            .ok()
            .flatten()
        };
        let mut span_builder = opentelemetry_otlp::SpanExporter::builder()
            .with_http()
            .with_endpoint(format!("{base}/v1/traces"))
            .with_timeout(export_timeout)
            .with_headers(headers.clone());
        if let Some(client) = build_client() {
            span_builder = span_builder.with_http_client(client);
        }
        if let Ok(exp) = span_builder.build() {
            let capacity = t.queue.max_spans as usize;
            let bsp = queue::CountedBatch::new(exp, capacity, guard.dropped.clone());
            let resource = opentelemetry_sdk::Resource::builder().with_service_name(app_name.to_string()).build();
            let provider = SdkTracerProvider::builder().with_span_processor(bsp).with_resource(resource).build();
            otel_layer = Some(tracing_opentelemetry::layer().with_tracer(provider.tracer("emcp")));
            guard.tracer = Some(provider);
        }
        let mut metric_builder = opentelemetry_otlp::MetricExporter::builder()
            .with_http()
            .with_endpoint(format!("{base}/v1/metrics"))
            .with_timeout(export_timeout)
            .with_headers(headers);
        if let Some(client) = build_client() {
            metric_builder = metric_builder.with_http_client(client);
        }
        if let Ok(mexp) = metric_builder.build() {
            let reader = opentelemetry_sdk::metrics::PeriodicReader::builder(mexp)
                .with_interval(Duration::from_millis(t.metrics.interval))
                .build();
            let provider = SdkMeterProvider::builder().with_reader(reader).build();
            opentelemetry::global::set_meter_provider(provider.clone());
            guard.meter = Some(provider);
        }
    }
    let registry = tracing_subscriber::registry().with(filter(&t.log.level));
    let declaration = guard.declaration.clone();
    let fmt = tracing_subscriber::fmt::layer().with_writer(std::io::stderr);
    let ok = if t.log.format == "json" {
        let fmt = fmt.json().with_current_span(false).with_span_list(true);
        registry.with(ApplicationFields { declaration, inner: fmt.and_then(otel_layer) }).try_init().is_ok()
    } else {
        registry.with(ApplicationFields { declaration, inner: fmt.and_then(otel_layer) }).try_init().is_ok()
    };
    if ok {
        let _ = INSTALLED.set(guard.clone());
    }
    INSTALLED.get().cloned().unwrap_or(guard)
}

/// Makes a supplied `traceparent` the remote parent of `span`. Nothing is fabricated when absent.
pub(crate) fn set_parent(span: &tracing::Span, trace: Option<&TraceParent>) {
    let Some(tp) = trace else { return };
    let (Ok(tid), Ok(sid)) = (TraceId::from_hex(&tp.trace_id), SpanId::from_hex(&tp.parent_id)) else { return };
    let sc = SpanContext::new(tid, sid, TraceFlags::new(tp.flags), true, TraceState::default());
    let cx = opentelemetry::Context::new().with_remote_span_context(sc);
    let _ = span.set_parent(cx);
}

/// The trace id of `span` when an OpenTelemetry layer is installed, else the supplied one.
pub(crate) fn trace_id(span: &tracing::Span, supplied: Option<&TraceParent>) -> Option<String> {
    let cx = span.context();
    let sc = cx.span().span_context().clone();
    if sc.is_valid() {
        return Some(sc.trace_id().to_string());
    }
    supplied.map(|t| t.trace_id.clone())
}

/// `traceparent` header value for the current span, when one is being traced.
pub(crate) fn current_traceparent(span: &tracing::Span) -> Option<String> {
    let cx = span.context();
    let sc = cx.span().span_context().clone();
    sc.is_valid().then(|| format!("00-{}-{}-{:02x}", sc.trace_id(), sc.span_id(), sc.trace_flags().to_u8()))
}

/// Counts compact JSON bytes without allocating another copy of a tool's output.
pub(crate) fn record_tool_size(span: &tracing::Span, payload: &impl serde::Serialize) {
    struct Count(i64);
    impl Write for Count {
        fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
            self.0 = self.0.saturating_add(bytes.len() as i64);
            Ok(bytes.len())
        }
        fn flush(&mut self) -> std::io::Result<()> { Ok(()) }
    }
    let mut count = Count(0);
    if !span.is_disabled() && serde_json::to_writer(&mut count, payload).is_ok() {
        span.record("response_bytes", count.0);
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum RequestOutcome {
    Ok,
    Refused,
    Failed,
}

impl RequestOutcome {
    pub(crate) fn from_status(status: http::StatusCode) -> Self {
        if status.is_server_error() {
            Self::Failed
        } else if status.is_client_error() {
            Self::Refused
        } else {
            Self::Ok
        }
    }

    // Persisted task envelopes store the public error kind name.
    pub(crate) fn from_error_kind(kind: &str) -> Self {
        match kind {
            "InvalidInput" | "NotFound" | "Conflict" | "SchemaViolation" | "LinkTargetMissing" | "LinkCycle" | "Domain" => Self::Refused,
            _ => Self::Failed,
        }
    }

    fn as_str(self) -> &'static str {
        match self {
            Self::Ok => "ok",
            Self::Refused => "refused",
            Self::Failed => "failed",
        }
    }

    /// Low-cardinality `outcome` attribute for the `emcp.request.duration` OTLP histogram.
    pub(crate) fn metric_label(self) -> &'static str {
        match self {
            Self::Ok => "ok",
            Self::Refused => "client_error",
            Self::Failed => "server_error",
        }
    }

    pub(crate) fn record(self, span: &tracing::Span, message: &str) {
        span.record("outcome", self.as_str());
        if self == Self::Failed {
            span.set_status(opentelemetry::trace::Status::error(message.to_owned()));
        }
    }
}

pub(crate) fn record_error(span: &tracing::Span, err: &crate::error::AppError) -> RequestOutcome {
    let outcome = RequestOutcome::from_status(err.http_status());
    outcome.record(span, &err.message);
    outcome
}

pub(crate) struct RequestLog<'a> {
    pub protocol: &'a str,
    pub handler: &'a str,
    pub session: Option<&'a str>,
    pub status: Option<u16>,
    pub request_id: &'a str,
    pub correlation_id: Option<&'a str>,
    pub trace_id: Option<&'a str>,
    pub duration_ms: u64,
}

impl RequestLog<'_> {
    pub fn emit(self, span: &tracing::Span, outcome: RequestOutcome, error_code: Option<&str>) {
        span.record("outcome", outcome.as_str());
        macro_rules! log {
            ($level:expr) => {
                tracing::event!(target: "emcp", parent: span, $level, event = "request",
                    protocol = self.protocol, handler = self.handler, session = self.session.unwrap_or(""),
                    status = self.status, outcome = outcome.as_str(), error_code,
                    request_id = self.request_id, correlation_id = self.correlation_id.unwrap_or(""),
                    trace_id = self.trace_id.unwrap_or(""), duration_ms = self.duration_ms, "request")
            };
        }
        if outcome == RequestOutcome::Failed {
            log!(tracing::Level::WARN);
        } else {
            log!(tracing::Level::INFO);
        }
    }
}

/// The meter for application and framework instruments.
pub(crate) fn meter(guard: &TelemetryGuard, app_name: &'static str) -> opentelemetry::metrics::Meter {
    use opentelemetry::metrics::MeterProvider as _;
    match &guard.meter {
        Some(m) => m.meter(app_name),
        None => opentelemetry::global::meter(app_name),
    }
}

#[cfg(test)]
mod tests {
    use super::RequestOutcome;

    #[test]
    fn request_outcome_metric_labels_are_low_cardinality() {
        assert_eq!(RequestOutcome::from_status(http::StatusCode::OK).metric_label(), "ok");
        assert_eq!(RequestOutcome::from_status(http::StatusCode::CREATED).metric_label(), "ok");
        assert_eq!(RequestOutcome::from_status(http::StatusCode::FOUND).metric_label(), "ok");
        assert_eq!(RequestOutcome::from_status(http::StatusCode::BAD_REQUEST).metric_label(), "client_error");
        assert_eq!(RequestOutcome::from_status(http::StatusCode::UNAUTHORIZED).metric_label(), "client_error");
        assert_eq!(RequestOutcome::from_status(http::StatusCode::NOT_FOUND).metric_label(), "client_error");
        assert_eq!(RequestOutcome::from_status(http::StatusCode::INTERNAL_SERVER_ERROR).metric_label(), "server_error");
        assert_eq!(RequestOutcome::from_status(http::StatusCode::SERVICE_UNAVAILABLE).metric_label(), "server_error");
        assert_eq!(RequestOutcome::from_error_kind("InvalidInput").metric_label(), "client_error");
        assert_eq!(RequestOutcome::from_error_kind("Internal").metric_label(), "server_error");
    }
}
