//! Metrics: framework counters (logged as `emcp.metrics` and exported over OTLP when configured)
//! and the application `Metrics` facade.
//!
//! Memory: counters are fixed-size atomics owned by the runtime for the process lifetime;
//! application instruments are cached by name, one entry per distinct name.

use opentelemetry::metrics::{Counter, Gauge, Histogram, Meter};
use serde_json::{Value, json};
use std::collections::{BTreeMap, HashMap};
use std::sync::Mutex;
use std::sync::atomic::{AtomicI64, AtomicU64, Ordering::Relaxed};

/// Framework counters. Values are read by the periodic `emcp.metrics` log line, the test kit and
/// the memory workload.
#[derive(Default)]
pub(crate) struct Counters {
    pub requests: AtomicU64,
    pub request_duration_ms_sum: AtomicU64,
    pub request_errors: Mutex<BTreeMap<String, u64>>,
    pub request_refusals: Mutex<BTreeMap<String, u64>>,
    pub cache_hits: AtomicU64,
    pub cache_misses: AtomicU64,
    pub cache_bytes: AtomicI64,
    pub telemetry_dropped: std::sync::Arc<AtomicU64>,
    pub hooks_dropped: AtomicU64,
    pub hooks_failed: AtomicU64,
    pub hooks_timed_out: AtomicU64,
    pub hooks_queued: AtomicI64,
    pub notify_unhandled: AtomicU64,
    pub webhooks_posts: Mutex<BTreeMap<String, u64>>,
    pub chain_truncated: AtomicU64,
    pub tasks_active: AtomicI64,
    pub tasks_retained: AtomicI64,
    pub tasks_spilled: AtomicU64,
}

impl Counters {
    pub(crate) fn webhook(&self, outcome: &str) {
        *self.webhooks_posts.lock().unwrap().entry(outcome.to_string()).or_default() += 1;
    }
    pub(crate) fn snapshot(&self) -> Value {
        json!({
            "emcp.request.count": self.requests.load(Relaxed),
            "emcp.request.duration_ms_sum": self.request_duration_ms_sum.load(Relaxed),
            "emcp.request.refusals": *self.request_refusals.lock().unwrap(),
            "emcp.request.errors": *self.request_errors.lock().unwrap(),
            "emcp.process.rss_bytes": rss_bytes(),
            "emcp.process.rss_peak_bytes": rss_peak_bytes(),
            "emcp.store.cache.bytes": self.cache_bytes.load(Relaxed),
            "emcp.store.cache.hits": self.cache_hits.load(Relaxed),
            "emcp.store.cache.misses": self.cache_misses.load(Relaxed),
            "emcp.telemetry.dropped": self.telemetry_dropped.load(Relaxed),
            "emcp.hooks.dropped": self.hooks_dropped.load(Relaxed),
            "emcp.hooks.failed": self.hooks_failed.load(Relaxed),
            "emcp.hooks.timed_out": self.hooks_timed_out.load(Relaxed),
            "emcp.hooks.queued": self.hooks_queued.load(Relaxed),
            "emcp.hooks.chain_truncated": self.chain_truncated.load(Relaxed),
            "emcp.notify.unhandled": self.notify_unhandled.load(Relaxed),
            "emcp.webhooks.posts": *self.webhooks_posts.lock().unwrap(),
            "emcp.tasks.active": self.tasks_active.load(Relaxed),
            "emcp.tasks.retained": self.tasks_retained.load(Relaxed),
            "emcp.tasks.spilled": self.tasks_spilled.load(Relaxed),
        })
    }
}

static PEAK_RSS_BYTES: AtomicU64 = AtomicU64::new(0);

/// Resident set size of this process in bytes (Linux `/proc/self/statm`; 0 elsewhere).
/// Also updates the process high-water mark observed by [`rss_peak_bytes`].
pub fn rss_bytes() -> u64 {
    #[cfg(target_os = "linux")]
    {
        if let Ok(s) = std::fs::read_to_string("/proc/self/statm") {
            if let Some(pages) = s.split_whitespace().nth(1).and_then(|p| p.parse::<u64>().ok()) {
                let bytes = pages * 4096;
                PEAK_RSS_BYTES.fetch_max(bytes, Relaxed);
                return bytes;
            }
        }
    }
    0
}

/// Peak resident set size (high-water mark) of this process in bytes.
/// On Linux reads `VmHWM` from `/proc/self/status` and folds it with the highest sampled
/// [`rss_bytes`]; elsewhere returns the highest sampled [`rss_bytes`].
pub fn rss_peak_bytes() -> u64 {
    let mut peak = rss_bytes();
    #[cfg(target_os = "linux")]
    {
        if let Ok(s) = std::fs::read_to_string("/proc/self/status") {
            for line in s.lines() {
                if let Some(rest) = line.strip_prefix("VmHWM:") {
                    if let Some(kib) = rest.split_whitespace().next().and_then(|n| n.parse::<u64>().ok()) {
                        peak = peak.max(kib * 1024);
                    }
                    break;
                }
            }
        }
    }
    let prev = PEAK_RSS_BYTES.fetch_max(peak, Relaxed);
    peak.max(prev)
}

enum Instr {
    C(Counter<u64>),
    H(Histogram<f64>),
    G(Gauge<i64>),
}

/// Application metrics. Names must start with `app.`; instruments are cached by name for the
/// process lifetime and exported with framework metrics.
#[derive(Clone)]
pub struct Metrics {
    meter: Meter,
    cache: std::sync::Arc<Mutex<HashMap<&'static str, Instr>>>,
}

impl Metrics {
    pub(crate) fn new(meter: Meter) -> Metrics {
        Metrics { meter, cache: Default::default() }
    }
    fn check(name: &str) {
        assert!(name.starts_with("app."), "application metric names must start with \"app.\": {name}");
    }
    pub fn counter(&self, name: &'static str) -> Counter<u64> {
        Self::check(name);
        self.cached_counter(name)
    }
    /// Increments a monotonic u64 counter by `value` with zero attributes/labels, using any
    /// caller-chosen metric name (e.g. `theorycraft.onboarding.signup_new`).
    pub fn add_counter(&self, name: &'static str, value: u64) {
        self.cached_counter(name).add(value, &[]);
    }
    /// Increments a monotonic u64 counter by `delta` with low-cardinality static string
    /// attributes, using any caller-chosen metric name (e.g. `theorycraft.upstream.errors`).
    pub fn add_counter_with_attrs(&self, name: &'static str, delta: u64, attrs: &[(&'static str, &'static str)]) {
        let kvs: Vec<opentelemetry::KeyValue> = attrs
            .iter()
            .map(|&(k, v)| opentelemetry::KeyValue::new(k, v))
            .collect();
        self.cached_counter(name).add(delta, &kvs);
    }
    pub(crate) fn cached_counter(&self, name: &'static str) -> Counter<u64> {
        let mut c = self.cache.lock().unwrap();
        if let Some(Instr::C(x)) = c.get(name) {
            return x.clone();
        }
        let x = self.meter.u64_counter(name).build();
        c.insert(name, Instr::C(x.clone()));
        x
    }
    pub fn histogram(&self, name: &'static str, unit: &'static str) -> Histogram<f64> {
        Self::check(name);
        let mut c = self.cache.lock().unwrap();
        if let Some(Instr::H(x)) = c.get(name) {
            return x.clone();
        }
        let x = self.meter.f64_histogram(name).with_unit(unit).build();
        c.insert(name, Instr::H(x.clone()));
        x
    }
    pub fn gauge(&self, name: &'static str) -> Gauge<i64> {
        Self::check(name);
        let mut c = self.cache.lock().unwrap();
        if let Some(Instr::G(x)) = c.get(name) {
            return x.clone();
        }
        let x = self.meter.i64_gauge(name).build();
        c.insert(name, Instr::G(x.clone()));
        x
    }
}

#[cfg(test)]
mod tests {
    use super::Metrics;

    #[test]
    fn add_counter_with_attrs_allows_custom_prefix_and_caches() {
        let m = Metrics::new(opentelemetry::global::meter("test-metrics"));
        m.add_counter_with_attrs("theorycraft.upstream.errors", 1, &[("service", "jev"), ("reason", "timeout")]);
        m.add_counter_with_attrs("theorycraft.upstream.errors", 2, &[("service", "keycloak"), ("reason", "http_5xx")]);
        assert!(m.cache.lock().unwrap().contains_key("theorycraft.upstream.errors"));
    }
}
