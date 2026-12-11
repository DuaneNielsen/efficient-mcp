//! Bound admission before the SDK queue so every capacity refusal is observable.
use opentelemetry::Context;
use opentelemetry_sdk::{
    Resource,
    error::OTelSdkResult,
    trace::{BatchConfigBuilder, BatchSpanProcessor, Span, SpanData, SpanExporter, SpanProcessor},
};
use std::sync::{
    Arc,
    atomic::{AtomicU64, AtomicUsize, Ordering::Relaxed},
};
use std::time::Duration;

#[derive(Debug)]
pub(super) struct CountedBatch {
    inner: BatchSpanProcessor,
    pending: Arc<AtomicUsize>,
    capacity: usize,
    dropped: Arc<AtomicU64>,
}

impl CountedBatch {
    pub fn new(
        exporter: impl SpanExporter + 'static,
        capacity: usize,
        dropped: Arc<AtomicU64>,
    ) -> Self {
        let pending = Arc::new(AtomicUsize::new(0));
        let exporter = Dequeued {
            inner: exporter,
            pending: pending.clone(),
        };
        let config = BatchConfigBuilder::default()
            .with_scheduled_delay(Duration::from_millis(500))
            .with_max_queue_size(capacity)
            .with_max_export_batch_size((capacity / 4).max(1))
            .build();
        Self {
            inner: BatchSpanProcessor::builder(exporter)
                .with_batch_config(config)
                .build(),
            pending,
            capacity,
            dropped,
        }
    }
}

impl SpanProcessor for CountedBatch {
    fn on_start(&self, span: &mut Span, cx: &Context) {
        self.inner.on_start(span, cx);
    }

    fn on_end(&self, span: SpanData) {
        if self
            .pending
            .fetch_update(Relaxed, Relaxed, |n| (n < self.capacity).then_some(n + 1))
            .is_err()
        {
            self.dropped.fetch_add(1, Relaxed);
            return;
        }
        self.inner.on_end(span);
    }

    fn force_flush(&self) -> OTelSdkResult {
        self.inner.force_flush()
    }
    fn shutdown_with_timeout(&self, timeout: Duration) -> OTelSdkResult {
        self.inner.shutdown_with_timeout(timeout)
    }
    fn set_resource(&mut self, resource: &Resource) {
        self.inner.set_resource(resource);
    }
}

#[derive(Debug)]
struct Dequeued<E> {
    inner: E,
    pending: Arc<AtomicUsize>,
}

impl<E: SpanExporter> SpanExporter for Dequeued<E> {
    async fn export(&self, batch: Vec<SpanData>) -> OTelSdkResult {
        // These spans have left the queue even if the collector later rejects the batch.
        self.pending.fetch_sub(batch.len(), Relaxed);
        self.inner.export(batch).await
    }

    fn force_flush(&self) -> OTelSdkResult {
        self.inner.force_flush()
    }
    fn shutdown_with_timeout(&self, timeout: Duration) -> OTelSdkResult {
        self.inner.shutdown_with_timeout(timeout)
    }
    fn set_resource(&mut self, resource: &Resource) {
        self.inner.set_resource(resource);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use opentelemetry::trace::{Tracer, TracerProvider};
    use opentelemetry_sdk::trace::SdkTracerProvider;
    use std::sync::{Mutex, mpsc};

    #[derive(Debug)]
    struct PausedExporter {
        started: mpsc::Sender<()>,
        resume: Mutex<Option<mpsc::Receiver<()>>>,
        exported: Arc<AtomicUsize>,
    }

    impl SpanExporter for PausedExporter {
        async fn export(&self, batch: Vec<SpanData>) -> OTelSdkResult {
            if let Some(resume) = self.resume.lock().unwrap().take() {
                self.started.send(()).unwrap();
                resume.recv_timeout(Duration::from_secs(10)).unwrap();
            }
            self.exported.fetch_add(batch.len(), Relaxed);
            Ok(())
        }
    }

    #[test]
    fn overflow_counts_only_spans_refused_while_the_exporter_is_busy() {
        let dropped = Arc::new(AtomicU64::new(0));
        let exported = Arc::new(AtomicUsize::new(0));
        let (started, busy) = mpsc::channel();
        let (release, resume) = mpsc::channel();
        let exporter = PausedExporter {
            started,
            resume: Mutex::new(Some(resume)),
            exported: exported.clone(),
        };
        let processor = CountedBatch::new(exporter, 2, dropped.clone());
        let provider = SdkTracerProvider::builder()
            .with_span_processor(processor)
            .build();
        let tracer = provider.tracer("queue-test");
        drop(tracer.start("first"));
        busy.recv_timeout(Duration::from_secs(5)).unwrap();
        for _ in 0..5 {
            drop(tracer.start("while_busy"));
        }
        release.send(()).unwrap();
        provider.force_flush().unwrap();
        assert_eq!(dropped.load(Relaxed), 3);
        drop(tracer.start("after_drain"));
        provider.force_flush().unwrap();
        assert_eq!(exported.load(Relaxed), 4);
        assert_eq!(dropped.load(Relaxed), 3);
    }
}
