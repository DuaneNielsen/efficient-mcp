//! Post-commit write hooks.
//!
//! Memory: each hook owns one bounded queue (`hooks.queue.capacity`) and one task for the process
//! lifetime. A queued item is an `Arc<ChangeSet>` shared by every hook; it is freed when the last
//! hook finishes with it. Overflow drops the oldest item and counts it.

use crate::context::{Protocol, RequestContext, RequestId, SessionId, TraceParent};
use crate::error::AppError;
use crate::notify::Notifier;
use crate::store::{DocRef, DocumentId, Store};
use crate::telemetry;
use serde::Serialize;
use std::collections::{BTreeMap, VecDeque};
use std::future::Future;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use futures::future::BoxFuture;
use tokio::sync::Notify;
use tracing::Instrument;

/// One change inside a committed transaction. Bodies are read from the store.
#[derive(Debug, Clone, PartialEq, Serialize)]
pub enum Change {
    DocumentPut { collection: String, id: DocumentId, doc_type: String, rev: u64, previous_rev: Option<u64> },
    DocumentDeleted { collection: String, id: DocumentId, last_rev: u64 },
    LinkAdded { link_type: String, from: DocRef, to: DocRef },
    LinkRemoved { link_type: String, from: DocRef, to: DocRef },
}

/// Marks a commit made from a hook.
#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct CommitCause {
    pub hook: &'static str,
    pub parent_commit_seq: u64,
    pub depth: u8,
}

/// One per committed transaction, with the committing request's correlation fields.
#[derive(Debug, Clone, Serialize)]
pub struct ChangeSet {
    pub commit_seq: u64,
    pub session: Option<SessionId>,
    pub request_id: RequestId,
    pub correlation_id: Option<String>,
    pub trace: Option<TraceParent>,
    pub metadata: BTreeMap<String, String>,
    pub changes: Vec<Change>,
    /// True when earlier ChangeSets were dropped from this hook's full queue: re-query.
    pub gap_before: bool,
    pub cause: Option<CommitCause>,
}

/// Logged and counted only; never affects the committed write.
#[derive(Debug)]
pub struct HookError {
    pub message: String,
    pub source: Option<Box<dyn std::error::Error + Send + Sync>>,
}
impl HookError {
    pub fn new(message: impl Into<String>) -> HookError {
        HookError { message: message.into(), source: None }
    }
}
impl From<AppError> for HookError {
    fn from(e: AppError) -> HookError {
        HookError { message: e.to_string(), source: Some(Box::new(e)) }
    }
}
impl std::fmt::Display for HookError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.message)
    }
}

/// What a hook receives besides the ChangeSet.
pub struct HookContext {
    /// Reads observe committed state; `transaction(&ctx.request, ..)` commits derived data.
    pub store: Store,
    pub notifier: Notifier,
    /// Protocol `Hook`, with the committing request's session, ids, trace and metadata.
    pub request: RequestContext,
}

impl HookContext {
    /// Convenience wrapper for `self.request.emit_event(topic, event_type, payload)`.
    pub async fn emit_event(
        &self,
        topic: &str,
        event_type: &str,
        payload: serde_json::Value,
    ) -> crate::AppResult<crate::events::EmitOutcome> {
        self.request.emit_event(topic, event_type, payload).await
    }
}

/// The application's `f(updated_node)` callback, run after commit only.
pub trait CommitHook: Send + Sync + 'static {
    fn name(&self) -> &'static str;
    fn on_commit(&self, ctx: HookContext, changes: Arc<ChangeSet>) -> impl Future<Output = Result<(), HookError>> + Send;
}

pub(crate) trait ErasedHook: Send + Sync {
    fn name(&self) -> &'static str;
    fn run(&self, ctx: HookContext, cs: Arc<ChangeSet>) -> BoxFuture<'static, Result<(), HookError>>;
}
pub(crate) struct HookBox<H: CommitHook>(pub Arc<H>);
impl<H: CommitHook> ErasedHook for HookBox<H> {
    fn name(&self) -> &'static str {
        self.0.name()
    }
    fn run(&self, ctx: HookContext, cs: Arc<ChangeSet>) -> BoxFuture<'static, Result<(), HookError>> {
        let h = self.0.clone();
        Box::pin(async move { h.on_commit(ctx, cs).await })
    }
}

struct Slot {
    hook: Arc<dyn ErasedHook>,
    queue: Mutex<VecDeque<(Arc<ChangeSet>, RequestContext)>>,
    gap: AtomicBool,
    notify: Notify,
    busy: AtomicUsize,
}

pub(crate) struct HookDispatcher {
    slots: Vec<Arc<Slot>>,
    capacity: usize,
    timeout: Duration,
    max_depth: u8,
    stop: tokio_util::sync::CancellationToken,
}

impl HookDispatcher {
    pub(crate) fn new(hooks: Vec<Arc<dyn ErasedHook>>, capacity: usize, timeout: Duration, max_depth: u8) -> Arc<HookDispatcher> {
        let slots = hooks
            .into_iter()
            .map(|hook| Arc::new(Slot { hook, queue: Mutex::new(VecDeque::new()), gap: AtomicBool::new(false), notify: Notify::new(), busy: AtomicUsize::new(0) }))
            .collect();
        Arc::new(HookDispatcher { slots, capacity, timeout, max_depth, stop: tokio_util::sync::CancellationToken::new() })
    }

    /// Starts one task per hook.
    pub(crate) fn start(self: &Arc<Self>) {
        for slot in &self.slots {
            let me = self.clone();
            let slot = slot.clone();
            tokio::spawn(async move { me.worker(slot).await });
        }
    }

    /// Enqueues a committed ChangeSet for every hook except the one that made it.
    pub(crate) fn dispatch(&self, ctx: &RequestContext, cs: Arc<ChangeSet>) {
        let counters = &ctx.rt.counters;
        if let Some(c) = &cs.cause {
            if c.depth > self.max_depth {
                counters.chain_truncated.fetch_add(1, Ordering::Relaxed);
                tracing::warn!(target: "emcp", commit_seq = cs.commit_seq, depth = c.depth, "hook chain truncated: commit not dispatched");
                return;
            }
        }
        for slot in &self.slots {
            if cs.cause.as_ref().is_some_and(|c| c.hook == slot.hook.name()) {
                continue;
            }
            let mut q = slot.queue.lock().unwrap();
            q.push_back((cs.clone(), ctx.clone()));
            counters.hooks_queued.fetch_add(1, Ordering::Relaxed);
            while q.len() > self.capacity {
                q.pop_front();
                slot.gap.store(true, Ordering::SeqCst);
                counters.hooks_dropped.fetch_add(1, Ordering::Relaxed);
                counters.hooks_queued.fetch_sub(1, Ordering::Relaxed);
            }
            drop(q);
            slot.notify.notify_one();
        }
    }

    async fn worker(&self, slot: Arc<Slot>) {
        loop {
            let item = {
                let mut q = slot.queue.lock().unwrap();
                let it = q.pop_front();
                if it.is_some() {
                    slot.busy.fetch_add(1, Ordering::SeqCst);
                }
                it
            };
            let Some((mut cs, ctx)) = item else {
                tokio::select! {
                    _ = slot.notify.notified() => continue,
                    _ = self.stop.cancelled() => return,
                }
            };
            let counters = ctx.rt.counters.clone();
            counters.hooks_queued.fetch_sub(1, Ordering::Relaxed);
            if slot.gap.swap(false, Ordering::SeqCst) {
                let mut c = (*cs).clone();
                c.gap_before = true;
                cs = Arc::new(c);
            }
            let name = slot.hook.name();
            let mut request = ctx.clone();
            request.protocol = Protocol::Hook;
            request.hook_origin =
                Some(CommitCause { hook: name, parent_commit_seq: cs.commit_seq, depth: cs.cause.as_ref().map(|c| c.depth).unwrap_or(0) });
            let hctx = HookContext { store: ctx.rt.store.clone(), notifier: ctx.rt.notifier.clone(), request };
            let span = tracing::info_span!("emcp.hook", name = name, commit_seq = cs.commit_seq, request_id = %ctx.request_id,
                correlation_id = ctx.correlation_id.as_deref().unwrap_or(""), session = ctx.session.as_ref().map(|s| s.as_str()).unwrap_or(""));
            telemetry::set_parent(&span, ctx.trace.as_ref());
            let fut = slot.hook.run(hctx, cs.clone()).instrument(span.clone());
            let handle = tokio::spawn(fut);
            let abort = handle.abort_handle();
            match tokio::time::timeout(self.timeout, handle).await {
                Ok(Ok(Ok(()))) => {}
                Ok(Ok(Err(e))) => {
                    counters.hooks_failed.fetch_add(1, Ordering::Relaxed);
                    tracing::warn!(target: "emcp", parent: &span, hook = name, request_id = %ctx.request_id, error_message = %e.message, "commit hook failed");
                }
                Ok(Err(join)) => {
                    counters.hooks_failed.fetch_add(1, Ordering::Relaxed);
                    tracing::error!(target: "emcp", parent: &span, hook = name, request_id = %ctx.request_id, panicked = join.is_panic(), "commit hook panicked");
                }
                Err(_) => {
                    abort.abort();
                    counters.hooks_timed_out.fetch_add(1, Ordering::Relaxed);
                    tracing::warn!(target: "emcp", parent: &span, hook = name, request_id = %ctx.request_id, "commit hook timed out and was cancelled");
                }
            }
            drop(cs);
            slot.busy.fetch_sub(1, Ordering::SeqCst);
        }
    }

    /// Number of queued plus running hook invocations.
    pub(crate) fn pending(&self) -> usize {
        self.slots.iter().map(|s| s.queue.lock().unwrap().len() + s.busy.load(Ordering::SeqCst)).sum()
    }

    /// Waits for the queues to drain until `deadline`, then stops the workers; the rest are dropped
    /// and counted.
    pub(crate) async fn drain(&self, deadline: tokio::time::Instant, counters: &crate::metrics::Counters) {
        while self.pending() > 0 && tokio::time::Instant::now() < deadline {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        self.stop.cancel();
        for s in &self.slots {
            let n = s.queue.lock().unwrap().drain(..).count();
            counters.hooks_dropped.fetch_add(n as u64, Ordering::Relaxed);
        }
    }
}
