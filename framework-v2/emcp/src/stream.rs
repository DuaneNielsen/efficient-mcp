//! The event stream: apps publish keyed events, clients subscribe over SSE (or in-process) with replay by
//! `Last-Event-ID`. Events are rows in the framework store, so a second process on the same data file (the other
//! colour of a blue-green pair) delivers them too.
use crate::error::AppResult;
use crate::store::Store;
use axum::response::sse::{Event as SseEvent, KeepAlive, Sse};
use axum::response::{IntoResponse, Response};
use futures::stream::{Stream, StreamExt};
use serde::Serialize;
use serde_json::{Value, json};
use std::convert::Infallible;
use std::sync::Arc;
use std::time::{Duration, SystemTime};
use tokio::sync::{Mutex, broadcast, watch};

/// One stored event.
#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct StoredEvent {
    #[serde(skip)]
    owner: Option<String>,
    pub seq: u64,
    pub ts_ms: i64,
    pub kind: String,
    pub key: String,
    pub data: Value,
}

/// Which events a subscriber wants. `key: None` = all; `Some(k)` = exactly that key. `after` = replay from here.
#[derive(Debug, Clone, Default)]
pub struct EventFilter {
    pub key: Option<String>,
    pub after: Option<u64>,
}

pub(crate) struct BusInner {
    store: Store,
    tx: broadcast::Sender<Arc<StoredEvent>>,
    /// Highest sequence already broadcast to local subscribers; the pump is the only broadcaster.
    pump: Mutex<u64>,
    max_events: i64,
    max_age_ms: i64,
    keep_alive: Duration,
    poll: Duration,
    drain: watch::Sender<bool>,
}

/// The process's handle on the event stream.
#[derive(Clone)]
pub struct EventStream {
    subject: String,
    inner: Arc<BusInner>,
}

fn now_ms() -> i64 {
    SystemTime::now().duration_since(SystemTime::UNIX_EPOCH).map(|d| d.as_millis() as i64).unwrap_or(0)
}

impl EventStream {
    pub(crate) fn for_subject(&self, subject: &str) -> Self {
        Self { inner: self.inner.clone(), subject: subject.into() }
    }
    pub(crate) async fn new(subject: String, store: Store, max_events: u64, max_age_ms: u64, keep_alive_ms: u64, poll_ms: u64) -> EventStream {
        let (tx, _) = broadcast::channel(1024);
        let (drain, _) = watch::channel(false);
        let start = store.event_bounds().await.map(|(_, hi)| hi as u64).unwrap_or(0);
        EventStream {
            subject,
            inner: Arc::new(BusInner {
                store,
                tx,
                pump: Mutex::new(start),
                max_events: max_events as i64,
                max_age_ms: max_age_ms as i64,
                keep_alive: Duration::from_millis(keep_alive_ms),
                poll: Duration::from_millis(poll_ms),
                drain,
            }),
        }
    }

    /// Delivers events written by other processes on the same file.
    pub(crate) fn start_watcher(&self) {
        let weak = Arc::downgrade(&self.inner);
        tokio::spawn(async move {
            loop {
                let Some(inner) = weak.upgrade() else { return };
                let poll = inner.poll;
                let me = EventStream { inner, subject: String::new() };
                if me.inner.tx.receiver_count() > 0 {
                    let _ = me.pump().await;
                }
                drop(me);
                tokio::time::sleep(poll).await;
            }
        });
    }

    /// Tells open streams the server is draining: they send `emcp.draining` and end, so clients reconnect
    /// (to the other colour) with their last id.
    pub(crate) fn begin_drain(&self) {
        let _ = self.inner.drain.send(true);
    }

    /// Reads events after the last broadcast one and broadcasts them in order.
    async fn pump(&self) -> AppResult<()> {
        let mut last = self.inner.pump.lock().await;
        loop {
            let rows = self.inner.store.event_after(*last as i64, 500).await?;
            if rows.is_empty() {
                return Ok(());
            }
            for (seq, ts_ms, kind, key, data, owner) in rows {
                let ev = StoredEvent { owner, seq: seq as u64, ts_ms, kind, key, data: serde_json::from_str(&data).unwrap_or(Value::Null) };
                *last = ev.seq;
                let _ = self.inner.tx.send(Arc::new(ev));
            }
        }
    }

    /// Appends an event and delivers it to local subscribers; the other process delivers it on its next poll.
    /// Returns the sequence number. Publish after the app's own commit; delivery is at-most-once to a
    /// subscriber that is not connected, replayable from the log while retained.
    pub async fn publish(&self, kind: &str, key: &str, data: Value) -> AppResult<u64> {
        self.append(None, kind, key, data).await
    }

    pub async fn publish_to(&self, owner: &str, kind: &str, key: &str, data: Value) -> AppResult<u64> {
        self.append(Some(owner), kind, key, data).await
    }

    async fn append(&self, owner: Option<&str>, kind: &str, key: &str, data: Value) -> AppResult<u64> {
        let seq = self.inner.store.event_append(owner, kind, key, &data, now_ms(), self.inner.max_events, self.inner.max_age_ms).await?;
        let _ = self.pump().await;
        Ok(seq as u64)
    }

    /// A stream of matching events: the retained ones after `filter.after` (if given), then live ones.
    /// A subscriber that falls behind the live buffer is caught up from the log, never silently skipped; a
    /// replay that starts before the oldest retained event first yields `emcp.gap`. When the server drains,
    /// the stream yields `emcp.draining` and ends.
    pub fn subscribe(&self, filter: EventFilter) -> impl Stream<Item = StoredEvent> + Send + 'static {
        struct St {
            subject: String,
            inner: Arc<BusInner>,
            rx: broadcast::Receiver<Arc<StoredEvent>>,
            drain: watch::Receiver<bool>,
            filter: EventFilter,
            sent: u64,
            replay: std::collections::VecDeque<StoredEvent>,
            init: bool,
            done: bool,
        }
        let st = St {
            subject: self.subject.clone(),
            rx: self.inner.tx.subscribe(),
            drain: self.inner.drain.subscribe(),
            inner: self.inner.clone(),
            filter,
            sent: 0,
            replay: Default::default(),
            init: false,
            done: false,
        };
        fn synthetic(kind: &str) -> StoredEvent {
            StoredEvent { owner: None, seq: 0, ts_ms: now_ms(), kind: kind.into(), key: String::new(), data: json!({}) }
        }
        async fn load(inner: &BusInner, after: u64, into: &mut std::collections::VecDeque<StoredEvent>) {
            let mut a = after as i64;
            while let Ok(rows) = inner.store.event_after(a, 500).await {
                if rows.is_empty() {
                    break;
                }
                for (seq, ts_ms, kind, key, data, owner) in rows {
                    a = seq;
                    into.push_back(StoredEvent { owner, seq: seq as u64, ts_ms, kind, key, data: serde_json::from_str(&data).unwrap_or(Value::Null) });
                }
            }
        }
        futures::stream::unfold(st, |mut st| async move {
            if st.done {
                return None;
            }
            if !st.init {
                st.init = true;
                match st.filter.after {
                    Some(a) => {
                        st.sent = a;
                        if let Ok((lo, hi)) = st.inner.store.event_bounds().await {
                            // A client may carry its cursor to a freshly initialized store.
                            // Resume at the beginning of its history after reporting the gap.
                            let ahead = a > hi as u64;
                            if ahead {
                                st.sent = 0;
                            }
                            if ahead || (lo > 0 && a.saturating_add(1) < lo as u64) {
                                let mut g = synthetic("emcp.gap");
                                g.data = json!({"after": a, "oldest_retained": lo});
                                st.replay.push_back(g);
                            }
                        }
                        load(&st.inner, st.sent, &mut st.replay).await;
                    }
                    None => st.sent = *st.inner.pump.lock().await,
                }
            }
            loop {
                if let Some(ev) = st.replay.pop_front() {
                    if ev.seq > 0 {
                        st.sent = st.sent.max(ev.seq);
                    }
                    if ev.seq == 0 || (ev.owner.as_deref().is_none_or(|o| o == st.subject) && st.filter.key.as_deref().is_none_or(|k| k == ev.key)) {
                        return Some((ev, st));
                    }
                    continue;
                }
                if *st.drain.borrow() {
                    st.done = true;
                    return Some((synthetic("emcp.draining"), st));
                }
                tokio::select! {
                    _ = st.drain.changed() => continue,
                    r = st.rx.recv() => match r {
                        Ok(ev) => {
                            if ev.seq <= st.sent {
                                continue;
                            }
                            st.sent = ev.seq;
                            if ev.owner.as_deref().is_none_or(|o| o == st.subject) && st.filter.key.as_deref().is_none_or(|k| k == ev.key) {
                                return Some(((*ev).clone(), st));
                            }
                        }
                        Err(broadcast::error::RecvError::Lagged(_)) => {
                            let from = st.sent;
                            let mut q = std::mem::take(&mut st.replay);
                            load(&st.inner, from, &mut q).await;
                            st.replay = q;
                        }
                        Err(broadcast::error::RecvError::Closed) => return None,
                    }
                }
            }
        })
    }

    /// An SSE response for the stream: `id: <seq>`, `event: <kind>`, `data: <json>`, with keep-alive comments.
    /// Resumes after `Last-Event-ID` when the header is present. Serve it from an app route
    /// (`AppBuilder::http_router`) to keep the app's own URL and wire shape.
    pub fn sse(&self, headers: &http::HeaderMap, key: Option<String>) -> Response {
        let after = headers.get("last-event-id").and_then(|v| v.to_str().ok()).and_then(|v| v.trim().parse::<u64>().ok());
        let s = self.subscribe(EventFilter { key, after }).map(|e| {
            let mut ev = SseEvent::default().event(e.kind).data(e.data.to_string());
            if e.seq > 0 {
                ev = ev.id(e.seq.to_string());
            }
            Ok::<_, Infallible>(ev)
        });
        Sse::new(s).keep_alive(KeepAlive::new().interval(self.inner.keep_alive)).into_response()
    }
}
