//! Long-running handlers, durable ticket records, and spilling large results to files.
//!
//! Memory: at most `tasks.max_active` working tickets; each terminal result is kept for
//! `tasks.retention`, then the ticket and its spill file are freed by a sweeper.
//! The shared store serves ticket status and result across processes and restarts.

use crate::context::{RequestContext, SessionId};
use crate::error::{AppError, AppResult, ErrorEnvelope};
use crate::handler::Entry;
use crate::metrics::Counters;
use serde::{Serialize, Serializer};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime};
use crate::store::{Store, TaskRow};
use tokio::sync::{mpsc, oneshot, watch};
use tracing::Instrument;

pub type TaskId = String;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, serde::Deserialize, schemars::JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum TaskState {
    Working,
    Completed,
    Failed,
    Cancelled,
}
impl TaskState {
    pub fn is_terminal(&self) -> bool {
        !matches!(self, TaskState::Working)
    }
    fn as_str(&self) -> &'static str {
        match self {
            TaskState::Working => "working",
            TaskState::Completed => "completed",
            TaskState::Failed => "failed",
            TaskState::Cancelled => "cancelled",
        }
    }
    fn parse(s: &str) -> TaskState {
        match s {
            "completed" => TaskState::Completed,
            "failed" => TaskState::Failed,
            "cancelled" => TaskState::Cancelled,
            _ => TaskState::Working,
        }
    }
}

fn to_ms(t: SystemTime) -> i64 {
    t.duration_since(SystemTime::UNIX_EPOCH).map(|d| d.as_millis() as i64).unwrap_or(0)
}
fn from_ms(ms: i64) -> SystemTime {
    SystemTime::UNIX_EPOCH + Duration::from_millis(ms.max(0) as u64)
}

enum Persist {
    Create(TaskRow, oneshot::Sender<AppResult<()>>),
    Save(TaskRow, watch::Sender<Option<AppResult<()>>>),
    Flush(oneshot::Sender<()>),
}

/// Returned at once by a long-running REST or MCP call.
#[derive(Debug, Clone, Serialize, serde::Deserialize, schemars::JsonSchema)]
pub struct TaskTicket {
    pub ticket: TaskId,
    pub status: TaskState,
    pub poll_after_ms: u32,
}

#[derive(Debug, Clone, Serialize, serde::Deserialize, schemars::JsonSchema)]
pub struct TaskStatus {
    pub ticket: TaskId,
    pub status: TaskState,
    pub created_at: String,
    pub updated_at: String,
    pub expires_at: Option<String>,
}

/// A result written to a file instead of returned inline.
#[derive(Debug, Clone, PartialEq, Serialize, serde::Deserialize, schemars::JsonSchema)]
pub struct Spill {
    pub path: PathBuf,
    pub bytes: u64,
    pub sha256: String,
    pub media_type: String,
    pub summary: Value,
}

/// Wire forms: `{"output": ..}`, `{"spill": Spill}` or the error envelope `{"error": {..}}`.
#[derive(Debug, Clone, PartialEq)]
pub enum TaskOutcome {
    Output(Value),
    Spilled(Spill),
    Error(ErrorEnvelope),
}
impl Serialize for TaskOutcome {
    fn serialize<S: Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
        match self {
            TaskOutcome::Output(v) => json!({"output": v}).serialize(s),
            TaskOutcome::Spilled(sp) => json!({"spill": sp}).serialize(s),
            TaskOutcome::Error(e) => e.serialize(s),
        }
    }
}

#[derive(Debug, Clone, Serialize)]
pub struct TaskResult {
    pub ticket: TaskId,
    pub status: TaskState,
    pub result: Option<TaskOutcome>,
}

struct TaskEntry {
    subject: String,
    session: Option<SessionId>,
    state: watch::Sender<TaskState>,
    created_at: SystemTime,
    updated_at: SystemTime,
    expires_at: Option<SystemTime>,
    result: Option<TaskOutcome>,
    spill_path: Option<PathBuf>,
    abort: Option<tokio::task::AbortHandle>,
    saved: Option<watch::Receiver<Option<AppResult<()>>>>,
}

pub(crate) struct TasksInner {
    map: Mutex<HashMap<TaskId, TaskEntry>>,
    max_active: usize,
    retention: Duration,
    pub wait_max: Duration,
    threshold: usize,
    spill_dir: PathBuf,
    counters: Arc<Counters>,
    stopping: AtomicBool,
    store: Store,
    /// Identifies this process: tickets it runs are marked failed when it stops.
    owner: String,
    persist_tx: mpsc::UnboundedSender<Persist>,
    persist_rx: Mutex<Option<mpsc::UnboundedReceiver<Persist>>>,
}

/// The in-memory task registry.
#[derive(Clone)]
pub(crate) struct Tasks {
    pub inner: Arc<TasksInner>,
}

pub(crate) fn rfc3339(t: SystemTime) -> String {
    let d = t.duration_since(SystemTime::UNIX_EPOCH).unwrap_or_default();
    let secs = d.as_secs() as i64;
    let (days, rem) = (secs.div_euclid(86400), secs.rem_euclid(86400));
    // civil_from_days (Howard Hinnant)
    let z = days + 719468;
    let era = z.div_euclid(146097);
    let doe = z - era * 146097;
    let yoe = (doe - doe / 1460 + doe / 36524 - doe / 146096) / 365;
    let y = yoe + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let dd = doy - (153 * mp + 2) / 5 + 1;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    let y = if m <= 2 { y + 1 } else { y };
    format!("{y:04}-{m:02}-{dd:02}T{:02}:{:02}:{:02}.{:03}Z", rem / 3600, (rem % 3600) / 60, rem % 60, d.subsec_millis())
}

impl Tasks {
    pub(crate) fn new(max_active: usize, retention: Duration, wait_max: Duration, threshold: usize, spill_dir: PathBuf, counters: Arc<Counters>, store: Store) -> std::io::Result<Tasks> {
        std::fs::create_dir_all(&spill_dir)?;
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            std::fs::set_permissions(&spill_dir, std::fs::Permissions::from_mode(0o700))?;
        }
        // Half-written spill files of a previous process. Finished results stay: their tickets are in the store
        // and another process may be serving them; orphans are removed by the sweeper once the store is read.
        for e in std::fs::read_dir(&spill_dir)?.flatten() {
            if e.path().extension().is_some_and(|x| x == "tmp") {
                let _ = std::fs::remove_file(e.path());
            }
        }
        let (persist_tx, persist_rx) = mpsc::unbounded_channel();
        Ok(Tasks {
            inner: Arc::new(TasksInner {
                map: Mutex::new(HashMap::new()),
                max_active,
                retention,
                wait_max,
                threshold,
                spill_dir,
                counters,
                stopping: AtomicBool::new(false),
                store,
                owner: uuid::Uuid::new_v4().to_string(),
                persist_tx,
                persist_rx: Mutex::new(Some(persist_rx)),
            }),
        })
    }

    pub(crate) fn start_sweeper(&self) {
        // One ordered writer for ticket records, so a ticket's later state never lands before its earlier one.
        if let Some(mut rx) = self.inner.persist_rx.lock().unwrap().take() {
            let store = self.inner.store.clone();
            tokio::spawn(async move {
                while let Some(m) = rx.recv().await {
                    match m {
                        Persist::Create(r, ack) => {
                            let _ = ack.send(store.task_save(r).await);
                        }
                        Persist::Save(r, ack) => {
                            let result = store.task_save(r).await;
                            if let Err(e) = &result {
                                tracing::warn!(target: "emcp", error = %e.message, "task record not saved");
                            }
                            ack.send_replace(Some(result));
                        }
                        Persist::Flush(done) => {
                            let _ = done.send(());
                        }
                    }
                }
            });
        }
        let weak = Arc::downgrade(&self.inner);
        tokio::spawn(async move {
            let mut ticks = 0u64;
            loop {
                tokio::time::sleep(Duration::from_millis(500)).await;
                let Some(inner) = weak.upgrade() else { return };
                let me = Tasks { inner };
                me.sweep();
                ticks += 1;
                me.sweep_store(ticks % 10 == 1).await;
            }
        });
    }

    /// Removes expired records (of any process) and spill files no record refers to.
    async fn sweep_store(&self, orphans: bool) {
        let store = &self.inner.store;
        if let Ok(paths) = store.task_sweep(to_ms(SystemTime::now())).await {
            for p in paths {
                let path = if store.is_postgres() {
                    let Some(name) = std::path::Path::new(&p).file_name() else { continue };
                    self.inner.spill_dir.join(name)
                } else { p.into() };
                let _ = std::fs::remove_file(path);
            }
        }
        if !orphans {
            return;
        }
        let Ok(known) = store.task_spill_paths().await else { return };
        let known: std::collections::HashSet<PathBuf> = known.into_iter().filter_map(|p| {
            let path = PathBuf::from(p);
            if store.is_postgres() { Some(self.inner.spill_dir.join(path.file_name()?)) } else { Some(path) }
        }).map(|p| std::fs::canonicalize(&p).unwrap_or(p)).collect();
        let Ok(rd) = std::fs::read_dir(&self.inner.spill_dir) else { return };
        for e in rd.flatten() {
            let p = e.path();
            let old = e.metadata().and_then(|m| m.modified()).ok().and_then(|m| m.elapsed().ok()).is_some_and(|d| d > Duration::from_secs(60));
            if p.extension().is_some_and(|x| x == "json") && old && !known.contains(&std::fs::canonicalize(&p).unwrap_or(p.clone())) {
                let _ = std::fs::remove_file(p);
            }
        }
    }

    fn row_of(&self, ticket: &str, e: &TaskEntry) -> TaskRow {
        TaskRow {
            ticket: ticket.to_string(),
            session: e.session.as_ref().map(|s| s.as_str().to_string()),
            state: e.state.borrow().as_str().to_string(),
            created_ms: to_ms(e.created_at),
            updated_ms: to_ms(e.updated_at),
            expires_ms: e.expires_at.map(to_ms),
            outcome: e.result.as_ref().and_then(|o| serde_json::to_string(o).ok()),
            spill_path: e.spill_path.as_ref().map(|p| p.to_string_lossy().into_owned()),
            owner: self.inner.owner.clone(),
            owner_subject: Some(e.subject.clone()),
        }
    }
    fn persist(&self, ticket: &str, e: &mut TaskEntry) {
        let (ack, saved) = watch::channel(None);
        e.saved = Some(saved);
        let _ = self.inner.persist_tx.send(Persist::Save(self.row_of(ticket, e), ack));
    }

    fn outcome_of(s: &str) -> Option<TaskOutcome> {
        let v: Value = serde_json::from_str(s).ok()?;
        if let Some(o) = v.get("output") {
            return Some(TaskOutcome::Output(o.clone()));
        }
        if let Some(sp) = v.get("spill") {
            return serde_json::from_value(sp.clone()).ok().map(TaskOutcome::Spilled);
        }
        serde_json::from_value::<ErrorEnvelope>(v).ok().map(TaskOutcome::Error)
    }
    fn status_of_row(r: &TaskRow) -> TaskStatus {
        TaskStatus {
            ticket: r.ticket.clone(),
            status: TaskState::parse(&r.state),
            created_at: rfc3339(from_ms(r.created_ms)),
            updated_at: rfc3339(from_ms(r.updated_ms)),
            expires_at: r.expires_ms.map(|m| rfc3339(from_ms(m))),
        }
    }
    fn row_visible(r: &TaskRow, subject: &str, session: Option<&SessionId>) -> bool {
        r.owner_subject.as_deref().is_none_or(|owner| owner == subject) && r.session.as_deref() == session.map(|s| s.as_str())
    }
    fn not_found(ticket: &str) -> AppError {
        AppError::not_found("unknown or expired task ticket").with_details(json!({"ticket": ticket}))
    }

    /// Status of a ticket run by this process or, from the store, by another process (or before a restart).
    pub(crate) async fn status_any(&self, ticket: &str, subject: &str, session: Option<&SessionId>) -> AppResult<TaskStatus> {
        match self.status(ticket, subject, session) {
            Ok(s) => Ok(s),
            Err(local) => match self.inner.store.task_load(ticket).await? {
                Some(r) if Self::row_visible(&r, subject, session) => Ok(Self::status_of_row(&r)),
                _ => Err(local),
            },
        }
    }

    /// Cancels a ticket this process runs. A ticket run by another process cannot be cancelled from here.
    pub(crate) async fn cancel_any(&self, ticket: &str, subject: &str, session: Option<&SessionId>) -> AppResult<TaskStatus> {
        match self.cancel(ticket, subject, session) {
            Ok(s) => Ok(s),
            Err(local) => match self.inner.store.task_load(ticket).await? {
                Some(r) if Self::row_visible(&r, subject, session) => {
                    if TaskState::parse(&r.state).is_terminal() {
                        Ok(Self::status_of_row(&r))
                    } else {
                        Err(AppError::conflict("task runs on another server process and cannot be cancelled from this one").with_details(json!({"ticket": ticket})))
                    }
                }
                _ => Err(local),
            },
        }
    }

    async fn result_remote(&self, ticket: &str, subject: &str, session: Option<&SessionId>, wait: Duration, local: AppError) -> AppResult<Result<TaskResult, TaskStatus>> {
        let end = tokio::time::Instant::now() + wait.min(self.inner.wait_max);
        loop {
            let Some(r) = self.inner.store.task_load(ticket).await?.filter(|r| Self::row_visible(r, subject, session)) else { return Err(local) };
            let st = TaskState::parse(&r.state);
            if st.is_terminal() {
                let mut result = r.outcome.as_deref().and_then(Self::outcome_of);
                if let Some(TaskOutcome::Spilled(spill)) = &mut result {
                    if self.inner.store.is_postgres() {
                        let bytes = self.inner.store.task_spill_body(ticket).await?;
                        let filename = format!("{ticket}.json");
                        let dir = self.inner.spill_dir.clone();
                        spill.path = tokio::task::spawn_blocking(move || write_spill_file(&dir,&filename,&bytes))
                            .await.map_err(AppError::internal)??;
                    }
                }
                return Ok(Ok(TaskResult { ticket: ticket.to_string(), status: st, result }));
            }
            if tokio::time::Instant::now() >= end {
                return Ok(Err(Self::status_of_row(&r)));
            }
            tokio::time::sleep(Duration::from_millis(200)).await;
        }
    }

    /// Read at most one chunk. Local completion can precede the asynchronous database save.
    pub(crate) async fn spill_chunk(&self, ticket: &str, subject: &str, session: Option<&SessionId>, offset: u64) -> AppResult<(Vec<u8>, u64)> {
        const CHUNK_BYTES: u64 = 64 * 1024;
        let local = {
            let map = self.inner.map.lock().unwrap();
            match map.get(ticket) {
                Some(entry) => {
                    if entry.subject != subject || entry.session.as_ref() != session || entry.expires_at.is_some_and(|t| t <= SystemTime::now()) {
                        return Err(Self::not_found(ticket));
                    }
                    let Some(TaskOutcome::Spilled(spill)) = &entry.result else { return Err(Self::not_found(ticket)) };
                    Some((spill.path.clone(), spill.bytes))
                }
                None => None,
            }
        };
        let (path, total) = match local {
            Some((path, bytes)) => (Some(path), bytes),
            None => {
                let row = self.inner.store.task_load(ticket).await?.ok_or_else(|| Self::not_found(ticket))?;
                // Legacy rows have no recorded owner to authorize a remote download.
                if row.owner_subject.as_deref() != Some(subject) || !Self::row_visible(&row, subject, session)
                    || row.expires_ms.is_some_and(|t| t <= to_ms(SystemTime::now())) {
                    return Err(Self::not_found(ticket));
                }
                let Some(TaskOutcome::Spilled(spill)) = row.outcome.as_deref().and_then(Self::outcome_of) else {
                    return Err(Self::not_found(ticket));
                };
                ((!self.inner.store.is_postgres()).then_some(spill.path), spill.bytes)
            }
        };
        if offset >= total {
            return Err(AppError::invalid_input("chunk offset is outside the result"));
        }
        let length = (total - offset).min(CHUNK_BYTES) as usize;
        let bytes = if let Some(path) = path {
            tokio::task::spawn_blocking(move || -> std::io::Result<Vec<u8>> {
                use std::io::{Read, Seek, SeekFrom};
                let mut file = std::fs::File::open(path)?;
                file.seek(SeekFrom::Start(offset))?;
                let mut bytes = vec![0; length];
                file.read_exact(&mut bytes)?;
                Ok(bytes)
            }).await.map_err(AppError::internal)?.map_err(AppError::internal)?
        } else {
            self.inner.store.task_spill_slice(ticket, offset, length).await?
        };
        if bytes.len() != length {
            return Err(AppError::unavailable("incomplete task result chunk"));
        }
        Ok((bytes, total))
    }

    fn sweep(&self) {
        let now = SystemTime::now();
        let mut m = self.inner.map.lock().unwrap();
        let expired: Vec<TaskId> = m.iter().filter(|(_, e)| e.expires_at.is_some_and(|x| x <= now)).map(|(k, _)| k.clone()).collect();
        for k in expired {
            if let Some(e) = m.remove(&k) {
                if let Some(p) = e.spill_path {
                    let _ = std::fs::remove_file(p);
                }
                self.inner.counters.tasks_retained.fetch_sub(1, Ordering::Relaxed);
            }
        }
    }

    fn active(m: &HashMap<TaskId, TaskEntry>) -> usize {
        m.values().filter(|e| !e.state.borrow().is_terminal()).count()
    }

    /// Creates a ticket and runs the handler on the shared runtime with the caller's context.
    pub(crate) async fn submit(&self, entry: Arc<Entry>, ctx: RequestContext, input: Value) -> AppResult<TaskTicket> {
        if self.inner.stopping.load(Ordering::SeqCst) {
            return Err(AppError::unavailable("server is stopping"));
        }
        let ticket = uuid::Uuid::now_v7().to_string();
        let (tx, _rx) = watch::channel(TaskState::Working);
        let (ack, persisted) = oneshot::channel();
        {
            let mut m = self.inner.map.lock().unwrap();
            if Self::active(&m) >= self.inner.max_active {
                return Err(AppError::unavailable("too many working tasks").with_details(json!({"max_active": self.inner.max_active})));
            }
            let now = SystemTime::now();
            let entry = TaskEntry { subject: ctx.principal().subject.clone(), session: ctx.session.clone(), state: tx, created_at: now, updated_at: now, expires_at: None, result: None, spill_path: None, abort: None, saved: None };
            self.inner.persist_tx.send(Persist::Create(self.row_of(&ticket, &entry), ack))
                .map_err(|_| AppError::unavailable("task writer stopped"))?;
            m.insert(ticket.clone(), entry);
        }
        self.inner.counters.tasks_active.fetch_add(1, Ordering::Relaxed);
        self.inner.counters.tasks_retained.fetch_add(1, Ordering::Relaxed);
        let (created, saved) = oneshot::channel();
        let me = self.clone();
        let t = ticket.clone();
        let span = tracing::info_span!("emcp.task", ticket = %ticket, handler = entry.name, state = tracing::field::Empty, outcome = tracing::field::Empty);
        crate::telemetry::set_parent(&span, ctx.trace.as_ref());
        let span2 = span.clone();
        let rid = ctx.request_id.clone();
        let trace_supplied = ctx.trace.clone();
        let handle = tokio::spawn(
            async move {
                if let Err(error) = persisted.await.unwrap_or_else(|_| Err(AppError::unavailable("task writer stopped"))) {
                    me.inner.map.lock().unwrap().remove(&t);
                    me.inner.counters.tasks_active.fetch_sub(1, Ordering::Relaxed);
                    me.inner.counters.tasks_retained.fetch_sub(1, Ordering::Relaxed);
                    crate::telemetry::record_error(&span2, &error);
                    let _ = created.send(Err(error));
                    return;
                }
                let _ = created.send(Ok(()));
                let r = entry.invoke(ctx, input).await;
                let (state, outcome, spill_path) = match r {
                    Ok(out) => match me.maybe_spill(&t, &out.value, out.summary) {
                        Ok(Some(sp)) => {
                            let p = sp.path.clone();
                            (TaskState::Completed, TaskOutcome::Spilled(sp), Some(p))
                        }
                        Ok(None) => (TaskState::Completed, TaskOutcome::Output(out.value), None),
                        Err(e) => (TaskState::Failed, TaskOutcome::Error(e.envelope(rid.as_str(), None)), None),
                    },
                    Err(e) => {
                        let tid = crate::telemetry::trace_id(&span2, trace_supplied.as_ref());
                        (TaskState::Failed, TaskOutcome::Error(e.envelope(rid.as_str(), tid.as_deref())), None)
                    }
                };
                span2.record("state", format!("{state:?}").to_lowercase().as_str());
                match &outcome {
                    TaskOutcome::Error(env) => {
                        crate::telemetry::RequestOutcome::from_error_kind(&env.error.kind).record(&span2, &env.error.message);
                    }
                    _ => { span2.record("outcome", "ok"); }
                }
                me.finish(&t, state, Some(outcome), spill_path);
            }
            .instrument(span),
        );
        if let Some(e) = self.inner.map.lock().unwrap().get_mut(&ticket) {
            if !e.state.borrow().is_terminal() {
                e.abort = Some(handle.abort_handle());
            }
        }
        saved.await.map_err(AppError::internal)??;
        Ok(TaskTicket { ticket, status: TaskState::Working, poll_after_ms: 250 })
    }

    fn maybe_spill(&self, ticket: &str, v: &Value, summary: Value) -> AppResult<Option<Spill>> {
        let bytes = serde_json::to_vec(v).map_err(AppError::internal)?;
        if bytes.len() <= self.inner.threshold {
            return Ok(None);
        }
        let path = self.inner.spill_dir.join(format!("{ticket}.json"));
        let tmp = self.inner.spill_dir.join(format!("{ticket}.tmp"));
        let write = || -> std::io::Result<()> {
            use std::io::Write;
            let mut opts = std::fs::OpenOptions::new();
            opts.write(true).create_new(true);
            #[cfg(unix)]
            {
                use std::os::unix::fs::OpenOptionsExt;
                opts.mode(0o600);
            }
            let mut f = opts.open(&tmp)?;
            f.write_all(&bytes)?;
            f.sync_all()?;
            std::fs::rename(&tmp, &path)
        };
        write().map_err(AppError::internal)?;
        self.inner.counters.tasks_spilled.fetch_add(1, Ordering::Relaxed);
        let abs = std::fs::canonicalize(&path).unwrap_or(path);
        Ok(Some(Spill {
            path: abs,
            bytes: bytes.len() as u64,
            sha256: hex::encode(Sha256::digest(&bytes)),
            media_type: "application/json".into(),
            summary,
        }))
    }

    fn finish(&self, ticket: &str, state: TaskState, outcome: Option<TaskOutcome>, spill_path: Option<PathBuf>) {
        let mut m = self.inner.map.lock().unwrap();
        let Some(e) = m.get_mut(ticket) else { return };
        if e.state.borrow().is_terminal() {
            if let Some(p) = spill_path {
                let _ = std::fs::remove_file(p);
            }
            return;
        }
        let now = SystemTime::now();
        e.updated_at = now;
        e.expires_at = Some(now + self.inner.retention);
        e.result = outcome;
        e.spill_path = spill_path;
        e.abort = None;
        e.state.send_replace(state);
        self.inner.counters.tasks_active.fetch_sub(1, Ordering::Relaxed);
        self.persist(ticket, e);
    }

    fn lookup<'a>(m: &'a mut HashMap<TaskId, TaskEntry>, ticket: &str, subject: &str, session: Option<&SessionId>) -> AppResult<&'a mut TaskEntry> {
        let nf = || Self::not_found(ticket);
        let e = m.get_mut(ticket).ok_or_else(nf)?;
        if e.subject != subject || e.session.as_ref() != session {
            return Err(nf());
        }
        Ok(e)
    }

    fn status_of(ticket: &str, e: &TaskEntry) -> TaskStatus {
        TaskStatus {
            ticket: ticket.to_string(),
            status: *e.state.borrow(),
            created_at: rfc3339(e.created_at),
            updated_at: rfc3339(e.updated_at),
            expires_at: e.expires_at.map(rfc3339),
        }
    }

    pub(crate) fn status(&self, ticket: &str, subject: &str, session: Option<&SessionId>) -> AppResult<TaskStatus> {
        let mut m = self.inner.map.lock().unwrap();
        let e = Self::lookup(&mut m, ticket, subject, session)?;
        Ok(Self::status_of(ticket, e))
    }

    /// Waits up to `wait` (capped by `tasks.wait.max`); `Ok(Err(status))` when still working.
    pub(crate) async fn result(&self, ticket: &str, subject: &str, session: Option<&SessionId>, wait: Duration) -> AppResult<Result<TaskResult, TaskStatus>> {
        let rx = {
            let mut m = self.inner.map.lock().unwrap();
            Self::lookup(&mut m, ticket, subject, session).map(|e| e.state.subscribe())
        };
        let mut rx = match rx {
            Ok(rx) => rx,
            Err(local) => return self.result_remote(ticket, subject, session, wait, local).await,
        };
        let wait = wait.min(self.inner.wait_max);
        let _ = tokio::time::timeout(wait, rx.wait_for(|s| s.is_terminal())).await;
        // A caller can immediately hand the ticket to another replica. Wait for
        // this ticket's terminal write without holding the map across an await.
        let (result, saved) = {
            let mut m = self.inner.map.lock().unwrap();
            let e = Self::lookup(&mut m, ticket, subject, session)?;
            let st = *e.state.borrow();
            if !st.is_terminal() {
                return Ok(Err(Self::status_of(ticket, e)));
            }
            (TaskResult { ticket: ticket.to_string(), status: st, result: e.result.clone() }, e.saved.clone())
        };
        if let Some(mut saved) = saved {
            let status = saved.wait_for(Option::is_some).await
                .map_err(|_| AppError::unavailable("task writer stopped"))?;
            status.as_ref().unwrap().clone()?;
        }
        Ok(Ok(result))
    }

    /// Cooperative cancel: the future is dropped at its next await.
    pub(crate) fn cancel(&self, ticket: &str, subject: &str, session: Option<&SessionId>) -> AppResult<TaskStatus> {
        let mut m = self.inner.map.lock().unwrap();
        let e = Self::lookup(&mut m, ticket, subject, session)?;
        if !e.state.borrow().is_terminal() {
            if let Some(a) = e.abort.take() {
                a.abort();
            }
            let now = SystemTime::now();
            e.updated_at = now;
            e.expires_at = Some(now + self.inner.retention);
            e.state.send_replace(TaskState::Cancelled);
            self.inner.counters.tasks_active.fetch_sub(1, Ordering::Relaxed);
            self.persist(ticket, e);
        }
        Ok(Self::status_of(ticket, e))
    }

    /// Stops accepting new tickets and waits until none is working or `deadline` passes.
    pub(crate) async fn finish_working(&self, deadline: tokio::time::Instant) {
        self.inner.stopping.store(true, Ordering::SeqCst);
        while self.inner.counters.tasks_active.load(Ordering::Relaxed) > 0 && tokio::time::Instant::now() < deadline {
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    }

    /// Shutdown: refuse new tickets, stop the ones this process still runs and record them as failed
    /// ("interrupted") so another process answers for them. Finished results and their spill files stay
    /// until they expire, readable by whichever process serves the ticket next.
    pub(crate) async fn shutdown(&self) {
        self.inner.stopping.store(true, Ordering::SeqCst);
        {
            let mut m = self.inner.map.lock().unwrap();
            for e in m.values_mut() {
                if let Some(a) = e.abort.take() {
                    a.abort();
                }
            }
            m.clear();
        }
        // Let queued saves land first, then settle what is still marked working for this process.
        let (tx, rx) = oneshot::channel();
        if self.inner.persist_tx.send(Persist::Flush(tx)).is_ok() {
            let _ = tokio::time::timeout(Duration::from_secs(2), rx).await;
        }
        let now = SystemTime::now();
        let env = ErrorEnvelope {
            error: crate::error::ErrorBody {
                code: "UNAVAILABLE".into(),
                message: "task interrupted: the server process that ran it stopped".into(),
                kind: "Unavailable".into(),
                details: json!({}),
                request_id: String::new(),
                trace_id: None,
            },
        };
        let outcome = serde_json::to_string(&env).unwrap_or_default();
        let _ = self.inner.store.task_interrupt_owned(&self.inner.owner, outcome, to_ms(now), to_ms(now + self.inner.retention)).await;
    }
}

/// Validates `filename` as a plain file name (no path separators, NULs, or traversal), ensures
/// `spill_dir` exists, writes `bytes` to a unique temporary file inside `spill_dir`, flushes and
/// syncs it, and atomically renames it to `spill_dir.join(filename)`.
pub(crate) fn write_spill_file(spill_dir: &std::path::Path, filename: &str, bytes: &[u8]) -> AppResult<PathBuf> {
    if filename.is_empty()
        || filename.contains('/')
        || filename.contains('\\')
        || filename.contains('\0')
        || filename == "."
        || filename == ".."
    {
        return Err(AppError::invalid_input(
            "invalid spill filename: must be a plain file name without path separators or traversal",
        ));
    }
    let mut comps = std::path::Path::new(filename).components();
    match (comps.next(), comps.next()) {
        (Some(std::path::Component::Normal(_)), None) => {}
        _ => {
            return Err(AppError::invalid_input(
                "invalid spill filename: must be a plain file name without path separators or traversal",
            ));
        }
    }

    std::fs::create_dir_all(spill_dir)
        .map_err(|e| AppError::unavailable(format!("spill directory is not writable: {e}")))?;

    let tmp = spill_dir.join(format!(".{filename}.{}.tmp", uuid::Uuid::new_v4()));
    let dest = spill_dir.join(filename);
    let write_res = (|| -> std::io::Result<()> {
        use std::io::Write;
        let mut opts = std::fs::OpenOptions::new();
        opts.write(true).create_new(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;
            opts.mode(0o600);
        }
        let mut f = opts.open(&tmp)?;
        f.write_all(bytes)?;
        f.flush()?;
        f.sync_all()?;
        Ok(())
    })();
    if let Err(e) = write_res {
        let _ = std::fs::remove_file(&tmp);
        return Err(AppError::unavailable(format!("failed to write spill file: {e}")));
    }
    if let Err(e) = std::fs::rename(&tmp, &dest) {
        let _ = std::fs::remove_file(&tmp);
        return Err(AppError::unavailable(format!("failed to finalize spill file: {e}")));
    }
    Ok(dest)
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn rfc3339_formats_epoch_and_known_date() {
        assert_eq!(rfc3339(SystemTime::UNIX_EPOCH), "1970-01-01T00:00:00.000Z");
        let t = SystemTime::UNIX_EPOCH + Duration::from_secs(1_798_761_600);
        assert_eq!(rfc3339(t), "2027-01-01T00:00:00.000Z");
        let leap = SystemTime::UNIX_EPOCH + Duration::from_millis(1_835_442_309_250);
        assert_eq!(rfc3339(leap), "2028-02-29T13:05:09.250Z");
    }

    #[test]
    fn write_spill_file_roundtrip_and_traversal_rejection() {
        let dir = tempfile::tempdir().unwrap();
        let nested = dir.path().join("spill-sub");
        let payload = br#"{"rows":[1,2,3]}"#;
        let path = write_spill_file(&nested, "export-1.json", payload).unwrap();
        assert_eq!(path, nested.join("export-1.json"));
        assert_eq!(std::fs::read(&path).unwrap(), payload);

        for bad in ["", ".", "..", "../escape.json", "a/b.json", "a\\b.json", "bad\0name"] {
            let err = write_spill_file(&nested, bad, payload).unwrap_err();
            assert_eq!(err.code, crate::error::ErrorCode::INVALID_INPUT, "expected INVALID_INPUT for {bad:?}");
        }
    }

    #[test]
    fn write_spill_file_concurrent_writers_produce_valid_files() {
        let dir = tempfile::tempdir().unwrap();
        let spill = dir.path().to_path_buf();
        let mut handles = Vec::new();
        for i in 0..16usize {
            let spill = spill.clone();
            handles.push(std::thread::spawn(move || {
                // Repeat writes to both unique and shared filenames.
                let body = format!("{{\"worker\":{i},\"pad\":\"{}\"}}", "x".repeat(4096));
                let p1 = write_spill_file(&spill, &format!("worker-{i}.json"), body.as_bytes()).unwrap();
                let read1 = std::fs::read_to_string(&p1).unwrap();
                let parsed1: serde_json::Value = serde_json::from_str(&read1).unwrap();
                assert_eq!(parsed1["worker"], i);

                let p2 = write_spill_file(&spill, "shared.json", body.as_bytes()).unwrap();
                let read2 = std::fs::read_to_string(&p2).unwrap();
                let parsed2: serde_json::Value = serde_json::from_str(&read2).unwrap();
                assert!(parsed2["worker"].is_u64());
                assert_eq!(parsed2["pad"].as_str().unwrap().len(), 4096);
            }));
        }
        for h in handles {
            h.join().unwrap();
        }
        // No leftover .tmp files should remain.
        let leftover: Vec<_> = std::fs::read_dir(&spill)
            .unwrap()
            .flatten()
            .filter(|e| e.path().extension().is_some_and(|x| x == "tmp"))
            .collect();
        assert!(leftover.is_empty(), "leftover tmp files: {leftover:?}");
    }

    #[test]
    fn write_spill_file_fails_cleanly_when_dir_unwritable() {
        let dir = tempfile::tempdir().unwrap();
        // Case 1: spill_dir points to a regular file.
        let regular_file = dir.path().join("not-a-dir");
        std::fs::write(&regular_file, b"hello").unwrap();
        let err = write_spill_file(&regular_file, "out.json", b"data").unwrap_err();
        assert_eq!(err.code, crate::error::ErrorCode::UNAVAILABLE);

        // Case 2: spill_dir is read-only (0o555) on Unix (skip assertion only if running as root).
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let ro_dir = dir.path().join("readonly");
            std::fs::create_dir(&ro_dir).unwrap();
            std::fs::set_permissions(&ro_dir, std::fs::Permissions::from_mode(0o555)).unwrap();
            let res = write_spill_file(&ro_dir, "out.json", b"data");
            // Restore permissions before TempDir cleanup.
            let _ = std::fs::set_permissions(&ro_dir, std::fs::Permissions::from_mode(0o700));
            // Non-root users get PermissionDenied -> AppError::Unavailable.
            if std::fs::metadata("/proc/self").is_ok() {
                assert!(res.is_err(), "expected error writing to 0o555 dir");
                assert_eq!(res.unwrap_err().code, crate::error::ErrorCode::UNAVAILABLE);
            }
        }
    }
}
