//! Framework behaviour that needs purpose-built applications: build validation, hook failure
//! handling, queue overflow, hook chains, lifecycle failure, schema digest changes, notify.
use emcp::*;
use emcp_testkit::*;
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

fn id(name: &'static str) -> AppIdentity {
    AppIdentity { name, version: "0.0.1", env_prefix: "T", config_file: "t.yaml", data_dir: "./data" }
}

emcp_testkit::backend_cases!(initialize_includes_only_configured_instructions);
async fn initialize_includes_only_configured_instructions() {
    let plain = AppBuilder::new(id("plain")).build().unwrap();
    let server = TestServer::start(plain, TestConfig::default()).await;
    let init = server.mcp(None).await.server_info;
    assert!(init.get("instructions").is_none(), "{init}");
    server.stop().await;

    let guide = "Start with `list_notes`.\nThen read a note by ID.";
    let app = AppBuilder::new(id("guided")).instructions(guide.to_owned()).build().unwrap();
    let server = TestServer::start(app, TestConfig::default()).await;
    let init = server.mcp(None).await.server_info;
    assert_eq!(init["instructions"], guide);
    server.stop().await;
}

fn note_type(strict: bool) -> DocumentType {
    let schema = if strict {
        json!({"type": "object", "required": ["text", "level"], "properties": {"text": {"type": "string"}, "level": {"type": "integer"}}})
    } else {
        json!({"type": "object", "required": ["text"], "properties": {"text": {"type": "string"}}})
    };
    DocumentType { name: "note", collection: "notes", schema, indexed_fields: &["text"] }
}

#[derive(Deserialize, JsonSchema)]
struct NoteIn {
    id: String,
    text: String,
}
#[derive(Serialize, Deserialize, JsonSchema)]
struct NoteOut {
    rev: u64,
}
struct PutNote;
impl Handler for PutNote {
    type Input = NoteIn;
    type Output = NoteOut;
    const NAME: &'static str = "put_note";
    const DESCRIPTION: &'static str = "put";
    const SESSION: SessionUse = SessionUse::None;
    async fn call(&self, ctx: &RequestContext, i: NoteIn) -> AppResult<NoteOut> {
        let c = ctx.store().transaction(ctx, move |tx| tx.put("notes", &i.id, "note", json!({"text": i.text}), None)).await?;
        Ok(NoteOut { rev: c.value })
    }
}

#[derive(Deserialize, JsonSchema)]
#[allow(dead_code)]
struct Nested {
    inner: Vec<String>,
}
struct NestedGet;
impl Handler for NestedGet {
    type Input = Nested;
    type Output = NoteOut;
    const NAME: &'static str = "nested_get";
    const DESCRIPTION: &'static str = "x";
    const SESSION: SessionUse = SessionUse::None;
    async fn call(&self, _ctx: &RequestContext, _i: Nested) -> AppResult<NoteOut> {
        Ok(NoteOut { rev: 0 })
    }
}

#[test]
fn build_rejects_invalid_registries() {
    let b = || AppBuilder::new(id("b")).document_type(note_type(false));
    let e = b().mcp_only_named(PutNote, "x").mcp_only_named(PutNote, "y").build().err();
    assert_eq!(e, Some(BuildError::DuplicateHandler("put_note".into())));
    let e = b()
        .rest_only(PutNote, Method::POST, "/n")
        .rest_only(NestedGet, Method::POST, "/n")
        .build()
        .err();
    assert_eq!(e, Some(BuildError::DuplicateRoute("POST /n".into())));
    let e = b().rest_only(NestedGet, Method::GET, "/q").build().err();
    assert_eq!(e, Some(BuildError::QueryInputNotFlat { handler: "nested_get".into(), field: "inner".into() }));
    let e = b().mcp_only_named(PutNote, "t").mcp_only_named(NestedGet, "t").build().err();
    assert_eq!(e, Some(BuildError::DuplicateTool("t".into())));
    let e = b().skill(Skill { name: "Bad_Name", summary: "", body: "" }).build().err();
    assert_eq!(e, Some(BuildError::InvalidSkillName("Bad_Name".into())));
    let e = b().skill(Skill { name: "a", summary: "", body: "" }).skill(Skill { name: "a", summary: "", body: "" }).build().err();
    assert_eq!(e, Some(BuildError::DuplicateSkill("a".into())));
    let e = b().link_type(LinkType { name: "l", from: "notes", to: "ghosts", acyclic: false }).build().err();
    assert_eq!(e, Some(BuildError::UnknownDocumentType("ghosts".into())));
    let e = b().telemetry_fields(&["request_id"]).build().err();
    assert_eq!(e, Some(BuildError::InvalidTelemetryField("request_id".into())));
    let e = b().rest_only(PutNote, Method::GET, "/_emcp/x").build().err();
    assert!(matches!(e, Some(BuildError::DuplicateRoute(_))), "/_emcp is reserved");
    let e = b()
        .http_hook("SessionStart", |_, _| async { Ok(None) })
        .http_hook("SessionStart", |_, _| async { Ok(None) })
        .build()
        .err();
    assert_eq!(e, Some(BuildError::DuplicateHttpHook("SessionStart".into())));
    let e = b().http_hook("", |_, _| async { Ok(None) }).build().err();
    assert!(matches!(e, Some(BuildError::InvalidName(_))));
}

emcp_testkit::backend_cases!(registry_checks_composed_handlers_before_serving);
async fn registry_checks_composed_handlers_before_serving() {
    let app = AppBuilder::new(id("compose")).internal(PutNote).build().unwrap();
    app.require_handler::<PutNote>().unwrap();
    let missing = app.require_handler::<NestedGet>().unwrap_err();
    assert_eq!(missing.name, NestedGet::NAME);
    assert_eq!(missing.rust_type, std::any::type_name::<NestedGet>());
    // A caller may also make a conditional choice after startup. Missing dynamic targets
    // retain their generic wire error; the server log names the Rust type.
    let server = TestServer::start(app, TestConfig::default()).await;
    let err = server.context().call::<NestedGet>(Nested { inner: vec![] }).await.err().unwrap();
    assert_eq!(err.code.as_str(), "INTERNAL");
}

#[test]
fn document_declarations_identify_the_invalid_name() {
    for (name, collection, fields, reason) in [
        ("bad name", "notes", &[][..], "document type"),
        ("note", "bad name", &[][..], "collection"),
        ("note", "notes", &["bad name"][..], "indexed field"),
    ] {
        let err = DocumentType::try_new(name, collection, json!({}), fields).unwrap_err();
        assert_eq!(err, BuildError::InvalidName(format!("{reason} \"bad name\"")));
    }
    let declaration = DocumentType::try_new("Note.v1", "notes-2", json!({}), &["field_1"]).unwrap();
    AppBuilder::new(id("valid")).document_type(declaration).build().unwrap();
    // Existing struct literals may use opaque document-type identifiers.
    let legacy = DocumentType { name: "my schema/v1", ..note_type(false) };
    AppBuilder::new(id("legacy")).document_type(legacy).build().unwrap();
}

#[derive(Serialize, JsonSchema)]
struct SpillReport {
    spill: String,
}
struct ReportSpill;
impl Handler for ReportSpill {
    type Input = NoteIn;
    type Output = SpillReport;
    const NAME: &'static str = "report_spill";
    const DESCRIPTION: &'static str = "Report the contents of a spill.";
    const SESSION: SessionUse = SessionUse::None;
    const COMPLETION: Completion = Completion::LongRunning;
    async fn call(&self, _: &RequestContext, input: NoteIn) -> AppResult<SpillReport> {
        Ok(SpillReport { spill: input.text })
    }
}

emcp_testkit::backend_cases!(application_spill_field_survives_inline_and_spilled_results);
async fn application_spill_field_survives_inline_and_spilled_results() {
    let app = AppBuilder::new(id("spills")).tool(ReportSpill).build().unwrap();
    let s = TestServer::start(app, TestConfig::default().yaml("tasks: {spill: {threshold_bytes: 1024}}")).await;
    let inline = s.mcp_without_tasks(None).await.call("report_spill", json!({"id": "a", "text": "water"}), CallMeta::default()).await;
    assert_eq!(inline["structuredContent"], json!({"spill": "water"}));
    assert!(inline["_meta"].get("emcp/spilled").is_none());
    let large = "water".repeat(512);
    let mcp = s.mcp(None).await;
    let task = mcp.call("report_spill", json!({"id": "b", "text": large}), CallMeta::default()).await;
    let done = mcp.task_result(task["taskId"].as_str().unwrap()).await;
    let result = &done["result"];
    assert_eq!(result["_meta"]["emcp/spilled"], true);
    assert_eq!(result["content"][0]["type"], "resource_link");
    let bytes = std::fs::read(result["structuredContent"]["spill"]["path"].as_str().unwrap()).unwrap();
    assert_eq!(serde_json::from_slice::<serde_json::Value>(&bytes).unwrap(), json!({"spill": large}));
}

/// A hook whose behaviour is chosen per test.
#[derive(Clone)]
enum Mode {
    Record,
    Fail,
    Panic,
    Slow(u64),
    /// Blocks until the test adds permits.
    Gate(Arc<tokio::sync::Semaphore>),
    /// Writes a derived note for every original commit, so chains can be observed.
    Chain,
}
struct TestHook {
    name: &'static str,
    mode: Mode,
    seen: Arc<Mutex<Vec<(u64, bool, Option<u8>)>>>,
    calls: Arc<AtomicUsize>,
}
impl CommitHook for TestHook {
    fn name(&self) -> &'static str {
        self.name
    }
    async fn on_commit(&self, ctx: HookContext, cs: Arc<ChangeSet>) -> Result<(), HookError> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        self.seen.lock().unwrap().push((cs.commit_seq, cs.gap_before, cs.cause.as_ref().map(|c| c.depth)));
        assert_eq!(ctx.request.protocol, Protocol::Hook);
        match self.mode {
            Mode::Record => Ok(()),
            Mode::Fail => Err(HookError::new("deliberate")),
            Mode::Panic => panic!("deliberate hook panic"),
            Mode::Slow(ms) => {
                tokio::time::sleep(Duration::from_millis(ms)).await;
                Ok(())
            }
            Mode::Gate(ref g) => {
                g.acquire().await.unwrap().forget();
                Ok(())
            }
            Mode::Chain => {
                let n = format!("{}-derived-{}", self.name, cs.commit_seq);
                ctx.store.transaction(&ctx.request, move |tx| tx.put("notes", &n, "note", json!({"text": "d"}), None)).await?;
                Ok(())
            }
        }
    }
}

fn hook(name: &'static str, mode: Mode) -> (TestHook, Arc<Mutex<Vec<(u64, bool, Option<u8>)>>>, Arc<AtomicUsize>) {
    let seen = Arc::new(Mutex::new(vec![]));
    let calls = Arc::new(AtomicUsize::new(0));
    (TestHook { name, mode, seen: seen.clone(), calls: calls.clone() }, seen, calls)
}

fn notes_app(name: &'static str) -> AppBuilder {
    AppBuilder::new(id(name)).document_type(note_type(false)).rest_only(PutNote, Method::POST, "/notes")
}

async fn put(s: &TestServer, id: &str) {
    let (st, v) = s.rest().post("/notes", &json!({"id": id, "text": "t"}), None).await;
    assert_eq!(st, 200, "{v}");
}

emcp_testkit::backend_cases!(failing_panicking_and_slow_hooks_never_roll_back_and_are_counted);
async fn failing_panicking_and_slow_hooks_never_roll_back_and_are_counted() {
    let (h1, _, c1) = hook("fails", Mode::Fail);
    let (h2, _, c2) = hook("panics", Mode::Panic);
    let (h3, _, c3) = hook("slow", Mode::Slow(2000));
    let (h4, seen4, _) = hook("records", Mode::Record);
    let app = notes_app("hooks1").on_commit(h1).on_commit(h2).on_commit(h3).on_commit(h4).build().unwrap();
    let s = TestServer::start(app, TestConfig::default().yaml("hooks:\n  callback:\n    timeout: 100\n")).await;
    put(&s, "a").await;
    put(&s, "b").await;
    assert!(s.wait_hooks_idle(Duration::from_secs(5)).await);
    assert!(s.store().get("notes", "a").await.unwrap().is_some() && s.store().get("notes", "b").await.unwrap().is_some());
    assert_eq!((c1.load(Ordering::SeqCst), c2.load(Ordering::SeqCst), c3.load(Ordering::SeqCst)), (2, 2, 2));
    let seqs: Vec<u64> = seen4.lock().unwrap().iter().map(|x| x.0).collect();
    assert_eq!(seqs, vec![1, 2], "commit_seq order");
    let m = s.metrics();
    assert_eq!(m["emcp.hooks.failed"], 4, "2 errors + 2 panics: {m}");
    assert_eq!(m["emcp.hooks.timed_out"], 2, "{m}");
}

emcp_testkit::backend_cases!(full_hook_queue_drops_oldest_and_flags_the_gap);
async fn full_hook_queue_drops_oldest_and_flags_the_gap() {
    let gate = Arc::new(tokio::sync::Semaphore::new(0));
    let (blocked, seen, calls) = hook("gated", Mode::Gate(gate.clone()));
    let app = notes_app("hooks2").on_commit(blocked).build().unwrap();
    let s = TestServer::start(app, TestConfig::default().yaml("hooks:\n  queue:\n    capacity: 2\n")).await;
    put(&s, "n0").await;
    // Wait until the hook task holds commit 1, so the queue state is deterministic.
    for _ in 0..500 {
        if calls.load(Ordering::SeqCst) == 1 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    for i in 1..8 {
        put(&s, &format!("n{i}")).await;
    }
    gate.add_permits(100);
    assert!(s.wait_hooks_idle(Duration::from_secs(10)).await);
    let seen = seen.lock().unwrap().clone();
    let m = s.metrics();
    // Commit 1 was running; of commits 2..=8 the queue (capacity 2) keeps the newest two.
    assert_eq!(m["emcp.hooks.dropped"], 5, "{m}");
    let delivered: Vec<(u64, bool)> = seen.iter().map(|x| (x.0, x.1)).collect();
    assert_eq!(delivered, vec![(1, false), (7, true), (8, false)], "gap_before marks the first delivery after drops");
}

emcp_testkit::backend_cases!(hook_chains_skip_the_writer_and_stop_at_max_depth);
async fn hook_chains_skip_the_writer_and_stop_at_max_depth() {
    let (a, seen_a, _) = hook("a", Mode::Chain);
    let (b, seen_b, _) = hook("b", Mode::Chain);
    let app = notes_app("hooks3").on_commit(a).on_commit(b).build().unwrap();
    let s = TestServer::start(app, TestConfig::default().yaml("hooks:\n  max_chain_depth: 2\n")).await;
    put(&s, "root").await;
    for _ in 0..50 {
        assert!(s.wait_hooks_idle(Duration::from_secs(5)).await);
        tokio::time::sleep(Duration::from_millis(20)).await;
        if s.server().hooks_pending() == 0 {
            break;
        }
    }
    let a = seen_a.lock().unwrap().clone();
    let b = seen_b.lock().unwrap().clone();
    // a sees: root (depth None), b's derived writes (depth 1), ... never its own writes.
    assert!(a.iter().all(|x| x.2.unwrap_or(0) <= 2) && b.iter().all(|x| x.2.unwrap_or(0) <= 2), "{a:?} {b:?}");
    let m = s.metrics();
    assert!(m["emcp.hooks.chain_truncated"].as_u64().unwrap() >= 1, "{m}");
    // root + depth1 (2 writes) + depth2 (2) + depth3 (2, committed but not dispatched) = 7 commits.
    assert_eq!(s.store().commit_seq(), 7);
}

#[derive(Debug, Clone, Serialize)]
struct Ev(u32);
struct NoSubs;
#[derive(Deserialize, JsonSchema)]
struct EmitIn {}
struct Emit;
impl Handler for Emit {
    type Input = EmitIn;
    type Output = NoteOut;
    const NAME: &'static str = "emit";
    const DESCRIPTION: &'static str = "emit";
    const SESSION: SessionUse = SessionUse::None;
    async fn call(&self, ctx: &RequestContext, _i: EmitIn) -> AppResult<NoteOut> {
        ctx.notifier().emit(ctx, Ev(1)).await?;
        Ok(NoteOut { rev: 0 })
    }
}
emcp_testkit::backend_cases!(emit_without_subscription_handlers_is_unavailable_and_counted);
async fn emit_without_subscription_handlers_is_unavailable_and_counted() {
    let _ = NoSubs;
    let app = notes_app("notify").rest_only(Emit, Method::POST, "/emit").build().unwrap();
    let s = TestServer::start(app, TestConfig::default()).await;
    let (st, v) = s.rest().post("/emit", &json!({}), None).await;
    assert_eq!(st, 503);
    assert_envelope(&v, "UNAVAILABLE");
    assert_eq!(s.metrics()["emcp.notify.unhandled"], 1);
}

struct SeedNote;
impl AppLifecycle for SeedNote {
    async fn start(&self, ctx: &StartContext) -> AppResult<()> {
        ctx.transaction(|tx| tx.put("notes", "seed", "note", json!({"text": "seed"}), None)).await?;
        Ok(())
    }
    async fn shutdown(&self, _: &StartContext) {}
}

struct CaptureStartupSubject(Arc<Mutex<Vec<String>>>);
impl CommitHook for CaptureStartupSubject {
    fn name(&self) -> &'static str { "startup-subject" }
    async fn on_commit(&self, ctx: HookContext, _: Arc<ChangeSet>) -> Result<(), HookError> {
        self.0.lock().unwrap().push(ctx.request.principal().subject.clone());
        Ok(())
    }
}

emcp_testkit::backend_cases!(lifecycle_transaction_dispatches_hooks_as_configured_local_user);
async fn lifecycle_transaction_dispatches_hooks_as_configured_local_user() {
    let subjects = Arc::new(Mutex::new(Vec::new()));
    let app = notes_app("seed").on_commit(CaptureStartupSubject(subjects.clone())).lifecycle(SeedNote).build().unwrap();
    let s = TestServer::start(app, TestConfig::default().yaml("auth:\n  default_user: initializer\n")).await;
    assert!(s.store().get("notes", "seed").await.unwrap().is_some());
    assert!(s.wait_hooks_idle(Duration::from_secs(5)).await);
    assert_eq!(subjects.lock().unwrap().as_slice(), ["initializer"]);
}

struct FailingStart(Arc<AtomicUsize>);
impl AppLifecycle for FailingStart {
    async fn start(&self, ctx: &StartContext) -> AppResult<()> {
        ctx.transaction(|tx| {
            tx.put("notes", "failed", "note", json!({"text": "discard me"}), None)?;
            Err::<(), _>(AppError::unavailable("dependency missing"))
        }).await?;
        Ok(())
    }
    async fn shutdown(&self, _c: &StartContext) {
        self.0.fetch_add(1, Ordering::SeqCst);
    }
}
emcp_testkit::backend_cases!(lifecycle_start_failure_exits_5_and_still_shuts_down);
async fn lifecycle_start_failure_exits_5_and_still_shuts_down() {
    let n = Arc::new(AtomicUsize::new(0));
    let app = notes_app("life").lifecycle(FailingStart(n.clone())).build().unwrap();
    let db = Arc::new(TestDb::new("life"));
    let e = TestServer::try_start_with_db(app, db.clone(), TestConfig::default()).await.err().unwrap();
    assert_eq!((e.phase, e.exit_code), ("lifecycle", 5));
    assert!(e.reason.contains("dependency missing"));
    assert_eq!(n.load(Ordering::SeqCst), 1);
    let s = TestServer::start_with_db(notes_app("life").build().unwrap(), db, TestConfig::default()).await;
    assert!(s.store().get("notes", "failed").await.unwrap().is_none());
}

emcp_testkit::backend_cases!(schema_change_revalidates_stored_documents);
async fn schema_change_revalidates_stored_documents() {
    let db = Arc::new(TestDb::new("schema"));
    let s = TestServer::start_with_db(notes_app("schema").build().unwrap(), db.clone(), TestConfig::default()).await;
    put(&s, "old").await;
    s.stop().await;
    // Stricter schema: the stored note lacks "level" -> refuse to start (exit 3), naming it.
    let strict = AppBuilder::new(id("schema")).document_type(note_type(true)).build().unwrap();
    let e = TestServer::try_start_with_db(strict, db.clone(), TestConfig::default()).await.err().unwrap();
    assert_eq!((e.phase, e.exit_code), ("store", 3));
    assert!(e.reason.contains("{collection: notes, id: old}"), "{}", e.reason);
    // The original schema still opens; a compatible change (extra optional property) is accepted.
    let s = TestServer::start_with_db(notes_app("schema").build().unwrap(), db.clone(), TestConfig::default()).await;
    s.stop().await;
    let relaxed = DocumentType {
        name: "note",
        collection: "notes",
        schema: json!({"type": "object", "required": ["text"], "properties": {"text": {"type": "string"}, "tag": {"type": "string"}}}),
        indexed_fields: &["text"],
    };
    let s = TestServer::start_with_db(AppBuilder::new(id("schema")).document_type(relaxed).build().unwrap(), db, TestConfig::default()).await;
    assert!(s.store().get("notes", "old").await.unwrap().is_some());
}

#[derive(Deserialize, JsonSchema)]
struct CtxIn {}
#[derive(Serialize, Deserialize, JsonSchema)]
struct CtxOut {
    protocol: String,
    session: Option<String>,
    correlation_id: Option<String>,
    metadata: std::collections::BTreeMap<String, String>,
}
struct Echo;
impl Handler for Echo {
    type Input = CtxIn;
    type Output = CtxOut;
    const NAME: &'static str = "echo";
    const DESCRIPTION: &'static str = "context echo";
    const SESSION: SessionUse = SessionUse::Optional;
    async fn call(&self, ctx: &RequestContext, _i: CtxIn) -> AppResult<CtxOut> {
        Ok(CtxOut {
            protocol: ctx.protocol.as_str().into(),
            session: ctx.session.as_ref().map(|s| s.to_string()),
            correlation_id: ctx.correlation_id.clone(),
            metadata: ctx.metadata.clone(),
        })
    }
}
struct EchoVia;
impl Handler for EchoVia {
    type Input = CtxIn;
    type Output = CtxOut;
    const NAME: &'static str = "echo_via";
    const DESCRIPTION: &'static str = "composes echo";
    const SESSION: SessionUse = SessionUse::Optional;
    async fn call(&self, ctx: &RequestContext, i: CtxIn) -> AppResult<CtxOut> {
        ctx.call::<Echo>(i).await
    }
}

emcp_testkit::backend_cases!(context_maps_headers_and_meta_and_propagates_through_composition);
async fn context_maps_headers_and_meta_and_propagates_through_composition() {
    let app = AppBuilder::new(id("ctx"))
        .tool_with_rest(Echo, Method::GET, "/echo")
        .mcp_only(EchoVia)
        .build()
        .unwrap();
    let s = TestServer::start(app, TestConfig::default().yaml("server:\n  context:\n    metadata_headers: [X-Tenant]\n")).await;
    let (_, v) = s.rest().call("GET", "/echo", None, &[("x-emcp-session", "s1"), ("x-correlation-id", "c1"), ("x-tenant", "t9"), ("x-other", "no")]).await;
    assert_eq!(v, json!({"protocol": "rest", "session": "s1", "correlation_id": "c1", "metadata": {"x-tenant": "t9"}}));
    let m = s.mcp(Some("s2")).await;
    let r = m.call("echo_via", json!({}), CallMeta { correlation_id: Some("c2".into()), ..Default::default() }).await;
    assert_eq!(r["structuredContent"], json!({"protocol": "direct", "session": "s2", "correlation_id": "c2", "metadata": {}}));
    let r = m.call("echo", json!({}), CallMeta::default()).await;
    assert_eq!(r["structuredContent"]["protocol"], "mcp");
}

emcp_testkit::backend_cases!(http_hooks_serve_claude_code_wire_json);
async fn http_hooks_serve_claude_code_wire_json() {
    let app = AppBuilder::new(id("hooks"))
        .http_hook("SessionStart", |ctx, req| async move {
            assert_eq!(ctx.protocol, Protocol::Hook);
            assert_eq!(req.event, "SessionStart");
            let who = ctx.session.as_ref().map(|s| s.as_str()).unwrap_or("anon");
            let msg = format!("Notes {who}: 0 new.");
            Ok(Some(HttpHookResponse::context(&msg).with_show(msg)))
        })
        .http_hook("Stop", |_ctx, req| async move {
            if req.payload.get("pending").and_then(|v| v.as_bool()) == Some(true) {
                Ok(Some(
                    HttpHookResponse::block("VIEWER: 1 new, 0 unread, 1 total")
                        .with_show("VIEWER: 1 new, 0 unread, 1 total"),
                ))
            } else {
                Ok(None)
            }
        })
        .http_hook_async("PostToolUse", |_ctx, _req| async move {
            Ok(Some(HttpHookResponse::block("ignored in async").with_show("async notice")))
        })
        .build()
        .unwrap();

    let s = TestServer::start(app, TestConfig::default()).await;

    // SessionStart -> raw Claude Code wire JSON (no REST envelope, no raw context/show keys).
    let (status, body) = s
        .rest()
        .call("POST", "/v1/hooks/SessionStart", Some(&json!({"source": "startup"})), &[("x-emcp-session", "viewer")])
        .await;
    assert_eq!(status, 200);
    assert_eq!(
        body,
        json!({
            "systemMessage": "Notes viewer: 0 new.",
            "hookSpecificOutput": {
                "hookEventName": "SessionStart",
                "additionalContext": "Notes viewer: 0 new."
            }
        })
    );
    assert!(body.get("ok").is_none());
    assert!(body.get("data").is_none());
    assert!(body.get("context").is_none());
    assert!(body.get("show").is_none());

    // Stop (blocking) -> {"decision": "block", "reason": ..., "systemMessage": ...}.
    let (status, body) = s.rest().call("POST", "/v1/hooks/Stop", Some(&json!({"pending": true})), &[]).await;
    assert_eq!(status, 200);
    assert_eq!(
        body,
        json!({
            "decision": "block",
            "reason": "VIEWER: 1 new, 0 unread, 1 total",
            "systemMessage": "VIEWER: 1 new, 0 unread, 1 total"
        })
    );
    assert!(body.get("ok").is_none());
    assert!(body.get("block").is_none());

    // Stop (silent / None) -> {}.
    let (status, body) = s.rest().call("POST", "/v1/hooks/Stop", Some(&json!({"pending": false})), &[]).await;
    assert_eq!(status, 200);
    assert_eq!(body, json!({}));

    // Async hook suppresses decision/reason even if block was set.
    let (status, body) = s.rest().call("POST", "/v1/hooks/PostToolUse", None, &[]).await;
    assert_eq!(status, 200);
    assert_eq!(body, json!({"systemMessage": "async notice"}));

    // Unregistered event -> 404 standard error envelope.
    let (status, body) = s.rest().call("POST", "/v1/hooks/UnknownEvent", Some(&json!({})), &[]).await;
    assert_eq!(status, 404);
    assert_eq!(body["error"]["code"], "NOT_FOUND");
}

#[derive(Deserialize, JsonSchema)]
struct StateIn {
    #[serde(default)]
    value: Option<String>,
}
#[derive(Serialize, JsonSchema)]
struct StateOut {
    session: String,
    stored: Option<String>,
}

struct StatefulSession;
impl Handler for StatefulSession {
    type Input = StateIn;
    type Output = StateOut;
    const NAME: &'static str = "stateful_session";
    const DESCRIPTION: &'static str = "requires a session and stores/reads session KV state";
    const SESSION: SessionUse = SessionUse::Required;
    async fn call(&self, ctx: &RequestContext, i: StateIn) -> AppResult<StateOut> {
        let sess = ctx.require_session()?;
        if let Some(v) = i.value {
            ctx.sessions().put(sess, "val", json!(v)).await?;
        }
        let stored = ctx
            .sessions()
            .get(sess, "val")
            .await?
            .and_then(|v| v.as_str().map(str::to_string));
        Ok(StateOut { session: sess.as_str().to_string(), stored })
    }
}

emcp_testkit::backend_cases!(mcp_session_id_fallback_and_precedence);
async fn mcp_session_id_fallback_and_precedence() {
    let app = AppBuilder::new(id("mcp-sess"))
        .tool_with_rest(StatefulSession, Method::POST, "/state")
        .build()
        .unwrap();
    let s = TestServer::start(app, TestConfig::default()).await;

    // 1. Standard Streamable HTTP client sending ONLY Mcp-Session-Id (no X-EMCP-Session, no _meta).
    let m_only = s.mcp(None).await;
    let mcp_sid = m_only.mcp_session_id().expect("initialize must return Mcp-Session-Id").to_string();
    let r = m_only.call("stateful_session", json!({"value": "hello"}), CallMeta::default()).await;
    assert_ne!(r.get("isError"), Some(&json!(true)), "expected Mcp-Session-Id fallback to succeed: {r}");
    assert_eq!(r["structuredContent"]["session"], mcp_sid);
    assert_eq!(r["structuredContent"]["stored"], "hello");

    // Second call on the same Mcp-Session-Id observes persisted session state.
    let r2 = m_only.call("stateful_session", json!({}), CallMeta::default()).await;
    assert_eq!(r2["structuredContent"]["session"], mcp_sid);
    assert_eq!(r2["structuredContent"]["stored"], "hello");

    // 2. Explicit X-EMCP-Session takes precedence over Mcp-Session-Id.
    let m_hdr = s.mcp_with_headers(&[("X-EMCP-Session", "hdr-sess")]).await;
    let r_hdr = m_hdr.call("stateful_session", json!({"value": "from-hdr"}), CallMeta::default()).await;
    assert_eq!(r_hdr["structuredContent"]["session"], "hdr-sess");
    assert_eq!(r_hdr["structuredContent"]["stored"], "from-hdr");

    // 3. Explicit _meta["emcp/session"] takes precedence over both X-EMCP-Session and Mcp-Session-Id.
    let r_meta = m_hdr
        .call(
            "stateful_session",
            json!({"value": "from-meta"}),
            CallMeta { session: Some("meta-sess".into()), ..Default::default() },
        )
        .await;
    assert_eq!(r_meta["structuredContent"]["session"], "meta-sess");
    assert_eq!(r_meta["structuredContent"]["stored"], "from-meta");

    // Verify hdr-sess state was not overwritten by meta-sess.
    let r_hdr_check = m_hdr.call("stateful_session", json!({}), CallMeta::default()).await;
    assert_eq!(r_hdr_check["structuredContent"]["session"], "hdr-sess");
    assert_eq!(r_hdr_check["structuredContent"]["stored"], "from-hdr");

    // 4. Missing all session headers on REST still returns SESSION_REQUIRED.
    let (st, v) = s.rest().post("/state", &json!({}), None).await;
    assert_eq!(st, 422);
    assert_eq!(v["error"]["code"], "SESSION_REQUIRED");
}

emcp_testkit::backend_cases!(nested_index_orders_and_pages_mixed_scalars);
async fn nested_index_orders_and_pages_mixed_scalars() {
    let app=AppBuilder::new(id("scalar")).document_type(DocumentType {
        name:"item", collection:"items", schema:json!({"type":"object"}), indexed_fields:&["meta.key"],
    }).build().unwrap();
    let s=TestServer::start(app,Default::default()).await;
    let ctx=s.context();
    ctx.store().transaction(&ctx, |tx| {
        for (id,key) in [("a",json!(null)),("b",json!(-3)),("c",json!(true)),("d",json!(10)),("e",json!("1")),("f",json!("z")),("g",json!("Ä"))] {
            tx.put("items",id,"item",json!({"meta":{"key":key}}),None)?;
        }
        Ok(())
    }).await.unwrap();
    for (order,expected) in [(Order::Asc,"abcdefg"),(Order::Desc,"gfedcba")] {
        let mut after=None;
        let mut seen=String::new();
        loop {
            let page=ctx.store().query("items",Query::new().order_by("meta.key",order).limit(2).after(after)).await.unwrap();
            for d in page.items { seen.push_str(&d.id); }
            after=page.next;
            if after.is_none() { break; }
        }
        assert_eq!(seen,expected);
    }
}

#[test]
fn storage_url_is_write_only_in_framework_schema() {
    let schema=serde_json::to_value(schemars::schema_for!(FrameworkConfig)).unwrap();
    assert_eq!(schema.pointer("/$defs/StorageConfig/properties/url/writeOnly"),Some(&json!(true)));
}
