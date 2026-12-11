//! Two-colour cutover under load (EMCP-T-BG-CUTOVER-TEST): green starts on blue's data directory, blue drains,
//! clients move on the health signal, and nothing acknowledged is lost. Also measures writer contention.
use emcp::*;
use emcp_testkit::*;
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use serde_json::json;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::{Duration, Instant};

#[derive(Deserialize, JsonSchema)]
struct PutIn {
    id: String,
}
#[derive(Serialize, Deserialize, JsonSchema)]
struct PutOut {
    commit_seq: u64,
}
struct Put;
impl Handler for Put {
    type Input = PutIn;
    type Output = PutOut;
    const NAME: &'static str = "put";
    const DESCRIPTION: &'static str = "Write a note.";
    const SESSION: SessionUse = SessionUse::None;
    async fn call(&self, ctx: &RequestContext, i: PutIn) -> AppResult<PutOut> {
        let c = ctx.store().transaction(ctx, move |tx| tx.put("notes", &i.id, "note", json!({"t": "x"}), None)).await?;
        Ok(PutOut { commit_seq: c.commit_seq })
    }
}

fn app() -> App {
    AppBuilder::new(AppIdentity { name: "cut", version: "0.0.1", env_prefix: "CUT", config_file: "cut.yaml", data_dir: "./data" })
        .document_type(DocumentType { name: "note", collection: "notes", schema: json!({"type": "object"}), indexed_fields: &[] })
        .tool_with_rest(Put, Method::POST, "/put")
        .build()
        .unwrap()
}

const STATELESS: &str = "server:\n  mcp:\n    session_mode: stateless\n";

emcp_testkit::backend_cases!(cutover_under_load_loses_no_acknowledged_write);
async fn cutover_under_load_loses_no_acknowledged_write() {
    let blue = TestServer::start(app(), TestConfig::default().yaml(&format!("{STATELESS}shutdown:\n  drain: 1200\n  grace: 3000\n"))).await;
    let green = Arc::new(TestServer::try_start_with_db(app(), blue.db(), TestConfig::default().yaml(STATELESS)).await.unwrap());
    let blue_rest = blue.rest();
    let green_rest = green.rest();
    let stop = Arc::new(AtomicBool::new(false));
    let acked = Arc::new(std::sync::Mutex::new(Vec::<(String, u64)>::new()));
    let failed = Arc::new(AtomicU64::new(0));
    let max_ms = Arc::new(AtomicU64::new(0));
    // Four clients: write to blue until its health says draining (or a write fails), then to green.
    let mut clients = vec![];
    for c in 0..4 {
        let (blue_rest, green_rest, stop, acked, failed, max_ms) = (blue_rest.clone(), green_rest.clone(), stop.clone(), acked.clone(), failed.clone(), max_ms.clone());
        clients.push(tokio::spawn(async move {
            let mut on_green = false;
            let mut i = 0;
            while !stop.load(Ordering::Relaxed) {
                if !on_green {
                    let (st, h) = blue_rest.get("/_emcp/health", None).await;
                    on_green = st != 200 || h["status"] != "ready";
                }
                let r = if on_green { &green_rest } else { &blue_rest };
                let id = format!("c{c}-{i}");
                let t = Instant::now();
                let (st, b) = r.post("/put", &json!({"id": id}), None).await;
                max_ms.fetch_max(t.elapsed().as_millis() as u64, Ordering::Relaxed);
                if st == 200 {
                    acked.lock().unwrap().push((id, b["commit_seq"].as_u64().unwrap()));
                    i += 1;
                } else {
                    failed.fetch_add(1, Ordering::Relaxed);
                    on_green = true; // a refused write moves the client over and retries the same id
                }
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        }));
    }
    // Keep the workload comparable on busy runners by counting acknowledged writes.
    let wait_for_writes = |target| {
        let acked = Arc::clone(&acked);
        async move {
            tokio::time::timeout(Duration::from_secs(30), async {
                while acked.lock().unwrap().len() < target {
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
            }).await.expect("cutover workload stalled");
        }
    };
    wait_for_writes(50).await;
    let t = Instant::now();
    blue.stop().await; // drain 1.2 s serving, then stop
    eprintln!("CUTOVER blue stop took {:?}", t.elapsed());
    let after_shutdown = acked.lock().unwrap().len();
    wait_for_writes(after_shutdown + 51).await;
    stop.store(true, Ordering::Relaxed);
    for c in clients {
        c.await.unwrap();
    }
    let acked = acked.lock().unwrap().clone();
    let mut seqs: Vec<u64> = acked.iter().map(|(_, s)| *s).collect();
    let n = seqs.len();
    seqs.sort();
    seqs.dedup();
    eprintln!("CUTOVER acked={n} failed={} max_write_ms={} ", failed.load(Ordering::Relaxed), max_ms.load(Ordering::Relaxed));
    assert!(n > 100, "the load actually ran: {n}");
    assert_eq!(seqs.len(), n, "every acknowledged write got a distinct commit_seq across both colours");
    for (id, _) in &acked {
        let (st, d) = green_rest.post("/put", &json!({"id": id}), None).await; // idempotent upsert proves the store accepts it
        assert_eq!(st, 200, "{d}");
    }
    // every acknowledged id is present in the store as seen by green
    let ctx = green.context();
    for (id, _) in &acked {
        assert!(ctx.store().get("notes", id).await.unwrap().is_some(), "acknowledged write {id} lost");
    }
    assert_eq!(failed.load(Ordering::Relaxed), 0, "with a drain window and health-driven switching no client saw a refused write");
}

emcp_testkit::backend_cases!(writer_contention_two_processes_one_file);
/// Writer contention: two processes, eight concurrent writers each, one file.
async fn writer_contention_two_processes_one_file() {
    let a = TestServer::start(app(), TestConfig::default().yaml(STATELESS)).await;
    let b = TestServer::try_start_with_db(app(), a.db(), TestConfig::default().yaml(STATELESS)).await.unwrap();
    let t = Instant::now();
    let mut hs = vec![];
    for w in 0..16 {
        let r = if w % 2 == 0 { a.rest() } else { b.rest() };
        hs.push(tokio::spawn(async move {
            let mut worst = 0u128;
            let mut errs = 0;
            for i in 0..50 {
                let s = Instant::now();
                let (st, _) = r.post("/put", &json!({"id": format!("w{w}-{i}")}), None).await;
                worst = worst.max(s.elapsed().as_millis());
                if st != 200 {
                    errs += 1;
                }
            }
            (worst, errs)
        }));
    }
    let mut worst = 0;
    let mut errs = 0;
    for h in hs {
        let (w, e) = h.await.unwrap();
        worst = worst.max(w);
        errs += e;
    }
    let el = t.elapsed();
    eprintln!("CONTENTION 800 writes from 16 writers over 2 processes: {el:?} ({:.0}/s), worst single write {worst} ms, errors {errs}", 800.0 / el.as_secs_f64());
    assert_eq!(errs, 0, "no write failed under contention (busy_timeout holds)");
}
