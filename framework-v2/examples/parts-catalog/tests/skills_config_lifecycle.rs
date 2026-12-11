//! Skills over MCP, YAML configuration with env overrides, startup failures and the binary.
mod common;
use common::*;
use emcp::StoreFault;
use emcp_testkit::*;
use serde_json::json;
use std::sync::Arc;
use std::time::Duration;

emcp_testkit::backend_cases!(skills_are_listed_and_served_as_resources);
async fn skills_are_listed_and_served_as_resources() {
    let s = server().await;
    let m = s.mcp(None).await;
    let res = m.list_resources().await;
    assert_eq!(res.len(), 1);
    assert_eq!(res[0]["uri"], "skill://catalog-basics/SKILL.md");
    assert_eq!(res[0]["mimeType"], "text/markdown");
    assert_eq!(res[0]["description"], "How to record parts and assemblies and compute a bill of materials.");
    let r = m.read_resource("skill://catalog-basics/SKILL.md").await;
    let text = r["result"]["contents"][0]["text"].as_str().unwrap();
    assert!(text.starts_with("---\nname: catalog-basics\ndescription: "), "{text}");
    assert!(text.ends_with(parts_catalog::SKILL_BODY));
    let r = m.read_resource("skill://nope/SKILL.md").await;
    assert_eq!(r["error"]["code"], -32002, "{r}");
    // Skill text is never in tool definitions.
    let tools = serde_json::to_string(&m.list_tools().await).unwrap();
    assert!(!tools.contains("poll the task until it completes"));
}

emcp_testkit::backend_cases!(yaml_and_env_configure_the_app_section);
async fn yaml_and_env_configure_the_app_section() {
    let cfg = TestConfig::default().yaml("app:\n  currency: USD\n").env("PARTS_CATALOG__APP__CURRENCY", "JPY");
    let s = TestServer::start(parts_catalog::build_app(), cfg).await;
    create(&s, "r", "x", 1.0).await;
    let (_, t) = s.rest().post("/bom", &json!({"root_id": "r"}), None).await;
    let (_, r) = s.rest().task_result(t["ticket"].as_str().unwrap(), None, Duration::from_secs(5)).await;
    assert_eq!(r["result"]["output"]["currency"], "JPY", "env overrides YAML");
    assert_eq!(s.server().config().sources.get("app.currency").map(String::as_str), Some("env:PARTS_CATALOG__APP__CURRENCY"));
}

async fn start_err(cfg: TestConfig) -> emcp::StartupError {
    let db = Arc::new(TestDb::new("parts-catalog"));
    match TestServer::try_start_with_db(parts_catalog::build_app(), db, cfg).await {
        Ok(_) => panic!("start should fail"),
        Err(e) => e,
    }
}

emcp_testkit::backend_cases!(invalid_configuration_is_rejected_before_bind_with_every_violation);
async fn invalid_configuration_is_rejected_before_bind_with_every_violation() {
    let e = start_err(TestConfig::default().yaml("storage:\n  readers: 0\nhooks:\n  queue:\n    capacity: 0\n")).await;
    assert_eq!((e.phase, e.exit_code), ("config", 2));
    let keys: Vec<String> = e.config_errors.iter().map(|c| c.to_string()).collect();
    assert!(keys.iter().any(|k| k.contains("storage.readers")) && keys.iter().any(|k| k.contains("hooks.queue.capacity")), "{keys:?}");
    let e = start_err(TestConfig::default().yaml("server:\n  nonsense: 1\n")).await;
    assert!(e.reason.contains("unknown key server.nonsense"), "{}", e.reason);
    let e = start_err(TestConfig::default().env("PARTS_CATALOG__WEBHOOKS__TIMEOUT", "10s")).await;
    assert!(e.reason.contains("webhooks.timeout") && e.reason.contains("env:PARTS_CATALOG__WEBHOOKS__TIMEOUT"), "{}", e.reason);
    let e = start_err(TestConfig::default().yaml("app:\n  bogus: 1\n")).await;
    assert!(e.reason.contains("app.bogus"), "{}", e.reason);
}

emcp_testkit::backend_cases!(store_open_failure_exits_3);
async fn store_open_failure_exits_3() {
    let _f = FaultInjector::break_store(None, StoreFault::Open);
    let e = start_err(TestConfig::default()).await;
    assert_eq!((e.phase, e.exit_code), ("store", 3));
}

emcp_testkit::backend_cases!(bind_failure_exits_4);
async fn bind_failure_exits_4() {
    let l = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = l.local_addr().unwrap();
    let e = start_err(TestConfig::default().yaml(&format!("server:\n  rest:\n    bind: \"{addr}\"\n"))).await;
    assert_eq!((e.phase, e.exit_code), ("bind", 4));
}

emcp_testkit::backend_cases!(binary_prints_masked_config_and_runs_until_sigterm);
async fn binary_prints_masked_config_and_runs_until_sigterm() {
    let bin = env!("CARGO_BIN_EXE_parts-catalog");
    let dir = TestDb::new("bin");
    std::fs::write(dir.root().join("parts-catalog.yaml"), "app:\n  currency: CHF\nserver:\n  rest:\n    bind: \"127.0.0.1:0\"\n").unwrap();
    if let Some(url)=dir.postgres_url() {
        use std::io::Write;
        let mut cfg=std::fs::OpenOptions::new().append(true).open(dir.root().join("parts-catalog.yaml")).unwrap();
        writeln!(cfg,"storage: {{backend: postgres, url: '{url}'}}").unwrap();
    }
    let out = std::process::Command::new(bin)
        .arg("--print-effective-config")
        .current_dir(dir.root())
        .env("PARTS_CATALOG__APP__SUPPLIER_API_KEY", "hunter2")
        .output()
        .unwrap();
    let text = String::from_utf8_lossy(&out.stdout);
    assert!(out.status.success());
    if let Some(url)=dir.postgres_url() {
        assert!(text.contains("storage.url = \"********\"") && !text.contains(url));
    }
    assert!(text.contains("app.currency = \"CHF\"") && text.contains("parts-catalog.yaml"), "{text}");
    assert!(text.contains("app.supplier_api_key = \"********\"") && !text.contains("hunter2"), "{text}");
    // Bad config: exit 2 with a structured error line.
    let out = std::process::Command::new(bin).current_dir(dir.root()).env("PARTS_CATALOG__STORAGE__READERS", "99").output().unwrap();
    assert_eq!(out.status.code(), Some(2));
    assert!(String::from_utf8_lossy(&out.stderr).contains("storage.readers"));
    // Explicit missing --config: exit 2.
    let out = std::process::Command::new(bin).current_dir(dir.root()).args(["--config", "missing.yaml"]).output().unwrap();
    assert_eq!(out.status.code(), Some(2));
    // Run, wait for the ready line, SIGTERM, exit 0.
    let mut child = std::process::Command::new(bin)
        .current_dir(dir.root())
        .stderr(std::process::Stdio::piped())
        .spawn()
        .unwrap();
    let stderr = child.stderr.take().unwrap();
    let (tx, rx) = std::sync::mpsc::channel();
    std::thread::spawn(move || {
        use std::io::BufRead;
        for line in std::io::BufReader::new(stderr).lines().map_while(Result::ok) {
            let _ = tx.send(line);
        }
    });
    let ready = loop {
        let line = rx.recv_timeout(Duration::from_secs(20)).expect("ready line");
        if line.contains("\"event\":\"ready\"") {
            break line;
        }
    };
    let v: serde_json::Value = serde_json::from_str(&ready).unwrap();
    let addr = v["fields"]["addr"].as_str().unwrap().to_string();
    let (st, h) = {
        let r = reqwest::get(format!("http://{addr}/_emcp/health")).await.unwrap();
        (r.status().as_u16(), r.json::<serde_json::Value>().await.unwrap())
    };
    assert_eq!((st, h["status"].as_str()), (200, Some("ready")));
    unsafe { libc_kill(child.id() as i32, 15) };
    let status = child.wait().unwrap();
    assert_eq!(status.code(), Some(0));
    if dir.postgres_url().is_some() {
        dir.with_store_sql(|db| assert!(!db.query("SELECT value FROM emcp_meta WHERE key='layout_version'",&[]).unwrap().is_empty()));
    } else { assert!(dir.root().join("data/parts-catalog.sqlite3").exists()); }
}

unsafe extern "C" {
    #[link_name = "kill"]
    fn libc_kill(pid: i32, sig: i32) -> i32;
}

emcp_testkit::backend_cases!(app_database_counts_startups_across_restart);
async fn app_database_counts_startups_across_restart() {
    let mut s=server().await;
    let count=|s:&TestServer| s.context().db("catalog").unwrap()
        .query_one("SELECT starts FROM catalog_startups WHERE id='catalog'",&[]).unwrap().get::<i64>(0).unwrap();
    assert_eq!(count(&s),1);
    s.restart().await;
    assert_eq!(count(&s),2);
}
