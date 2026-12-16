//! Test the same host CLI that applications get from emcp::run.
#![cfg(unix)]
use serde_json::{Value, json};
use std::os::unix::fs::PermissionsExt;

emcp_testkit::backend_cases!(operator_mint_list_revoke);
async fn operator_mint_list_revoke() {
    let db = std::sync::Arc::new(emcp_testkit::TestDb::new("operators"));
    let storage = match db.postgres_url() {
        Some(url) => json!({"backend":"postgres","url":url}),
        None => json!({"path":db.db_path()}),
    };
    let config = db.root().join("config.yaml");
    std::fs::write(&config, json!({
        "storage":storage,
        "auth":{"enabled":true,"issuer":"https://issuer.example","scopes_supported":["read","write"],
                "api_tokens":{"enabled":true,"max_lifetime":60}}
    }).to_string()).unwrap();
    let cli = |args: &[&str]| {
        std::process::Command::new(env!("CARGO_BIN_EXE_parts-catalog"))
            .current_dir(db.root())
            .arg("--config")
            .arg(&config)
            .arg("api-token")
            .args(args)
            .output()
            .unwrap()
    };
    let mint = [
        "mint",
        "--subject",
        "runner",
        "--scopes",
        "read",
        "--label",
        "batch",
        "--expires-in",
        "500",
        "--out",
        "bearer",
    ];
    let mut unsupported = mint;
    unsupported[4] = "unknown";
    assert!(!cli(&unsupported).status.success());
    assert!(!db.root().join("bearer").exists());
    let output = cli(&mint);
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let out = db.root().join("bearer");
    let bearer = std::fs::read_to_string(&out).unwrap();
    let bearer = bearer.trim();
    assert_eq!(
        std::fs::metadata(&out).unwrap().permissions().mode() & 0o777,
        0o600
    );
    assert!(bearer.starts_with("emcp_pat_"));
    let check_output = |o: &std::process::Output| {
        for data in [&o.stdout, &o.stderr] {
            assert!(!String::from_utf8_lossy(data).contains(bearer));
        }
    };
    check_output(&output);
    let duplicate = cli(&mint);
    check_output(&duplicate);
    assert!(!duplicate.status.success());
    assert_eq!(std::fs::read_to_string(&out).unwrap().trim(), bearer);
    let parsed = |args: &[&str]| {
        let o = cli(args);
        check_output(&o);
        assert!(o.status.success(), "{}", String::from_utf8_lossy(&o.stderr));
        serde_json::from_slice::<Value>(&o.stdout).unwrap()
    };
    let all = parsed(&["list", "--subject", "runner"]);
    let tokens = all["tokens"].as_array().unwrap();
    assert_eq!(tokens.len(), 1);
    let t = &tokens[0];
    assert_eq!(t["scopes"], json!(["read"]));
    assert_eq!(t["subject"], "runner");
    assert!(!t["minted_by"].as_str().unwrap().is_empty());
    assert_eq!(
        t["expires_at"].as_i64().unwrap() - t["created_at"].as_i64().unwrap(),
        60
    );
    let id = t["id"].as_str().unwrap();
    assert!(
        !cli(&["revoke", "--subject", "elsewhere", "--id", id])
            .status
            .success()
    );
    let server = emcp_testkit::TestServer::start_with_db(
        parts_catalog::build_app(),
        db.clone(),
        emcp_testkit::TestConfig::default().yaml(&std::fs::read_to_string(&config).unwrap()),
    )
    .await;
    let auth = format!("Bearer {bearer}");
    let headers = [("authorization", auth.as_str())];
    let rest = server.rest();
    let body = json!({});
    let (status, result) = rest
        .call("POST", "/v1/list_api_tokens", Some(&body), &headers)
        .await;
    assert_eq!(status, 200, "{result}");
    assert_eq!(result["tokens"][0]["id"], id);
    // The operator on the new colour can still administer pre-cutover runner tokens.
    let hop = db.root().join("hop");
    std::fs::write(&hop, "ab".repeat(32)).unwrap();
    std::fs::set_permissions(&hop, std::fs::Permissions::from_mode(0o600)).unwrap();
    let mut migrated: Value = serde_json::from_slice(&std::fs::read(&config).unwrap()).unwrap();
    migrated["auth"]["issuer"] = json!("https://login.example/realms/catalog");
    migrated["auth"]["resource"] = json!("https://catalog.example/mcp");
    migrated["auth"]["gateway"] = json!({
        "enabled":true, "hop_token_file":hop, "subject_claim":"upstream_id",
        "identity_issuer":"https://issuer.example"
    });
    std::fs::write(&config, migrated.to_string()).unwrap();
    assert_eq!(parsed(&["list"])["tokens"][0]["id"], id);
    parsed(&["revoke", "--id", id]);
    assert_eq!(
        rest.call("POST", "/v1/list_api_tokens", Some(&body), &headers)
            .await
            .0,
        401
    );
    server.stop().await;
    assert!(parsed(&["list"])["tokens"][0]["revoked_at"].is_number());
}
