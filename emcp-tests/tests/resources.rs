//! Custom MCP resources beside the skill resources (an application-provided `emcp://openapi` catalog).
use emcp::*;
use emcp_testkit::*;
use serde_json::json;

fn id() -> AppIdentity {
    AppIdentity { name: "res", version: "0.0.1", env_prefix: "RES", config_file: "res.yaml", data_dir: "./data" }
}

emcp_testkit::backend_cases!(custom_resource_is_listed_and_readable);
async fn custom_resource_is_listed_and_readable() {
    let app = AppBuilder::new(id())
        .skill(Skill { name: "how-to", summary: "s", body: "# b" })
        .resource("emcp://openapi", "openapi", "REST endpoint catalog", "application/json", || json!({"paths": ["/a"]}).to_string())
        .build()
        .unwrap();
    let s = TestServer::start(app, TestConfig::default()).await;
    let m = s.mcp(None).await;
    let list = m.list_resources().await;
    let uris: Vec<&str> = list.iter().filter_map(|r| r["uri"].as_str()).collect();
    assert!(uris.contains(&"skill://how-to/SKILL.md") && uris.contains(&"emcp://openapi"), "{uris:?}");
    let r = m.read_resource("emcp://openapi").await;
    let r = r.get("result").cloned().unwrap_or(r);
    assert_eq!(r["contents"][0]["mimeType"], json!("application/json"), "{r}");
    assert_eq!(r["contents"][0]["text"], json!("{\"paths\":[\"/a\"]}"));
    let missing = m.rpc("resources/read", json!({"uri": "emcp://nope"})).await;
    assert_eq!(missing["error"]["code"], json!(-32002), "{missing}");
}

#[test]
fn resource_uri_rules() {
    let dup = AppBuilder::new(id()).resource("emcp://x", "x", "d", "text/plain", String::new).resource("emcp://x", "y", "d", "text/plain", String::new).build();
    assert!(matches!(dup, Err(BuildError::DuplicateResource(_))));
    let skill_scheme = AppBuilder::new(id()).resource("skill://a/SKILL.md", "x", "d", "text/plain", String::new).build();
    assert!(matches!(skill_scheme, Err(BuildError::InvalidResourceUri(_))));
}

const EXT: &str = "io.modelcontextprotocol/skills";
async fn modern(s: &TestServer, method: &str, mut params: serde_json::Value) -> serde_json::Value {
    params["_meta"] = json!({
        "io.modelcontextprotocol/protocolVersion":"2026-07-28",
        "io.modelcontextprotocol/clientInfo":{"name":"test","version":"1"},
        "io.modelcontextprotocol/clientCapabilities":{}
    });
    let mut req = reqwest::Client::new()
        .post(&s.mcp_url)
        .header("Accept", "application/json, text/event-stream")
        .header("Mcp-Method", method)
        .header("MCP-Protocol-Version", "2026-07-28");
    if method == "resources/read" {
        req = req.header("Mcp-Name", params["uri"].as_str().unwrap());
    }
    let body = req
        .json(&json!({"jsonrpc":"2.0","method":method,"id":1,"params":params}))
        .send()
        .await
        .unwrap()
        .text()
        .await
        .unwrap();
    serde_json::from_str(&body)
        .ok()
        .or_else(|| {
            body.lines()
                .filter_map(|l| serde_json::from_str(l.strip_prefix("data:")?).ok())
                .last()
        })
        .unwrap_or_else(|| panic!("{body}"))
}

emcp_testkit::backend_cases!(skills_extension);
async fn skills_extension() {
    let db = TestDb::new("docs");
    let plugins = db.root().join("plugins");
    let plugin = plugins.join("hello");
    let dir = plugin.join("skills/greet");
    std::fs::create_dir_all(dir.join("data")).unwrap();
    std::fs::create_dir_all(plugin.join(".claude-plugin")).unwrap();
    std::fs::write(
        plugin.join(".claude-plugin/plugin.json"),
        r#"{"name":"hello","version":"1.0.0"}"#,
    )
    .unwrap();
    let doc =
        "---\nname: greet\ndescription: Greet a visitor\nmetadata:\n  version: '1'\n---\nHi\n";
    std::fs::write(dir.join("SKILL.md"), doc).unwrap();
    std::fs::write(dir.join("data/a #.bin"), [255, 0]).unwrap();
    let build = || {
        AppBuilder::new(id())
            .marketplace(Marketplace::from_directory(&plugins))
            .skill(Skill {
                name: "intro",
                summary: "Intro",
                body: "Hello",
            })
    };
    let server = TestServer::start(build().build().unwrap(), TestConfig::default()).await;
    assert!(
        modern(&server, "server/discover", json!({})).await["result"]["capabilities"]["extensions"]
            [EXT]
            .is_null()
    );
    assert_eq!(
        modern(&server, "skills/list", json!({})).await["error"]["code"],
        -32601
    );
    server.stop().await;
    assert!(
        build()
            .skill_directory(&dir)
            .skill_directory(&dir)
            .build()
            .is_err()
    );
    let other = db.root().join("snapshot/greet");
    std::fs::create_dir_all(&other).unwrap();
    std::fs::write(other.join("SKILL.md"), doc.replace("'1'", "'2'")).unwrap();
    let app = build()
        .skills_over_mcp()
        .skill_directory(&dir)
        .skill_directory_at("v2", &other)
        .build()
        .unwrap();
    let s = TestServer::start(app, TestConfig::default()).await;
    let discover = modern(&s, "server/discover", json!({})).await;
    assert_eq!(
        discover["result"]["capabilities"]["extensions"][EXT],
        json!({}),
        "{discover}"
    );
    let list = modern(&s, "skills/list", json!({})).await;
    let list = &list["result"];
    assert_eq!(list["resultType"], "complete", "{list}");
    assert_eq!(list["cacheScope"], "public");
    assert!(list["ttlMs"].is_number());
    let skills = list["skills"].as_array().unwrap();
    assert_eq!(skills.len(), 3);
    let get = |uri: &str| skills.iter().find(|v| v["uri"] == uri).unwrap();
    assert_eq!(
        get("skill://v2/greet/SKILL.md")["frontmatter"]["metadata"]["version"],
        "2"
    );
    assert_eq!(
        get("skill://intro/SKILL.md")["frontmatter"]["name"],
        "intro"
    );
    let uri = "skill://greet/SKILL.md";
    let one = modern(&s, "skills/get", json!({"uri":uri})).await;
    assert_eq!(&one["result"]["skill"], get(uri));
    let files = get(uri)["resources"].as_array().unwrap();
    assert_eq!(files.len(), 2);
    let binary = "skill://greet/data/a%20%23.bin";
    for (file, bytes) in [(uri, doc.as_bytes()), (binary, &[255, 0][..])] {
        let r = files.iter().find(|f| f["uri"] == file).unwrap();
        assert_eq!(r["size"], bytes.len());
        let hash = aws_lc_rs::digest::digest(&aws_lc_rs::digest::SHA256, bytes);
        let hex = hash
            .as_ref()
            .iter()
            .map(|b| format!("{b:02x}"))
            .collect::<String>();
        assert_eq!(r["digest"], format!("sha256:{hex}"));
    }
    let read = modern(&s, "resources/read", json!({"uri":binary})).await;
    assert_eq!(read["result"]["contents"][0]["blob"], "/wA=", "{read}");
    for bad in [
        "skill://greet/../SKILL.md",
        "skill://missing/SKILL.md",
        binary,
    ] {
        assert_eq!(
            modern(&s, "skills/get", json!({"uri":bad})).await["error"]["code"],
            -32602
        );
    }
    assert_eq!(
        modern(&s, "skills/list", json!({"cursor":"oops"})).await["error"]["code"],
        -32602
    );
    let m = s.mcp(None).await;
    assert_eq!(
        m.read_resource(uri).await["result"]["contents"][0]["text"],
        doc
    );
    assert!(
        m.list_resources()
            .await
            .iter()
            .any(|r| r["uri"] == "skill://intro/SKILL.md")
    );
    s.stop().await;
}

emcp_testkit::backend_cases!(skill_pages_and_snapshot);
async fn skill_pages_and_snapshot() {
    let db = TestDb::new("pages");
    let dir = db.root().join("help");
    std::fs::create_dir_all(&dir).unwrap();
    let path = dir.join("SKILL.md");
    std::fs::write(&path, "---\nname: wrong\ndescription: Help\n---\n").unwrap();
    assert!(AppBuilder::new(id()).skill_directory(&dir).build().is_err());
    let doc = "---\nname: help\ndescription: Help\n---\nOriginal";
    std::fs::write(&path, doc).unwrap();
    assert!(AppBuilder::new(id()).skill_directory_at("../bad", &dir).build().is_err());
    let mut builder = AppBuilder::new(id());
    for i in 0..33 {
        builder = builder.skill_directory_at(format!("v{i}"), &dir);
    }
    let app = builder.build().unwrap();
    std::fs::write(path, "Changed").unwrap();
    let s = TestServer::start(app, TestConfig::default()).await;
    let first = modern(&s, "skills/list", json!({})).await;
    let cursor = &first["result"]["nextCursor"];
    assert!(cursor.is_string());
    let second = modern(&s, "skills/list", json!({"cursor":cursor})).await;
    assert!(second["result"]["nextCursor"].is_null());
    let mut uris = std::collections::HashSet::new();
    for page in [&first, &second] {
        for skill in page["result"]["skills"].as_array().unwrap() {
            assert!(uris.insert(skill["uri"].as_str().unwrap()));
        }
    }
    assert_eq!(uris.len(), 33);
    let read = modern(&s, "resources/read", json!({"uri":"skill://v0/help/SKILL.md"})).await;
    assert_eq!(read["result"]["contents"][0]["text"], doc);
    let bad = modern(&s, "resources/read", json!({"uri":"skill://v0/help/../SKILL.md"})).await;
    assert_eq!(bad["error"]["code"], -32602);
    s.stop().await;
}
