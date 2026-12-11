use emcp::paging::{self, ListSpec, PageOrder, PageWindow, PagedList};
use emcp::*;
use emcp_testkit::*;
use serde::Deserialize;

struct Animals;

impl ListSpec for Animals {
    const ROWS: &'static str = "animals";
    const COMPACT: &'static [&'static str] = &["id", "name"];
    const ALL: &'static [&'static str] = &["id", "name", "habitat"];
    const ALWAYS: &'static [&'static str] = &["id"];
}

#[derive(Deserialize, JsonSchema)]
struct Input {
    #[schemars(transform = paging::limit_schema)]
    limit: Option<u64>,
    #[schemars(transform = paging::offset_schema)]
    offset: Option<u64>,
    #[schemars(transform = paging::fields_schema::<Animals>)]
    fields: Option<String>,
    #[schemars(transform = paging::order_schema)]
    order: Option<String>,
}

struct ListAnimals;
impl Handler for ListAnimals {
    type Input = Input;
    type Output = PagedList<Animals>;
    const NAME: &'static str = "list_animals";
    const DESCRIPTION: &'static str = "List animals";
    const SESSION: SessionUse = SessionUse::None;

    async fn call(&self, _: &RequestContext, input: Input) -> AppResult<Self::Output> {
        let fields = Animals::select(input.fields.as_deref()).map_err(AppError::invalid_input)?;
        let window = PageWindow::new(input.limit, input.offset);
        let order = PageOrder::parse(input.order.as_deref()).map_err(AppError::invalid_input)?;
        let mut animals = [
            json!({"id":1, "name":"hare", "habitat":"meadow"}),
            json!({"id":2, "name":"tern", "habitat":"coast"}),
        ];
        if order == PageOrder::Desc {
            animals.reverse();
        }
        let rows = animals
            .into_iter()
            .skip(window.offset as usize)
            .take(window.limit as usize)
            .collect();
        Ok(window.finish(rows, 2, fields))
    }
}

#[test]
fn presets_and_explicit_fields_share_one_declaration() {
    assert_eq!(PageOrder::parse(None).unwrap(), PageOrder::Asc);
    assert_eq!(PageOrder::parse(Some(" desc ")).unwrap(), PageOrder::Desc);
    assert_eq!(
        PageOrder::parse(Some("up")).unwrap_err(),
        "order must be asc or desc, not 'up'"
    );
    for selector in [None, Some(""), Some(" compact ")] {
        assert_eq!(Animals::select(selector).unwrap(), Animals::COMPACT);
    }
    assert_eq!(Animals::select(Some(" all ")).unwrap(), Animals::ALL);
    assert_eq!(
        Animals::select(Some(" habitat,id,habitat, ")).unwrap(),
        ["id", "habitat"]
    );
    assert_eq!(
        Animals::select(Some("foo,name,bar")).unwrap_err(),
        "unknown field(s) foo, bar; fields is all, compact, or a comma-separated list of: id, name, habitat"
    );
    assert_eq!(
        PageWindow::new(None, None),
        PageWindow {
            limit: 50,
            offset: 0
        }
    );
    assert_eq!(
        PageWindow::new(Some(u64::MAX), Some(3)),
        PageWindow {
            limit: 500,
            offset: 3
        }
    );
}

emcp_testkit::backend_cases!(
    paged_lists_reflect_their_schema_and_bounds,
    flavor = "multi_thread"
);
async fn paged_lists_reflect_their_schema_and_bounds() {
    let id = AppIdentity {
        name: "animals",
        version: "1",
        env_prefix: "ANIMALS",
        config_file: "animals.yaml",
        data_dir: "./data",
    };
    let app = AppBuilder::new(id)
        .tool_with_rest(ListAnimals, Method::GET, "/animals")
        .build()
        .unwrap();
    let s = TestServer::start(app, TestConfig::default()).await;
    let mcp = s.mcp(None).await;
    let tools = mcp.list_tools().await;
    let tool = tools
        .iter()
        .find(|tool| tool["name"] == "list_animals")
        .unwrap();
    let input = &tool["inputSchema"]["properties"];
    assert_eq!(input["limit"]["default"], 50);
    assert_eq!(input["limit"]["x-effective-maximum"], 500);
    assert_eq!(input["offset"]["default"], 0);
    assert_eq!(input["order"]["examples"], json!(["asc", "desc"]));
    assert_eq!(input["fields"]["x-field-sets"]["all"], json!(Animals::ALL));
    assert_eq!(
        input["fields"]["x-field-sets"]["compact"],
        json!(Animals::COMPACT)
    );
    assert!(
        tool["inputSchema"]
            .get("required")
            .is_none_or(|r| r == &json!([]))
    );
    let output = &tool["outputSchema"]["properties"];
    assert_eq!(output["fields"]["items"]["enum"], json!(Animals::ALL));
    assert_eq!(
        output["animals"]["items"]["properties"]["habitat"],
        json!({})
    );
    let (_, registry) = s.rest().get("/_emcp/handlers", None).await;
    let route = registry
        .as_array()
        .unwrap()
        .iter()
        .find(|item| item["name"] == "list_animals")
        .unwrap();
    assert_eq!(route["input_schema"]["properties"], *input);
    assert_eq!(route["output_schema"]["properties"], *output);

    let (status, first) = s.rest().get("/animals?limit=1&fields=habitat", None).await;
    assert_eq!(status, 200);
    assert_eq!(
        first,
        json!({"animals":[{"id":1,"habitat":"meadow"}],"fields":["id","habitat"],"limit":1,"offset":0,"total":2,"next":1})
    );
    let last = mcp
        .call("list_animals", json!({"offset":1}), CallMeta::default())
        .await;
    assert_eq!(
        last["structuredContent"],
        json!({"animals":[{"id":2,"name":"tern"}],"fields":["id","name"],"limit":50,"offset":1,"total":2,"next":null})
    );
    let (status, descending) = s.rest().get("/animals?order=desc&limit=1", None).await;
    assert_eq!(status, 200);
    assert_eq!(descending["animals"][0]["id"], 2);
    let (status, count) = s.rest().get("/animals?limit=0", None).await;
    assert_eq!(status, 200);
    assert_eq!(count["animals"], json!([]));
    assert_eq!(count["next"], Value::Null);
    assert_eq!(count["total"], 2);
    s.stop().await;
}
