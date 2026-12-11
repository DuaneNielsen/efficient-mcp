//! Example application on emcp: a catalog of parts, where a part can contain other parts
//! (an acyclic "contains" graph, i.e. a bill of materials). Placeholder domain; it exists to
//! prove an application can be built on the framework and to drive the framework's tests.

use emcp::*;
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::sync::{Arc, Mutex};

pub const PARTS: &str = "parts";
pub const AUDIT: &str = "audit";
pub const CONTAINS: &str = "contains";

pub const DUPLICATE_PART: ErrorCode = ErrorCode::new("DUPLICATE_PART");
pub const BOM_TOO_DEEP: ErrorCode = ErrorCode::new("BOM_TOO_DEEP");

// ------------------------------------------------------------------ config

/// The `app:` section of `parts-catalog.yaml` (env: `PARTS_CATALOG__APP__CURRENCY`, ...).
#[derive(Debug, Clone, Deserialize, Serialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct CatalogConfig {
    #[serde(default = "default_currency")]
    pub currency: String,
    #[serde(default = "default_depth")]
    pub max_bom_depth: u32,
    /// A secret: masked in --print-effective-config.
    #[serde(default)]
    #[schemars(extend("writeOnly" = true))]
    pub supplier_api_key: Option<String>,
    /// Test knob: artificial delay in the BOM task, milliseconds.
    #[serde(default)]
    pub bom_delay_ms: u64,
}
fn default_currency() -> String {
    "EUR".into()
}
fn default_depth() -> u32 {
    16
}

// ------------------------------------------------------------------ types

#[derive(Debug, Clone, Deserialize, Serialize, JsonSchema, PartialEq)]
pub struct Part {
    pub id: String,
    pub name: String,
    pub category: String,
    pub unit_cost: f64,
    #[serde(default)]
    pub tags: Vec<String>,
}

fn part_schema() -> Value {
    json!({
        "$schema": "https://json-schema.org/draft/2020-12/schema",
        "type": "object",
        "required": ["id", "name", "category", "unit_cost"],
        "additionalProperties": false,
        "properties": {
            "id": {"type": "string", "minLength": 1},
            "name": {"type": "string", "minLength": 1, "maxLength": 200},
            "category": {"type": "string"},
            "unit_cost": {"type": "number", "minimum": 0},
            "tags": {"type": "array", "items": {"type": "string"}}
        }
    })
}

fn audit_schema() -> Value {
    json!({"type": "object", "required": ["part_id", "rev", "commit_seq"], "properties": {
        "part_id": {"type": "string"}, "rev": {"type": "integer"}, "commit_seq": {"type": "integer"}}})
}

#[derive(Debug, Deserialize, JsonSchema)]
pub struct CreatePartIn {
    pub part: Part,
}
#[derive(Debug, Serialize, Deserialize, JsonSchema)]
pub struct Saved {
    pub id: String,
    pub rev: u64,
}

#[derive(Debug, Deserialize, JsonSchema)]
pub struct IdIn {
    pub id: String,
}

#[derive(Debug, Serialize, Deserialize, JsonSchema)]
pub struct PartOut {
    pub part: Part,
    pub rev: u64,
}

#[derive(Debug, Deserialize, JsonSchema)]
pub struct ListIn {
    pub category: Option<String>,
    pub max_cost: Option<f64>,
    pub limit: Option<u32>,
    pub after: Option<String>,
}
#[derive(Debug, Serialize, Deserialize, JsonSchema)]
pub struct ListOut {
    pub items: Vec<Part>,
    pub next: Option<String>,
}

#[derive(Debug, Deserialize, JsonSchema)]
pub struct ComponentIn {
    pub assembly_id: String,
    pub component_id: String,
}
#[derive(Debug, Serialize, Deserialize, JsonSchema)]
pub struct Ok_ {
    pub ok: bool,
}

#[derive(Debug, Deserialize, JsonSchema)]
pub struct BomIn {
    pub root_id: String,
}
#[derive(Debug, Serialize, Deserialize, JsonSchema, Clone)]
pub struct BomLine {
    pub id: String,
    pub name: String,
    pub depth: u32,
    pub unit_cost: f64,
}
#[derive(Debug, Serialize, Deserialize, JsonSchema)]
pub struct BomOut {
    pub root_id: String,
    pub currency: String,
    pub lines: Vec<BomLine>,
    pub total_cost: f64,
}

#[derive(Debug, Serialize, Deserialize, JsonSchema)]
pub struct DescribeOut {
    pub part: Part,
    pub components: Vec<String>,
    pub used_in: Vec<String>,
}

#[derive(Debug, Deserialize, JsonSchema)]
pub struct PrefIn {
    pub favorite_category: String,
}
#[derive(Debug, Serialize, Deserialize, JsonSchema)]
pub struct PrefOut {
    pub favorite_category: Option<String>,
}
#[derive(Debug, Deserialize, JsonSchema)]
pub struct Empty {}

// ------------------------------------------------------------------ handlers

pub struct CreatePart;
impl Handler for CreatePart {
    const REQUIRES_AUTH: bool = true;
    type Input = CreatePartIn;
    type Output = Saved;
    const NAME: &'static str = "create_part";
    const DESCRIPTION: &'static str = "Create a part. Fails with DUPLICATE_PART if the id exists.";
    const SESSION: SessionUse = SessionUse::Optional;
    async fn call(&self, ctx: &RequestContext, i: CreatePartIn) -> AppResult<Saved> {
        let p = i.part;
        let id = p.id.clone();
        let body = serde_json::to_value(&p).map_err(AppError::internal)?;
        let c = ctx
            .store()
            .transaction(ctx, move |tx| {
                if tx.get(PARTS, &p.id)?.is_some() {
                    return Err(AppError::domain(DUPLICATE_PART, "a part with this id exists")
                        .with_http_status(http::StatusCode::CONFLICT)
                        .with_details(json!({"collection": PARTS, "id": p.id})));
                }
                tx.insert(PARTS, &p.id, "part", body)
            })
            .await?;
        tracing::info!(part_count_delta = 1, "part created");
        ctx.metrics().counter("app.parts.created").add(1, &[]);
        Ok(Saved { id, rev: c.value })
    }
}

pub struct UpdatePart;
impl Handler for UpdatePart {
    const REQUIRES_AUTH: bool = true;
    type Input = CreatePartIn;
    type Output = Saved;
    const NAME: &'static str = "update_part";
    const DESCRIPTION: &'static str = "Replace an existing part.";
    const SESSION: SessionUse = SessionUse::Optional;
    async fn call(&self, ctx: &RequestContext, i: CreatePartIn) -> AppResult<Saved> {
        let p = i.part;
        let id = p.id.clone();
        let body = serde_json::to_value(&p).map_err(AppError::internal)?;
        let c = ctx
            .store()
            .transaction(ctx, move |tx| {
                let cur = tx.get(PARTS, &p.id)?.ok_or_else(|| AppError::not_found("no such part").with_details(json!({"collection": PARTS, "id": p.id})))?;
                tx.replace_if_rev(PARTS, &p.id, "part", body, cur.rev)
            })
            .await?;
        Ok(Saved { id, rev: c.value })
    }
}

pub struct GetPart;
impl Handler for GetPart {
    type Input = IdIn;
    type Output = PartOut;
    const NAME: &'static str = "get_part";
    const DESCRIPTION: &'static str = "Read one part by id.";
    const SESSION: SessionUse = SessionUse::None;
    async fn call(&self, ctx: &RequestContext, i: IdIn) -> AppResult<PartOut> {
        let d = ctx
            .store()
            .get(PARTS, &i.id)
            .await?
            .ok_or_else(|| AppError::not_found("no such part").with_details(json!({"collection": PARTS, "id": i.id})))?;
        Ok(PartOut { part: serde_json::from_value(d.body).map_err(AppError::internal)?, rev: d.rev })
    }
}

pub struct ListParts;
impl Handler for ListParts {
    type Input = ListIn;
    type Output = ListOut;
    const NAME: &'static str = "list_parts";
    const DESCRIPTION: &'static str = "List parts, optionally by category and maximum cost, cheapest first.";
    const SESSION: SessionUse = SessionUse::None;
    async fn call(&self, ctx: &RequestContext, i: ListIn) -> AppResult<ListOut> {
        let mut q = Query::new().limit(i.limit.unwrap_or(50)).order_by("unit_cost", Order::Asc).after(i.after.map(Cursor));
        if let Some(c) = i.category {
            q = q.filter(Filter::eq("category", c));
        }
        if let Some(m) = i.max_cost {
            q = q.filter(Filter::new("unit_cost", FilterOp::Le, m));
        }
        let page = ctx.store().query(PARTS, q).await?;
        let items = page.items.into_iter().map(|d| serde_json::from_value(d.body)).collect::<Result<_, _>>().map_err(AppError::internal)?;
        Ok(ListOut { items, next: page.next.map(|c| c.0) })
    }
}

pub struct AddComponent;
impl Handler for AddComponent {
    const REQUIRES_AUTH: bool = true;
    type Input = ComponentIn;
    type Output = Ok_;
    const NAME: &'static str = "add_component";
    const DESCRIPTION: &'static str = "Record that an assembly contains a component. Cycles are rejected (LINK_CYCLE).";
    const SESSION: SessionUse = SessionUse::Optional;
    async fn call(&self, ctx: &RequestContext, i: ComponentIn) -> AppResult<Ok_> {
        ctx.store()
            .transaction(ctx, move |tx| tx.link(CONTAINS, DocRef::new(PARTS, i.assembly_id), DocRef::new(PARTS, i.component_id)))
            .await?;
        Ok(Ok_ { ok: true })
    }
}

pub struct RemoveComponent;
impl Handler for RemoveComponent {
    const REQUIRES_AUTH: bool = true;
    type Input = ComponentIn;
    type Output = Ok_;
    const NAME: &'static str = "remove_component";
    const DESCRIPTION: &'static str = "Remove a component from an assembly.";
    const SESSION: SessionUse = SessionUse::Optional;
    async fn call(&self, ctx: &RequestContext, i: ComponentIn) -> AppResult<Ok_> {
        ctx.store()
            .transaction(ctx, move |tx| tx.unlink(CONTAINS, DocRef::new(PARTS, i.assembly_id), DocRef::new(PARTS, i.component_id)))
            .await?;
        Ok(Ok_ { ok: true })
    }
}

pub struct DeletePart;
impl Handler for DeletePart {
    const REQUIRES_AUTH: bool = true;
    type Input = IdIn;
    type Output = Ok_;
    const NAME: &'static str = "delete_part";
    const DESCRIPTION: &'static str = "Delete a part. CONFLICT while it is linked.";
    const SESSION: SessionUse = SessionUse::Optional;
    async fn call(&self, ctx: &RequestContext, i: IdIn) -> AppResult<Ok_> {
        ctx.store().transaction(ctx, move |tx| tx.delete(PARTS, &i.id)).await?;
        Ok(Ok_ { ok: true })
    }
}

/// Long-running: walks the "contains" DAG from a root part.
pub struct BillOfMaterials;
impl Handler for BillOfMaterials {
    type Input = BomIn;
    type Output = BomOut;
    const NAME: &'static str = "bill_of_materials";
    const DESCRIPTION: &'static str = "Compute the bill of materials of an assembly (long-running; returns a task ticket).";
    const SESSION: SessionUse = SessionUse::Optional;
    const COMPLETION: Completion = Completion::LongRunning;
    async fn call(&self, ctx: &RequestContext, i: BomIn) -> AppResult<BomOut> {
        let cfg = ctx.app_config::<CatalogConfig>();
        if cfg.bom_delay_ms > 0 {
            tokio::time::sleep(std::time::Duration::from_millis(cfg.bom_delay_ms)).await;
        }
        let root: PartOut = ctx.call::<GetPart>(IdIn { id: i.root_id.clone() }).await?;
        let mut lines = vec![];
        let mut total = 0.0;
        let mut stack = vec![(root.part.id.clone(), 0u32)];
        while let Some((id, depth)) = stack.pop() {
            if depth > cfg.max_bom_depth {
                return Err(AppError::domain(BOM_TOO_DEEP, "bill of materials exceeds max_bom_depth").with_details(json!({"max_bom_depth": cfg.max_bom_depth})));
            }
            let d = ctx.store().get(PARTS, &id).await?.ok_or_else(|| AppError::not_found("missing part"))?;
            let p: Part = serde_json::from_value(d.body).map_err(AppError::internal)?;
            total += p.unit_cost;
            lines.push(BomLine { id: p.id.clone(), name: p.name, depth, unit_cost: p.unit_cost });
            for l in ctx.store().links(CONTAINS, &DocRef::new(PARTS, id), Direction::Outgoing).await?.into_iter().rev() {
                stack.push((l.to.id, depth + 1));
            }
        }
        Ok(BomOut { root_id: i.root_id, currency: cfg.currency.clone(), lines, total_cost: total })
    }
    fn summarize(&self, o: &BomOut) -> Value {
        json!({"lines": o.lines.len(), "total_cost": o.total_cost})
    }
}

/// MCP-only composite tool: composes handlers in memory with `ctx.call`.
pub struct DescribePart;
impl Handler for DescribePart {
    type Input = IdIn;
    type Output = DescribeOut;
    const NAME: &'static str = "describe_part";
    const DESCRIPTION: &'static str = "A part with what it contains and where it is used.";
    const SESSION: SessionUse = SessionUse::None;
    async fn call(&self, ctx: &RequestContext, i: IdIn) -> AppResult<DescribeOut> {
        let p = ctx.call::<GetPart>(IdIn { id: i.id.clone() }).await?;
        let r = DocRef::new(PARTS, i.id);
        let components = ctx.store().links(CONTAINS, &r, Direction::Outgoing).await?.into_iter().map(|l| l.to.id).collect();
        let used_in = ctx.store().links(CONTAINS, &r, Direction::Incoming).await?.into_iter().map(|l| l.from.id).collect();
        Ok(DescribeOut { part: p.part, components, used_in })
    }
}

pub struct SetPreference;
impl Handler for SetPreference {
    const REQUIRES_AUTH: bool = true;
    type Input = PrefIn;
    type Output = PrefOut;
    const NAME: &'static str = "set_preference";
    const DESCRIPTION: &'static str = "Remember the caller's favourite category (per session).";
    const SESSION: SessionUse = SessionUse::Required;
    async fn call(&self, ctx: &RequestContext, i: PrefIn) -> AppResult<PrefOut> {
        let s = ctx.require_session()?;
        ctx.sessions().put(s, "favorite_category", json!(i.favorite_category)).await?;
        Ok(PrefOut { favorite_category: Some(i.favorite_category) })
    }
}

pub struct GetPreference;
impl Handler for GetPreference {
    type Input = Empty;
    type Output = PrefOut;
    const NAME: &'static str = "get_preference";
    const DESCRIPTION: &'static str = "The caller's favourite category (per session).";
    const SESSION: SessionUse = SessionUse::Required;
    async fn call(&self, ctx: &RequestContext, _i: Empty) -> AppResult<PrefOut> {
        let s = ctx.require_session()?;
        let v = ctx.sessions().get(s, "favorite_category").await?;
        Ok(PrefOut { favorite_category: v.and_then(|v| v.as_str().map(str::to_string)) })
    }
}

// ------------------------------------------------------------------ subscriptions

/// The event this application emits: a part changed.
#[derive(Debug, Clone, Serialize)]
pub struct PartChanged {
    pub part_id: String,
    pub rev: u64,
    pub category: String,
    pub commit_seq: u64,
}

#[derive(Clone, Default)]
pub struct Subscribers {
    inner: Arc<Mutex<HashMap<String, (Url, Option<String>)>>>,
}

#[derive(Debug, Deserialize, JsonSchema)]
pub struct SubscribeIn {
    pub url: String,
    pub category: Option<String>,
}
#[derive(Debug, Serialize, Deserialize, JsonSchema)]
pub struct SubscribeOut {
    pub subscription_id: String,
}
#[derive(Debug, Deserialize, JsonSchema)]
pub struct UnsubscribeIn {
    pub subscription_id: String,
}

pub struct Subscribe(Subscribers);
impl Handler for Subscribe {
    const REQUIRES_AUTH: bool = true;
    type Input = SubscribeIn;
    type Output = SubscribeOut;
    const NAME: &'static str = "subscribe";
    const DESCRIPTION: &'static str = "Register a webhook URL for part changes (optionally one category).";
    const SESSION: SessionUse = SessionUse::Required;
    async fn call(&self, ctx: &RequestContext, i: SubscribeIn) -> AppResult<SubscribeOut> {
        let url = Url::parse(&i.url).map_err(|_| AppError::invalid_input("url is not a valid URL").with_details(json!({"field": "url"})))?;
        let id = format!("{}:{}", ctx.require_session()?, self.0.inner.lock().unwrap().len() + 1);
        self.0.inner.lock().unwrap().insert(id.clone(), (url, i.category));
        Ok(SubscribeOut { subscription_id: id })
    }
}
pub struct Unsubscribe(Subscribers);
impl Handler for Unsubscribe {
    const REQUIRES_AUTH: bool = true;
    type Input = UnsubscribeIn;
    type Output = Ok_;
    const NAME: &'static str = "unsubscribe";
    const DESCRIPTION: &'static str = "Remove a webhook subscription.";
    const SESSION: SessionUse = SessionUse::Required;
    async fn call(&self, _ctx: &RequestContext, i: UnsubscribeIn) -> AppResult<Ok_> {
        let removed = self.0.inner.lock().unwrap().remove(&i.subscription_id).is_some();
        if !removed {
            return Err(AppError::not_found("no such subscription").with_details(json!({"subscription_id": i.subscription_id})));
        }
        Ok(Ok_ { ok: true })
    }
}

pub struct CatalogSubscriptions(pub Subscribers);
impl SubscriptionHandlers for CatalogSubscriptions {
    type Subscribe = Subscribe;
    type Unsubscribe = Unsubscribe;
    type Event = PartChanged;
    fn subscribe_handler(&self) -> Subscribe {
        Subscribe(self.0.clone())
    }
    fn unsubscribe_handler(&self) -> Unsubscribe {
        Unsubscribe(self.0.clone())
    }
    async fn deliver(&self, ctx: &RequestContext, e: PartChanged) -> AppResult<()> {
        self.0.deliver_change(ctx, e).await
    }
}

impl Subscribers {
    async fn deliver_change(&self, ctx: &RequestContext, e: PartChanged) -> AppResult<()> {
        let targets: Vec<Url> = self
            .inner
            .lock()
            .unwrap()
            .values()
            .filter(|(_, c)| c.as_ref().is_none_or(|c| *c == e.category))
            .map(|(u, _)| u.clone())
            .collect();
        for u in targets {
            // One attempt; failures are logged, the app decides there is no retry.
            if let Err(err) = ctx.webhooks().post(ctx, &WebhookTarget::new(u), &e).await {
                tracing::warn!(code = %err.code, "webhook delivery failed");
            }
        }
        Ok(())
    }
}

// ------------------------------------------------------------------ hooks

/// Post-commit hook: for each changed part, write an audit record (a derived write from a hook)
/// and emit `PartChanged` to subscribers.
pub struct AuditAndNotify;
impl CommitHook for AuditAndNotify {
    fn name(&self) -> &'static str {
        "audit-and-notify"
    }
    async fn on_commit(&self, ctx: HookContext, cs: Arc<ChangeSet>) -> Result<(), HookError> {
        for ch in &cs.changes {
            if let Change::DocumentPut { collection, id, rev, .. } = ch {
                if collection != PARTS {
                    continue;
                }
                let Some(d) = ctx.store.get(PARTS, id).await? else { continue };
                let category = d.body["category"].as_str().unwrap_or("").to_string();
                let (pid, r, seq) = (id.clone(), *rev, cs.commit_seq);
                ctx.store
                    .transaction(&ctx.request, move |tx| {
                        tx.upsert(AUDIT, &format!("{pid}@{r}"), "audit", json!({"part_id": pid, "rev": r, "commit_seq": seq}))
                    })
                    .await?;
                let _ = ctx.notifier.emit(&ctx.request, PartChanged { part_id: id.clone(), rev: *rev, category, commit_seq: cs.commit_seq }).await;
            }
        }
        Ok(())
    }
}

fn initialize_catalog(tx:&mut db::MigrationTx<'_>) -> db::DbResult<()> {
    tx.execute("CREATE TABLE catalog_startups(id TEXT PRIMARY KEY, starts INTEGER NOT NULL)", &[])?;
    tx.insert_ignore("catalog_startups", &["id","starts"], &["catalog".into(),0.into()], &["id"])?;
    Ok(())
}

pub struct Lifecycle;
impl AppLifecycle for Lifecycle {
    async fn start(&self, ctx: &StartContext) -> AppResult<()> {
        let startup=ctx.clone();
        let starts=tokio::task::spawn_blocking(move || -> AppResult<i64> {
            let db=startup.open_db("catalog","catalog.sqlite3")?;
            Ok(db.transaction(|tx| {
                tx.execute("UPDATE catalog_startups SET starts=starts+1 WHERE id='catalog'", &[])?;
                tx.query_one("SELECT starts FROM catalog_startups WHERE id='catalog'",&[])?.get(0)
            })?)
        }).await.map_err(AppError::internal)??;
        let cfg = ctx.app_config::<CatalogConfig>();
        tracing::info!(starts,currency = %cfg.currency, "parts-catalog starting");
        Ok(())
    }
    async fn shutdown(&self, _ctx: &StartContext) {
        tracing::info!("parts-catalog stopping");
    }
}

pub const SKILL_BODY: &str = "# Using the parts catalog\n\n1. `create_part` with `{part: {id, name, category, unit_cost}}`.\n2. `add_component` links an assembly to a component; cycles are refused.\n3. `bill_of_materials` is long-running: poll the task until it completes.\n";

pub fn identity() -> AppIdentity {
    AppIdentity { name: "parts-catalog", version: env!("CARGO_PKG_VERSION"), env_prefix: "PARTS_CATALOG", config_file: "parts-catalog.yaml", data_dir: "./data" }
}

/// The application definition: one registry served over REST and MCP.
pub fn build_app() -> App {
    let subs = Subscribers::default();
    let app = AppBuilder::new(identity())
        .document_type(DocumentType { name: "part", collection: PARTS, schema: part_schema(), indexed_fields: &["category", "unit_cost", "name"] })
        .document_type(DocumentType { name: "audit", collection: AUDIT, schema: audit_schema(), indexed_fields: &["part_id"] })
        .link_type(LinkType { name: CONTAINS, from: PARTS, to: PARTS, acyclic: true })
        .tool_with_rest(CreatePart, Method::POST, "/parts")
        .tool_with_rest(UpdatePart, Method::PUT, "/parts")
        .tool_with_rest(GetPart, Method::GET, "/parts/one")
        .tool_with_rest(ListParts, Method::GET, "/parts")
        .rest_only(DeletePart, Method::DELETE, "/parts")
        .tool_with_rest(AddComponent, Method::POST, "/components")
        .rest_only(RemoveComponent, Method::POST, "/components/remove")
        .tool_with_rest(BillOfMaterials, Method::POST, "/bom")
        .mcp_only(DescribePart)
        .tool_with_rest(SetPreference, Method::POST, "/preferences")
        .tool_with_rest(GetPreference, Method::GET, "/preferences")
        .tool_with_rest(Subscribe(subs.clone()), Method::POST, "/subscriptions")
        .tool_with_rest(Unsubscribe(subs.clone()), Method::POST, "/subscriptions/remove")
        .on_notification(move |ctx, change| {
            let subs = subs.clone();
            async move { subs.deliver_change(&ctx, change).await }
        })
        .on_commit(AuditAndNotify)
        .database_migrations("catalog",&[db::Migration::new(1,"catalog_startups",initialize_catalog)])
        .lifecycle(Lifecycle)
        .config_schema_with_effective_values::<CatalogConfig>()
        .skill(Skill { name: "catalog-basics", summary: "How to record parts and assemblies and compute a bill of materials.", body: SKILL_BODY })
        .telemetry_fields(&["part_count_delta"])
        .build()
        .expect("parts-catalog registry is valid");
    app.require_handler::<GetPart>().expect("bill_of_materials and describe_part compose get_part");
    app
}
