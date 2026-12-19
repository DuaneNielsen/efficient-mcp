//! Typed handlers and the immutable handler registry.
//!
//! Memory: handler instances are owned by the registry in an `Arc` for the process lifetime.
//! Inputs and outputs are request-scoped values dropped at response.

use crate::context::RequestContext;
use crate::error::{AppError, AppResult};
use futures::future::BoxFuture;
use http::Method;
use schemars::JsonSchema;
use serde::Serialize;
use serde::de::DeserializeOwned;
use serde_json::{Map, Value, json};
use std::any::{Any, TypeId};
use std::collections::{HashMap, HashSet};
use std::future::Future;
use std::sync::{Arc, RwLock};
use tracing::Instrument;

/// Whether a handler needs a caller session.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SessionUse {
    Required,
    Optional,
    None,
}

/// `LongRunning` handlers return a task ticket over REST and MCP.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Completion {
    Immediate,
    LongRunning,
}

/// Where a handler is reachable. `Internal` handlers are reachable only through `ctx.call`.
#[derive(Debug, Clone)]
pub(crate) enum Exposure {
    Rest { method: Method, path: &'static str },
    Mcp { tool: &'static str },
    Both { method: Method, path: &'static str, tool: &'static str },
    Internal,
}

impl Exposure {
    pub(crate) fn rest(&self) -> Option<(Method, &'static str)> {
        match self {
            Exposure::Rest { method, path } | Exposure::Both { method, path, .. } => Some((method.clone(), path)),
            _ => None,
        }
    }
    pub(crate) fn tool(&self) -> Option<&'static str> {
        match self {
            Exposure::Mcp { tool } | Exposure::Both { tool, .. } => Some(tool),
            _ => None,
        }
    }
}

/// The application's typed callable unit. One definition is served over REST, MCP and direct
/// composition.
pub trait Handler: Send + Sync + 'static {
    type Input: DeserializeOwned + JsonSchema + Send;
    type Output: Serialize + JsonSchema + Send;
    /// snake_case, unique per application.
    const NAME: &'static str;
    const DESCRIPTION: &'static str;
    const SESSION: SessionUse;
    /// Require a verified principal on this handler's auth-protected REST and MCP surfaces.
    const REQUIRES_AUTH: bool = false;
    const COMPLETION: Completion = Completion::Immediate;
    /// HTTP status of a successful REST response (default 200), e.g. `StatusCode::CREATED` for a create route.
    /// Only 2xx values other than 202 apply; MCP is unaffected.
    const REST_SUCCESS_STATUS: http::StatusCode = http::StatusCode::OK;
    /// HTTP status of this particular successful REST response; defaults to `REST_SUCCESS_STATUS`. Lets a create
    /// route answer 201 when it created something and 200 when it returns a refusal as data. Same limits: 2xx except 202.
    fn rest_status(&self, _output: &Self::Output) -> http::StatusCode {
        Self::REST_SUCCESS_STATUS
    }
    fn call(&self, ctx: &RequestContext, input: Self::Input) -> impl Future<Output = AppResult<Self::Output>> + Send;
    /// A JSON Schema served verbatim as this handler's input schema (MCP `inputSchema`, REST
    /// registry), instead of the one derived from `Input`. The derived schema always carries
    /// schemars' `$schema` and `title` root keys; a handler that mirrors an existing tool
    /// catalogue byte for byte supplies its own here. Defaults to the derived schema.
    fn raw_input_schema() -> Option<Value> {
        None
    }
    /// Like [`Self::raw_input_schema`], for the output schema.
    fn raw_output_schema() -> Option<Value> {
        None
    }
    /// Customize the wire result of an immediate MCP handler invocation, including handler
    /// errors. REST and direct composition retain their normal typed results. Framework
    /// authorization failures and task tickets keep the framework's standard envelope.
    fn mcp_result(&self, _input: &Value, result: crate::McpToolResult) -> crate::McpToolResult {
        result
    }
    /// Return a JSON-RPC protocol error for an immediate handler error. `None` keeps
    /// the normal tool-error result (including `mcp_result` formatting). Framework
    /// authorization failures and asynchronous tasks retain their normal handling.
    fn mcp_protocol_error(&self, _input: &Value, _error: &AppError) -> Option<crate::McpProtocolError> {
        None
    }
    /// Summary returned with a spilled long-running result (for example a count).
    fn summarize(&self, _output: &Self::Output) -> Value {
        Value::Null
    }
}

pub(crate) struct ErasedOutput {
    pub value: Value,
    pub summary: Value,
    /// The handler's per-result REST status, when it is a valid success status.
    pub status: Option<http::StatusCode>,
}

/// Object-safe view of a handler, used by the protocol adapters and the task registry.
pub(crate) trait ErasedHandler: Send + Sync {
    fn mcp_result(&self, input: &Value, result: crate::McpToolResult) -> crate::McpToolResult;
    fn mcp_protocol_error(&self, input: &Value, error: &AppError) -> Option<crate::McpProtocolError>;
    fn call_value(&self, ctx: RequestContext, input: Value) -> BoxFuture<'static, AppResult<ErasedOutput>>;
}

type TypedOverride<H> = Arc<
    dyn Fn(&RequestContext, <H as Handler>::Input) -> AppResult<<H as Handler>::Output> + Send + Sync,
>;

struct Erased<H: Handler> {
    h: Arc<H>,
    slot: Arc<RwLock<Option<Arc<dyn Any + Send + Sync>>>>,
}

impl<H: Handler> ErasedHandler for Erased<H> {
    fn mcp_protocol_error(&self, input: &Value, error: &AppError) -> Option<crate::McpProtocolError> {
        self.h.mcp_protocol_error(input,error)
    }
    fn mcp_result(&self, input: &Value, result: crate::McpToolResult) -> crate::McpToolResult {
        self.h.mcp_result(input, result)
    }
    fn call_value(&self, ctx: RequestContext, input: Value) -> BoxFuture<'static, AppResult<ErasedOutput>> {
        let h = self.h.clone();
        let over: Option<TypedOverride<H>> =
            self.slot.read().unwrap().as_ref().and_then(|a| a.clone().downcast::<TypedOverride<H>>().ok()).map(|b| (*b).clone());
        Box::pin(async move {
            let input: H::Input = serde_json::from_value(input).map_err(|e| {
                AppError::invalid_input(format!("input does not match the {} input schema: {}", H::NAME, redact_serde(&e)))
            })?;
            let span = tracing::info_span!("emcp.handler", name = H::NAME, protocol = ctx.protocol.as_str(), outcome = tracing::field::Empty, response_bytes = tracing::field::Empty);
            let result = match over {
                Some(f) => f(&ctx, input),
                None => h.call(&ctx, input).instrument(span.clone()).await,
            };
            let out = result.map_err(|e| {
                crate::telemetry::record_error(&span, &e);
                if ctx.protocol == crate::Protocol::Mcp {
                    let tid = crate::telemetry::trace_id(&span, ctx.trace.as_ref());
                    crate::telemetry::record_tool_size(&span, &e.envelope(ctx.request_id.as_str(), tid.as_deref()));
                }
                e
            })?;
            let summary = if matches!(H::COMPLETION, Completion::LongRunning) { h.summarize(&out) } else { Value::Null };
            let status = Some(h.rest_status(&out)).filter(|s| s.is_success() && *s != http::StatusCode::ACCEPTED);
            let value = serde_json::to_value(&out).map_err(AppError::internal).inspect_err(|e| {
                crate::telemetry::record_error(&span, e);
            })?;
            span.record("outcome", "ok");
            if ctx.protocol == crate::Protocol::Mcp {
                crate::telemetry::record_tool_size(&span, &value);
            }
            Ok(ErasedOutput { value, summary, status })
        })
    }
}

/// serde_json messages can quote input values; keep only the position and the expectation.
fn redact_serde(e: &serde_json::Error) -> String {
    let msg = e.to_string();
    // "invalid type: string \"secret\", expected u32" -> keep text before the first quote + expectation.
    if let Some(i) = msg.find('"') {
        let tail = msg.rfind("expected").map(|j| &msg[j..]).unwrap_or("");
        format!("{} {}", msg[..i].trim_end(), tail).trim().to_string()
    } else {
        msg
    }
}

pub(crate) struct Entry {
    pub name: &'static str,
    pub description: &'static str,
    pub session: SessionUse,
    pub requires_auth: bool,
    pub completion: Completion,
    pub success_status: http::StatusCode,
    pub rest_route: Option<(Method, String)>,
    pub tool_name: Option<String>,
    pub input_schema: Value,
    pub output_schema: Value,
    pub erased: Arc<dyn ErasedHandler>,
    typed: Arc<dyn Any + Send + Sync>,
    slot: Arc<RwLock<Option<Arc<dyn Any + Send + Sync>>>>,
}

impl Entry {
    pub(crate) fn new<H: Handler>(h: H, exposure: Exposure) -> Entry {
        let rest_route = exposure.rest().map(|(m, p)| (m, p.to_string()));
        let tool_name = exposure.tool().map(str::to_string);
        Self::with_routes(h, rest_route, tool_name)
    }
    /// Default Pit-of-Success exposure: `Both` (`POST /v1/{H::NAME}` + MCP tool `{H::NAME}`).
    pub(crate) fn new_default<H: Handler>(h: H) -> Entry {
        let rest_route = Some((Method::POST, format!("/v1/{}", H::NAME)));
        let tool_name = Some(H::NAME.to_string());
        Self::with_routes(h, rest_route, tool_name)
    }
    fn with_routes<H: Handler>(
        h: H,
        rest_route: Option<(Method, String)>,
        tool_name: Option<String>,
    ) -> Entry {
        let h = Arc::new(h);
        let slot = Arc::new(RwLock::new(None));
        Entry {
            name: H::NAME,
            description: H::DESCRIPTION,
            session: H::SESSION,
            requires_auth: H::REQUIRES_AUTH,
            completion: H::COMPLETION,
            success_status: if H::REST_SUCCESS_STATUS.is_success() && H::REST_SUCCESS_STATUS != http::StatusCode::ACCEPTED { H::REST_SUCCESS_STATUS } else { http::StatusCode::OK },
            rest_route,
            tool_name,
            input_schema: H::raw_input_schema().unwrap_or_else(schema_of::<H::Input>),
            output_schema: H::raw_output_schema().unwrap_or_else(schema_of::<H::Output>),
            erased: Arc::new(Erased { h: h.clone(), slot: slot.clone() }),
            typed: h,
            slot,
        }
    }
    pub(crate) fn typed<H: Handler>(&self) -> Arc<H> {
        self.typed.clone().downcast::<H>().expect("registry type mismatch")
    }
    pub(crate) fn typed_override<H: Handler>(&self) -> Option<TypedOverride<H>> {
        self.slot.read().unwrap().as_ref().and_then(|a| a.clone().downcast::<TypedOverride<H>>().ok()).map(|b| (*b).clone())
    }
    /// Fault injection: replace the handler's behaviour until the returned guard drops.
    pub(crate) fn set_override<H: Handler>(&self, f: TypedOverride<H>) {
        *self.slot.write().unwrap() = Some(Arc::new(f));
    }
    pub(crate) fn clear_override(&self) {
        *self.slot.write().unwrap() = None;
    }
    /// Checks the session rule, then runs the handler with JSON in and out.
    pub(crate) async fn invoke(&self, ctx: RequestContext, input: Value) -> AppResult<ErasedOutput> {
        if self.session == SessionUse::Required && ctx.session.is_none() {
            return Err(AppError::session_required());
        }
        self.erased.call_value(ctx, input).await
    }
}

/// The JSON Schema (2020-12) of a type, normalized for REST discovery and MCP tool listings.
///
/// Local `$defs`/`definitions` references are inlined (with cycle protection for recursive types)
/// and boolean sub-schemas in `properties`/`items`/`anyOf`/`oneOf`/`allOf` (such as `true` emitted
/// by `schemars` for `serde_json::Value`) are converted to object schemas (`{}`) so strict MCP
/// schema validators accept nested structs and dynamic fields cleanly.
pub fn schema_of<T: JsonSchema>() -> Value {
    let raw = serde_json::to_value(schemars::schema_for!(T)).unwrap_or(Value::Null);
    normalize_schema(raw)
}

fn normalize_schema(mut root: Value) -> Value {
    let Some(obj) = root.as_object_mut() else {
        return root;
    };
    let defs: Map<String, Value> = obj
        .remove("$defs")
        .and_then(|v| v.as_object().cloned())
        .unwrap_or_default();
    let legacy_defs: Map<String, Value> = obj
        .remove("definitions")
        .and_then(|v| v.as_object().cloned())
        .unwrap_or_default();

    let mut visiting = HashSet::new();
    let mut retained_defs = HashSet::new();
    let mut retained_legacy = HashSet::new();

    normalize_node(
        &mut root,
        &defs,
        &legacy_defs,
        &mut visiting,
        &mut retained_defs,
        &mut retained_legacy,
        false,
    );

    if let Some(obj) = root.as_object_mut() {
        if obj.contains_key("properties") && !obj.contains_key("type") {
            obj.insert("type".to_string(), json!("object"));
        }
        if !retained_defs.is_empty() {
            let mut kept = Map::new();
            for name in retained_defs {
                if let Some(mut def) = defs.get(&name).cloned() {
                    let mut v = HashSet::from([name.clone()]);
                    let mut dummy_d = HashSet::new();
                    let mut dummy_l = HashSet::new();
                    normalize_node(&mut def, &defs, &legacy_defs, &mut v, &mut dummy_d, &mut dummy_l, false);
                    kept.insert(name, def);
                }
            }
            if !kept.is_empty() {
                obj.insert("$defs".to_string(), Value::Object(kept));
            }
        }
        if !retained_legacy.is_empty() {
            let mut kept = Map::new();
            for name in retained_legacy {
                if let Some(mut def) = legacy_defs.get(&name).cloned() {
                    let mut v = HashSet::from([name.clone()]);
                    let mut dummy_d = HashSet::new();
                    let mut dummy_l = HashSet::new();
                    normalize_node(&mut def, &defs, &legacy_defs, &mut v, &mut dummy_d, &mut dummy_l, false);
                    kept.insert(name, def);
                }
            }
            if !kept.is_empty() {
                obj.insert("definitions".to_string(), Value::Object(kept));
            }
        }
    }

    root
}

fn normalize_node(
    node: &mut Value,
    defs: &Map<String, Value>,
    legacy_defs: &Map<String, Value>,
    visiting: &mut HashSet<String>,
    retained_defs: &mut HashSet<String>,
    retained_legacy: &mut HashSet<String>,
    coerce_bool: bool,
) {
    if coerce_bool {
        if let Value::Bool(b) = node {
            *node = if *b { json!({}) } else { json!({"not": {}}) };
            return;
        }
    }
    let Some(obj) = node.as_object_mut() else {
        return;
    };

    // Inline local $ref if acyclic.
    if let Some(ref_str) = obj.get("$ref").and_then(Value::as_str).map(str::to_string) {
        let lookup = if let Some(name) = ref_str.strip_prefix("#/$defs/") {
            Some((name.to_string(), false, defs.get(name)))
        } else if let Some(name) = ref_str.strip_prefix("#/definitions/") {
            Some((name.to_string(), true, legacy_defs.get(name)))
        } else {
            None
        };
        if let Some((name, is_legacy, Some(target))) = lookup {
            if visiting.insert(name.clone()) {
                let mut inlined = target.clone();
                normalize_node(&mut inlined, defs, legacy_defs, visiting, retained_defs, retained_legacy, coerce_bool);
                visiting.remove(&name);
                if let Value::Object(mut inlined_map) = inlined {
                    // Preserve any sibling annotations (e.g. description, default) from the $ref site.
                    let siblings: Vec<(String, Value)> = obj
                        .iter()
                        .filter(|(k, _)| k.as_str() != "$ref")
                        .map(|(k, v)| (k.clone(), v.clone()))
                        .collect();
                    for (k, v) in siblings {
                        inlined_map.insert(k, v);
                    }
                    *node = Value::Object(inlined_map);
                } else {
                    *node = inlined;
                }
                return;
            } else if is_legacy {
                retained_legacy.insert(name);
            } else {
                retained_defs.insert(name);
            }
        }
    }

    let Some(obj) = node.as_object_mut() else {
        return;
    };

    for key in ["properties", "patternProperties"] {
        if let Some(Value::Object(props)) = obj.get_mut(key) {
            for val in props.values_mut() {
                normalize_node(val, defs, legacy_defs, visiting, retained_defs, retained_legacy, true);
            }
        }
    }
    for key in ["anyOf", "oneOf", "allOf", "prefixItems"] {
        if let Some(Value::Array(arr)) = obj.get_mut(key) {
            for val in arr.iter_mut() {
                normalize_node(val, defs, legacy_defs, visiting, retained_defs, retained_legacy, true);
            }
        }
    }
    for key in ["items", "not", "contains"] {
        if let Some(val) = obj.get_mut(key) {
            normalize_node(val, defs, legacy_defs, visiting, retained_defs, retained_legacy, true);
        }
    }
    if let Some(val) = obj.get_mut("additionalProperties") {
        // Keep `additionalProperties: true/false` booleans intact; normalize object schemas.
        if val.is_object() {
            normalize_node(val, defs, legacy_defs, visiting, retained_defs, retained_legacy, false);
        }
    }
}

/// The immutable registry built by `AppBuilder::build`.
#[derive(Default, Clone)]
pub(crate) struct Registry {
    pub entries: Vec<Arc<Entry>>,
    by_name: HashMap<&'static str, usize>,
    by_tool: HashMap<String, usize>,
    by_type: HashMap<TypeId, usize>,
}

impl Registry {
    pub(crate) fn push(&mut self, type_id: TypeId, e: Entry) {
        let i = self.entries.len();
        self.by_name.insert(e.name, i);
        if let Some(t) = &e.tool_name {
            self.by_tool.insert(t.clone(), i);
        }
        self.by_type.insert(type_id, i);
        self.entries.push(Arc::new(e));
    }
    pub(crate) fn by_type<H: Handler>(&self) -> Option<&Arc<Entry>> {
        self.by_type.get(&TypeId::of::<H>()).map(|i| &self.entries[*i])
    }
    pub(crate) fn by_tool(&self, tool: &str) -> Option<&Arc<Entry>> {
        self.by_tool.get(tool).map(|i| &self.entries[*i])
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use schemars::JsonSchema;
    use serde::Serialize;

    #[derive(Serialize, JsonSchema)]
    struct Inner {
        id: String,
        email: String,
    }

    #[derive(Serialize, JsonSchema)]
    struct Outer {
        user: Inner,
        optional_user: Option<Inner>,
        extra: Value,
    }

    #[derive(Serialize, JsonSchema)]
    struct RecursiveNode {
        label: String,
        next: Option<Box<RecursiveNode>>,
    }

    fn contains_key_recursive(v: &Value, key: &str) -> bool {
        match v {
            Value::Object(m) => m.contains_key(key) || m.values().any(|child| contains_key_recursive(child, key)),
            Value::Array(a) => a.iter().any(|child| contains_key_recursive(child, key)),
            _ => false,
        }
    }

    #[test]
    fn schema_of_inlines_nested_structs_and_normalizes_value_properties() {
        let schema = schema_of::<Outer>();
        assert_eq!(schema["type"], json!("object"));
        assert!(!contains_key_recursive(&schema, "$ref"), "no dangling $ref allowed: {schema}");
        assert!(schema.get("$defs").is_none(), "$defs should be removed after full inlining: {schema}");

        // Nested struct `user: Inner` is inlined as a self-contained object schema.
        let user = &schema["properties"]["user"];
        assert_eq!(user["type"], json!("object"));
        assert_eq!(user["properties"]["id"]["type"], json!("string"));
        assert_eq!(user["properties"]["email"]["type"], json!("string"));

        // Optional nested struct `optional_user: Option<Inner>` has inlined object in anyOf.
        let opt = &schema["properties"]["optional_user"];
        assert!(opt.is_object(), "optional_user must be an object schema: {opt}");
        assert!(!contains_key_recursive(opt, "$ref"));

        // Dynamic `extra: serde_json::Value` is an object schema `{}`, never boolean `true`.
        let extra = &schema["properties"]["extra"];
        assert!(extra.is_object(), "serde_json::Value property must be an object schema, got: {extra}");

        // Compiled validator accepts valid Outer JSON and rejects invalid Outer JSON.
        let validator = jsonschema::validator_for(&schema).expect("normalized schema compiles");
        assert!(validator.is_valid(&json!({
            "user": {"id": "u-1", "email": "a@b.c"},
            "optional_user": null,
            "extra": {"anything": [1, 2, 3]}
        })));
        assert!(!validator.is_valid(&json!({
            "user": {"id": 123},
            "extra": {}
        })));
    }

    #[test]
    fn schema_of_handles_recursive_types_without_infinite_loop() {
        let schema = schema_of::<RecursiveNode>();
        assert_eq!(schema["type"], json!("object"));
        let validator = jsonschema::validator_for(&schema).expect("recursive schema compiles");
        assert!(validator.is_valid(&json!({
            "label": "root",
            "next": {"label": "child", "next": null}
        })));
    }
}
