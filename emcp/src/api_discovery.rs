use serde::Serialize;
use serde_json::{Value, json};

use crate::{App, AppIdentity, handler::Registry};

/// A REST operation advertised by the application, with its corresponding MCP tool if registered.
#[derive(Debug, Serialize)]
pub struct ApiOperation<'a> {
    pub operation_id: &'a str,
    pub method: &'a str,
    pub path: &'a str,
    pub summary: &'a str,
    pub mcp_tool: Option<&'a str>,
}

impl App {
    /// Returns a compact index of registered REST handlers in registration order.
    pub fn api_operations(&self) -> impl Iterator<Item = ApiOperation<'_>> {
        self.registry.entries.iter().filter_map(|entry| {
            let (method, path) = entry.rest_route.as_ref()?;
            Some(ApiOperation {
                operation_id: entry.name,
                method: method.as_str(),
                path,
                summary: entry.description,
                mcp_tool: entry.tool_name.as_deref(),
            })
        })
    }
}

impl App {
    /// Generates an OpenAPI 3.1 document from registered REST handlers.
    pub fn openapi_document(&self) -> Value {
        openapi_document(&self.identity, &self.registry)
    }
}

pub(crate) fn openapi_document(identity: &AppIdentity, registry: &Registry) -> Value {
    let mut paths = serde_json::Map::new();
    for entry in &registry.entries {
        let Some((method, path)) = &entry.rest_route else {
            continue;
        };
        let openapi_path = path.replace("{*", "{");
        let mut operation = json!({
            "operationId": entry.name,
            "summary": entry.description,
            "x-mcp-tool": entry.tool_name,
            "responses": {
                entry.success_status.as_u16().to_string(): {
                    "description": "Handler result",
                    "content": {"application/json": {"schema": entry.output_schema}}
                }
            }
        });
        if *method == http::Method::GET || *method == http::Method::DELETE {
            let properties = entry
                .input_schema
                .get("properties")
                .and_then(Value::as_object);
            let required = entry.input_schema.get("required").and_then(Value::as_array);
            let path_fields = openapi_path
                .split('{')
                .skip(1)
                .filter_map(|part| part.split('}').next())
                .collect::<std::collections::HashSet<_>>();
            let parameters = properties.into_iter().flat_map(|props| props.iter()).map(|(name, schema)| {
                    let in_path = path_fields.contains(name.as_str());
                    json!({"name": name, "in": if in_path { "path" } else { "query" }, "required": in_path || required.is_some_and(|items| items.iter().any(|v| v.as_str() == Some(name))), "schema": schema})
                }).collect::<Vec<_>>();
            operation["parameters"] = json!(parameters);
        } else {
            operation["requestBody"] = json!({"required": true, "content": {"application/json": {"schema": entry.input_schema}}});
        }
        if entry.requires_auth {
            operation["security"] = json!([{"bearerAuth": []}]);
        }
        paths.entry(openapi_path).or_insert_with(|| json!({}))
            [method.as_str().to_ascii_lowercase()] = operation;
    }
    json!({
        "openapi": "3.1.0",
        "info": {"title": identity.name, "version": identity.version},
        "paths": paths,
        "components": {"securitySchemes": {"bearerAuth": {"type": "http", "scheme": "bearer"}}}
    })
}
