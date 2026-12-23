use serde::Serialize;

use crate::App;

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
