//! Offset paging and field projection for list handlers. Declare the collection and its
//! field sets once with [`ListSpec`]. Use the schema helpers on the input's optional
//! `limit`, `offset`, `order`, and `fields` properties and [`PagedList`] as the handler output.
//! A page owns its projected rows until the handler response has been serialized.

use schemars::{JsonSchema, Schema, SchemaGenerator, json_schema};
use serde::ser::SerializeMap;
use serde::{Serialize, Serializer};
use serde_json::{Map, Value, json};
use std::borrow::Cow;
use std::marker::PhantomData;

pub const DEFAULT_LIMIT: u64 = 50;
pub const MAX_LIMIT: u64 = 500;

/// Declares a list's wire name and projected fields. `ROWS` must be distinct from the
/// page metadata (`fields`, `limit`, `offset`, `next`, `total`). Declare each field once
/// in `ALL`, include `COMPACT` in `ALL`, and include `ALWAYS` in `COMPACT`.
pub trait ListSpec {
    const ROWS: &'static str = "items";
    const COMPACT: &'static [&'static str];
    const ALL: &'static [&'static str];
    /// Fields included first when a caller asks for individual fields, e.g. the row ID.
    const ALWAYS: &'static [&'static str] = &[];

    /// Resolve compact, all or a comma-separated list in request order. Duplicates
    /// and empty list elements are ignored. Every unknown name is reported.
    fn select(spec: Option<&str>) -> Result<Vec<&'static str>, String> {
        let spec = spec.unwrap_or_default().trim();
        match spec {
            "" | "compact" => return Ok(Self::COMPACT.to_vec()),
            "all" => return Ok(Self::ALL.to_vec()),
            _ => {}
        }
        let mut fields = Self::ALWAYS.to_vec();
        let mut unknown = Vec::new();
        for name in spec.split(',').map(str::trim).filter(|s| !s.is_empty()) {
            match Self::ALL.iter().copied().find(|&field| field == name) {
                Some(field) if !fields.contains(&field) => fields.push(field),
                Some(_) => {}
                None => unknown.push(name),
            }
        }
        if unknown.is_empty() {
            Ok(fields)
        } else {
            Err(format!(
                "unknown field(s) {}; fields is all, compact, or a comma-separated list of: {}",
                unknown.join(", "),
                Self::ALL.join(", ")
            ))
        }
    }
}

/// Order applied to the application's sort keys before taking a page.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PageOrder {
    Asc,
    Desc,
}

impl PageOrder {
    /// Omitted and blank order use ascending order.
    pub fn parse(order: Option<&str>) -> Result<Self, String> {
        match order.unwrap_or_default().trim() {
            "" | "asc" => Ok(Self::Asc),
            "desc" => Ok(Self::Desc),
            value => Err(format!("order must be asc or desc, not '{value}'")),
        }
    }
}

/// Effective paging arguments after applying defaults and the size cap.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct PageWindow {
    pub limit: u64,
    pub offset: u64,
}

impl PageWindow {
    pub fn new(limit: Option<u64>, offset: Option<u64>) -> Self {
        Self {
            limit: limit.unwrap_or(DEFAULT_LIMIT).min(MAX_LIMIT),
            offset: offset.unwrap_or(0),
        }
    }

    /// Supply the database page, the filtered count, and the result of [`ListSpec::select`].
    /// Consumes the full rows so large unrequested fields can be dropped before serialization.
    pub fn finish<S: ListSpec>(
        self,
        mut rows: Vec<Value>,
        total: u64,
        fields: Vec<&'static str>,
    ) -> PagedList<S> {
        for row in &mut rows {
            let mut projected = Map::new();
            for &field in &fields {
                projected.insert(
                    field.into(),
                    row.get_mut(field).map(Value::take).unwrap_or(Value::Null),
                );
            }
            *row = Value::Object(projected);
        }
        let end = self.offset.saturating_add(rows.len() as u64);
        let next = (end > self.offset && end < total).then_some(end);
        PagedList {
            rows,
            total,
            window: self,
            next,
            fields,
            spec: PhantomData,
        }
    }
}

/// One projected page. The serialized rows property takes its name from [`ListSpec::ROWS`].
pub struct PagedList<S: ListSpec> {
    rows: Vec<Value>,
    total: u64,
    window: PageWindow,
    next: Option<u64>,
    fields: Vec<&'static str>,
    spec: PhantomData<S>,
}

impl<S: ListSpec> Serialize for PagedList<S> {
    fn serialize<T: Serializer>(&self, serializer: T) -> Result<T::Ok, T::Error> {
        let mut page = serializer.serialize_map(Some(6))?;
        page.serialize_entry(S::ROWS, &self.rows)?;
        page.serialize_entry("total", &self.total)?;
        page.serialize_entry("limit", &self.window.limit)?;
        page.serialize_entry("offset", &self.window.offset)?;
        page.serialize_entry("next", &self.next)?;
        page.serialize_entry("fields", &self.fields)?;
        page.end()
    }
}

impl<S: ListSpec> JsonSchema for PagedList<S> {
    fn schema_name() -> Cow<'static, str> {
        format!("PagedList_{}", S::ROWS).into()
    }
    fn schema_id() -> Cow<'static, str> {
        std::any::type_name::<Self>().into()
    }
    fn json_schema(_: &mut SchemaGenerator) -> Schema {
        let properties: Map<String, Value> = S::ALL
            .iter()
            .map(|&name| (name.into(), json!({})))
            .collect();
        json_schema!({
            "type": "object",
            "required": [S::ROWS, "total", "limit", "offset", "next", "fields"],
            "properties": {
                (S::ROWS): {"type":"array", "items":{"type":"object","properties":properties,"additionalProperties":false}},
                "total": {"type":"integer","minimum":0,"description":"Number of rows matching the filters."},
                "limit": {"type":"integer","minimum":0,"maximum":MAX_LIMIT},
                "offset": {"type":"integer","minimum":0},
                "next": {"type":["integer","null"],"minimum":0,"description":"Pass this value as offset for the next page. Null ends the list."},
                "fields": {"type":"array","items":{"type":"string","enum":S::ALL}}
            }
        })
    }
}

/// Schemars `transform` for an optional unsigned limit. Large requests are accepted and capped.
pub fn limit_schema(schema: &mut Schema) {
    *schema = json_schema!({
        "type":["integer","null"],"minimum":0,"default":DEFAULT_LIMIT,"x-effective-maximum":MAX_LIMIT,
        "description":format!("Rows per page. Defaults to {DEFAULT_LIMIT}, capped at {MAX_LIMIT}. Zero returns only the count.")
    });
}

/// Schemars `transform` for an optional unsigned offset.
pub fn offset_schema(schema: &mut Schema) {
    *schema = json_schema!({
        "type":["integer","null"],"minimum":0,"default":0,
        "description":"Number of matching rows to skip. Pass the previous page's next value."
    });
}

/// Schemars `transform` for an optional string selector. Exposes the declaration in
/// discovery without restricting the string to just the two named presets.
pub fn fields_schema<S: ListSpec>(schema: &mut Schema) {
    *schema = json_schema!({
        "type":["string","null"],"default":"compact",
        "description":format!("Use compact ({}), all, or a comma-separated list of: {}.",
                              S::COMPACT.join(", "), S::ALL.join(", ")),
        "x-field-sets":{"compact":S::COMPACT,"all":S::ALL,"always":S::ALWAYS}
    });
}

/// Schemars `transform` for an optional ascending/descending order string.
pub fn order_schema(schema: &mut Schema) {
    *schema = json_schema!({
        "type":["string","null"], "default":"asc", "examples":["asc","desc"],
        "description":"Pass asc (default) or desc to select the direction of the list's sort keys."
    });
}
