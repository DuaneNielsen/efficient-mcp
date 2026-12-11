//! ID allocation and collision checks. Use [`portable`] for SQLite and PostgreSQL.
pub mod portable;
/// How an entity's ids look: `{prefix}{n zero-padded to width}{suffix}`.
#[derive(Clone, Debug)]
pub struct IdFormat {
    prefix: String,
    width: usize,
}

impl IdFormat {
    pub fn new(prefix: impl Into<String>) -> IdFormat {
        IdFormat {
            prefix: prefix.into(),
            width: 0,
        }
    }
    /// Zero-pad the number to at least `width` digits (0 = no padding).
    pub fn width(mut self, width: usize) -> IdFormat {
        self.width = width;
        self
    }
    /// `TH-007`, `Q7`.
    pub fn format(&self, n: u64) -> String {
        self.format_with(n, "")
    }
    /// `run-000042-bench-arm`: the number is the sequence, the suffix is the caller's.
    pub fn format_with(&self, n: u64, suffix: &str) -> String {
        format!("{}{:0w$}{}", self.prefix, n, suffix, w = self.width)
    }
    /// The sequence number of an id of this format, tolerating any suffix that does not start with
    /// a digit (`run-000042-x` -> 42). `None` if the prefix or digits are missing.
    pub fn parse(&self, id: &str) -> Option<u64> {
        let rest = id.strip_prefix(self.prefix.as_str())?;
        let digits: &str = &rest[..rest
            .find(|c: char| !c.is_ascii_digit())
            .unwrap_or(rest.len())];
        if digits.is_empty() {
            return None;
        }
        digits.parse().ok()
    }
}

/// Whether the id was already there once the guard has passed.
#[derive(Debug, PartialEq, Eq)]
pub enum Existing {
    No,
    Yes,
}

/// What the caller asked for: a fresh id, or a specific one.
pub enum IdRequest {
    Auto,
    Explicit(String),
}

impl IdRequest {
    /// Wire form: omitted, empty or `"auto"` (any case) is `Auto`.
    pub fn from_wire(id: Option<&str>) -> IdRequest {
        match id.map(str::trim) {
            None | Some("") => IdRequest::Auto,
            Some(s) if s.eq_ignore_ascii_case("auto") => IdRequest::Auto,
            Some(s) => IdRequest::Explicit(s.to_string()),
        }
    }
}

/// One entity type's id configuration.
pub struct Entity<'a> {
    /// Sequence name in the sequence table.
    pub sequence: &'a str,
    pub format: IdFormat,
    /// Name used in conflict errors.
    pub collection: &'a str,
    /// Selects the existing row for `?` = id; used by the collision guard.
    pub lookup_sql: &'a str,
    /// Selects every existing id (one text column); the allocation floor is their highest number.
    pub ids_sql: &'a str,
}
