//! Errors: one `AppError` type for handlers, composition, storage and both protocols, and the
//! wire envelope it maps to.
//!
//! Memory: an `AppError` is request-scoped; it is dropped once the response is written.

use http::StatusCode;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::borrow::Cow;
use std::fmt;

pub type AppResult<T> = Result<T, AppError>;

/// Classifies an error and decides its protocol mapping.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum ErrorKind {
    InvalidInput,
    NotFound,
    Conflict,
    SchemaViolation,
    LinkTargetMissing,
    LinkCycle,
    Domain,
    Unavailable,
    Internal,
}

impl ErrorKind {
    pub fn as_str(&self) -> &'static str {
        match self {
            ErrorKind::InvalidInput => "InvalidInput",
            ErrorKind::NotFound => "NotFound",
            ErrorKind::Conflict => "Conflict",
            ErrorKind::SchemaViolation => "SchemaViolation",
            ErrorKind::LinkTargetMissing => "LinkTargetMissing",
            ErrorKind::LinkCycle => "LinkCycle",
            ErrorKind::Domain => "Domain",
            ErrorKind::Unavailable => "Unavailable",
            ErrorKind::Internal => "Internal",
        }
    }
}

/// An UPPER_SNAKE error code. Framework codes are associated constants; applications add their
/// own domain codes with [`ErrorCode::new`].
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct ErrorCode(Cow<'static, str>);

const fn is_upper_snake(s: &str) -> bool {
    let b = s.as_bytes();
    if b.is_empty() || b[0] == b'_' || b[b.len() - 1] == b'_' {
        return false;
    }
    let mut i = 0;
    while i < b.len() {
        let c = b[i];
        if !(c.is_ascii_uppercase() || c.is_ascii_digit() || c == b'_') {
            return false;
        }
        i += 1;
    }
    true
}

impl ErrorCode {
    /// Panics (at compile time in a `const`) when `code` is not UPPER_SNAKE.
    pub const fn new(code: &'static str) -> ErrorCode {
        assert!(is_upper_snake(code), "error codes must be UPPER_SNAKE");
        ErrorCode(Cow::Borrowed(code))
    }
    pub fn as_str(&self) -> &str {
        &self.0
    }
    pub const INVALID_INPUT: ErrorCode = ErrorCode::new("INVALID_INPUT");
    pub const NOT_FOUND: ErrorCode = ErrorCode::new("NOT_FOUND");
    pub const CONFLICT: ErrorCode = ErrorCode::new("CONFLICT");
    pub const SCHEMA_VIOLATION: ErrorCode = ErrorCode::new("SCHEMA_VIOLATION");
    pub const LINK_TARGET_MISSING: ErrorCode = ErrorCode::new("LINK_TARGET_MISSING");
    pub const LINK_CYCLE: ErrorCode = ErrorCode::new("LINK_CYCLE");
    pub const SESSION_REQUIRED: ErrorCode = ErrorCode::new("SESSION_REQUIRED");
    pub const UNAVAILABLE: ErrorCode = ErrorCode::new("UNAVAILABLE");
    pub const INTERNAL: ErrorCode = ErrorCode::new("INTERNAL");
    pub const PAYLOAD_TOO_LARGE: ErrorCode = ErrorCode::new("PAYLOAD_TOO_LARGE");
}

impl fmt::Display for ErrorCode {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

/// The one error type. `details` must be redaction-safe: identifiers, field paths, codes,
/// counts and limits only.
#[derive(Debug, Clone)]
pub struct AppError {
    pub code: ErrorCode,
    pub message: String,
    pub details: Value,
    pub source_kind: ErrorKind,
    http_status: Option<StatusCode>,
}

impl AppError {
    pub fn new(kind: ErrorKind, code: ErrorCode, message: impl Into<String>) -> AppError {
        AppError { code, message: message.into(), details: json!({}), source_kind: kind, http_status: None }
    }
    /// A business-rule failure with an application code; REST 400 unless changed with
    /// [`AppError::with_http_status`].
    pub fn domain(code: ErrorCode, message: impl Into<String>) -> AppError {
        AppError::new(ErrorKind::Domain, code, message)
    }
    pub fn invalid_input(message: impl Into<String>) -> AppError {
        AppError::new(ErrorKind::InvalidInput, ErrorCode::INVALID_INPUT, message)
    }
    pub fn not_found(message: impl Into<String>) -> AppError {
        AppError::new(ErrorKind::NotFound, ErrorCode::NOT_FOUND, message)
    }
    pub fn conflict(message: impl Into<String>) -> AppError {
        AppError::new(ErrorKind::Conflict, ErrorCode::CONFLICT, message)
    }
    pub fn unavailable(message: impl Into<String>) -> AppError {
        AppError::new(ErrorKind::Unavailable, ErrorCode::UNAVAILABLE, message)
    }
    /// `INTERNAL` with a generic message; the cause goes to the log only.
    pub fn internal(cause: impl std::error::Error) -> AppError {
        tracing::error!(target: "emcp", error_cause = %cause, "internal error");
        AppError::new(ErrorKind::Internal, ErrorCode::INTERNAL, "internal error")
    }
    pub(crate) fn internal_msg(cause: impl fmt::Display) -> AppError {
        tracing::error!(target: "emcp", error_cause = %cause, "internal error");
        AppError::new(ErrorKind::Internal, ErrorCode::INTERNAL, "internal error")
    }
    pub(crate) fn session_required() -> AppError {
        AppError::new(ErrorKind::InvalidInput, ErrorCode::SESSION_REQUIRED, "this operation requires a caller session")
    }
    pub fn with_details(mut self, details: Value) -> AppError {
        self.details = details;
        self
    }
    /// Changes the REST status of a `Domain` error to a 4xx; anything else is ignored and logged.
    pub fn with_http_status(mut self, status: StatusCode) -> AppError {
        if self.source_kind == ErrorKind::Domain && status.is_client_error() {
            self.http_status = Some(status);
        } else {
            tracing::warn!(target: "emcp", code = %self.code, status = status.as_u16(), "with_http_status ignored: only Domain errors with a 4xx status");
        }
        self
    }
    pub fn http_status(&self) -> StatusCode {
        if self.http_status.is_none() && self.code == ErrorCode::PAYLOAD_TOO_LARGE {
            return StatusCode::PAYLOAD_TOO_LARGE;
        }
        match self.source_kind {
            ErrorKind::InvalidInput | ErrorKind::SchemaViolation | ErrorKind::LinkTargetMissing | ErrorKind::LinkCycle => {
                StatusCode::UNPROCESSABLE_ENTITY
            }
            ErrorKind::NotFound => StatusCode::NOT_FOUND,
            ErrorKind::Conflict => StatusCode::CONFLICT,
            ErrorKind::Domain => self.http_status.unwrap_or(StatusCode::BAD_REQUEST),
            ErrorKind::Unavailable => StatusCode::SERVICE_UNAVAILABLE,
            ErrorKind::Internal => StatusCode::INTERNAL_SERVER_ERROR,
        }
    }
    /// The wire envelope `{"error": {...}}`.
    pub fn envelope(&self, request_id: &str, trace_id: Option<&str>) -> ErrorEnvelope {
        ErrorEnvelope {
            error: ErrorBody {
                code: self.code.as_str().to_string(),
                message: self.message.clone(),
                kind: self.source_kind.as_str().to_string(),
                details: self.details.clone(),
                request_id: request_id.to_string(),
                trace_id: trace_id.map(str::to_string),
            },
        }
    }
}

impl fmt::Display for AppError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}: {}", self.code, self.message)
    }
}
impl std::error::Error for AppError {}

/// `{"error": {code, message, kind, details, request_id, trace_id}}`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, schemars::JsonSchema)]
pub struct ErrorEnvelope {
    pub error: ErrorBody,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, schemars::JsonSchema)]
pub struct ErrorBody {
    pub code: String,
    pub message: String,
    pub kind: String,
    pub details: Value,
    pub request_id: String,
    pub trace_id: Option<String>,
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn status_mapping_follows_kind() {
        assert_eq!(AppError::invalid_input("x").http_status(), StatusCode::UNPROCESSABLE_ENTITY);
        assert_eq!(AppError::not_found("x").http_status(), StatusCode::NOT_FOUND);
        assert_eq!(AppError::conflict("x").http_status(), StatusCode::CONFLICT);
        assert_eq!(AppError::unavailable("x").http_status(), StatusCode::SERVICE_UNAVAILABLE);
        const OUT: ErrorCode = ErrorCode::new("OUT_OF_STOCK");
        assert_eq!(AppError::domain(OUT, "x").http_status(), StatusCode::BAD_REQUEST);
        assert_eq!(AppError::domain(OUT, "x").with_http_status(StatusCode::GONE).http_status(), StatusCode::GONE);
        // 5xx stays reserved for Unavailable/Internal.
        assert_eq!(AppError::domain(OUT, "x").with_http_status(StatusCode::BAD_GATEWAY).http_status(), StatusCode::BAD_REQUEST);
        assert_eq!(AppError::not_found("x").with_http_status(StatusCode::GONE).http_status(), StatusCode::NOT_FOUND);
    }
    #[test]
    #[should_panic]
    fn lower_case_code_panics() {
        let _ = ErrorCode::new(std::hint::black_box("lower"));
    }
    #[test]
    fn internal_hides_cause() {
        let e = AppError::internal(std::io::Error::other("disk secret path /x"));
        assert_eq!(e.message, "internal error");
        assert_eq!(e.envelope("r1", None).error.details, json!({}));
    }
}
