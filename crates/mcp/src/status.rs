//! Transport-level `failed` tool results, in the response vocabulary of the
//! design's result semantics (`status` + `error_class`).
//!
//! The transport can only fail with classes it actually observes: `internal`
//! (daemon unreachable, a task died) or `deadline` (the forwarded call ran past
//! its bound) or `cancelled`. Such a result never carries evidence and never
//! supports a "Not found" conclusion: nothing was searched as far as the
//! caller can tell.

use rmcp::model::CallToolResult;
use serde_json::json;

/// Error classes the transport may report (subset of the design's
/// `deadline | budget | upstream | policy | cancelled | internal | no_match`).
pub const TRANSPORT_ERROR_CLASSES: [&str; 3] = ["internal", "deadline", "cancelled"];

/// A `failed` tool result with `error_class` and a human-readable `detail`.
///
/// `detail` must never contain secrets; callers pass fixed text or error
/// strings that do not include the bearer token.
pub fn failed(error_class: &'static str, detail: &str) -> CallToolResult {
    debug_assert!(TRANSPORT_ERROR_CLASSES.contains(&error_class));
    CallToolResult::structured_error(json!({
        "status": "failed",
        "error_class": error_class,
        "detail": detail,
        "stages": [],
        "evidence": [],
    }))
}
