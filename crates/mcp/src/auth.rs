//! Bearer-token check for the daemon's MCP endpoint (decision D4).
//!
//! Every `/mcp` request must carry `Authorization: Bearer <token>`. Missing,
//! malformed and wrong tokens all get the same `401` with a
//! `WWW-Authenticate: Bearer` challenge, so a caller cannot tell which case it
//! hit. The comparison is constant-time ([`subtle`]) so response timing does
//! not reveal how much of a guessed token was right. The presented value is
//! never logged; only the fact that a request was rejected is.

use std::sync::Arc;

use axum::body::Body;
use axum::extract::{Request, State};
use axum::http::{HeaderMap, HeaderValue, StatusCode, header};
use axum::middleware::Next;
use axum::response::Response;
use subtle::ConstantTimeEq;

use crate::config::Secret;

/// The expected bearer token, shared by every request handler.
#[derive(Debug, Clone)]
pub struct BearerAuth {
    expected: Arc<Secret>,
}

impl BearerAuth {
    /// Build the checker for `token`.
    pub fn new(token: Secret) -> Self {
        Self {
            expected: Arc::new(token),
        }
    }

    /// `true` when `headers` carry exactly the expected bearer token.
    ///
    /// The auth scheme is matched case-insensitively (RFC 9110 §11.1); the
    /// token itself is compared byte-for-byte in constant time.
    pub fn is_authorized(&self, headers: &HeaderMap) -> bool {
        let Some(value) = headers.get(header::AUTHORIZATION) else {
            return false;
        };
        let Ok(value) = value.to_str() else {
            return false;
        };
        let Some((scheme, presented)) = value.split_once(' ') else {
            return false;
        };
        if !scheme.eq_ignore_ascii_case("bearer") {
            return false;
        }
        let expected = self.expected.expose().as_bytes();
        // `ct_eq` on slices of different lengths returns false without
        // comparing contents; the length of a valid token is not a secret.
        bool::from(presented.as_bytes().ct_eq(expected))
    }
}

/// axum middleware: reject requests without the right bearer token.
///
/// It also rejects requests with more than one `Origin` header (403) before
/// anything else: the Origin allowlist check downstream (rmcp) inspects only
/// the first value, so a duplicate could smuggle a second origin past it.
pub async fn require_bearer(State(auth): State<BearerAuth>, req: Request, next: Next) -> Response {
    if req.headers().get_all(header::ORIGIN).iter().count() > 1 {
        tracing::warn!(path = %req.uri().path(), "rejected MCP request: duplicate Origin headers");
        let mut response = Response::new(Body::from("Forbidden: duplicate Origin headers\n"));
        *response.status_mut() = StatusCode::FORBIDDEN;
        return response;
    }
    if auth.is_authorized(req.headers()) {
        return next.run(req).await;
    }
    tracing::warn!(
        method = %req.method(),
        path = %req.uri().path(),
        "rejected MCP request: missing or invalid bearer token"
    );
    unauthorized()
}

fn unauthorized() -> Response {
    let mut response = Response::new(Body::from(
        "Unauthorized: a valid bearer token is required\n",
    ));
    *response.status_mut() = StatusCode::UNAUTHORIZED;
    response.headers_mut().insert(
        header::WWW_AUTHENTICATE,
        HeaderValue::from_static("Bearer realm=\"wsm-engine\""),
    );
    response
}

#[cfg(test)]
mod tests {
    use super::*;

    fn headers(value: Option<&str>) -> HeaderMap {
        let mut map = HeaderMap::new();
        if let Some(v) = value {
            map.insert(header::AUTHORIZATION, HeaderValue::from_str(v).unwrap());
        }
        map
    }

    #[test]
    fn only_the_exact_bearer_token_is_accepted() {
        let auth = BearerAuth::new(Secret::new("s3cret-token-0123456789abcdefghijkl"));
        assert!(auth.is_authorized(&headers(Some("Bearer s3cret-token-0123456789abcdefghijkl"))));
        assert!(auth.is_authorized(&headers(Some("bearer s3cret-token-0123456789abcdefghijkl"))));
        for bad in [
            None,
            Some(""),
            Some("Bearer"),
            Some("Bearer "),
            Some("Basic s3cret-token-0123456789abcdefghijkl"),
            Some("Bearer s3cret-token-0123456789abcdefghijk"),
            Some("Bearer s3cret-token-0123456789abcdefghijklm"),
            Some("Bearer  s3cret-token-0123456789abcdefghijkl"),
            Some("s3cret-token-0123456789abcdefghijkl"),
        ] {
            assert!(
                !auth.is_authorized(&headers(bad)),
                "{bad:?} must be rejected"
            );
        }
    }
}
