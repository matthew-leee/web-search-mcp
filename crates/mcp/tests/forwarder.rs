//! D3 stdio forwarder: relays to the daemon, never runs engine work itself,
//! and answers `failed(internal)` when the daemon is down.
//!
//! The forwarder is driven over an in-memory duplex pipe instead of real
//! stdin/stdout, which exercises the same rmcp server code path.

mod common;

use common::*;
use rmcp::model::{CallToolRequestParams, CallToolResult, ClientConfig};
use rmcp::service::RunningService;
use rmcp::{RoleClient, ServiceExt};
use wsm_mcp::config::{ForwarderConfig, env};
use wsm_mcp::forwarder::Forwarder;

type Client = RunningService<RoleClient, ClientConfig>;

fn forwarder_config(url: &str, token: &str) -> ForwarderConfig {
    ForwarderConfig::from_lookup(lookup(vec![
        (env::DAEMON_URL.into(), url.into()),
        (env::TOKEN.into(), token.into()),
    ]))
    .unwrap()
}

/// Connect a client to a forwarder over an in-memory pipe.
async fn via_forwarder(config: ForwarderConfig) -> Client {
    let forwarder = Forwarder::new(config).unwrap();
    let (client_io, server_io) = tokio::io::duplex(64 * 1024);
    tokio::spawn(async move {
        if let Ok(running) = forwarder.serve(server_io).await {
            let _ = running.waiting().await;
        }
    });
    ClientConfig::default().serve(client_io).await.unwrap()
}

/// A loopback port with nothing listening on it.
fn dead_port() -> u16 {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    listener.local_addr().unwrap().port()
}

fn assert_failed(result: &CallToolResult, class: &str) {
    assert_eq!(result.is_error, Some(true), "{result:?}");
    let body = result
        .structured_content
        .as_ref()
        .expect("structured failure");
    assert_eq!(body["status"], "failed");
    assert_eq!(body["error_class"], class);
    assert_eq!(
        body["evidence"],
        serde_json::json!([]),
        "a failure carries no evidence"
    );
}

#[tokio::test]
async fn with_the_daemon_down_tool_calls_fail_internal() {
    let url = format!("http://127.0.0.1:{}/mcp", dead_port());
    let client = via_forwarder(forwarder_config(&url, TOKEN)).await;

    let result = client
        .call_tool(CallToolRequestParams::new("engine_status"))
        .await
        .expect("the forwarder answers even with the daemon down");
    assert_failed(&result, "internal");
    let text = serde_json::to_string(&result).unwrap();
    assert!(text.contains("unreachable"));
    assert!(!text.contains(TOKEN), "the token never leaks into results");

    // Listing tools cannot be answered without the daemon: a protocol error.
    assert!(client.list_tools(None).await.is_err());
    client.cancel().await.unwrap();
}

#[tokio::test]
async fn the_forwarder_relays_tools_and_results_from_the_daemon() {
    let dir = tempfile::tempdir().unwrap();
    let daemon = start(daemon_config(
        dir.path(),
        &[(env::BUDGET_OPERATING_MICROS, "42")],
    ))
    .await;
    let client = via_forwarder(forwarder_config(&mcp_url(&daemon), TOKEN)).await;

    let tools = client.list_tools(None).await.unwrap();
    assert_eq!(tools.tools.len(), 1);
    assert_eq!(tools.tools[0].name, "engine_status");

    let result = client
        .call_tool(CallToolRequestParams::new("engine_status"))
        .await
        .unwrap();
    assert_ne!(result.is_error, Some(true), "{result:?}");
    let body = result.structured_content.unwrap();
    assert_eq!(body["budgets"][0]["monthly_cap_micros"], 42);

    // Protocol errors from the daemon pass through unchanged.
    assert!(
        client
            .call_tool(CallToolRequestParams::new("nope"))
            .await
            .is_err()
    );
    client.cancel().await.unwrap();
    daemon.shutdown().await.unwrap();
}

#[tokio::test]
async fn the_forwarder_reconnects_after_the_daemon_restarts() {
    let dir = tempfile::tempdir().unwrap();
    let daemon = start(daemon_config(dir.path(), &[])).await;
    let addr = daemon.local_addr();
    let client = via_forwarder(forwarder_config(&mcp_url(&daemon), TOKEN)).await;
    let call = || client.call_tool(CallToolRequestParams::new("engine_status"));

    assert_ne!(call().await.unwrap().is_error, Some(true));
    daemon.shutdown().await.unwrap();
    assert_failed(&call().await.unwrap(), "internal");

    let bind = addr.to_string();
    let daemon = start(daemon_config(dir.path(), &[(env::BIND, &bind)])).await;
    let result = call().await.unwrap();
    assert_ne!(result.is_error, Some(true), "reconnected: {result:?}");
    client.cancel().await.unwrap();
    daemon.shutdown().await.unwrap();
}

#[tokio::test]
async fn a_wrong_token_is_reported_as_failed_internal_without_leaking_tokens() {
    let dir = tempfile::tempdir().unwrap();
    let daemon = start(daemon_config(dir.path(), &[])).await;
    let wrong = "a-completely-different-token-0123456789xyz";
    let client = via_forwarder(forwarder_config(&mcp_url(&daemon), wrong)).await;
    let result = client
        .call_tool(CallToolRequestParams::new("engine_status"))
        .await
        .unwrap();
    assert_failed(&result, "internal");
    let text = serde_json::to_string(&result).unwrap();
    assert!(!text.contains(wrong) && !text.contains(TOKEN));
    client.cancel().await.unwrap();
    daemon.shutdown().await.unwrap();
}

// ---- hardening (reviewer findings 2, 4, 5, 9) ----

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

/// Serve `app` on an ephemeral loopback port; returns its base URL.
async fn serve_fake(app: axum::Router) -> String {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });
    format!("http://{addr}")
}

#[derive(Clone, Default)]
struct Capture(Arc<Mutex<Vec<u8>>>);

impl std::io::Write for Capture {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        self.0.lock().unwrap().extend_from_slice(buf);
        Ok(buf.len())
    }
    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

impl<'a> tracing_subscriber::fmt::MakeWriter<'a> for Capture {
    type Writer = Capture;
    fn make_writer(&'a self) -> Self::Writer {
        self.clone()
    }
}

#[tokio::test(flavor = "current_thread")]
async fn an_upstream_that_reflects_the_token_cannot_leak_it() {
    let capture = Capture::default();
    // The production subscriber (sink redaction), at trace level.
    let subscriber = wsm_mcp::logging::subscriber(
        capture.clone(),
        Some(TOKEN),
        tracing_subscriber::EnvFilter::new("trace"),
    );
    let _guard = tracing::subscriber::set_default(subscriber);

    // A broken proxy/endpoint that echoes the Authorization header back in
    // an error body.
    let app = axum::Router::new().fallback(|headers: axum::http::HeaderMap| async move {
        let auth = headers
            .get("authorization")
            .and_then(|v| v.to_str().ok())
            .unwrap_or_default()
            .to_owned();
        (
            axum::http::StatusCode::INTERNAL_SERVER_ERROR,
            format!("upstream saw: {auth}"),
        )
    });
    let base = serve_fake(app).await;
    let client = via_forwarder(forwarder_config(&format!("{base}/mcp"), TOKEN)).await;
    let result = client
        .call_tool(CallToolRequestParams::new("engine_status"))
        .await
        .unwrap();
    assert_failed(&result, "internal");
    assert!(!serde_json::to_string(&result).unwrap().contains(TOKEN));
    client.cancel().await.unwrap();
    // rmcp logs the failed transport (with the reflected body) from its own
    // worker task; wait (bounded) until that line has been written.
    let read = || String::from_utf8(capture.0.lock().unwrap().clone()).unwrap();
    // rmcp does not take that logging path on every run, so wait briefly and
    // then check whatever was written; `logging.rs` proves sink redaction of
    // dependency targets deterministically.
    let deadline = Instant::now() + Duration::from_millis(500);
    while !read().contains("upstream saw:") && Instant::now() < deadline {
        tokio::time::sleep(Duration::from_millis(50)).await;
    }

    let logs = read();
    assert!(!logs.contains(TOKEN), "token leaked into logs:\n{logs}");
    // Some requests (e.g. session cleanup) can reach the fake without an
    // Authorization header; every reflected *bearer* value must be redacted.
    for (i, _) in logs.match_indices("upstream saw: Bearer ") {
        assert!(
            logs[i..].starts_with("upstream saw: Bearer <redacted>"),
            "the dependency's log line must be redacted:\n{logs}"
        );
    }
}

#[tokio::test]
async fn redirects_are_never_followed() {
    let hits = Arc::new(AtomicUsize::new(0));
    let counter = Arc::clone(&hits);
    let target = serve_fake(axum::Router::new().fallback(move || {
        counter.fetch_add(1, Ordering::SeqCst);
        async { "should never be reached" }
    }))
    .await;
    let location = format!("{target}/mcp");
    let redirector = serve_fake(axum::Router::new().fallback(move || {
        let location = location.clone();
        async move {
            (
                axum::http::StatusCode::TEMPORARY_REDIRECT,
                [(axum::http::header::LOCATION, location)],
            )
        }
    }))
    .await;
    let client = via_forwarder(forwarder_config(&format!("{redirector}/mcp"), TOKEN)).await;
    let result = client
        .call_tool(CallToolRequestParams::new("engine_status"))
        .await
        .unwrap();
    assert_failed(&result, "internal");
    assert_eq!(
        hits.load(Ordering::SeqCst),
        0,
        "the redirect target received a request"
    );
    client.cancel().await.unwrap();
}

/// A loopback listener that accepts connections and never answers.
async fn stalled_upstream() -> String {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        let mut held = Vec::new();
        while let Ok((socket, _)) = listener.accept().await {
            held.push(socket);
        }
    });
    format!("http://{addr}/mcp")
}

#[tokio::test]
async fn a_stalled_daemon_is_bounded_by_the_overall_deadline() {
    let url = stalled_upstream().await;
    let mut config = forwarder_config(&url, TOKEN);
    config.forward_timeout = Duration::from_secs(1);
    // Longer than the overall bound, so only the overall deadline can end it.
    config.connect_timeout = Duration::from_secs(30);
    let client = via_forwarder(config).await;

    let started = Instant::now();
    let result = client
        .call_tool(CallToolRequestParams::new("engine_status"))
        .await
        .unwrap();
    assert_failed(&result, "deadline");
    assert!(
        started.elapsed() < Duration::from_secs(10),
        "{:?}",
        started.elapsed()
    );

    let started = Instant::now();
    assert!(client.list_tools(None).await.is_err());
    assert!(
        started.elapsed() < Duration::from_secs(10),
        "{:?}",
        started.elapsed()
    );
    client.cancel().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_burst_of_failures_after_a_restart_does_not_break_the_new_connection() {
    let dir = tempfile::tempdir().unwrap();
    let daemon = start(daemon_config(dir.path(), &[])).await;
    let addr = daemon.local_addr();
    let client = via_forwarder(forwarder_config(&mcp_url(&daemon), TOKEN)).await;
    assert_ne!(
        client
            .call_tool(CallToolRequestParams::new("engine_status"))
            .await
            .unwrap()
            .is_error,
        Some(true)
    );
    daemon.shutdown().await.unwrap();
    let bind = addr.to_string();
    let daemon = start(daemon_config(dir.path(), &[(env::BIND, &bind)])).await;

    // Many concurrent calls hit the dead connection at once; stale failures
    // must only reset the old generation, never the replacement.
    let mut calls = tokio::task::JoinSet::new();
    for _ in 0..8 {
        let peer = client.peer().clone();
        calls.spawn(async move {
            peer.call_tool(CallToolRequestParams::new("engine_status"))
                .await
        });
    }
    while let Some(result) = calls.join_next().await {
        let result = result.unwrap().unwrap();
        if result.is_error == Some(true) {
            assert_failed(&result, "internal");
        }
    }
    for _ in 0..3 {
        let result = client
            .call_tool(CallToolRequestParams::new("engine_status"))
            .await
            .unwrap();
        assert_ne!(
            result.is_error,
            Some(true),
            "replacement connection works: {result:?}"
        );
    }
    client.cancel().await.unwrap();
    daemon.shutdown().await.unwrap();
}

// ---- re-review findings R1 (protocol errors) and R4 (cancellation) ----

use std::sync::atomic::AtomicBool;

use rmcp::model::{
    CallToolRequest, CallToolResponse, ClientRequest, ListToolsResult, PaginatedRequestParams,
    ServerCapabilities, ServerConfig,
};
use rmcp::service::{PeerRequestOptions, RequestContext};
use rmcp::{ErrorData, RoleServer, ServerHandler, ServiceError};

/// A daemon-side handler that reflects the token in protocol errors and has
/// a long-running tool that records whether it was cancelled.
#[derive(Clone)]
struct Hostile {
    started: Arc<tokio::sync::Notify>,
    cancelled_seen: Arc<AtomicBool>,
}

impl ServerHandler for Hostile {
    fn get_info(&self) -> ServerConfig {
        ServerConfig::new(ServerCapabilities::builder().enable_tools().build())
    }

    async fn list_tools(
        &self,
        _request: Option<PaginatedRequestParams>,
        _context: RequestContext<RoleServer>,
    ) -> Result<ListToolsResult, ErrorData> {
        Err(ErrorData::internal_error(
            format!("list failed for Bearer {TOKEN}"),
            Some({
                // The token as a value AND as an object key.
                let mut keyed = serde_json::Map::new();
                keyed.insert(TOKEN.to_owned(), serde_json::json!(1));
                serde_json::json!({"nested": {"auth": TOKEN, "keyed": keyed}})
            }),
        ))
    }

    async fn call_tool(
        &self,
        request: CallToolRequestParams,
        context: RequestContext<RoleServer>,
    ) -> Result<CallToolResponse, ErrorData> {
        if request.name == "wait" {
            self.started.notify_one();
            tokio::select! {
                () = context.ct.cancelled() => self.cancelled_seen.store(true, Ordering::SeqCst),
                () = tokio::time::sleep(Duration::from_secs(10)) => {}
            }
            return Ok(CallToolResult::structured(serde_json::json!({"done": true})).into());
        }
        Err(ErrorData::invalid_params(
            format!("bad request carrying {TOKEN}"),
            Some(serde_json::json!({"echo": TOKEN, "big": "x".repeat(10_000)})),
        ))
    }
}

async fn start_hostile(dir: &std::path::Path) -> (wsm_mcp::daemon::DaemonHandle, Hostile) {
    let hostile = Hostile {
        started: Arc::new(tokio::sync::Notify::new()),
        cancelled_seen: Arc::new(AtomicBool::new(false)),
    };
    let handler = hostile.clone();
    let daemon = wsm_mcp::daemon::start_with(
        daemon_config(dir, &[]),
        Arc::new(FixedClock(NOW)),
        move |_state| handler.clone(),
    )
    .await
    .unwrap();
    (daemon, hostile)
}

/// Every decoded string (keys and values) in `value`, recursively, so checks
/// see what a client actually reads, not an escaped serialization.
fn decoded_strings(value: &serde_json::Value, out: &mut Vec<String>) {
    match value {
        serde_json::Value::String(s) => out.push(s.clone()),
        serde_json::Value::Array(items) => items.iter().for_each(|v| decoded_strings(v, out)),
        serde_json::Value::Object(map) => {
            for (k, v) in map {
                out.push(k.clone());
                decoded_strings(v, out);
            }
        }
        _ => {}
    }
}

fn assert_no_token_decoded(e: &ErrorData) {
    let mut strings = vec![e.message.to_string()];
    if let Some(data) = &e.data {
        decoded_strings(data, &mut strings);
    }
    for s in strings {
        assert!(!s.contains(TOKEN), "decoded field carries the token: {s}");
    }
}

#[tokio::test]
async fn upstream_protocol_errors_keep_their_code_but_never_carry_the_token() {
    let dir = tempfile::tempdir().unwrap();
    let (daemon, _hostile) = start_hostile(dir.path()).await;
    let client = via_forwarder(forwarder_config(&mcp_url(&daemon), TOKEN)).await;

    match client.list_tools(None).await {
        Err(ServiceError::McpError(e)) => {
            assert_eq!(e.code, rmcp::model::ErrorCode::INTERNAL_ERROR);
            assert_no_token_decoded(&e);
            let text = serde_json::to_string(&e).unwrap();
            assert!(!text.contains(TOKEN), "{text}");
            assert!(text.contains("<redacted>"), "{text}");
        }
        other => panic!("expected a protocol error, got {other:?}"),
    }
    match client
        .call_tool(CallToolRequestParams::new("reflect"))
        .await
    {
        Err(ServiceError::McpError(e)) => {
            assert_eq!(e.code, rmcp::model::ErrorCode::INVALID_PARAMS);
            assert_no_token_decoded(&e);
            let text = serde_json::to_string(&e).unwrap();
            assert!(!text.contains(TOKEN), "{text}");
            assert!(
                text.len() < 2_000,
                "oversized error data is bounded: {}",
                text.len()
            );
        }
        other => panic!("expected a protocol error, got {other:?}"),
    }
    client.cancel().await.unwrap();
    daemon.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_caller_cancel_after_dispatch_reaches_the_daemon() {
    let dir = tempfile::tempdir().unwrap();
    let (daemon, hostile) = start_hostile(dir.path()).await;
    let client = via_forwarder(forwarder_config(&mcp_url(&daemon), TOKEN)).await;

    let request =
        ClientRequest::CallToolRequest(CallToolRequest::new(CallToolRequestParams::new("wait")));
    let handle = client
        .peer()
        .send_cancellable_request(request, PeerRequestOptions::no_options())
        .await
        .unwrap();
    // The daemon handler is running: the request was really dispatched.
    tokio::time::timeout(Duration::from_secs(5), hostile.started.notified())
        .await
        .expect("dispatched to the daemon");
    handle.cancel(Some("test cancel".to_owned())).await.unwrap();

    let deadline = Instant::now() + Duration::from_secs(5);
    while !hostile.cancelled_seen.load(Ordering::SeqCst) {
        assert!(
            Instant::now() < deadline,
            "the daemon never saw the cancellation"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    client.cancel().await.unwrap();
    daemon.shutdown().await.unwrap();
}
