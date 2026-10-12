//! The stdio entry point: an MCP server on stdin/stdout that forwards every
//! request to the engine daemon over streamable HTTP (decision D3).
//!
//! Why it is only a forwarder: the daemon is the single owner of the ledger
//! and budget. A stdio process that ran searches itself would carry its own
//! budget counter, so N agent sessions could each spend up to the cap. This
//! module therefore holds no engine state and never touches `engine::paid` or
//! the ledger; it cannot dispatch a paid stage even in principle.
//!
//! Failure behavior: when the daemon is down, unreachable, or the connection
//! drops mid-call, a tool call returns a `failed` result with error class
//! `internal`; `deadline` when the whole forwarded call (connect, queue,
//! response) ran past its bound; `cancelled` when the caller cancelled. Such a
//! result carries no evidence, so it can never be read as "nothing found".
//! The next request reconnects.
//!
//! Hardening: the HTTP client ignores proxy environment variables and never
//! follows redirects (the token and request bodies go only to the configured
//! endpoint), and every diagnostic that came from upstream is passed through
//! [`Secret::redact`](crate::config::Secret::redact) before it is logged or
//! returned, in case an endpoint or proxy reflects the `Authorization` header.

use std::sync::Arc;
use std::time::Duration;

use rmcp::model::{
    CallToolRequest, CallToolRequestParams, CallToolResponse, CancelledNotificationParam,
    ClientConfig, ClientRequest, Implementation, ListToolsResult, PaginatedRequestParams,
    ServerCapabilities, ServerConfig, ServerResult,
};
use rmcp::service::{PeerRequestOptions, RequestContext, RunningService};
use rmcp::transport::StreamableHttpClientTransport;
use rmcp::transport::streamable_http_client::StreamableHttpClientTransportConfig;
use rmcp::{ErrorData, Peer, RoleClient, RoleServer, ServerHandler, ServiceError, ServiceExt};
use tokio::sync::Mutex;

use crate::config::ForwarderConfig;
use crate::status::failed;

/// Upper bound for delivering a best-effort cancellation notice to the
/// daemon. The caller's answer never waits longer than this for it.
pub const CANCEL_NOTICE_TIMEOUT: Duration = Duration::from_secs(2);

/// Largest upstream error `data` passed through unchanged, in bytes of JSON.
pub const MAX_ERROR_DATA_BYTES: usize = 4096;

/// Sends a bounded, best-effort cancellation notice for a dispatched request
/// when dropped, unless disarmed after its response arrived.
struct CancelOnDrop {
    peer: Option<Peer<RoleClient>>,
    request_id: rmcp::model::RequestId,
}

impl CancelOnDrop {
    fn disarm(mut self) {
        self.peer = None;
    }
}

impl Drop for CancelOnDrop {
    fn drop(&mut self) {
        let Some(peer) = self.peer.take() else {
            return;
        };
        let Ok(runtime) = tokio::runtime::Handle::try_current() else {
            return;
        };
        let request_id = self.request_id.clone();
        runtime.spawn(async move {
            let notice = peer.notify_cancelled(CancelledNotificationParam::new(
                Some(request_id),
                Some("the stdio client stopped waiting (cancelled or deadline)".to_owned()),
            ));
            let _ = tokio::time::timeout(CANCEL_NOTICE_TIMEOUT, notice).await;
        });
    }
}

/// Errors building the forwarder (bad CA file, HTTP client setup).
#[derive(Debug, thiserror::Error)]
pub enum ForwarderError {
    /// The configured CA certificate could not be read or parsed.
    #[error("cannot load daemon CA certificate {path}: {reason}")]
    CaFile {
        /// Path of the CA file.
        path: String,
        /// Why it failed.
        reason: String,
    },
    /// The HTTP client could not be built.
    #[error("cannot build the HTTP client: {0}")]
    Client(String),
}

type Upstream = RunningService<RoleClient, ClientConfig>;

/// The stdio-side MCP server that forwards to the daemon.
#[derive(Clone)]
pub struct Forwarder {
    inner: Arc<Inner>,
}

struct Inner {
    config: ForwarderConfig,
    http: reqwest::Client,
    /// The live connection and its generation. A failure resets only the
    /// generation it happened on, so a stale failure cannot tear down a
    /// connection that was re-established in the meantime.
    upstream: Mutex<Connection>,
}

#[derive(Default)]
struct Connection {
    generation: u64,
    live: Option<Upstream>,
}

impl std::fmt::Debug for Forwarder {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Forwarder")
            .field("config", &self.inner.config)
            .finish_non_exhaustive()
    }
}

/// Why the forwarded call produced no daemon answer.
enum Failure {
    Unreachable(String),
    Deadline,
    Cancelled,
}

impl Forwarder {
    /// Build a forwarder. Does not connect yet: the daemon may start later,
    /// and the first request connects (and every request after a drop
    /// reconnects).
    pub fn new(config: ForwarderConfig) -> Result<Self, ForwarderError> {
        crate::daemon::install_crypto_provider();
        let mut builder = reqwest::Client::builder()
            .no_proxy()
            .redirect(reqwest::redirect::Policy::none())
            .connect_timeout(config.connect_timeout);
        if let Some(path) = &config.ca_file {
            let pem = std::fs::read(path).map_err(|e| ForwarderError::CaFile {
                path: path.display().to_string(),
                reason: e.to_string(),
            })?;
            let cert =
                reqwest::Certificate::from_pem(&pem).map_err(|e| ForwarderError::CaFile {
                    path: path.display().to_string(),
                    reason: e.to_string(),
                })?;
            builder = builder.add_root_certificate(cert);
        }
        let http = builder
            .build()
            .map_err(|e| ForwarderError::Client(e.to_string()))?;
        Ok(Self {
            inner: Arc::new(Inner {
                config,
                http,
                upstream: Mutex::new(Connection::default()),
            }),
        })
    }

    /// A redacted, bounded diagnostic.
    fn clean(&self, text: &str) -> String {
        self.inner.config.token.redact(text)
    }

    /// An upstream JSON-RPC error with its code kept, its message redacted
    /// and bounded, and its `data` replaced by a redacted string whenever it
    /// mentions the token or exceeds [`MAX_ERROR_DATA_BYTES`]. The stdio
    /// client sees protocol errors verbatim, so the log sink cannot protect
    /// them.
    fn clean_error(&self, mut error: ErrorData) -> ErrorData {
        error.message = std::borrow::Cow::Owned(self.clean(&error.message));
        if let Some(data) = error.data.take() {
            let text = data.to_string();
            let unsafe_data = text.contains(self.inner.config.token.expose())
                || text.len() > MAX_ERROR_DATA_BYTES;
            error.data = Some(if unsafe_data {
                serde_json::Value::String(self.clean(&text))
            } else {
                data
            });
        }
        error
    }

    /// A live peer and its generation, connecting (or reconnecting) when
    /// there is none. The error string is already redacted.
    async fn peer(&self) -> Result<(u64, Peer<RoleClient>), String> {
        let mut conn = self.inner.upstream.lock().await;
        if let Some(upstream) = conn.live.as_ref()
            && !upstream.is_closed()
            && !upstream.is_transport_closed()
        {
            return Ok((conn.generation, upstream.peer().clone()));
        }
        // Holding the lock while connecting is deliberate: concurrent callers
        // wait for this one attempt instead of opening N sessions.
        let stale = conn.live.take();
        let transport = StreamableHttpClientTransport::with_client(
            self.inner.http.clone(),
            StreamableHttpClientTransportConfig::with_uri(self.inner.config.daemon_url.clone())
                .auth_header(self.inner.config.token.expose()),
        );
        let client_info = ClientConfig::new(
            Default::default(),
            Implementation::new("wsm-mcp-stdio-forwarder", env!("CARGO_PKG_VERSION")),
        );
        let connected = tokio::time::timeout(
            self.inner.config.connect_timeout,
            client_info.serve(transport),
        )
        .await;
        let result = match connected {
            Err(_) => Err(format!(
                "timed out after {:?} connecting to the engine daemon",
                self.inner.config.connect_timeout
            )),
            Ok(Err(e)) => Err(self.clean(&format!("cannot connect to the engine daemon: {e}"))),
            Ok(Ok(upstream)) => {
                conn.generation += 1;
                let peer = upstream.peer().clone();
                conn.live = Some(upstream);
                Ok((conn.generation, peer))
            }
        };
        drop(conn);
        if let Some(stale) = stale {
            let _ = stale.cancel().await;
        }
        result
    }

    /// Forget the connection of `generation` (if it is still the current
    /// one) so the next request reconnects. Cancelled outside the lock.
    async fn reset(&self, generation: u64) {
        let stale = {
            let mut conn = self.inner.upstream.lock().await;
            if conn.generation == generation {
                conn.live.take()
            } else {
                None
            }
        };
        if let Some(stale) = stale {
            let _ = stale.cancel().await;
        }
    }

    /// Drop whatever connection is live (session end).
    async fn close(&self) {
        let stale = self.inner.upstream.lock().await.live.take();
        if let Some(stale) = stale {
            let _ = stale.cancel().await;
        }
    }

    fn failure_response(&self, failure: Failure) -> CallToolResponse {
        match failure {
            Failure::Unreachable(detail) => {
                // The whole final text is redacted, not just its upstream
                // part, so no component of it can carry the token.
                let detail = self.clean(&format!(
                    "engine daemon unreachable at {}: {detail}",
                    self.inner.config.daemon_url
                ));
                tracing::warn!(detail = %detail, "engine daemon unreachable");
                failed("internal", &detail).into()
            }
            Failure::Deadline => failed(
                "deadline",
                &format!(
                    "the engine daemon did not answer within {:?}",
                    self.inner.config.forward_timeout
                ),
            )
            .into(),
            Failure::Cancelled => failed("cancelled", "the caller cancelled the request").into(),
        }
    }

    /// Connect, dispatch and await one tool call. Runs inside the overall
    /// deadline and the caller-cancellation guard of [`ServerHandler::call_tool`].
    async fn forward_call(
        &self,
        request: CallToolRequestParams,
        cancelled: &tokio_util::sync::CancellationToken,
    ) -> Result<Result<CallToolResponse, ErrorData>, Failure> {
        let (generation, peer) = self.peer().await.map_err(Failure::Unreachable)?;
        // The caller may have cancelled while we were connecting: never
        // dispatch work nobody is waiting for.
        if cancelled.is_cancelled() {
            return Err(Failure::Cancelled);
        }
        let forwarded = ClientRequest::CallToolRequest(CallToolRequest::new(request));
        let options = PeerRequestOptions::with_timeout(self.inner.config.forward_timeout);
        let handle = match peer.send_cancellable_request(forwarded, options).await {
            Ok(handle) => handle,
            Err(e) => {
                self.reset(generation).await;
                return Err(Failure::Unreachable(self.clean(&e.to_string())));
            }
        };
        // From here on the daemon may be working on this request. The guard
        // owns the cancellation notice: however this future ends early (the
        // caller cancels, the overall deadline fires, an outer select drops
        // it), the daemon is told to stop. It is disarmed once a response
        // arrived (rmcp already notifies on its own timeout path).
        let guard = CancelOnDrop {
            peer: Some(peer.clone()),
            request_id: handle.id.clone(),
        };
        let response = handle.await_response().await;
        guard.disarm();

        match response {
            Ok(ServerResult::CallToolResult(result)) => Ok(Ok(CallToolResponse::Complete(result))),
            Ok(ServerResult::InputRequiredResult(result)) => {
                Ok(Ok(CallToolResponse::InputRequired(result)))
            }
            Ok(ServerResult::CreateTaskResult(result)) => Ok(Ok(CallToolResponse::Task(result))),
            Ok(_) => Err(Failure::Unreachable(
                "the engine daemon sent an unexpected response".to_owned(),
            )),
            // Protocol-level errors (unknown tool, bad params) pass through,
            // with their code kept and their text redacted and bounded.
            Err(ServiceError::McpError(e)) => Ok(Err(self.clean_error(e))),
            Err(ServiceError::Timeout { .. }) => Err(Failure::Deadline),
            Err(ServiceError::Cancelled { .. }) => Err(Failure::Cancelled),
            Err(e) => {
                self.reset(generation).await;
                Err(Failure::Unreachable(self.clean(&e.to_string())))
            }
        }
    }
}

impl ServerHandler for Forwarder {
    fn get_info(&self) -> ServerConfig {
        ServerConfig::new(ServerCapabilities::builder().enable_tools().build())
            .with_server_info(Implementation::new("wsm-engine-stdio", env!("CARGO_PKG_VERSION")))
            .with_instructions(
                "Forwards to the web-search engine daemon. If the daemon is not running, tool calls fail with error_class internal.",
            )
    }

    async fn list_tools(
        &self,
        request: Option<PaginatedRequestParams>,
        _context: RequestContext<RoleServer>,
    ) -> Result<ListToolsResult, ErrorData> {
        let unreachable = |detail: String| {
            ErrorData::internal_error(format!("engine daemon unreachable: {detail}"), None)
        };
        let attempt = async {
            let (generation, peer) = self.peer().await.map_err(unreachable)?;
            match peer.list_tools(request).await {
                Ok(tools) => Ok(tools),
                Err(ServiceError::McpError(e)) => Err(self.clean_error(e)),
                Err(e) => {
                    self.reset(generation).await;
                    Err(unreachable(self.clean(&e.to_string())))
                }
            }
        };
        match tokio::time::timeout(self.inner.config.forward_timeout, attempt).await {
            Ok(result) => result,
            Err(_) => Err(ErrorData::internal_error(
                format!(
                    "the engine daemon did not list its tools within {:?}",
                    self.inner.config.forward_timeout
                ),
                None,
            )),
        }
    }

    async fn call_tool(
        &self,
        request: CallToolRequestParams,
        context: RequestContext<RoleServer>,
    ) -> Result<CallToolResponse, ErrorData> {
        // One overall bound for connect + queue + response. rmcp's own request
        // timeout covers only the response wait (and may wait on its own
        // cancellation notice), so this outer bound is what callers can rely
        // on. A small margin lets the inner timeout report first when it can.
        let overall = self.inner.config.forward_timeout + CANCEL_NOTICE_TIMEOUT;
        let outcome = tokio::select! {
            () = context.ct.cancelled() => Err(Failure::Cancelled),
            outcome = tokio::time::timeout(overall, self.forward_call(request, &context.ct)) => {
                outcome.unwrap_or(Err(Failure::Deadline))
            }
        };
        match outcome {
            Ok(result) => result,
            Err(failure) => Ok(self.failure_response(failure)),
        }
    }
}

/// Serve the forwarder on stdin/stdout until the client disconnects.
pub async fn serve_stdio(forwarder: Forwarder) -> Result<(), String> {
    let running = forwarder
        .clone()
        .serve(rmcp::transport::stdio())
        .await
        .map_err(|e| format!("stdio MCP session failed to start: {e}"))?;
    let reason = running.waiting().await;
    forwarder.close().await;
    tracing::info!(?reason, "stdio session ended");
    Ok(())
}
