//! The long-lived engine daemon (decision D3): the only owner of the ledger,
//! budget and (later) cache, reached over streamable HTTP with Origin, Host
//! and bearer-token checks (D4) and, when exposed, TLS (D15).
//!
//! Lifecycle:
//! 1. Take an exclusive lock on `<data_dir>/daemon.lock`, so a second daemon
//!    on the same data directory refuses to start: two owners would mean two
//!    budget counters that each believe they hold the whole cap. The lock is
//!    attached to the ledger itself ([`Ledger::with_lifetime_guard`]), so it
//!    is released only when the last holder of the ledger (state, sessions,
//!    handlers, paid gates and their blocking tasks, the reconciler and its
//!    journal) is gone, even if the handle is dropped without a shutdown or
//!    an `Arc` escaped.
//! 2. Open the ledger, apply configured caps, replay the durable late-charge
//!    journal, and run one maintenance pass before accepting requests
//!    (restart reconciliation).
//! 3. Serve `/mcp` (authenticated) and `/healthz` (unauthenticated liveness,
//!    returns only `ok`), plain HTTP on loopback or TLS when configured.
//! 4. Run the maintenance job every `maintenance_interval`: retry late
//!    charges, then expire stale reservations at their estimate.
//! 5. On shutdown (or when the server stops on its own): stop accepting, drain
//!    in-flight requests, close every MCP session, stop the job, wait (bounded)
//!    until no handler still references the engine state, run a final pass and
//!    log every late charge still pending, then release ownership.

use std::fs::{File, OpenOptions, TryLockError};
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use axum::Router;
use axum::middleware::from_fn_with_state;
use axum::routing::get;
use axum_server::Handle;
use axum_server::tls_rustls::RustlsConfig;
use engine::paid::{Clock, EVAL_BUDGET, OPERATING_BUDGET};
use engine::store::ledger::{Ledger, LedgerError};
use engine::store::reconcile::{MaintenanceConfig, ReconcileError, Reconciler};
use rmcp::ServerHandler;
use rmcp::transport::streamable_http_server::session::SessionManager;
use rmcp::transport::streamable_http_server::session::local::LocalSessionManager;
use rmcp::transport::streamable_http_server::{StreamableHttpServerConfig, StreamableHttpService};
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;

use crate::auth::{BearerAuth, require_bearer};
use crate::config::{DaemonConfig, Exposure};
use crate::engine_server::{EngineServer, EngineState, MaintenanceSummary};

/// Ledger database file inside the data directory.
pub const LEDGER_FILE: &str = "ledger.sqlite3";

/// Durable late-charge journal inside the data directory. Kept outside
/// SQLite on purpose: charges are deferred exactly when a ledger write fails.
pub const JOURNAL_FILE: &str = "late_charges.journal";

/// Lock file inside the data directory that marks the single owner.
pub const LOCK_FILE: &str = "daemon.lock";

/// How long shutdown waits for in-flight HTTP requests, and then for
/// handlers to release the engine state, before giving up on each.
pub const SHUTDOWN_GRACE: Duration = Duration::from_secs(10);

/// Errors that stop the daemon from starting or running.
#[derive(Debug, thiserror::Error)]
pub enum DaemonError {
    /// Another daemon already owns this data directory.
    #[error(
        "another engine daemon already owns {0} (lock held on {LOCK_FILE}); only one daemon may own the ledger and budget"
    )]
    AlreadyRunning(PathBuf),
    /// The data directory or lock file could not be created or locked.
    #[error("data directory {path}: {source}")]
    DataDir {
        /// Path involved.
        path: PathBuf,
        /// Underlying error.
        source: std::io::Error,
    },
    /// The ledger could not be opened or configured (fail closed).
    #[error("ledger: {0}")]
    Ledger(#[from] LedgerError),
    /// The maintenance configuration or journal is unusable.
    #[error("maintenance: {0}")]
    Reconciler(#[from] ReconcileError),
    /// The listener could not be bound.
    #[error("cannot bind {addr}: {source}")]
    Bind {
        /// Requested address.
        addr: SocketAddr,
        /// Underlying error.
        source: std::io::Error,
    },
    /// The TLS certificate or key could not be loaded.
    #[error("TLS material could not be loaded: {0}")]
    Tls(std::io::Error),
    /// The HTTP server failed.
    #[error("HTTP server: {0}")]
    Server(std::io::Error),
    /// A blocking startup task panicked or was cancelled.
    #[error("startup task failed: {0}")]
    Task(String),
}

/// A running daemon.
///
/// Call [`DaemonHandle::shutdown`] for an orderly stop. Dropping the handle
/// without it stops accepting connections immediately and closes every MCP
/// session in the background; ownership of the data directory is still held
/// until every holder of the ledger has finished.
pub struct DaemonHandle {
    local_addr: SocketAddr,
    state: Option<Arc<EngineState>>,
    shutdown: CancellationToken,
    server: Handle<SocketAddr>,
    server_task: Option<JoinHandle<std::io::Result<()>>>,
    server_result: Option<Result<(), DaemonError>>,
    maintenance_task: Option<JoinHandle<()>>,
    sessions: Arc<LocalSessionManager>,
}

impl std::fmt::Debug for DaemonHandle {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("DaemonHandle")
            .field("local_addr", &self.local_addr)
            .finish_non_exhaustive()
    }
}

impl Drop for DaemonHandle {
    fn drop(&mut self) {
        if self.state.is_some() {
            // Not shut down: stop ingress now, and close the sessions so idle
            // session workers do not keep the engine (and ownership) alive
            // until rmcp's idle expiry. Remaining tasks wind down on their
            // own and the last ledger holder releases the owner lock.
            self.shutdown.cancel();
            self.server.shutdown();
            if let Ok(runtime) = tokio::runtime::Handle::try_current() {
                let sessions = Arc::clone(&self.sessions);
                runtime.spawn(async move { close_sessions(&sessions).await });
            }
        }
    }
}

impl DaemonHandle {
    /// Address the daemon actually listens on (useful with port 0).
    pub fn local_addr(&self) -> SocketAddr {
        self.local_addr
    }

    /// The daemon's shared engine state.
    pub fn state(&self) -> &Arc<EngineState> {
        self.state
            .as_ref()
            .expect("state is present until shutdown consumes the handle")
    }

    /// Resolve when the HTTP server stops on its own (an error, normally).
    /// Call [`DaemonHandle::shutdown`] afterwards to drain and reconcile; it
    /// reports the server's result.
    pub async fn wait(&mut self) {
        if let Some(task) = self.server_task.as_mut() {
            let joined = task.await;
            self.server_task = None;
            self.server_result = Some(join_result(joined));
        }
    }

    /// Orderly shutdown: stop accepting and drain in-flight requests (up to
    /// [`SHUTDOWN_GRACE`]), close every MCP session, stop maintenance, wait
    /// (up to [`SHUTDOWN_GRACE`]) until no handler still holds the engine
    /// state, run a final maintenance pass, log every late charge still
    /// unreconciled, then release the data-directory lock.
    pub async fn shutdown(mut self) -> Result<(), DaemonError> {
        self.shutdown.cancel();
        self.server.graceful_shutdown(Some(SHUTDOWN_GRACE));
        if let Some(task) = self.server_task.take() {
            self.server_result = Some(join_result(task.await));
        }

        // Session workers keep running after the HTTP server stops; close
        // them so no handler can start new engine work.
        close_sessions(&self.sessions).await;
        if let Some(task) = self.maintenance_task.take() {
            let _ = task.await;
        }

        let state = self.state.take().expect("state is present until shutdown");
        // Wait for handlers, paid-gate blocking tasks and any other holder of
        // the ledger or reconciler to finish before the final pass.
        let deadline = tokio::time::Instant::now() + SHUTDOWN_GRACE;
        while state.foreign_references() > 0 && tokio::time::Instant::now() < deadline {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        let still_held = state.foreign_references();
        if still_held > 0 {
            tracing::warn!(
                references = still_held,
                "engine resources still referenced after the shutdown grace period; ownership is kept until they finish"
            );
        }

        run_maintenance(&state).await;
        for charge in state.reconciler().pending() {
            tracing::error!(
                reservation_id = %charge.reservation_id,
                actual_micros = charge.actual_micros,
                attempts = charge.attempts,
                last_error = charge.last_error.as_deref().unwrap_or(""),
                "late charge not yet reconciled at shutdown; it stays in the durable journal and is retried on the next start"
            );
        }
        // Dropping the last ledger holder releases the owner lock.
        drop(state);
        self.server_result.take().unwrap_or(Ok(()))
    }
}

async fn close_sessions(sessions: &LocalSessionManager) {
    let ids: Vec<_> = sessions.sessions.read().await.keys().cloned().collect();
    for id in ids {
        let _ = sessions.close_session(&id).await;
    }
}

fn join_result(
    joined: Result<std::io::Result<()>, tokio::task::JoinError>,
) -> Result<(), DaemonError> {
    match joined {
        Ok(Ok(())) => Ok(()),
        Ok(Err(e)) => Err(DaemonError::Server(e)),
        Err(join) => Err(DaemonError::Task(join.to_string())),
    }
}

/// Install the process-wide rustls crypto provider (`ring`). Idempotent: a
/// second install attempt is ignored.
pub fn install_crypto_provider() {
    let _ = rustls::crypto::ring::default_provider().install_default();
}

/// Start the daemon with the production MCP handler ([`EngineServer`]).
/// Returns once the listener is bound and the startup maintenance pass ran.
pub async fn start(
    config: DaemonConfig,
    clock: Arc<dyn Clock>,
) -> Result<DaemonHandle, DaemonError> {
    start_with(config, clock, EngineServer::new).await
}

/// Start the daemon with a custom MCP handler built per session from the
/// shared [`EngineState`].
///
/// Everything else (ownership lock, ledger, journal, maintenance, HTTP access
/// control, TLS) is identical to [`start`]. This exists for embedding and for
/// transport tests that need a handler exercising the shared state directly.
pub async fn start_with<H, F>(
    config: DaemonConfig,
    clock: Arc<dyn Clock>,
    make_handler: F,
) -> Result<DaemonHandle, DaemonError>
where
    H: ServerHandler + Send + 'static,
    F: Fn(Arc<EngineState>) -> H + Send + Sync + 'static,
{
    install_crypto_provider();

    let lock = acquire_data_dir_lock(&config.data_dir)?;

    let ledger_path = config.data_dir.join(LEDGER_FILE);
    let operating_cap = config.operating_cap_micros;
    let eval_cap = config.eval_cap_micros;
    let ledger = blocking(move || -> Result<Ledger, LedgerError> {
        // The owner lock lives exactly as long as the ledger (D3).
        let ledger = Ledger::open(&ledger_path)?.with_lifetime_guard(lock);
        if let Some(cap) = operating_cap {
            ledger.set_budget(OPERATING_BUDGET, cap)?;
        }
        if let Some(cap) = eval_cap {
            ledger.set_budget(EVAL_BUDGET, cap)?;
        }
        Ok(ledger)
    })
    .await??;
    let ledger = Arc::new(ledger);

    let journal_path = config.data_dir.join(JOURNAL_FILE);
    let maintenance = MaintenanceConfig {
        reservation_expiry_secs: config.reservation_expiry_secs,
        late_charge_capacity: config.late_charge_capacity,
    };
    let journal_ledger = Arc::clone(&ledger);
    let (reconciler, replay) =
        blocking(move || Reconciler::with_journal(journal_ledger, maintenance, journal_path))
            .await??;
    for line in &replay.skipped_corrupt_lines {
        tracing::error!(detail = %line, "skipped a corrupt late-charge journal line");
    }
    if replay.replayed > 0 {
        tracing::warn!(
            replayed = replay.replayed,
            over_capacity = replay.over_capacity,
            "replayed late charges from the journal; they settle on the next maintenance pass"
        );
    }

    let state = Arc::new(EngineState::new(
        ledger,
        Arc::new(reconciler),
        clock,
        config.exposure.clone(),
    ));

    // Restart reconciliation before serving: replayed late charges settle and
    // liabilities left open by a crash past their expiry are charged at their
    // estimate right away.
    run_maintenance(&state).await;

    let listener =
        std::net::TcpListener::bind(config.bind).map_err(|source| DaemonError::Bind {
            addr: config.bind,
            source,
        })?;
    listener
        .set_nonblocking(true)
        .map_err(|source| DaemonError::Bind {
            addr: config.bind,
            source,
        })?;
    let local_addr = listener.local_addr().map_err(|source| DaemonError::Bind {
        addr: config.bind,
        source,
    })?;

    let shutdown = CancellationToken::new();
    let sessions = Arc::new(LocalSessionManager::default());
    let app = router(
        &config,
        Arc::clone(&state),
        make_handler,
        Arc::clone(&sessions),
        shutdown.child_token(),
    );
    let server = Handle::new();

    let server_task = match &config.tls {
        Some(files) => {
            let tls = RustlsConfig::from_pem_file(&files.cert, &files.key)
                .await
                .map_err(DaemonError::Tls)?;
            let srv = axum_server::from_tcp_rustls(listener, tls)
                .map_err(DaemonError::Server)?
                .handle(server.clone());
            tokio::spawn(async move { srv.serve(app.into_make_service()).await })
        }
        None => {
            let srv = axum_server::from_tcp(listener)
                .map_err(DaemonError::Server)?
                .handle(server.clone());
            tokio::spawn(async move { srv.serve(app.into_make_service()).await })
        }
    };

    let maintenance_task = tokio::spawn(maintenance_loop(
        Arc::clone(&state),
        config.maintenance_interval,
        shutdown.child_token(),
    ));

    tracing::info!(
        addr = %local_addr,
        exposure = ?config.exposure,
        tls = config.tls.is_some(),
        allowed_origins = config.allowed_origins.len(),
        data_dir = %config.data_dir.display(),
        "engine daemon listening"
    );
    if matches!(
        config.exposure,
        Exposure::TerminatingProxy(_) | Exposure::PublishedLoopbackOnly
    ) {
        tracing::warn!(
            exposure = ?config.exposure,
            "non-loopback bind without daemon TLS: relying on the declared proxy/tunnel or loopback-only publish for transport security"
        );
    }

    Ok(DaemonHandle {
        local_addr,
        state: Some(state),
        shutdown,
        server,
        server_task: Some(server_task),
        server_result: None,
        maintenance_task: Some(maintenance_task),
        sessions,
    })
}

/// Build the HTTP app: authenticated `/mcp` plus unauthenticated `/healthz`.
fn router<H, F>(
    config: &DaemonConfig,
    state: Arc<EngineState>,
    make_handler: F,
    sessions: Arc<LocalSessionManager>,
    cancel: CancellationToken,
) -> Router
where
    H: ServerHandler + Send + 'static,
    F: Fn(Arc<EngineState>) -> H + Send + Sync + 'static,
{
    // Origin validation is enforced even with an empty allowlist: every
    // request that carries a non-allowlisted Origin gets 403 (D4).
    let mcp_config = StreamableHttpServerConfig::default()
        .with_allowed_hosts(config.allowed_hosts.clone())
        .with_allowed_origins(config.allowed_origins.clone())
        .enforce_origin_validation()
        .with_cancellation_token(cancel);
    let mcp = StreamableHttpService::new(
        move || Ok(make_handler(Arc::clone(&state))),
        sessions,
        mcp_config,
    );
    let auth = BearerAuth::new(config.token.clone());
    let authenticated = Router::new()
        .nest_service("/mcp", mcp)
        .layer(from_fn_with_state(auth, require_bearer));
    Router::new()
        .route("/healthz", get(|| async { "ok\n" }))
        .merge(authenticated)
}

fn acquire_data_dir_lock(data_dir: &Path) -> Result<File, DaemonError> {
    std::fs::create_dir_all(data_dir).map_err(|source| DaemonError::DataDir {
        path: data_dir.to_owned(),
        source,
    })?;
    let lock_path = data_dir.join(LOCK_FILE);
    let file = OpenOptions::new()
        .create(true)
        .truncate(false)
        .write(true)
        .open(&lock_path)
        .map_err(|source| DaemonError::DataDir {
            path: lock_path.clone(),
            source,
        })?;
    match file.try_lock() {
        Ok(()) => Ok(file),
        Err(TryLockError::WouldBlock) => Err(DaemonError::AlreadyRunning(data_dir.to_owned())),
        Err(TryLockError::Error(source)) => Err(DaemonError::DataDir {
            path: lock_path,
            source,
        }),
    }
}

/// One maintenance pass on the blocking pool, logged and recorded for
/// `engine_status`. Never fails: errors are logged and the next pass retries.
pub async fn run_maintenance(state: &Arc<EngineState>) {
    let now = state.clock().now_unix();
    let reconciler = Arc::clone(state.reconciler());
    let report = match tokio::task::spawn_blocking(move || reconciler.run_once(now)).await {
        Ok(report) => report,
        Err(join) => {
            tracing::error!(error = %join, "maintenance pass panicked; retrying next interval");
            return;
        }
    };
    for dropped in &report.dropped {
        tracing::error!(
            reservation_id = %dropped.reservation_id,
            actual_micros = dropped.actual_micros,
            error = %dropped.error,
            "late charge dropped as unreconcilable; check the provider bill against the ledger"
        );
    }
    match &report.expired {
        Ok(0) => {}
        Ok(n) => tracing::warn!(
            expired = n,
            "expired unsettled reservations at their estimate"
        ),
        Err(e) => tracing::error!(error = %e, "reservation expiry failed; retrying next interval"),
    }
    if let Some(e) = &report.journal_error {
        // Two cases share this report: compaction failed before the replace
        // (the previous journal is still live and complete), or the new
        // journal is live but its directory entry is not yet durable (acks are
        // refused until a directory fsync succeeds). The error text says which.
        tracing::error!(
            error = %e,
            "late-charge journal compaction or its directory sync failed (the error says which journal is live); pending charges stay queued and are retried, and while the directory is not durable new charges are reported QueuedNotDurable"
        );
    }
    if report.still_pending > 0 {
        tracing::warn!(
            pending = report.still_pending,
            "late charges still waiting for a ledger write"
        );
    }
    if report.settled + report.already_settled > 0 {
        tracing::info!(
            settled = report.settled,
            already_settled = report.already_settled,
            "late charges reconciled"
        );
    }
    state.record_maintenance(MaintenanceSummary::from_report(&report, now));
}

async fn maintenance_loop(state: Arc<EngineState>, every: Duration, cancel: CancellationToken) {
    let mut ticker = tokio::time::interval(every);
    ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    // The first tick completes immediately; startup already ran a pass.
    ticker.tick().await;
    loop {
        tokio::select! {
            () = cancel.cancelled() => return,
            _ = ticker.tick() => run_maintenance(&state).await,
        }
    }
}

async fn blocking<T: Send + 'static>(
    f: impl FnOnce() -> T + Send + 'static,
) -> Result<T, DaemonError> {
    tokio::task::spawn_blocking(f)
        .await
        .map_err(|join| DaemonError::Task(join.to_string()))
}
