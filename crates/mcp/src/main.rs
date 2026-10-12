//! `wsm-mcp` command line: `daemon`, `stdio` or `healthcheck`.
//!
//! Logs always go to stderr: in `stdio` mode stdout is the MCP protocol
//! stream, and a stray log line there would corrupt it.

use std::process::ExitCode;
use std::sync::Arc;
use std::time::Duration;

use engine::paid::SystemClock;
use wsm_mcp::config::{DaemonConfig, ForwarderConfig, env, healthcheck_bind, healthcheck_url};
use wsm_mcp::{daemon, forwarder};

const USAGE: &str = "usage: wsm-mcp <daemon|stdio|healthcheck>

  daemon       run the engine daemon (streamable HTTP MCP at /mcp)
  stdio        MCP over stdin/stdout, forwarding to the daemon
  healthcheck  exit 0 when the local daemon answers /healthz

Configuration is read from WSM_* environment variables; see README.md.";

fn main() -> ExitCode {
    init_logging();
    let mode = std::env::args().nth(1);
    let runtime = match tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
    {
        Ok(rt) => rt,
        Err(e) => {
            eprintln!("wsm-mcp: cannot start the async runtime: {e}");
            return ExitCode::FAILURE;
        }
    };
    let result = match mode.as_deref() {
        Some("daemon") => runtime.block_on(run_daemon()),
        Some("stdio") => runtime.block_on(run_stdio()),
        Some("healthcheck") => runtime.block_on(run_healthcheck()),
        Some("-h" | "--help" | "help") => {
            println!("{USAGE}");
            Ok(())
        }
        _ => {
            eprintln!("{USAGE}");
            return ExitCode::from(2);
        }
    };
    match result {
        Ok(()) => ExitCode::SUCCESS,
        Err(message) => {
            // The log sink redacts; this direct stderr line must too.
            let message = match std::env::var(env::TOKEN) {
                Ok(token) if !token.is_empty() => {
                    wsm_mcp::config::Secret::new(token).redact(&message)
                }
                _ => message,
            };
            tracing::error!("{message}");
            eprintln!("wsm-mcp: {message}");
            ExitCode::FAILURE
        }
    }
}

fn init_logging() {
    // Redacts WSM_TOKEN from every log line, including dependencies' lines.
    wsm_mcp::logging::init();
}

async fn run_daemon() -> Result<(), String> {
    let config = DaemonConfig::from_env().map_err(|e| e.to_string())?;
    let mut handle = daemon::start(config, Arc::new(SystemClock))
        .await
        .map_err(|e| e.to_string())?;
    tokio::select! {
        () = shutdown_signal() => tracing::info!("shutdown requested"),
        () = handle.wait() => tracing::error!("HTTP server stopped unexpectedly; shutting down"),
    }
    // Always the orderly path: drain sessions, final maintenance pass,
    // release ownership. It also reports the server's own error, if any.
    handle.shutdown().await.map_err(|e| e.to_string())
}

async fn run_stdio() -> Result<(), String> {
    let config = ForwarderConfig::from_env().map_err(|e| e.to_string())?;
    let forwarder = forwarder::Forwarder::new(config).map_err(|e| e.to_string())?;
    forwarder::serve_stdio(forwarder).await
}

/// Liveness probe for container healthchecks (no curl in the runtime image).
/// Sends no secret; certificate checks are skipped because the probe talks to
/// this host's own daemon only, by IP, where a public certificate never
/// matches.
async fn run_healthcheck() -> Result<(), String> {
    daemon::install_crypto_provider();
    let bind = healthcheck_bind(std::env::var(env::BIND).ok())?;
    let tls = std::env::var(env::TLS_CERT).is_ok_and(|v| !v.trim().is_empty());
    let url = healthcheck_url(bind, tls);
    let client = reqwest::Client::builder()
        .no_proxy()
        .redirect(reqwest::redirect::Policy::none())
        .timeout(Duration::from_secs(3))
        .tls_danger_accept_invalid_certs(tls)
        .build()
        .map_err(|e| e.to_string())?;
    let response = client
        .get(&url)
        .send()
        .await
        .map_err(|e| format!("{url}: {e}"))?;
    if response.status().is_success() {
        Ok(())
    } else {
        Err(format!("{url}: HTTP {}", response.status()))
    }
}

async fn shutdown_signal() {
    #[cfg(unix)]
    {
        use tokio::signal::unix::{SignalKind, signal};
        match signal(SignalKind::terminate()) {
            Ok(mut term) => {
                tokio::select! {
                    _ = tokio::signal::ctrl_c() => {}
                    _ = term.recv() => {}
                }
            }
            Err(_) => {
                let _ = tokio::signal::ctrl_c().await;
            }
        }
    }
    #[cfg(not(unix))]
    {
        let _ = tokio::signal::ctrl_c().await;
    }
}
