//! D3 end to end: concurrent paid calls from separate HTTP MCP sessions go
//! through the daemon's single ledger and the real paid gate (mock provider),
//! and daemon ownership lasts exactly as long as anything can touch the
//! engine state.

mod common;

use std::sync::{Arc, Weak};
use std::time::Duration;

use common::*;
use engine::paid::testing::MockProvider;
use engine::paid::{Clock, OPERATING_BUDGET, PaidGate, PaidOutcome};
use engine::store::ledger::ReservationState;
use rmcp::model::{
    CallToolRequestParams, CallToolResponse, CallToolResult, ClientConfig, ListToolsResult,
    PaginatedRequestParams, ServerCapabilities, ServerConfig, Tool,
};
use rmcp::service::{RequestContext, RunningService};
use rmcp::transport::StreamableHttpClientTransport;
use rmcp::transport::streamable_http_client::StreamableHttpClientTransportConfig;
use rmcp::{ErrorData, RoleClient, RoleServer, ServerHandler, ServiceExt};
use serde_json::json;
use wsm_mcp::config::env;
use wsm_mcp::daemon::{self, DaemonError};
use wsm_mcp::engine_server::EngineState;

/// A test-only daemon handler: `paid_probe` runs one paid call through the
/// real gate over the daemon's shared ledger; `slow` holds the engine state
/// for a while (an in-flight handler during shutdown).
#[derive(Clone)]
struct Probe {
    state: Arc<EngineState>,
    mock: MockProvider,
}

impl ServerHandler for Probe {
    fn get_info(&self) -> ServerConfig {
        ServerConfig::new(ServerCapabilities::builder().enable_tools().build())
    }

    async fn list_tools(
        &self,
        _request: Option<PaginatedRequestParams>,
        _context: RequestContext<RoleServer>,
    ) -> Result<ListToolsResult, ErrorData> {
        let schema = Arc::new(serde_json::Map::new());
        Ok(ListToolsResult::with_all_items(vec![
            Tool::new("paid_probe", "test", Arc::clone(&schema)),
            Tool::new("slow", "test", schema),
        ]))
    }

    async fn call_tool(
        &self,
        request: CallToolRequestParams,
        _context: RequestContext<RoleServer>,
    ) -> Result<CallToolResponse, ErrorData> {
        if request.name == "slow" {
            let _held = Arc::clone(&self.state);
            tokio::time::sleep(Duration::from_millis(300)).await;
            return Ok(CallToolResult::structured(json!({"outcome": "slept"})).into());
        }
        let clock: Arc<dyn Clock> = Arc::new(FixedClock(NOW));
        let gate = PaidGate::new(Arc::clone(self.state.ledger()), OPERATING_BUDGET, clock).unwrap();
        let outcome = match gate.call(&self.mock, (), Duration::from_secs(5)).await {
            PaidOutcome::Ok { record, .. } => {
                json!({"outcome": "ok", "reservation_id": record.reservation_id})
            }
            PaidOutcome::SkippedBudget { .. } => json!({"outcome": "skipped_budget"}),
            other => json!({"outcome": format!("{other:?}")}),
        };
        Ok(CallToolResult::structured(outcome).into())
    }
}

type Client = RunningService<RoleClient, ClientConfig>;

async fn client(url: &str) -> Client {
    let transport = StreamableHttpClientTransport::from_config(
        StreamableHttpClientTransportConfig::with_uri(url.to_owned()).auth_header(TOKEN),
    );
    ClientConfig::default().serve(transport).await.unwrap()
}

async fn start_probe(
    dir: &std::path::Path,
    extra: &[(&str, &str)],
    mock: MockProvider,
) -> daemon::DaemonHandle {
    daemon::start_with(
        daemon_config(dir, extra),
        Arc::new(FixedClock(NOW)),
        move |state| Probe {
            state,
            mock: mock.clone(),
        },
    )
    .await
    .unwrap()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_paid_calls_from_separate_sessions_share_one_cap() {
    let dir = tempfile::tempdir().unwrap();
    // Cap 10, each attempt reserves 1 and is billed 1; the delay keeps the
    // calls overlapping so reservations really race.
    let mock = MockProvider::new(1, 1, Duration::from_millis(50));
    let daemon = start_probe(
        dir.path(),
        &[(env::BUDGET_OPERATING_MICROS, "10")],
        mock.clone(),
    )
    .await;
    let url = mcp_url(&daemon);
    let sessions = [client(&url).await, client(&url).await];

    let mut calls = tokio::task::JoinSet::new();
    for session in &sessions {
        for _ in 0..10 {
            let peer = session.peer().clone();
            calls.spawn(async move {
                let result = peer
                    .call_tool(CallToolRequestParams::new("paid_probe"))
                    .await
                    .unwrap();
                result.structured_content.unwrap()
            });
        }
    }
    let (mut ok, mut skipped, mut ids) = (0, 0, std::collections::HashSet::new());
    while let Some(outcome) = calls.join_next().await {
        let outcome = outcome.unwrap();
        match outcome["outcome"].as_str().unwrap() {
            "ok" => {
                ok += 1;
                ids.insert(outcome["reservation_id"].as_str().unwrap().to_owned());
            }
            "skipped_budget" => skipped += 1,
            other => panic!("unexpected outcome {other}"),
        }
    }
    assert_eq!(
        (ok, skipped),
        (10, 10),
        "exactly the cap wins across both sessions"
    );
    assert_eq!(mock.requests(), 10, "losers never reach the provider");
    assert_eq!(ids.len(), 10, "one reservation per dispatch");

    let rows = daemon
        .state()
        .ledger()
        .reservations(OPERATING_BUDGET)
        .unwrap();
    assert_eq!(rows.len(), 10, "one ledger row per provider request");
    assert!(
        rows.iter()
            .all(|r| r.state == ReservationState::Settled && r.actual_micros == Some(1))
    );
    assert!(rows.iter().all(|r| ids.contains(&r.id)));

    for session in sessions {
        session.cancel().await.unwrap();
    }
    daemon.shutdown().await.unwrap();
}

#[tokio::test]
async fn a_dropped_handle_keeps_ownership_while_anything_holds_the_state() {
    let dir = tempfile::tempdir().unwrap();
    let daemon = start(daemon_config(dir.path(), &[])).await;
    let lingering = Arc::clone(daemon.state());
    drop(daemon); // no orderly shutdown

    let second = daemon::start(daemon_config(dir.path(), &[]), Arc::new(FixedClock(NOW))).await;
    assert!(
        matches!(second, Err(DaemonError::AlreadyRunning(_))),
        "a second owner must not start while the old state is alive"
    );

    // Once the last reference is gone the lock is released.
    drop(lingering);
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    let third = loop {
        match daemon::start(daemon_config(dir.path(), &[]), Arc::new(FixedClock(NOW))).await {
            Ok(handle) => break handle,
            Err(DaemonError::AlreadyRunning(_)) if tokio::time::Instant::now() < deadline => {
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
            Err(e) => panic!("restart failed: {e}"),
        }
    };
    third.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn shutdown_waits_for_in_flight_handlers_and_releases_every_reference() {
    let dir = tempfile::tempdir().unwrap();
    let daemon = start_probe(dir.path(), &[], MockProvider::new(1, 1, Duration::ZERO)).await;
    let session = client(&mcp_url(&daemon)).await;
    let peer = session.peer().clone();
    let in_flight =
        tokio::spawn(async move { peer.call_tool(CallToolRequestParams::new("slow")).await });
    tokio::time::sleep(Duration::from_millis(50)).await;

    let weak: Weak<EngineState> = Arc::downgrade(daemon.state());
    let started = std::time::Instant::now();
    daemon.shutdown().await.unwrap();
    assert!(
        started.elapsed() < Duration::from_secs(15),
        "shutdown is bounded: {:?}",
        started.elapsed()
    );
    assert!(
        weak.upgrade().is_none(),
        "no handler may still hold the engine state"
    );
    // The client's request has no timeout and the server is gone: abort it.
    in_flight.abort();

    // Ownership was released by the orderly shutdown: restart at once.
    let again = start(daemon_config(dir.path(), &[])).await;
    again.shutdown().await.unwrap();
    session.cancel().await.ok();
}

#[tokio::test]
async fn an_unset_cap_keeps_the_stored_cap_and_zero_switches_it_off() {
    let dir = tempfile::tempdir().unwrap();
    let cap = |d: &daemon::DaemonHandle| d.state().ledger().budget_cap(OPERATING_BUDGET).unwrap();

    let d = start(daemon_config(
        dir.path(),
        &[(env::BUDGET_OPERATING_MICROS, "100")],
    ))
    .await;
    assert_eq!(cap(&d), Some(100));
    d.shutdown().await.unwrap();

    let d = start(daemon_config(dir.path(), &[])).await;
    assert_eq!(cap(&d), Some(100), "unset keeps the stored cap");
    d.shutdown().await.unwrap();

    let d = start(daemon_config(
        dir.path(),
        &[(env::BUDGET_OPERATING_MICROS, "0")],
    ))
    .await;
    assert_eq!(cap(&d), Some(0), "0 is the explicit kill switch");
    assert!(
        d.state()
            .ledger()
            .reserve(OPERATING_BUDGET, "mock", 1, NOW)
            .is_err()
    );
    d.shutdown().await.unwrap();
}

#[tokio::test]
async fn an_escaped_ledger_handle_keeps_ownership_until_it_is_dropped() {
    let dir = tempfile::tempdir().unwrap();
    let daemon = start(daemon_config(dir.path(), &[])).await;
    // E.g. a paid gate or a detached blocking task still holding the ledger.
    let escaped = Arc::clone(daemon.state().ledger());
    drop(daemon);

    let second = daemon::start(daemon_config(dir.path(), &[]), Arc::new(FixedClock(NOW))).await;
    assert!(
        matches!(second, Err(DaemonError::AlreadyRunning(_))),
        "the ledger is still in use, so nobody else may own it"
    );
    drop(escaped);
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    let third = loop {
        match daemon::start(daemon_config(dir.path(), &[]), Arc::new(FixedClock(NOW))).await {
            Ok(handle) => break handle,
            Err(DaemonError::AlreadyRunning(_)) if tokio::time::Instant::now() < deadline => {
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
            Err(e) => panic!("restart failed: {e}"),
        }
    };
    third.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn shutdown_waits_for_detached_ledger_work_before_the_final_pass() {
    let dir = tempfile::tempdir().unwrap();
    let daemon = start(daemon_config(dir.path(), &[])).await;
    let ledger = Arc::clone(daemon.state().ledger());
    let weak = Arc::downgrade(daemon.state().ledger());
    let work = tokio::task::spawn_blocking(move || {
        std::thread::sleep(Duration::from_millis(300));
        drop(ledger);
    });
    let started = std::time::Instant::now();
    daemon.shutdown().await.unwrap();
    assert!(
        started.elapsed() >= Duration::from_millis(250),
        "shutdown returned before the detached work finished: {:?}",
        started.elapsed()
    );
    work.await.unwrap();
    assert!(
        weak.upgrade().is_none(),
        "the ledger (and the owner lock) is released"
    );
    let again = start(daemon_config(dir.path(), &[])).await;
    again.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_dropped_handle_with_an_open_session_releases_ownership_promptly() {
    let dir = tempfile::tempdir().unwrap();
    let daemon = start_probe(dir.path(), &[], MockProvider::new(1, 1, Duration::ZERO)).await;
    let session = client(&mcp_url(&daemon)).await; // an established, idle session
    drop(daemon);

    // rmcp's idle expiry is minutes; the dropped handle closes sessions
    // itself, so ownership is released within seconds.
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    let again = loop {
        match daemon::start(daemon_config(dir.path(), &[]), Arc::new(FixedClock(NOW))).await {
            Ok(handle) => break handle,
            Err(DaemonError::AlreadyRunning(_)) if tokio::time::Instant::now() < deadline => {
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
            Err(e) => panic!("ownership not released: {e}"),
        }
    };
    again.shutdown().await.unwrap();
    session.cancel().await.ok();
}
