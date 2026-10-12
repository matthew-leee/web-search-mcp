//! D3 single-owner topology: one daemon per data directory, one shared ledger
//! for every MCP session, restart reconciliation and the maintenance jobs.

mod common;

use std::sync::Arc;
use std::time::Duration;

use common::*;
use engine::paid::OPERATING_BUDGET;
use engine::store::ledger::{Ledger, ReservationState};
use rmcp::model::{CallToolRequestParams, ClientConfig};
use rmcp::service::RunningService;
use rmcp::transport::StreamableHttpClientTransport;
use rmcp::transport::streamable_http_client::StreamableHttpClientTransportConfig;
use rmcp::{RoleClient, ServiceExt};
use serde_json::Value;
use wsm_mcp::config::env;
use wsm_mcp::daemon::{self, DaemonError, LEDGER_FILE};

type Client = RunningService<RoleClient, ClientConfig>;

async fn client(url: &str) -> Client {
    let transport = StreamableHttpClientTransport::from_config(
        StreamableHttpClientTransportConfig::with_uri(url.to_owned()).auth_header(TOKEN),
    );
    ClientConfig::default()
        .serve(transport)
        .await
        .expect("client connects")
}

async fn status(client: &Client) -> Value {
    let result = client
        .call_tool(CallToolRequestParams::new("engine_status"))
        .await
        .expect("engine_status answers");
    assert_ne!(result.is_error, Some(true), "{result:?}");
    result.structured_content.expect("structured status")
}

#[tokio::test]
async fn a_second_daemon_on_the_same_data_dir_refuses_to_start() {
    let dir = tempfile::tempdir().unwrap();
    let first = start(daemon_config(dir.path(), &[])).await;
    let second = daemon::start(daemon_config(dir.path(), &[]), Arc::new(FixedClock(NOW))).await;
    assert!(
        matches!(second, Err(DaemonError::AlreadyRunning(_))),
        "{second:?}"
    );
    first.shutdown().await.unwrap();
    // After a clean shutdown the lock is released and a new owner may start.
    let third = start(daemon_config(dir.path(), &[])).await;
    third.shutdown().await.unwrap();
}

#[tokio::test]
async fn engine_status_over_streamable_http_reports_budgets_without_secrets() {
    let dir = tempfile::tempdir().unwrap();
    let daemon = start(daemon_config(
        dir.path(),
        &[(env::BUDGET_OPERATING_MICROS, "5000000")],
    ))
    .await;
    let c = client(&mcp_url(&daemon)).await;

    let tools = c.list_tools(None).await.unwrap();
    let names: Vec<_> = tools.tools.iter().map(|t| t.name.to_string()).collect();
    assert_eq!(names, vec!["engine_status"]);
    assert_eq!(
        tools.tools[0]
            .annotations
            .as_ref()
            .and_then(|a| a.read_only_hint),
        Some(true)
    );

    let s = status(&c).await;
    assert_eq!(s["status"], "ok");
    assert_eq!(s["period"], "2026-11");
    assert_eq!(s["exposure"]["mode"], "loopback");
    let budgets = s["budgets"].as_array().unwrap();
    assert_eq!(budgets[0]["name"], "operating");
    assert_eq!(budgets[0]["monthly_cap_micros"], 5_000_000);
    assert_eq!(budgets[0]["committed_micros"], 0);
    assert_eq!(budgets[1]["name"], "eval");
    assert_eq!(budgets[1]["configured"], false);
    assert!(s["last_maintenance"].is_object(), "startup pass recorded");
    assert!(!s.to_string().contains(TOKEN));

    // An unknown tool is a protocol error, not a silent success.
    let err = c.call_tool(CallToolRequestParams::new("nope")).await;
    assert!(err.is_err());
    c.cancel().await.unwrap();
    daemon.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_reservations_from_many_clients_share_one_cap_in_the_daemon() {
    let dir = tempfile::tempdir().unwrap();
    let daemon = start(daemon_config(
        dir.path(),
        &[(env::BUDGET_OPERATING_MICROS, "10")],
    ))
    .await;

    // 20 concurrent attempts of 1 micro-USD against a cap of 10, all through
    // the daemon's single ledger handle: exactly 10 may win.
    let mut tasks = Vec::new();
    for _ in 0..20 {
        let ledger = Arc::clone(daemon.state().ledger());
        tasks.push(tokio::task::spawn_blocking(move || {
            ledger.reserve(OPERATING_BUDGET, "mock", 1, NOW).is_ok()
        }));
    }
    let mut won = 0;
    for task in tasks {
        if task.await.unwrap() {
            won += 1;
        }
    }
    assert_eq!(won, 10);

    // Two separate MCP sessions see the same counter: one owner, one cap.
    let a = client(&mcp_url(&daemon)).await;
    let b = client(&mcp_url(&daemon)).await;
    for session in [&a, &b] {
        let s = status(session).await;
        assert_eq!(s["budgets"][0]["committed_micros"], 10);
        assert_eq!(s["budgets"][0]["remaining_micros"], 0);
        assert_eq!(s["budgets"][0]["unsettled_reservations"], 10);
    }
    a.cancel().await.unwrap();
    b.cancel().await.unwrap();
    daemon.shutdown().await.unwrap();
}

#[tokio::test]
async fn startup_expires_stale_liabilities_and_late_charges_settle() {
    let dir = tempfile::tempdir().unwrap();
    // A liability left open by a previous run, 2 hours old.
    let stale_id = {
        let ledger = Ledger::open(dir.path().join(LEDGER_FILE)).unwrap();
        ledger.set_budget(OPERATING_BUDGET, 1_000).unwrap();
        let ticket = ledger
            .reserve(OPERATING_BUDGET, "mock", 300, NOW - 7_200)
            .unwrap();
        ticket.id().to_owned()
    };
    let daemon = start(daemon_config(
        dir.path(),
        &[(env::RESERVATION_EXPIRY_SECS, "3600")],
    ))
    .await;

    let ledger = Arc::clone(daemon.state().ledger());
    let rows = ledger.reservations(OPERATING_BUDGET).unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(
        rows[0].state,
        ReservationState::Expired,
        "startup pass expired it"
    );
    assert_eq!(
        ledger
            .committed_micros(OPERATING_BUDGET, "2026-11")
            .unwrap(),
        300
    );
    assert_eq!(daemon.state().last_maintenance().unwrap().expired, Some(1));

    // The provider later reports the real charge: queued, then settled by the
    // next maintenance pass (the expired estimate is replaced by the actual).
    daemon
        .state()
        .reconciler()
        .submit(&stale_id, 120, NOW)
        .unwrap();
    daemon::run_maintenance(daemon.state()).await;
    let rows = ledger.reservations(OPERATING_BUDGET).unwrap();
    assert_eq!(rows[0].state, ReservationState::Settled);
    assert_eq!(rows[0].actual_micros, Some(120));
    assert_eq!(
        ledger
            .committed_micros(OPERATING_BUDGET, "2026-11")
            .unwrap(),
        120
    );
    assert!(daemon.state().reconciler().pending().is_empty());
    daemon.shutdown().await.unwrap();
}

#[tokio::test]
async fn the_maintenance_job_runs_on_its_interval() {
    let dir = tempfile::tempdir().unwrap();
    let daemon = start(daemon_config(
        dir.path(),
        &[(env::MAINTENANCE_INTERVAL_SECS, "1")],
    ))
    .await;
    // Queue a charge for an unknown reservation: the periodic pass must pick
    // it up and drop it as unreconcilable (and log it), with no manual call.
    daemon
        .state()
        .reconciler()
        .submit("no-such-reservation", 5, NOW)
        .unwrap();
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    // Wait for the recorded summary of the pass that dropped it (the queue
    // empties slightly before the summary is recorded).
    while daemon.state().last_maintenance().unwrap().dropped != 1 {
        assert!(
            tokio::time::Instant::now() < deadline,
            "maintenance job never ran"
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    assert!(daemon.state().reconciler().pending().is_empty());
    daemon.shutdown().await.unwrap();
}

#[tokio::test]
async fn late_charges_journaled_before_a_crash_settle_at_the_next_start() {
    let dir = tempfile::tempdir().unwrap();
    // State left by a crashed daemon: an open reservation in the ledger and
    // its provider-reported charge in the late-charge journal.
    let id = {
        let ledger = Ledger::open(dir.path().join(LEDGER_FILE)).unwrap();
        ledger.set_budget(OPERATING_BUDGET, 1_000).unwrap();
        ledger
            .reserve(OPERATING_BUDGET, "mock", 400, NOW)
            .unwrap()
            .id()
            .to_owned()
    };
    std::fs::write(
        dir.path().join(daemon::JOURNAL_FILE),
        format!("v1\t{id}\t650\t{NOW}\n"),
    )
    .unwrap();

    let daemon = start(daemon_config(dir.path(), &[])).await;
    let rows = daemon
        .state()
        .ledger()
        .reservations(OPERATING_BUDGET)
        .unwrap();
    assert_eq!(
        rows[0].state,
        ReservationState::Settled,
        "startup pass settled it"
    );
    assert_eq!(
        rows[0].actual_micros,
        Some(650),
        "above-bound actual recorded as-is"
    );
    assert!(daemon.state().reconciler().pending().is_empty());
    daemon.shutdown().await.unwrap();
    let journal = std::fs::read_to_string(dir.path().join(daemon::JOURNAL_FILE)).unwrap();
    assert!(
        journal.is_empty(),
        "journal compacted after settlement: {journal:?}"
    );
}
