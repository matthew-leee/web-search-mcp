//! The daemon's MCP server: shared engine state plus the tools it exposes.
//!
//! Every MCP session (one per connected Pi session) gets its own
//! [`EngineServer`] value, but they all share one [`EngineState`], so there is
//! exactly one ledger, one budget counter and one maintenance queue per daemon
//! (decision D3). Today the only tool is `engine_status`, the read-only
//! operational view (budgets, liabilities, maintenance); the search tools land
//! with the controller and packager (M1 step 5).

use std::sync::{Arc, Mutex, PoisonError};
use std::time::Instant;

use engine::paid::{Clock, EVAL_BUDGET, OPERATING_BUDGET};
use engine::store::ledger::{Ledger, LedgerError, Micros};
use engine::store::reconcile::{MaintenanceReport, Reconciler};
use rmcp::model::{
    CallToolRequestParams, CallToolResponse, CallToolResult, Implementation, ListToolsResult,
    PaginatedRequestParams, ServerCapabilities, ServerConfig, Tool, ToolAnnotations,
};
use rmcp::service::RequestContext;
use rmcp::{ErrorData, RoleServer, ServerHandler};
use serde::Serialize;
use serde_json::{Value, json};

use crate::config::Exposure;
use crate::status::failed;

/// Name of the read-only status tool.
pub const STATUS_TOOL: &str = "engine_status";

/// Outcome of the most recent maintenance pass, kept for `engine_status`.
#[derive(Debug, Clone, Serialize, PartialEq, Eq)]
pub struct MaintenanceSummary {
    /// When the pass ran (Unix seconds, UTC).
    pub ran_at_unix: i64,
    /// Late charges settled by this pass.
    pub settled: usize,
    /// Late charges that found their row already settled (first charge won).
    pub already_settled: usize,
    /// Late charges dropped as permanently unreconcilable (logged as errors).
    pub dropped: usize,
    /// Late charges still waiting for a retry.
    pub still_pending: usize,
    /// Reservations expired (charged at their estimate) by this pass.
    pub expired: Option<usize>,
    /// Why expiry failed, when it did.
    pub expiry_error: Option<String>,
}

impl MaintenanceSummary {
    /// Summarize a [`MaintenanceReport`].
    pub fn from_report(report: &MaintenanceReport, ran_at_unix: i64) -> Self {
        let (expired, expiry_error) = match &report.expired {
            Ok(n) => (Some(*n), None),
            Err(e) => (None, Some(e.clone())),
        };
        Self {
            ran_at_unix,
            settled: report.settled,
            already_settled: report.already_settled,
            dropped: report.dropped.len(),
            still_pending: report.still_pending,
            expired,
            expiry_error,
        }
    }
}

/// State owned by the daemon and shared by every MCP session.
///
/// The data-directory owner lock is attached to the ledger itself
/// ([`Ledger::with_lifetime_guard`]), not to this struct: every component that
/// can touch the books holds an `Arc<Ledger>` (directly, or through the
/// reconciler or a paid gate), so ownership lasts exactly as long as any of
/// them, even if an `Arc` escaped (decision D3).
pub struct EngineState {
    ledger: Arc<Ledger>,
    reconciler: Arc<Reconciler>,
    clock: Arc<dyn Clock>,
    exposure: Exposure,
    started_at: Instant,
    last_maintenance: Mutex<Option<MaintenanceSummary>>,
}

impl std::fmt::Debug for EngineState {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("EngineState")
            .field("exposure", &self.exposure)
            .field("started_at", &self.started_at)
            .finish_non_exhaustive()
    }
}

impl EngineState {
    /// Bundle the daemon-owned engine state.
    pub(crate) fn new(
        ledger: Arc<Ledger>,
        reconciler: Arc<Reconciler>,
        clock: Arc<dyn Clock>,
        exposure: Exposure,
    ) -> Self {
        Self {
            ledger,
            reconciler,
            clock,
            exposure,
            started_at: Instant::now(),
            last_maintenance: Mutex::new(None),
        }
    }

    /// References to the engine's accounting resources held *outside* this
    /// state graph: extra `Arc<EngineState>` holders (sessions, handlers,
    /// maintenance), extra reconciler holders, and ledger holders beyond the
    /// two internal ones (this state and the reconciler), such as paid gates
    /// and their blocking tasks. Shutdown waits for this to reach zero.
    pub(crate) fn foreign_references(self: &Arc<Self>) -> usize {
        (Arc::strong_count(self) - 1)
            + (Arc::strong_count(&self.reconciler) - 1)
            + Arc::strong_count(&self.ledger).saturating_sub(2)
    }

    /// The daemon's single ledger (the only owner of budget state, D3).
    pub fn ledger(&self) -> &Arc<Ledger> {
        &self.ledger
    }

    /// The daemon's late-charge / expiry reconciler. The controller hands
    /// deferred settlements and late provider charges to it.
    pub fn reconciler(&self) -> &Arc<Reconciler> {
        &self.reconciler
    }

    /// The clock the daemon accounts with.
    pub fn clock(&self) -> &Arc<dyn Clock> {
        &self.clock
    }

    /// Record the outcome of a maintenance pass.
    pub fn record_maintenance(&self, summary: MaintenanceSummary) {
        *self
            .last_maintenance
            .lock()
            .unwrap_or_else(PoisonError::into_inner) = Some(summary);
    }

    /// The most recent maintenance pass, if any ran yet.
    pub fn last_maintenance(&self) -> Option<MaintenanceSummary> {
        self.last_maintenance
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }

    /// Build the `engine_status` report. Blocking (reads SQLite): call it on
    /// `spawn_blocking`.
    pub fn status_report(&self) -> Result<Value, LedgerError> {
        let now = self.clock.now_unix();
        let period = period_of(now);
        let mut budgets = Vec::new();
        for name in [OPERATING_BUDGET, EVAL_BUDGET] {
            budgets.push(match self.ledger.budget_cap(name)? {
                None => json!({
                    "name": name,
                    "configured": false,
                    "note": "no cap configured: every paid reservation against this budget fails closed",
                }),
                Some(cap) => {
                    let committed: Micros = self.ledger.committed_micros(name, &period)?;
                    let unsettled = self.ledger.open_reservations(name)?.len();
                    json!({
                        "name": name,
                        "configured": true,
                        "monthly_cap_micros": cap,
                        "committed_micros": committed,
                        "remaining_micros": cap.saturating_sub(committed).max(0),
                        "unsettled_reservations": unsettled,
                    })
                }
            });
        }
        let pending = self.reconciler.pending();
        Ok(json!({
            "status": "ok",
            "engine": { "name": env!("CARGO_PKG_NAME"), "version": env!("CARGO_PKG_VERSION") },
            "uptime_secs": self.started_at.elapsed().as_secs(),
            "exposure": exposure_label(&self.exposure),
            "period": period,
            "budgets": budgets,
            "late_charges_pending": pending.len(),
            "last_maintenance": self.last_maintenance(),
        }))
    }
}

/// One MCP session's handler; cheap to clone, all state is shared.
#[derive(Debug, Clone)]
pub struct EngineServer {
    state: Arc<EngineState>,
}

impl EngineServer {
    /// Handler over the daemon's shared state.
    pub fn new(state: Arc<EngineState>) -> Self {
        Self { state }
    }
}

fn status_tool() -> Tool {
    let schema = json!({ "type": "object", "properties": {}, "additionalProperties": false });
    let Value::Object(schema) = schema else {
        unreachable!("literal object schema")
    };
    Tool::new(
        STATUS_TOOL,
        "Read-only health and cost status of the web-search engine daemon: monthly budget caps, committed spend, unsettled paid-call liabilities and the last maintenance pass. Spends nothing.",
        Arc::new(schema),
    )
    .with_annotations(ToolAnnotations::new().read_only(true))
}

impl ServerHandler for EngineServer {
    fn get_info(&self) -> ServerConfig {
        ServerConfig::new(ServerCapabilities::builder().enable_tools().build())
            .with_server_info(Implementation::new("wsm-engine", env!("CARGO_PKG_VERSION")))
            .with_instructions(
                "Web-search evidence engine daemon. Search tools are not available yet; engine_status reports budgets and liabilities.",
            )
    }

    async fn list_tools(
        &self,
        _request: Option<PaginatedRequestParams>,
        _context: RequestContext<RoleServer>,
    ) -> Result<ListToolsResult, ErrorData> {
        Ok(ListToolsResult::with_all_items(vec![status_tool()]))
    }

    async fn call_tool(
        &self,
        request: CallToolRequestParams,
        _context: RequestContext<RoleServer>,
    ) -> Result<CallToolResponse, ErrorData> {
        if request.name != STATUS_TOOL {
            return Err(ErrorData::invalid_params(
                format!("unknown tool {:?}", request.name),
                None,
            ));
        }
        let state = Arc::clone(&self.state);
        let report = tokio::task::spawn_blocking(move || state.status_report()).await;
        let result = match report {
            Ok(Ok(value)) => CallToolResult::structured(value),
            Ok(Err(err)) => {
                tracing::error!(error = %err, "engine_status could not read the ledger");
                failed("internal", &format!("ledger read failed: {err}"))
            }
            Err(join) => {
                tracing::error!(error = %join, "engine_status task failed");
                failed("internal", "status task failed")
            }
        };
        Ok(result.into())
    }
}

fn exposure_label(exposure: &Exposure) -> Value {
    match exposure {
        Exposure::Loopback => json!({ "mode": "loopback" }),
        Exposure::NativeTls => json!({ "mode": "native_tls" }),
        Exposure::TerminatingProxy(name) => json!({ "mode": "terminating_proxy", "proxy": name }),
        Exposure::PublishedLoopbackOnly => json!({ "mode": "published_loopback_only" }),
    }
}

/// UTC accounting period (`YYYY-MM`), matching the ledger's derivation.
fn period_of(now_unix: i64) -> String {
    match time::OffsetDateTime::from_unix_timestamp(now_unix) {
        Ok(dt) => format!("{:04}-{:02}", dt.year(), u8::from(dt.month())),
        // Out-of-range clocks cannot reserve either; report the epoch period
        // rather than panicking in a status call.
        Err(_) => "1970-01".to_owned(),
    }
}
