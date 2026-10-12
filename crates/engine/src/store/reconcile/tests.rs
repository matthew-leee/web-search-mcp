//! Offline unit tests for reservation expiry and late-charge reconciliation.
//!
//! Every test is offline: no network, no live or paper API. Real-ledger tests
//! use `tempfile` databases like `crates/engine/tests/ledger.rs`; failure paths
//! use an in-crate scripted fake (the only place a [`LedgerMaintenance`] can be
//! implemented outside the real [`Ledger`], since the trait is sealed).
//! Timestamps are fixed in UTC so period assertions are deterministic.

use std::collections::VecDeque;
use std::fs::File;
use std::io::Write;
use std::path::Path;
use std::sync::mpsc;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use time::{Date, Month, PrimitiveDateTime, Time};

use super::journal::{FsIo, JournalFile, JournalFs, JournalSink};
use super::sealed::Sealed;
use super::{
    LateCharge, LedgerMaintenance, MaintenanceConfig, ReconcileError, Reconciler, ReplayReport,
    SubmitOutcome,
};
use crate::paid::{Charge, PaidCallRecord, Settlement};
use crate::store::ledger::{Ledger, LedgerError, Micros, ReservationState, SettleReceipt};

/// 2026-11-05T12:00:00Z, fixed so every period assertion lands in `2026-11`
/// and a local-time period derivation cannot pass by accident.
fn now() -> i64 {
    PrimitiveDateTime::new(
        Date::from_calendar_date(2026, Month::November, 5).unwrap(),
        Time::from_hms(12, 0, 0).unwrap(),
    )
    .assume_utc()
    .unix_timestamp()
}

/// Fresh on-disk ledger with one budget configured.
fn setup(budget: &str, cap: Micros) -> (tempfile::TempDir, Arc<Ledger>) {
    let dir = tempfile::tempdir().unwrap();
    let ledger = Arc::new(Ledger::open(dir.path().join("ledger.db")).unwrap());
    ledger.set_budget(budget, cap).unwrap();
    (dir, ledger)
}

/// One-hour expiry and room for a handful of charges: the default knobs most
/// tests run with.
fn config() -> MaintenanceConfig {
    MaintenanceConfig {
        reservation_expiry_secs: 3600,
        late_charge_capacity: 8,
    }
}

/// What the scripted fake hands out from `settle_by_id` before it starts
/// succeeding.
#[derive(Debug, Clone, Copy)]
enum ScriptedFailure {
    /// Transient storage outage (`LedgerError::Storage`).
    Storage,
    /// Transient corruption (`LedgerError::Corrupt`).
    Corrupt,
    /// Permanent bad amount (`LedgerError::InvalidAmount`).
    InvalidAmount,
    /// Permanent bad argument (`LedgerError::InvalidArgument`).
    InvalidArgument,
}

impl ScriptedFailure {
    /// The ledger error this script entry produces.
    fn into_error(self) -> LedgerError {
        match self {
            ScriptedFailure::Storage => LedgerError::Storage(rusqlite::Error::InvalidQuery),
            ScriptedFailure::Corrupt => {
                LedgerError::Corrupt("scripted transient corruption".to_owned())
            }
            ScriptedFailure::InvalidAmount => {
                LedgerError::InvalidAmount("scripted permanent bad amount".to_owned())
            }
            ScriptedFailure::InvalidArgument => {
                LedgerError::InvalidArgument("scripted permanent bad argument".to_owned())
            }
        }
    }
}

/// Scripted [`LedgerMaintenance`] fake: hands out the scripted settle errors
/// front-first, then succeeds with the requested amount; can also fail expiry.
/// Records every `settle_by_id` id in call order so tests can observe FIFO
/// ordering across retries.
#[derive(Debug, Default)]
struct FakeLedger {
    /// Errors handed out from `settle_by_id`, consumed front-first.
    settle_script: Mutex<VecDeque<ScriptedFailure>>,
    /// Every `settle_by_id` reservation id, in call order.
    settle_calls: Mutex<Vec<String>>,
    /// When `Some`, `expire_open_older_than` fails with this message.
    expire_error: Mutex<Option<String>>,
    /// Count `expire_open_older_than` reports when it does not fail.
    expire_ok_count: usize,
}

impl FakeLedger {
    /// A fake with a scripted settle-failure sequence and (optionally) a
    /// broken expiry.
    fn new(settle_script: Vec<ScriptedFailure>, expire_error: Option<&str>) -> Arc<Self> {
        Arc::new(Self {
            settle_script: Mutex::new(settle_script.into()),
            expire_error: Mutex::new(expire_error.map(str::to_owned)),
            ..FakeLedger::default()
        })
    }

    /// Reservation ids seen by `settle_by_id`, in call order.
    fn settle_calls(&self) -> Vec<String> {
        self.settle_calls
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }
}

impl Sealed for FakeLedger {}

impl LedgerMaintenance for FakeLedger {
    fn settle_by_id(
        &self,
        id: &str,
        actual_micros: Micros,
        _now_unix: i64,
    ) -> Result<SettleReceipt, LedgerError> {
        self.settle_calls
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push(id.to_owned());
        let scripted = self
            .settle_script
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .pop_front();
        match scripted {
            Some(failure) => Err(failure.into_error()),
            None => Ok(SettleReceipt {
                recorded_micros: actual_micros,
                already_settled: false,
            }),
        }
    }

    fn expire_open_older_than(
        &self,
        _max_age_secs: i64,
        _now_unix: i64,
    ) -> Result<usize, LedgerError> {
        match &*self
            .expire_error
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
        {
            Some(message) => Err(LedgerError::NotDurable(message.clone())),
            None => Ok(self.expire_ok_count),
        }
    }
}

/// A [`PaidCallRecord`] with the given settlement state, built directly (its
/// fields are public).
fn record(settlement: Settlement) -> PaidCallRecord {
    PaidCallRecord {
        provider: "exa",
        budget: "main".to_owned(),
        reservation_id: "res-deferred".to_owned(),
        max_cost_micros: 400,
        charge: Charge::Estimated(400),
        settlement,
        over_bound_micros: None,
    }
}

// a) submit + run_once settles an open reservation at the actual amount and
// empties the queue.
#[test]
fn submit_then_run_once_settles_open_reservation_at_actual_amount() {
    let (_dir, ledger) = setup("main", 1_000);
    let reconciler = Reconciler::new(ledger.clone(), config()).unwrap();
    let ticket = ledger.reserve("main", "exa", 400, now()).unwrap();

    assert_eq!(
        reconciler.submit(ticket.id(), 350, now()).unwrap(),
        SubmitOutcome::Queued
    );
    let pending = reconciler.pending();
    assert_eq!(pending.len(), 1);
    assert_eq!(pending[0].reservation_id, ticket.id());
    assert_eq!(pending[0].actual_micros, 350);
    assert_eq!(pending[0].queued_at_unix, now());
    assert_eq!(
        (pending[0].attempts, pending[0].last_error.as_deref()),
        (0, None)
    );

    let report = reconciler.run_once(now());
    assert_eq!(report.settled, 1);
    assert_eq!(report.already_settled, 0);
    assert!(report.dropped.is_empty());
    assert_eq!(report.expired, Ok(0));
    assert_eq!(report.still_pending, 0);
    assert!(reconciler.pending().is_empty());

    let rows = ledger.reservations("main").unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].state, ReservationState::Settled);
    assert_eq!(rows[0].actual_micros, Some(350));
    assert_eq!(ledger.committed_micros("main", "2026-11").unwrap(), 350);
}

// b) A late charge settles an already-expired row: the state becomes Settled
// and the actual charge replaces the estimate on the books.
#[test]
fn late_charge_settles_already_expired_row() {
    let (_dir, ledger) = setup("main", 1_000);
    let ticket = ledger.reserve("main", "exa", 400, now()).unwrap();

    // Age the row out first (the expiry job's job), while it counts at estimate.
    assert_eq!(
        ledger.expire_open_older_than(3600, now() + 3601).unwrap(),
        1
    );
    assert_eq!(
        ledger.reservations("main").unwrap()[0].state,
        ReservationState::Expired
    );
    assert_eq!(ledger.committed_micros("main", "2026-11").unwrap(), 400);

    let reconciler = Reconciler::new(ledger.clone(), config()).unwrap();
    reconciler.submit(ticket.id(), 350, now() + 3602).unwrap();
    let report = reconciler.run_once(now() + 3602);
    assert_eq!(report.settled, 1);
    assert_eq!(report.dropped, Vec::new());
    assert_eq!(report.still_pending, 0);

    let rows = ledger.reservations("main").unwrap();
    assert_eq!(rows[0].state, ReservationState::Settled);
    assert_eq!(rows[0].actual_micros, Some(350));
    assert_eq!(ledger.committed_micros("main", "2026-11").unwrap(), 350);
}

// c) Duplicate submits keep the first amount (mirroring first-settlement-wins),
// and replaying an already settled id counts as already_settled without
// overwriting the recorded charge.
#[test]
fn duplicate_submit_keeps_first_amount() {
    let (_dir, ledger) = setup("main", 1_000);
    let reconciler = Reconciler::new(ledger, config()).unwrap();

    assert_eq!(
        reconciler.submit("res-1", 100, now()).unwrap(),
        SubmitOutcome::Queued
    );
    assert_eq!(
        reconciler.submit("res-1", 200, now()).unwrap(),
        SubmitOutcome::AlreadyQueued { queued_micros: 100 }
    );
    let pending = reconciler.pending();
    assert_eq!(pending.len(), 1);
    assert_eq!(pending[0].actual_micros, 100);
}

#[test]
fn replay_of_already_settled_id_counts_already_settled() {
    let (_dir, ledger) = setup("main", 1_000);
    let reconciler = Reconciler::new(ledger.clone(), config()).unwrap();
    let ticket = ledger.reserve("main", "exa", 400, now()).unwrap();
    ledger.settle_by_id(ticket.id(), 350, now()).unwrap();

    // A late charge replaying the settled id must not overwrite the books.
    reconciler.submit(ticket.id(), 500, now()).unwrap();
    let report = reconciler.run_once(now());
    assert_eq!(report.settled, 0);
    assert_eq!(report.already_settled, 1);
    assert!(report.dropped.is_empty());
    assert_eq!(report.still_pending, 0);
    assert!(reconciler.pending().is_empty());

    let rows = ledger.reservations("main").unwrap();
    assert_eq!(rows[0].actual_micros, Some(350));
    assert_eq!(ledger.committed_micros("main", "2026-11").unwrap(), 350);
}

// d) An unknown reservation id is dropped loudly and never retried.
#[test]
fn unknown_reservation_is_dropped_not_retried() {
    let (_dir, ledger) = setup("main", 1_000);
    let reconciler = Reconciler::new(ledger, config()).unwrap();

    reconciler
        .submit("no-such-reservation", 350, now())
        .unwrap();
    let report = reconciler.run_once(now());
    assert_eq!(report.settled, 0);
    assert_eq!(report.already_settled, 0);
    assert_eq!(report.dropped.len(), 1);
    assert_eq!(report.dropped[0].reservation_id, "no-such-reservation");
    assert_eq!(report.dropped[0].actual_micros, 350);
    assert!(
        report.dropped[0].error.contains("unknown reservation"),
        "drop must carry the ledger error, got {:?}",
        report.dropped[0].error
    );
    assert_eq!(report.still_pending, 0);

    // Second pass: nothing is left to retry and the drop is not re-reported.
    let second = reconciler.run_once(now());
    assert_eq!(second.settled, 0);
    assert!(second.dropped.is_empty());
    assert_eq!(second.still_pending, 0);
}

// e) Transient failures keep charges pending with attempts/last_error, retry in
// FIFO order, keep charges submitted between runs behind the kept ones, and a
// later pass settles everything.
#[test]
fn transient_failures_stay_pending_then_settle_in_fifo_order() {
    let fake = FakeLedger::new(
        vec![ScriptedFailure::Corrupt, ScriptedFailure::Storage],
        None,
    );
    let reconciler = Reconciler::new(fake.clone(), config()).unwrap();

    reconciler.submit("res-a", 100, now()).unwrap();
    reconciler.submit("res-b", 200, now()).unwrap();

    // First pass: both fail transiently and stay queued, in order.
    let report = reconciler.run_once(now());
    assert_eq!(report.settled, 0);
    assert_eq!(report.already_settled, 0);
    assert!(report.dropped.is_empty());
    assert_eq!(report.still_pending, 2);
    let pending = reconciler.pending();
    assert_eq!(
        pending
            .iter()
            .map(|c| c.reservation_id.as_str())
            .collect::<Vec<_>>(),
        ["res-a", "res-b"]
    );
    for charge in &pending {
        assert_eq!(charge.attempts, 1);
    }
    assert!(
        pending[0]
            .last_error
            .as_deref()
            .unwrap()
            .contains("corrupt"),
        "got {:?}",
        pending[0].last_error
    );
    assert!(
        pending[1]
            .last_error
            .as_deref()
            .unwrap()
            .contains("storage failure"),
        "got {:?}",
        pending[1].last_error
    );

    // A charge submitted between runs goes behind the kept retries.
    reconciler.submit("res-c", 300, now()).unwrap();

    // Second pass: the script is spent, so everything settles. FIFO order is
    // preserved across retries and res-c is served last.
    let report = reconciler.run_once(now());
    assert_eq!(report.settled, 3);
    assert_eq!(report.already_settled, 0);
    assert!(report.dropped.is_empty());
    assert_eq!(report.still_pending, 0);
    assert_eq!(
        fake.settle_calls(),
        ["res-a", "res-b", "res-a", "res-b", "res-c"]
    );
}

// e) Permanent settle errors (beyond UnknownReservation) are dropped, not
// retried: retrying can never succeed.
#[test]
fn permanent_settle_errors_are_dropped_not_retried() {
    for failure in [
        ScriptedFailure::InvalidAmount,
        ScriptedFailure::InvalidArgument,
    ] {
        let fake = FakeLedger::new(vec![failure], None);
        let reconciler = Reconciler::new(fake.clone(), config()).unwrap();

        reconciler.submit("res-x", 100, now()).unwrap();
        let report = reconciler.run_once(now());
        assert_eq!(report.dropped.len(), 1);
        assert_eq!(report.still_pending, 0);

        let second = reconciler.run_once(now());
        assert_eq!(second.still_pending, 0);
        assert!(second.dropped.is_empty());
        // Exactly one settle attempt was ever made for the charge.
        assert_eq!(fake.settle_calls(), ["res-x"]);
    }
}

// f) Validation: a full queue rejects without queueing, bad amounts and ids are
// rejected, and unusable configs are refused up front.
#[test]
fn queue_full_rejects_without_queueing() {
    let (_dir, ledger) = setup("main", 1_000);
    let reconciler = Reconciler::new(
        ledger,
        MaintenanceConfig {
            reservation_expiry_secs: 3600,
            late_charge_capacity: 2,
        },
    )
    .unwrap();

    assert_eq!(
        reconciler.submit("res-a", 100, now()).unwrap(),
        SubmitOutcome::Queued
    );
    assert_eq!(
        reconciler.submit("res-b", 200, now()).unwrap(),
        SubmitOutcome::Queued
    );
    match reconciler.submit("res-c", 300, now()) {
        Err(ReconcileError::QueueFull {
            capacity,
            reservation_id,
        }) => {
            assert_eq!(capacity, 2);
            assert_eq!(reservation_id, "res-c");
        }
        other => panic!("expected QueueFull, got {other:?}"),
    }
    // Nothing from the rejected call was queued.
    let pending = reconciler.pending();
    assert_eq!(
        pending
            .iter()
            .map(|c| c.reservation_id.as_str())
            .collect::<Vec<_>>(),
        ["res-a", "res-b"]
    );
}

#[test]
fn submit_rejects_negative_amount_and_empty_id() {
    let (_dir, ledger) = setup("main", 1_000);
    let reconciler = Reconciler::new(ledger, config()).unwrap();

    assert!(matches!(
        reconciler.submit("res-a", -1, now()),
        Err(ReconcileError::InvalidAmount(_))
    ));
    assert!(matches!(
        reconciler.submit("", 100, now()),
        Err(ReconcileError::InvalidArgument(_))
    ));
    assert!(reconciler.pending().is_empty());
}

#[test]
fn invalid_config_is_rejected() {
    let (_dir, ledger) = setup("main", 1_000);
    for bad in [
        MaintenanceConfig {
            reservation_expiry_secs: 0,
            late_charge_capacity: 8,
        },
        MaintenanceConfig {
            reservation_expiry_secs: -60,
            late_charge_capacity: 8,
        },
        MaintenanceConfig {
            reservation_expiry_secs: 3600,
            late_charge_capacity: 0,
        },
    ] {
        assert!(matches!(
            Reconciler::new(ledger.clone(), bad),
            Err(ReconcileError::InvalidConfig(_))
        ));
    }
}

// g) run_once expires open rows older than the configured age; they keep
// counting at their estimate until a late settlement reports the real charge.
#[test]
fn run_once_expires_old_open_rows_at_estimate() {
    let (_dir, ledger) = setup("main", 1_000);
    let reconciler = Reconciler::new(ledger.clone(), config()).unwrap();
    let old = ledger.reserve("main", "exa", 400, now()).unwrap();
    let fresh = ledger.reserve("main", "exa", 300, now() + 3600).unwrap();

    // now+3601 with a one-hour expiry ages out only the row created at `now`.
    let report = reconciler.run_once(now() + 3601);
    assert_eq!(report.expired, Ok(1));
    assert_eq!(report.still_pending, 0);

    let rows = ledger.reservations("main").unwrap();
    let by_id = |id: &str| rows.iter().find(|r| r.id == id).unwrap();
    assert_eq!(by_id(old.id()).state, ReservationState::Expired);
    assert_eq!(by_id(fresh.id()).state, ReservationState::Open);
    // Both still count at their max_cost estimate; expiry shrinks nothing.
    assert_eq!(ledger.committed_micros("main", "2026-11").unwrap(), 700);
}

// g) An expiry failure is reported as Err and never discards queued charges.
#[test]
fn expiry_failure_is_loud_but_never_discards_queued_charges() {
    // Expiry fails while settlement succeeds: the pass still does its work and
    // reports the expiry failure.
    let fake = FakeLedger::new(vec![], Some("scripted expiry outage"));
    let reconciler = Reconciler::new(fake, config()).unwrap();
    reconciler.submit("res-a", 100, now()).unwrap();
    let report = reconciler.run_once(now());
    assert_eq!(report.settled, 1);
    assert!(report.expired.is_err());
    assert!(
        report
            .expired
            .as_ref()
            .unwrap_err()
            .contains("scripted expiry outage"),
        "got {:?}",
        report.expired
    );
    assert!(report.dropped.is_empty());

    // Expiry fails while settlement fails transiently: the queued charge
    // survives untouched (still queued) instead of being discarded.
    let fake = FakeLedger::new(
        vec![ScriptedFailure::Corrupt],
        Some("scripted expiry outage"),
    );
    let reconciler = Reconciler::new(fake, config()).unwrap();
    reconciler.submit("res-b", 200, now()).unwrap();
    let report = reconciler.run_once(now());
    assert!(report.expired.is_err());
    assert!(report.dropped.is_empty());
    assert_eq!(report.still_pending, 1);
    assert_eq!(reconciler.pending()[0].reservation_id, "res-b");

    // And it still settles on a later pass even though expiry keeps failing.
    let report = reconciler.run_once(now());
    assert_eq!(report.settled, 1);
    assert!(report.expired.is_err());
    assert_eq!(report.still_pending, 0);
}

// h) submit_deferred enqueues exactly the deferred settlement's reported
// charge; every other settlement state returns None and queues nothing.
#[test]
fn submit_deferred_enqueues_only_deferred_settlements() {
    let (_dir, ledger) = setup("main", 1_000);
    let reconciler = Reconciler::new(ledger, config()).unwrap();

    let deferred = record(Settlement::Deferred {
        error: "ledger storage failure: boom".to_owned(),
        reported_micros: 350,
    });
    assert_eq!(
        reconciler.submit_deferred(&deferred, now()).unwrap(),
        Some(SubmitOutcome::Queued)
    );
    let pending = reconciler.pending();
    assert_eq!(pending.len(), 1);
    assert_eq!(pending[0].reservation_id, "res-deferred");
    assert_eq!(pending[0].actual_micros, 350);
    assert_eq!(pending[0].queued_at_unix, now());

    // A second deferred record for the same reservation keeps the first amount.
    assert_eq!(
        reconciler.submit_deferred(&deferred, now()).unwrap(),
        Some(SubmitOutcome::AlreadyQueued { queued_micros: 350 })
    );
    assert_eq!(reconciler.pending().len(), 1);

    for settled_state in [
        Settlement::Settled,
        Settlement::AlreadySettled {
            recorded_micros: 350,
            reported_micros: 350,
        },
        Settlement::Open,
    ] {
        let mut other = record(settled_state);
        other.reservation_id = "res-other".to_owned();
        assert_eq!(reconciler.submit_deferred(&other, now()).unwrap(), None);
    }
    // Still only the one deferred charge queued.
    let pending = reconciler.pending();
    assert_eq!(pending.len(), 1);
    assert_eq!(pending[0].reservation_id, "res-deferred");
}

// The whole path over a real ledger: a deferred paid record is queued and the
// next pass settles its row, mirroring the daemon's T2 job end to end.
#[test]
fn deferred_record_settles_its_row_on_the_next_pass() {
    let (_dir, ledger) = setup("main", 1_000);
    let reconciler = Reconciler::new(ledger.clone(), config()).unwrap();
    let ticket = ledger.reserve("main", "exa", 400, now()).unwrap();

    let mut deferred = record(Settlement::Deferred {
        error: "ledger storage failure: boom".to_owned(),
        reported_micros: 350,
    });
    deferred.reservation_id = ticket.id().to_owned();
    assert_eq!(
        reconciler.submit_deferred(&deferred, now()).unwrap(),
        Some(SubmitOutcome::Queued)
    );

    let report = reconciler.run_once(now());
    assert_eq!(report.settled, 1);
    assert_eq!(report.still_pending, 0);
    let rows = ledger.reservations("main").unwrap();
    assert_eq!(rows[0].state, ReservationState::Settled);
    assert_eq!(rows[0].actual_micros, Some(350));
    assert_eq!(ledger.committed_micros("main", "2026-11").unwrap(), 350);
}

// The pending snapshot is a plain FIFO clone: mutating it must not touch the
// queue.
#[test]
fn pending_snapshot_is_detached_from_the_queue() {
    let (_dir, ledger) = setup("main", 1_000);
    let reconciler = Reconciler::new(ledger, config()).unwrap();
    reconciler.submit("res-a", 100, now()).unwrap();

    let mut snapshot: Vec<LateCharge> = reconciler.pending();
    snapshot.clear();
    let again = reconciler.pending();
    assert_eq!(again.len(), 1);
    assert_eq!(again[0].reservation_id, "res-a");
}

// ---------------------------------------------------------------------------
// Finding 7: capacity and duplicate admission must count in-flight entries
// (the batch a running pass is processing), and concurrent passes must
// serialize.
// ---------------------------------------------------------------------------

/// [`LedgerMaintenance`] fake whose `settle_by_id` blocks until the test
/// releases it, so a pass can be observed mid-flight (the queue drained, the
/// batch in the in-flight set). Each settle call announces itself on
/// `entered` and then waits for one `release` message; a disconnected release
/// channel releases every call. Records every settled id in call order.
#[derive(Debug)]
struct BlockingLedger {
    /// Every `settle_by_id` reservation id, in call order.
    settle_calls: Mutex<Vec<String>>,
    /// Sends one message per `settle_by_id` entry.
    entered: Mutex<Option<mpsc::Sender<()>>>,
    /// Each `settle_by_id` blocks on one message (or channel disconnect).
    release: Mutex<Option<mpsc::Receiver<()>>>,
}

impl BlockingLedger {
    fn new(entered: mpsc::Sender<()>, release: mpsc::Receiver<()>) -> Arc<Self> {
        Arc::new(Self {
            settle_calls: Mutex::new(Vec::new()),
            entered: Mutex::new(Some(entered)),
            release: Mutex::new(Some(release)),
        })
    }

    /// Reservation ids seen by `settle_by_id`, in call order.
    fn settle_calls(&self) -> Vec<String> {
        self.settle_calls
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }
}

impl Sealed for BlockingLedger {}

impl LedgerMaintenance for BlockingLedger {
    fn settle_by_id(
        &self,
        id: &str,
        actual_micros: Micros,
        _now_unix: i64,
    ) -> Result<SettleReceipt, LedgerError> {
        self.settle_calls
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push(id.to_owned());
        if let Some(entered) = self
            .entered
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .as_ref()
        {
            let _ = entered.send(());
        }
        if let Some(release) = self
            .release
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .as_ref()
        {
            let _ = release.recv();
        }
        Ok(SettleReceipt {
            recorded_micros: actual_micros,
            already_settled: false,
        })
    }

    fn expire_open_older_than(
        &self,
        _max_age_secs: i64,
        _now_unix: i64,
    ) -> Result<usize, LedgerError> {
        Ok(0)
    }
}

// The in-flight batch counts against capacity and stays the standing amount
// for duplicates: a pass that has drained the queue must not open a second
// admission window (unbounded growth under persistent failures) or let the
// same reservation id in twice.
#[test]
fn in_flight_entries_count_against_capacity_and_duplicates() {
    let (entered_tx, entered_rx) = mpsc::channel();
    let (release_tx, release_rx) = mpsc::channel();
    let fake = BlockingLedger::new(entered_tx, release_rx);
    let reconciler = Arc::new(
        Reconciler::new(
            fake.clone(),
            MaintenanceConfig {
                reservation_expiry_secs: 3600,
                late_charge_capacity: 2,
            },
        )
        .unwrap(),
    );
    assert_eq!(
        reconciler.submit("res-a", 100, now()).unwrap(),
        SubmitOutcome::Queued
    );

    // Start a pass and wait until it is inside settle(res-a): the queue is
    // drained and res-a is in flight.
    let worker = Arc::clone(&reconciler);
    let pass = std::thread::spawn(move || worker.run_once(now()));
    entered_rx.recv().unwrap();

    // In-flight counts against capacity: res-b fills the second slot, res-c
    // has none.
    assert_eq!(
        reconciler.submit("res-b", 200, now()).unwrap(),
        SubmitOutcome::Queued
    );
    match reconciler.submit("res-c", 300, now()) {
        Err(ReconcileError::QueueFull {
            capacity,
            reservation_id,
        }) => {
            assert_eq!(capacity, 2);
            assert_eq!(reservation_id, "res-c");
        }
        other => panic!("expected QueueFull, got {other:?}"),
    }
    // The in-flight id is still the standing amount for duplicates, and the
    // duplicate is reported before capacity (a full queue still reports the
    // standing amount, not a misleading QueueFull).
    assert_eq!(
        reconciler.submit("res-a", 999, now()).unwrap(),
        SubmitOutcome::AlreadyQueued { queued_micros: 100 }
    );

    // pending() shows in-flight first, then queued: no charge is hidden while
    // the pass runs.
    let pending = reconciler.pending();
    assert_eq!(
        pending
            .iter()
            .map(|c| c.reservation_id.as_str())
            .collect::<Vec<_>>(),
        ["res-a", "res-b"]
    );
    assert_eq!(pending[0].actual_micros, 100);
    assert_eq!(pending[1].actual_micros, 200);

    // Let the pass finish: only res-a was in its batch; res-b stays queued.
    drop(release_tx);
    let report = pass.join().unwrap();
    assert_eq!(report.settled, 1);
    assert_eq!(report.still_pending, 1);

    // The next pass settles res-b (the release channel is gone: no blocking).
    let report = reconciler.run_once(now());
    assert_eq!(report.settled, 1);
    assert_eq!(report.still_pending, 0);
    assert_eq!(fake.settle_calls(), ["res-a", "res-b"]);
}

// Concurrent run_once calls serialize: the second waits for the first pass
// instead of processing a conflicting (or duplicated) view of the queue, and
// no entry is ever settled twice.
#[test]
fn concurrent_run_once_calls_are_serialized() {
    let (entered_tx, entered_rx) = mpsc::channel();
    let (release_tx, release_rx) = mpsc::channel();
    let fake = BlockingLedger::new(entered_tx, release_rx);
    let reconciler = Arc::new(Reconciler::new(fake.clone(), config()).unwrap());
    reconciler.submit("res-a", 100, now()).unwrap();
    reconciler.submit("res-b", 200, now()).unwrap();

    let first = Arc::clone(&reconciler);
    let pass_a = std::thread::spawn(move || first.run_once(now()));
    entered_rx.recv().unwrap(); // pass A is mid-settle, holding the pass lock

    let second = Arc::clone(&reconciler);
    let (done_tx, done_rx) = mpsc::channel();
    let pass_b = std::thread::spawn(move || {
        let report = second.run_once(now());
        done_tx.send(report).unwrap();
    });

    // Pass B must wait for pass A: if the passes were not serialized, B would
    // finish (its queue is already drained) while A is still mid-settle.
    // (A correct implementation never completes B here, so this cannot flake;
    // it can only weaken on an absurdly slow machine.)
    assert!(
        done_rx.recv_timeout(Duration::from_millis(250)).is_err(),
        "second run_once completed while the first pass was mid-settle: passes are not serialized"
    );
    // No entry has been processed twice so far.
    assert_eq!(fake.settle_calls(), ["res-a"]);

    // Release pass A (one message per settle call), then collect both reports.
    release_tx.send(()).unwrap();
    release_tx.send(()).unwrap();
    let report_a = pass_a.join().unwrap();
    let report_b = done_rx.recv_timeout(Duration::from_secs(10)).unwrap();
    pass_b.join().unwrap();

    assert_eq!(report_a.settled, 2);
    assert_eq!(report_a.still_pending, 0);
    assert_eq!(report_b.settled, 0);
    assert_eq!(report_b.already_settled, 0);
    assert!(report_b.dropped.is_empty());
    assert_eq!(report_b.still_pending, 0);
    // Each entry was processed exactly once, in FIFO order.
    assert_eq!(fake.settle_calls(), ["res-a", "res-b"]);
}

// ---------------------------------------------------------------------------
// Finding 8: the durable journal keeps provider-reported charges across a
// crash (the queue is memory; the journal is a file separate from SQLite
// precisely because deferrals follow failed ledger writes) and replays them
// idempotently on restart.
// ---------------------------------------------------------------------------

/// [`JournalSink`] whose writes fail on demand. An unprivileged process cannot
/// make `write(2)` fail deterministically on a real file (an already-open fd
/// ignores permissions), so journal write failures are injected through the
/// private sink trait instead.
#[derive(Debug)]
struct FlakyJournal {
    /// When true, `append` fails.
    fail_append: bool,
    /// When true, `rewrite` fails.
    fail_rewrite: bool,
}

impl JournalSink for FlakyJournal {
    fn append(&mut self, _line: &str) -> Result<(), String> {
        if self.fail_append {
            Err("scripted journal append outage".to_owned())
        } else {
            Ok(())
        }
    }

    fn rewrite(&mut self, _lines: &[String]) -> Result<(), String> {
        if self.fail_rewrite {
            Err("scripted journal rewrite outage".to_owned())
        } else {
            Ok(())
        }
    }
}

// Restart test (below the reservation's bound): a deferred charge is journaled
// before it is acknowledged, survives a simulated crash, replays on restart,
// settles at the reported amount (below the max_cost estimate), and the
// compacted journal then replays nothing.
#[test]
fn journal_replays_deferred_charge_across_crash_below_bound() {
    let dir = tempfile::tempdir().unwrap();
    let journal_path = dir.path().join("late.journal");
    let ledger = Arc::new(Ledger::open(dir.path().join("ledger.db")).unwrap());
    ledger.set_budget("main", 1_000).unwrap();
    let ticket = ledger.reserve("main", "exa", 400, now()).unwrap();

    {
        let (reconciler, report) =
            Reconciler::with_journal(ledger.clone(), config(), &journal_path).unwrap();
        assert_eq!(
            report,
            ReplayReport {
                replayed: 0,
                skipped_corrupt_lines: Vec::new(),
                over_capacity: false,
            }
        );
        let mut deferred = record(Settlement::Deferred {
            error: "ledger storage failure: boom".to_owned(),
            reported_micros: 350,
        });
        deferred.reservation_id = ticket.id().to_owned();
        assert_eq!(
            reconciler.submit_deferred(&deferred, now()).unwrap(),
            Some(SubmitOutcome::Queued)
        );
    } // simulated crash: the in-memory queue is gone, the journal is not.

    // The journal recorded the actual amount before the submit was acked.
    assert_eq!(
        std::fs::read_to_string(&journal_path).unwrap(),
        format!("v1\t{}\t350\t{}\n", ticket.id(), now())
    );

    // Restart: the charge replays into the queue.
    let (reconciler, report) =
        Reconciler::with_journal(ledger.clone(), config(), &journal_path).unwrap();
    assert_eq!(report.replayed, 1);
    assert!(report.skipped_corrupt_lines.is_empty());
    assert!(!report.over_capacity);
    let pending = reconciler.pending();
    assert_eq!(pending.len(), 1);
    assert_eq!(pending[0].reservation_id, ticket.id());
    assert_eq!(pending[0].actual_micros, 350);

    // The next pass settles it at the below-bound reported amount (350 < the
    // 400 estimate) and compacts the journal empty.
    let report = reconciler.run_once(now());
    assert_eq!(report.settled, 1);
    assert_eq!(report.still_pending, 0);
    assert_eq!(report.journal_error, None);
    let rows = ledger.reservations("main").unwrap();
    assert_eq!(rows[0].state, ReservationState::Settled);
    assert_eq!(rows[0].actual_micros, Some(350));
    assert_eq!(ledger.committed_micros("main", "2026-11").unwrap(), 350);
    assert_eq!(std::fs::read_to_string(&journal_path).unwrap(), "");

    // A fresh start replays nothing.
    let (_reconciler, report) =
        Reconciler::with_journal(ledger.clone(), config(), &journal_path).unwrap();
    assert_eq!(report.replayed, 0);
    assert!(!report.over_capacity);
}

// Restart test (above the reservation's bound): the replayed actual is
// recorded as-is on the books, not clamped to the max_cost estimate (which is
// what an unreconciled crash would leave behind).
#[test]
fn journal_replay_records_above_bound_actual_as_is() {
    let dir = tempfile::tempdir().unwrap();
    let journal_path = dir.path().join("late.journal");
    let ledger = Arc::new(Ledger::open(dir.path().join("ledger.db")).unwrap());
    ledger.set_budget("main", 1_000).unwrap();
    let ticket = ledger.reserve("main", "exa", 400, now()).unwrap();

    {
        let (reconciler, _report) =
            Reconciler::with_journal(ledger.clone(), config(), &journal_path).unwrap();
        assert_eq!(
            reconciler.submit(ticket.id(), 900, now()).unwrap(),
            SubmitOutcome::Queued
        );
    } // simulated crash

    let (reconciler, report) =
        Reconciler::with_journal(ledger.clone(), config(), &journal_path).unwrap();
    assert_eq!(report.replayed, 1);
    assert_eq!(reconciler.pending()[0].actual_micros, 900);

    let report = reconciler.run_once(now());
    assert_eq!(report.settled, 1);
    assert_eq!(report.still_pending, 0);
    let rows = ledger.reservations("main").unwrap();
    assert_eq!(rows[0].state, ReservationState::Settled);
    assert_eq!(rows[0].max_cost_micros, 400);
    assert_eq!(rows[0].actual_micros, Some(900));
    assert_eq!(ledger.committed_micros("main", "2026-11").unwrap(), 900);
    assert_eq!(std::fs::read_to_string(&journal_path).unwrap(), "");
}

// Corrupt or unknown-version lines are skipped and reported by line number
// with a reason (never the raw line: it is untrusted input), and one bad line
// never costs the good charges around it.
#[test]
fn corrupt_journal_lines_are_skipped_and_reported_without_raw_content() {
    let dir = tempfile::tempdir().unwrap();
    let journal_path = dir.path().join("late.journal");
    let mut contents: Vec<u8> = Vec::new();
    contents.extend_from_slice(b"v1\tres-ok\t100\t111\n"); // line 1: valid
    contents.extend_from_slice(b"v2\tres-version\t100\t111\n"); // line 2: unknown version
    contents.extend_from_slice(b"v1\tres-short\t100\n"); // line 3: 3 fields
    contents.extend_from_slice(b"v1\tres-badamount\tthree\t111\n"); // line 4: bad amount
    contents.extend_from_slice(b"v1\t\t100\t111\n"); // line 5: empty id
    contents.extend_from_slice(b"v1\xff\xfe\tres-binary\t100\t111\n"); // line 6: not UTF-8
    contents.extend_from_slice(b"v1\tres-negative\t-5\t111\n"); // line 7: negative amount
    contents.extend_from_slice(b"v1\tres-badtime\t100\twhenever\n"); // line 8: bad timestamp
    contents.extend_from_slice(b"v1\tres-ok2\t200\t222\n"); // line 9: valid
    std::fs::write(&journal_path, contents).unwrap();

    let fake = FakeLedger::new(vec![], None);
    let (reconciler, report) = Reconciler::with_journal(fake, config(), &journal_path).unwrap();

    // Every valid entry replays; nothing valid is lost to a bad neighbour.
    assert_eq!(report.replayed, 2);
    assert!(!report.over_capacity);
    let pending = reconciler.pending();
    assert_eq!(
        pending
            .iter()
            .map(|c| c.reservation_id.as_str())
            .collect::<Vec<_>>(),
        ["res-ok", "res-ok2"]
    );

    // Every corrupt line is reported by line number with a reason...
    assert_eq!(report.skipped_corrupt_lines.len(), 7);
    let joined = report.skipped_corrupt_lines.join("\n");
    for line_no in 2..=8 {
        assert!(
            joined.contains(&format!("line {line_no}:")),
            "missing report for line {line_no}: {joined}"
        );
    }
    // ...and the raw line content is never echoed.
    for raw in [
        "res-version",
        "res-short",
        "res-badamount",
        "three",
        "res-binary",
        "res-negative",
        "res-badtime",
        "whenever",
    ] {
        assert!(
            !joined.contains(raw),
            "report echoed raw line content {raw:?}: {joined}"
        );
    }
}

// Duplicate reservation ids deduplicate on replay, the first entry wins (same
// first-wins rule as ledger settlement).
#[test]
fn journal_duplicate_lines_dedupe_first_entry_wins() {
    let dir = tempfile::tempdir().unwrap();
    let journal_path = dir.path().join("late.journal");
    std::fs::write(
        &journal_path,
        "v1\tres-dup\t100\t111\nv1\tres-dup\t200\t222\nv1\tres-other\t50\t333\n",
    )
    .unwrap();

    let fake = FakeLedger::new(vec![], None);
    let (reconciler, report) = Reconciler::with_journal(fake, config(), &journal_path).unwrap();
    assert_eq!(report.replayed, 2);
    assert!(report.skipped_corrupt_lines.is_empty());
    let pending = reconciler.pending();
    assert_eq!(
        pending
            .iter()
            .map(|c| (c.reservation_id.as_str(), c.actual_micros))
            .collect::<Vec<_>>(),
        [("res-dup", 100), ("res-other", 50)]
    );
    // The kept entry is the standing amount for later duplicates too.
    assert_eq!(
        reconciler.submit("res-dup", 300, now()).unwrap(),
        SubmitOutcome::AlreadyQueued { queued_micros: 100 }
    );
    assert_eq!(reconciler.pending().len(), 2);
}

// A failed journal append is not a failed admission: the charge stays in
// memory (the running process must not lose it) but the outcome is
// QueuedNotDurable so the caller can log the durability hole loudly.
#[test]
fn journal_append_failure_keeps_the_charge_but_reports_queued_not_durable() {
    let fake = FakeLedger::new(vec![], None);
    let reconciler = Reconciler::with_journal_sink(
        fake,
        config(),
        FlakyJournal {
            fail_append: true,
            fail_rewrite: false,
        },
    )
    .unwrap();

    match reconciler.submit("res-a", 100, now()) {
        Ok(SubmitOutcome::QueuedNotDurable { error }) => {
            assert!(
                error.contains("scripted journal append outage"),
                "got {error}"
            );
        }
        other => panic!("expected QueuedNotDurable, got {other:?}"),
    }
    // The charge was still admitted in memory and is pending...
    let pending = reconciler.pending();
    assert_eq!(pending.len(), 1);
    assert_eq!(pending[0].reservation_id, "res-a");
    // ...and the next pass still settles it (the compaction itself works).
    let report = reconciler.run_once(now());
    assert_eq!(report.settled, 1);
    assert_eq!(report.still_pending, 0);
    assert_eq!(report.journal_error, None);
}

// A failed journal compaction is reported in journal_error and keeps the old
// journal, which still replays: ledger settlement is first-wins, so an
// already-settled replay is counted already_settled and never double-recorded.
#[test]
fn journal_rewrite_failure_reports_journal_error_and_keeps_entries_replayable() {
    let dir = tempfile::tempdir().unwrap();
    let journal_path = dir.path().join("late.journal");
    let ledger = Arc::new(Ledger::open(dir.path().join("ledger.db")).unwrap());
    ledger.set_budget("main", 1_000).unwrap();
    let ticket = ledger.reserve("main", "exa", 400, now()).unwrap();

    let (reconciler, _report) =
        Reconciler::with_journal(ledger.clone(), config(), &journal_path).unwrap();
    reconciler.submit(ticket.id(), 350, now()).unwrap();

    // Break only the atomic compaction, deterministically: the temp name the
    // rewrite must create is taken by a directory.
    std::fs::create_dir(dir.path().join("late.journal.tmp")).unwrap();

    let report = reconciler.run_once(now());
    assert_eq!(report.settled, 1); // the pass still settled the charge
    assert_eq!(report.still_pending, 0);
    let error = report
        .journal_error
        .expect("a failed compaction must be reported");
    assert!(error.contains("late.journal.tmp"), "got {error}");

    // The old journal is intact and still replays the (now settled) charge.
    assert_eq!(
        std::fs::read_to_string(&journal_path).unwrap(),
        format!("v1\t{}\t350\t{}\n", ticket.id(), now())
    );
    let (reconciler, report) =
        Reconciler::with_journal(ledger.clone(), config(), &journal_path).unwrap();
    assert_eq!(report.replayed, 1);
    let report = reconciler.run_once(now());
    assert_eq!(report.settled, 0);
    assert_eq!(report.already_settled, 1);
    assert!(
        report
            .journal_error
            .as_ref()
            .expect("compaction fails again while the temp name is taken")
            .contains("late.journal.tmp"),
        "got {:?}",
        report.journal_error
    );
    // The books still show exactly the one settlement.
    let rows = ledger.reservations("main").unwrap();
    assert_eq!(rows[0].actual_micros, Some(350));
    assert_eq!(ledger.committed_micros("main", "2026-11").unwrap(), 350);
}

// Ids containing a journal field separator (tab, CR or LF) are rejected at
// submit: they would corrupt the one-record-per-line journal format, and the
// rejection journals nothing.
#[test]
fn submit_rejects_ids_with_journal_field_separators() {
    let dir = tempfile::tempdir().unwrap();
    let journal_path = dir.path().join("late.journal");
    let (_db_dir, ledger) = setup("main", 1_000);
    let (reconciler, _report) = Reconciler::with_journal(ledger, config(), &journal_path).unwrap();

    for bad in ["res\ttab", "res\nnewline", "res\rcarriage"] {
        assert!(matches!(
            reconciler.submit(bad, 100, now()),
            Err(ReconcileError::InvalidArgument(_))
        ));
    }
    assert!(reconciler.pending().is_empty());
    assert_eq!(std::fs::read_to_string(&journal_path).unwrap(), "");
}

// Replay must never drop a journaled charge: everything is admitted even
// beyond capacity, and the burst is reported as over_capacity.
#[test]
fn journal_replay_admits_beyond_capacity_and_reports_over_capacity() {
    let dir = tempfile::tempdir().unwrap();
    let journal_path = dir.path().join("late.journal");
    std::fs::write(
        &journal_path,
        "v1\tres-a\t100\t111\nv1\tres-b\t200\t222\nv1\tres-c\t300\t333\n",
    )
    .unwrap();

    let fake = FakeLedger::new(vec![], None);
    let (reconciler, report) = Reconciler::with_journal(
        fake,
        MaintenanceConfig {
            reservation_expiry_secs: 3600,
            late_charge_capacity: 2,
        },
        &journal_path,
    )
    .unwrap();
    assert_eq!(report.replayed, 3);
    assert!(report.over_capacity);
    assert_eq!(reconciler.pending().len(), 3);
    // Nothing is dropped for the burst either: a pass accounts for all three.
    let report = reconciler.run_once(now());
    assert_eq!(report.settled, 3);
    assert!(report.dropped.is_empty());
    assert_eq!(report.still_pending, 0);
}

#[test]
fn a_torn_journal_tail_cannot_swallow_the_next_acknowledged_record() {
    // A crash mid-append left a partial last line without its newline.
    let dir = tempfile::tempdir().unwrap();
    let journal_path = dir.path().join("late.journal");
    std::fs::write(&journal_path, "v1\tres-ok\t10\t1\nv1\tres-torn\t1").unwrap();
    let ledger = Arc::new(Ledger::open(dir.path().join("ledger.db")).unwrap());

    {
        let (reconciler, report) =
            Reconciler::with_journal(ledger.clone(), config(), &journal_path).unwrap();
        assert_eq!(report.replayed, 1, "only the complete record replays");
        assert_eq!(
            report.skipped_corrupt_lines.len(),
            1,
            "the torn line is reported"
        );
        assert_eq!(
            reconciler.submit("res-new", 42, now()).unwrap(),
            SubmitOutcome::Queued
        );
    } // crash again

    let (reconciler, report) = Reconciler::with_journal(ledger, config(), &journal_path).unwrap();
    let ids: Vec<String> = reconciler
        .pending()
        .into_iter()
        .map(|c| c.reservation_id)
        .collect();
    assert_eq!(ids, vec!["res-ok".to_owned(), "res-new".to_owned()]);
    assert_eq!(report.skipped_corrupt_lines.len(), 1);
}

// ---------------------------------------------------------------------------
// Review findings N1 and N2 on the durable journal: a partial append can never
// swallow a later acknowledged record (N1), and nothing is acknowledged
// against a journal whose directory entry is not power-loss durable (N2).
// Low-level failures are injected through the `JournalFs`/`JournalFile` seam
// because an unprivileged process cannot make write(2)/ftruncate(2)/fsync(2)
// fail on demand. Every test reopens with the production filesystem and
// replays, so the assertions are about what a real crash-restart would see.
// ---------------------------------------------------------------------------

/// Scripted low-level journal failures, shared between [`FlakyFs`] and the
/// handles it hands out: the test flips the script while the journal is
/// already open.
#[derive(Debug, Default)]
struct FlakyScript {
    /// When `Some(n)`, the next `write_all` writes only the first `n` bytes
    /// and then fails (a partial append); consumed by that one call.
    partial_write: Mutex<Option<usize>>,
    /// While true, `set_len` fails (a partial append cannot be cut out).
    fail_set_len: Mutex<bool>,
    /// While true, `sync_data` fails (the record bytes are written but never
    /// made durable): the record-fsync failure of an otherwise complete
    /// append, or of the rollback's best-effort fsync.
    fail_sync_data: Mutex<bool>,
    /// While true, `sync_dir` fails (the directory entry is not durable).
    fail_sync_dir: Mutex<bool>,
}

impl FlakyScript {
    /// The next `write_all` writes `bytes` bytes and then fails.
    fn fail_next_write_after(&self, bytes: usize) {
        *self
            .partial_write
            .lock()
            .unwrap_or_else(PoisonError::into_inner) = Some(bytes);
    }

    fn set_fail_set_len(&self, on: bool) {
        *self
            .fail_set_len
            .lock()
            .unwrap_or_else(PoisonError::into_inner) = on;
    }

    fn set_fail_sync_data(&self, on: bool) {
        *self
            .fail_sync_data
            .lock()
            .unwrap_or_else(PoisonError::into_inner) = on;
    }

    fn set_fail_sync_dir(&self, on: bool) {
        *self
            .fail_sync_dir
            .lock()
            .unwrap_or_else(PoisonError::into_inner) = on;
    }
}

/// [`JournalFs`] fake: real files in a real temp dir (so the journal can be
/// reopened with the production filesystem and replayed for real), with the
/// failure modes the reviews require injected on demand.
#[derive(Debug)]
struct FlakyFs {
    script: Arc<FlakyScript>,
}

/// The handle [`FlakyFs`] hands out: a real file with scripted failures.
#[derive(Debug)]
struct FlakyFile {
    inner: File,
    script: Arc<FlakyScript>,
}

impl JournalFile for FlakyFile {
    fn write_all(&mut self, bytes: &[u8]) -> Result<(), String> {
        let partial = self
            .script
            .partial_write
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .take();
        if let Some(prefix) = partial {
            let prefix = prefix.min(bytes.len());
            Write::write_all(&mut self.inner, &bytes[..prefix]).map_err(|err| err.to_string())?;
            return Err("scripted partial write failure".to_owned());
        }
        Write::write_all(&mut self.inner, bytes).map_err(|err| err.to_string())
    }

    fn sync_data(&mut self) -> Result<(), String> {
        if *self
            .script
            .fail_sync_data
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
        {
            return Err("scripted record fsync outage".to_owned());
        }
        self.inner.sync_data().map_err(|err| err.to_string())
    }

    fn len(&self) -> Result<u64, String> {
        self.inner
            .metadata()
            .map(|meta| meta.len())
            .map_err(|err| err.to_string())
    }

    fn set_len(&mut self, len: u64) -> Result<(), String> {
        if *self
            .script
            .fail_set_len
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
        {
            return Err("scripted set_len failure".to_owned());
        }
        self.inner.set_len(len).map_err(|err| err.to_string())
    }
}

impl JournalFs for FlakyFs {
    type File = FlakyFile;

    fn read(&mut self, path: &Path) -> Result<Vec<u8>, String> {
        let mut io = FsIo;
        io.read(path)
    }

    fn open_append(&mut self, path: &Path) -> Result<Self::File, String> {
        let mut io = FsIo;
        Ok(FlakyFile {
            inner: io.open_append(path)?,
            script: self.script.clone(),
        })
    }

    fn create(&mut self, path: &Path) -> Result<Self::File, String> {
        let mut io = FsIo;
        Ok(FlakyFile {
            inner: io.create(path)?,
            script: self.script.clone(),
        })
    }

    fn rename(&mut self, from: &Path, to: &Path) -> Result<(), String> {
        let mut io = FsIo;
        io.rename(from, to)
    }

    fn sync_dir(&mut self, dir: &Path) -> Result<(), String> {
        if *self
            .script
            .fail_sync_dir
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
        {
            return Err("scripted directory fsync outage".to_owned());
        }
        let mut io = FsIo;
        io.sync_dir(dir)
    }
}

// N1: a failed append that left partial bytes must not swallow the next
// acknowledged record. Here the partial bytes are cut back out (truncation
// works): the failed charge is reported QueuedNotDurable and never acked, and
// the next acknowledged charge survives replay after a crash.
#[test]
fn a_partial_append_failure_cannot_swallow_the_next_acknowledged_record() {
    let dir = tempfile::tempdir().unwrap();
    let journal_path = dir.path().join("late.journal");
    let script = Arc::new(FlakyScript::default());
    let fake = FakeLedger::new(vec![], None);
    {
        let (reconciler, _report) = Reconciler::with_journal_fs(
            fake.clone(),
            config(),
            journal_path.clone(),
            FlakyFs {
                script: script.clone(),
            },
        )
        .unwrap();

        // The first append writes a 6-byte prefix and then fails.
        script.fail_next_write_after(6);
        match reconciler.submit("res-a", 100, now()) {
            Ok(SubmitOutcome::QueuedNotDurable { error }) => {
                assert!(error.contains("append failed"), "got {error}");
            }
            other => panic!("expected QueuedNotDurable, got {other:?}"),
        }
        // The partial bytes were cut back out; the charge is in memory only.
        assert_eq!(std::fs::read_to_string(&journal_path).unwrap(), "");
        assert_eq!(reconciler.pending().len(), 1);

        // The next append succeeds and is acknowledged.
        assert_eq!(
            reconciler.submit("res-b", 200, now()).unwrap(),
            SubmitOutcome::Queued
        );
        assert_eq!(
            std::fs::read_to_string(&journal_path).unwrap(),
            format!("v1\tres-b\t200\t{}\n", now())
        );
    } // simulated crash: res-a was never acknowledged and is gone.

    // Reopen with the production filesystem and replay: the acknowledged
    // charge survives untouched and the prefix is gone entirely.
    let (reconciler, report) = Reconciler::with_journal(fake, config(), &journal_path).unwrap();
    assert_eq!(report.replayed, 1, "the acknowledged record must survive");
    assert!(
        report.skipped_corrupt_lines.is_empty(),
        "the truncated prefix must be gone, not merely skipped: {:?}",
        report.skipped_corrupt_lines
    );
    let pending = reconciler.pending();
    assert_eq!(pending.len(), 1);
    assert_eq!(pending[0].reservation_id, "res-b");
    assert_eq!(pending[0].actual_micros, 200);
}

// N1: when the partial bytes cannot even be cut out (truncation fails too),
// the next append writes a separator newline first: the torn prefix becomes
// its own corrupt line (skipped and reported at replay) and the acknowledged
// record after it survives.
#[test]
fn a_partial_append_that_cannot_be_truncated_is_terminated_before_the_next_acknowledged_record() {
    let dir = tempfile::tempdir().unwrap();
    let journal_path = dir.path().join("late.journal");
    let script = Arc::new(FlakyScript::default());
    let fake = FakeLedger::new(vec![], None);
    {
        let (reconciler, _report) = Reconciler::with_journal_fs(
            fake.clone(),
            config(),
            journal_path.clone(),
            FlakyFs {
                script: script.clone(),
            },
        )
        .unwrap();

        // Partial write AND failed truncation: the prefix stays on disk.
        script.fail_next_write_after(6);
        script.set_fail_set_len(true);
        match reconciler.submit("res-a", 100, now()) {
            Ok(SubmitOutcome::QueuedNotDurable { error }) => {
                assert!(error.contains("append failed"), "got {error}");
            }
            other => panic!("expected QueuedNotDurable, got {other:?}"),
        }
        assert_eq!(std::fs::read_to_string(&journal_path).unwrap(), "v1\tres");
        assert_eq!(reconciler.pending().len(), 1);

        // The next append is acknowledged and starts with the separator.
        script.set_fail_set_len(false);
        assert_eq!(
            reconciler.submit("res-b", 200, now()).unwrap(),
            SubmitOutcome::Queued
        );
        assert_eq!(
            std::fs::read_to_string(&journal_path).unwrap(),
            format!("v1\tres\nv1\tres-b\t200\t{}\n", now())
        );
    } // simulated crash: res-a was never acknowledged and is gone.

    // Reopen and replay: the torn prefix is exactly one reported corrupt
    // line, and the acknowledged charge survives.
    let (reconciler, report) = Reconciler::with_journal(fake, config(), &journal_path).unwrap();
    assert_eq!(report.replayed, 1);
    assert_eq!(
        report.skipped_corrupt_lines.len(),
        1,
        "the torn prefix must be exactly one reported corrupt line: {:?}",
        report.skipped_corrupt_lines
    );
    assert!(
        report.skipped_corrupt_lines[0].contains("line 1:"),
        "got {:?}",
        report.skipped_corrupt_lines
    );
    let pending = reconciler.pending();
    assert_eq!(pending.len(), 1);
    assert_eq!(pending[0].reservation_id, "res-b");
    assert_eq!(pending[0].actual_micros, 200);
}

// N2: a journal that cannot be made durable in its directory is refused at
// startup: with_journal returns ReconcileError::Journal and no reconciler is
// built, so the daemon cannot acknowledge charges against it.
#[test]
fn open_of_a_new_journal_with_failing_directory_sync_is_refused() {
    let dir = tempfile::tempdir().unwrap();
    let journal_path = dir.path().join("late.journal");
    let script = Arc::new(FlakyScript::default());
    script.set_fail_sync_dir(true);
    let fake = FakeLedger::new(vec![], None);

    let result = Reconciler::with_journal_fs(
        fake,
        config(),
        journal_path.clone(),
        FlakyFs {
            script: script.clone(),
        },
    );
    let error = match result {
        Err(ReconcileError::Journal(error)) => error,
        other => panic!("expected ReconcileError::Journal, got {other:?}"),
    };
    assert!(error.contains("directory"), "got {error}");
}

// N2 (strengthened): open fsyncs the directory for an *existing* journal too,
// not only for a fresh create. A create whose directory fsync failed in a
// previous run leaves a visible file with an unpersisted directory entry;
// syncing only on create would skip the sync forever and reopen the exact
// loss window this journal exists to close.
#[test]
fn open_of_an_existing_journal_with_failing_directory_sync_is_also_refused() {
    let dir = tempfile::tempdir().unwrap();
    let journal_path = dir.path().join("late.journal");
    std::fs::write(&journal_path, format!("v1\tres-a\t100\t{}\n", now())).unwrap();
    let script = Arc::new(FlakyScript::default());
    script.set_fail_sync_dir(true);
    let fake = FakeLedger::new(vec![], None);

    let result = Reconciler::with_journal_fs(
        fake,
        config(),
        journal_path,
        FlakyFs {
            script: script.clone(),
        },
    );
    assert!(
        matches!(result, Err(ReconcileError::Journal(_))),
        "expected ReconcileError::Journal"
    );
}

// N2: a compaction whose directory fsync fails is reported as journal_error
// and fences the journal off from acknowledgements: every later append is
// still written and fsynced but returns QueuedNotDurable (the charge stays
// pending in memory), until a later successful compaction makes the directory
// durable again and acks resume.
#[test]
fn rewrite_directory_sync_failure_refuses_acks_until_the_directory_is_durable_again() {
    let dir = tempfile::tempdir().unwrap();
    let journal_path = dir.path().join("late.journal");
    let script = Arc::new(FlakyScript::default());
    let fake = FakeLedger::new(vec![], None);
    let (reconciler, _report) = Reconciler::with_journal_fs(
        fake.clone(),
        config(),
        journal_path.clone(),
        FlakyFs {
            script: script.clone(),
        },
    )
    .unwrap();

    // The first charge journals fine and is acknowledged.
    assert_eq!(
        reconciler.submit("res-a", 100, now()).unwrap(),
        SubmitOutcome::Queued
    );

    // The compaction after settling it fails to make its directory entry
    // durable: the rename happened, the fsync did not.
    script.set_fail_sync_dir(true);
    let report = reconciler.run_once(now());
    assert_eq!(report.settled, 1);
    assert_eq!(report.still_pending, 0);
    let error = report
        .journal_error
        .expect("a failed directory fsync must be reported");
    assert!(error.contains("directory"), "got {error}");

    // While the directory is not durable, appends are written and fsynced
    // (the record is on disk) but refused an ack; the charge stays pending.
    match reconciler.submit("res-b", 200, now()) {
        Ok(SubmitOutcome::QueuedNotDurable { error }) => {
            assert!(error.contains("directory"), "got {error}");
        }
        other => panic!("expected QueuedNotDurable, got {other:?}"),
    }
    let pending = reconciler.pending();
    assert_eq!(pending.len(), 1);
    assert_eq!(pending[0].reservation_id, "res-b");
    assert_eq!(
        std::fs::read_to_string(&journal_path).unwrap(),
        format!("v1\tres-b\t200\t{}\n", now())
    );

    // The next compaction succeeds (directory fsync ok) and acks resume.
    script.set_fail_sync_dir(false);
    let report = reconciler.run_once(now());
    assert_eq!(report.settled, 1);
    assert_eq!(report.journal_error, None);
    assert_eq!(
        reconciler.submit("res-c", 300, now()).unwrap(),
        SubmitOutcome::Queued
    );
    let pending = reconciler.pending();
    assert_eq!(pending.len(), 1);
    assert_eq!(pending[0].reservation_id, "res-c");
}

// ---------------------------------------------------------------------------
// Review finding NEW-03 (coverage): fault injection for the two remaining
// durability failures of a record append — a record fsync that fails after the
// write (the append is rolled back to its pre-append length and never acked)
// and the directory fence left by a failed compaction fsync (healed by the
// next append's directory-fsync retry). Every test reopens with the production
// filesystem and replays, so the assertions are about what a real
// crash-restart would see.
// ---------------------------------------------------------------------------

// A record whose fsync fails after its bytes were written is never
// acknowledged (QueuedNotDurable) but stays pending in memory, and the append
// is rolled back to its pre-append length: the failed record is absent from a
// crash-restart replay, and a later successful append is acknowledged and
// replays intact.
#[test]
fn a_failed_record_fsync_rolls_the_append_back_and_reports_not_durable() {
    let dir = tempfile::tempdir().unwrap();
    let journal_path = dir.path().join("late.journal");
    let script = Arc::new(FlakyScript::default());
    let fake = FakeLedger::new(vec![], None);
    {
        let (reconciler, _report) = Reconciler::with_journal_fs(
            fake.clone(),
            config(),
            journal_path.clone(),
            FlakyFs {
                script: script.clone(),
            },
        )
        .unwrap();

        // One successful append first, so the rollback has a non-empty
        // pre-append length to cut back to.
        assert_eq!(
            reconciler.submit("res-seed", 50, now()).unwrap(),
            SubmitOutcome::Queued
        );
        let seeded = format!("v1\tres-seed\t50\t{}\n", now());
        assert_eq!(std::fs::read_to_string(&journal_path).unwrap(), seeded);

        // The record's write succeeds, then its fsync fails.
        script.set_fail_sync_data(true);
        match reconciler.submit("res-a", 100, now()) {
            Ok(SubmitOutcome::QueuedNotDurable { error }) => {
                assert!(error.contains("append failed"), "got {error}");
                assert!(
                    error.contains("scripted record fsync outage"),
                    "got {error}"
                );
            }
            other => panic!("expected QueuedNotDurable, got {other:?}"),
        }
        // The charge is still pending in memory...
        let pending = reconciler.pending();
        assert_eq!(pending.len(), 2);
        assert_eq!(pending[1].reservation_id, "res-a");
        assert_eq!(pending[1].actual_micros, 100);
        // ...and the file is rolled back to its pre-append length.
        assert_eq!(std::fs::read_to_string(&journal_path).unwrap(), seeded);

        // A later successful append is acknowledged.
        script.set_fail_sync_data(false);
        assert_eq!(
            reconciler.submit("res-b", 200, now()).unwrap(),
            SubmitOutcome::Queued
        );
    } // simulated crash: res-a was never acknowledged and is gone.

    // Reopen with the production filesystem and replay: the failed record is
    // absent (rolled back, not merely skipped) and the acknowledged records
    // replay intact.
    let (reconciler, report) = Reconciler::with_journal(fake, config(), &journal_path).unwrap();
    assert_eq!(report.replayed, 2);
    assert!(
        report.skipped_corrupt_lines.is_empty(),
        "the rolled-back record must be gone, not merely skipped: {:?}",
        report.skipped_corrupt_lines
    );
    let pending = reconciler.pending();
    assert_eq!(
        pending
            .iter()
            .map(|c| (c.reservation_id.as_str(), c.actual_micros))
            .collect::<Vec<_>>(),
        [("res-seed", 50), ("res-b", 200)]
    );
}

// Companion to the rollback case: when the rollback itself is broken (the
// truncation fails too), the fsync-failed record is left on disk as exactly
// one complete, valid record — never torn, never duplicated — and the later
// acknowledged append still replays intact.
#[test]
fn a_failed_record_fsync_with_failed_rollback_replays_as_exactly_one_valid_record() {
    let dir = tempfile::tempdir().unwrap();
    let journal_path = dir.path().join("late.journal");
    let script = Arc::new(FlakyScript::default());
    let fake = FakeLedger::new(vec![], None);
    {
        let (reconciler, _report) = Reconciler::with_journal_fs(
            fake.clone(),
            config(),
            journal_path.clone(),
            FlakyFs {
                script: script.clone(),
            },
        )
        .unwrap();

        // The write succeeds, the fsync fails, and the rollback fails too.
        script.set_fail_sync_data(true);
        script.set_fail_set_len(true);
        match reconciler.submit("res-a", 100, now()) {
            Ok(SubmitOutcome::QueuedNotDurable { error }) => {
                assert!(error.contains("append failed"), "got {error}");
            }
            other => panic!("expected QueuedNotDurable, got {other:?}"),
        }
        assert_eq!(reconciler.pending().len(), 1);
        // The un-rollbackable bytes are exactly one complete record.
        assert_eq!(
            std::fs::read_to_string(&journal_path).unwrap(),
            format!("v1\tres-a\t100\t{}\n", now())
        );

        // A later successful append is acknowledged and follows it.
        script.set_fail_sync_data(false);
        script.set_fail_set_len(false);
        assert_eq!(
            reconciler.submit("res-b", 200, now()).unwrap(),
            SubmitOutcome::Queued
        );
    } // simulated crash: res-a was never acknowledged.

    // Reopen with the production filesystem and replay: the failed record is
    // exactly one valid record (not a torn line), and the acknowledged record
    // is intact after it.
    let (reconciler, report) = Reconciler::with_journal(fake, config(), &journal_path).unwrap();
    assert_eq!(report.replayed, 2);
    assert!(report.skipped_corrupt_lines.is_empty());
    let pending = reconciler.pending();
    assert_eq!(
        pending
            .iter()
            .map(|c| (c.reservation_id.as_str(), c.actual_micros))
            .collect::<Vec<_>>(),
        [("res-a", 100), ("res-b", 200)]
    );
}

// A rewrite whose post-rename directory fsync fails fences the journal off
// from acknowledgements (journal_error set); the next append's
// directory-fsync retry succeeds and lifts the fence, so that submit is
// acknowledged (Queued, not QueuedNotDurable) and its record replays after a
// crash.
#[test]
fn a_directory_fence_heals_on_the_next_append_retry() {
    let dir = tempfile::tempdir().unwrap();
    let journal_path = dir.path().join("late.journal");
    let script = Arc::new(FlakyScript::default());
    let fake = FakeLedger::new(vec![], None);
    let (reconciler, _report) = Reconciler::with_journal_fs(
        fake.clone(),
        config(),
        journal_path.clone(),
        FlakyFs {
            script: script.clone(),
        },
    )
    .unwrap();

    // One charge journals and settles, so the pass compacts (rewrites) the
    // journal.
    assert_eq!(
        reconciler.submit("res-a", 100, now()).unwrap(),
        SubmitOutcome::Queued
    );

    // The rewrite's post-rename directory fsync fails: the pass reports it
    // and the journal is fenced off from acknowledgements.
    script.set_fail_sync_dir(true);
    let report = reconciler.run_once(now());
    assert_eq!(report.settled, 1);
    assert_eq!(report.still_pending, 0);
    let error = report
        .journal_error
        .expect("a failed directory fsync must be reported");
    assert!(error.contains("directory"), "got {error}");

    // The next append retries the directory fsync first; that retry succeeds
    // (scripted) and lifts the fence, so the submit is acknowledged, not
    // QueuedNotDurable.
    script.set_fail_sync_dir(false);
    assert_eq!(
        reconciler.submit("res-b", 200, now()).unwrap(),
        SubmitOutcome::Queued
    );
    assert_eq!(reconciler.pending().len(), 1);
    assert_eq!(
        std::fs::read_to_string(&journal_path).unwrap(),
        format!("v1\tres-b\t200\t{}\n", now())
    );

    drop(reconciler); // simulated crash

    // Reopen with the production filesystem and replay: the healed submit's
    // record survives.
    let (reconciler, report) = Reconciler::with_journal(fake, config(), &journal_path).unwrap();
    assert_eq!(report.replayed, 1);
    assert!(report.skipped_corrupt_lines.is_empty());
    let pending = reconciler.pending();
    assert_eq!(pending.len(), 1);
    assert_eq!(pending[0].reservation_id, "res-b");
    assert_eq!(pending[0].actual_micros, 200);
}
