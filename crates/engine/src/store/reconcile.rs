//! Reservation expiry and late-charge reconciliation (the daemon's maintenance
//! jobs, task T2).
//!
//! The engine daemon owns two recurring jobs over the durable
//! [`Ledger`](crate::store::ledger::Ledger), both driven by
//! [`Reconciler::run_once`]:
//!
//! - **Late charges.** When the paid gate's settlement write failed but the
//!   provider reported a real charge ([`Settlement::Deferred`]), the charge is
//!   *deferred*, not lost: [`Reconciler::submit_deferred`] queues it here and
//!   every `run_once` pass retries it until the ledger records the real amount.
//! - **Reservation expiry.** `open` rows older than a configured age are aged
//!   out to `expired`, so an abandoned or crashed attempt stops looking like a
//!   live in-flight request while still counting at its `max_cost` estimate
//!   until a late settlement reports the real charge (expiry shrinks nothing on
//!   the books; see [`Ledger::expire_open_older_than`]).
//!
//! Why this module is shaped the way it is:
//!
//! - **A queued charge is never silently lost.** Retries keep every charge that
//!   might still succeed and hand anything hopeless back in
//!   [`MaintenanceReport::dropped`], because a quiet drop could hide real
//!   provider spend that the books then never record. The optional durable
//!   journal ([`Reconciler::with_journal`]) additionally survives a process
//!   crash: the queue is memory, the journal is disk, and the journal is
//!   written (and fsynced) *before* the charge is acknowledged.
//! - **Capacity and deduplication cover the whole pass, not just the queue.**
//!   A `run_once` pass moves the batch into an *in-flight* set while it
//!   processes it, and [`submit`](Self::submit) counts and deduplicates against
//!   queued **and** in-flight entries under one mutex. Without that, an empty
//!   queue mid-pass would admit a second capacity-sized batch per failed pass
//!   (unbounded memory growth) and a duplicate reservation id could be charged
//!   twice.
//! - **One maintenance pass at a time.** Concurrent `run_once` calls serialize
//!   on a dedicated pass lock, so two passes can never process conflicting
//!   amounts or race the queue.
//! - **Retry before expiry.** A `run_once` pass settles queued charges *first*
//!   and expires rows afterwards, so a known actual is recorded on the books
//!   sooner instead of the row aging out at its estimate.
//!   [`Ledger::settle_by_id`] settles `expired` rows too, so this ordering is
//!   about the books being right sooner, not about correctness.
//! - **The state mutex is not held across ledger calls.** `run_once` takes the
//!   batch out of the queue, calls the ledger without the lock, then re-inserts
//!   retries in front of anything submitted meanwhile. A slow SQLite write can
//!   therefore never block `submit`. (The journal's fsync does run inside the
//!   admission critical section — fsync-before-ack requires it.)
//! - **Integer micro-USD ([`Micros`]) only**, like the ledger: the amounts here
//!   are the same money and must never round.
//! - **Nothing panics on ledger errors.** An outage surfaces in
//!   [`MaintenanceReport`] (or a [`ReconcileError`] at submit time) so the
//!   daemon can log it and keep serving.

use std::collections::{HashMap, VecDeque};
use std::path::PathBuf;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use crate::paid::{PaidCallRecord, Settlement};
use crate::store::ledger::{Ledger, LedgerError, Micros, SettleReceipt};
use journal::{FileJournal, JournalSink};

/// The durable late-charge journal (record format, replay, atomic compaction).
mod journal;

/// Marker module sealing [`LedgerMaintenance`] to in-crate implementations.
///
/// Kept separate from [`sealed`](crate::store::ledger::sealed) so the two
/// traits are sealed independently: implementing one never grants the other.
pub(crate) mod sealed {
    /// Implemented only by the in-crate `LedgerMaintenance` implementations;
    /// an outside crate cannot name (or satisfy) this supertrait, so it cannot
    /// implement [`LedgerMaintenance`](super::LedgerMaintenance).
    pub trait Sealed {}
}

/// The ledger operations the maintenance jobs need, split out so retry and
/// expiry behavior can be tested against fakes (the same pattern as
/// [`BudgetLedger`](crate::store::ledger::BudgetLedger)).
///
/// Why this trait is safe: **it is sealed.** The `sealed::Sealed` supertrait is
/// implemented only for types inside this crate (the real [`Ledger`] and the
/// test fakes), all reviewed here, so no outside implementation can weaken
/// reconciliation — for example by silently reporting a failed settlement as
/// successful and hiding a lost charge. Both methods only ever *record*
/// reality; even a malicious in-crate fake cannot mint a
/// [`Reservation`](crate::store::ledger::Reservation) or move money.
///
/// ```compile_fail,E0277
/// use engine::store::ledger::{LedgerError, Micros, SettleReceipt};
/// use engine::store::reconcile::LedgerMaintenance;
///
/// struct Outside;
///
/// impl LedgerMaintenance for Outside {
///     fn settle_by_id(
///         &self,
///         _id: &str,
///         _actual_micros: Micros,
///         _now_unix: i64,
///     ) -> Result<SettleReceipt, LedgerError> {
///         unimplemented!()
///     }
///
///     fn expire_open_older_than(
///         &self,
///         _max_age_secs: i64,
///         _now_unix: i64,
///     ) -> Result<usize, LedgerError> {
///         unimplemented!()
///     }
/// }
///
/// fn main() {}
/// ```
pub trait LedgerMaintenance: sealed::Sealed + Send + Sync + 'static {
    /// Settle a reservation by id, recording the actual charge; see
    /// [`Ledger::settle_by_id`] (idempotent, first settlement wins, settles
    /// `open` and `expired` rows).
    fn settle_by_id(
        &self,
        id: &str,
        actual_micros: Micros,
        now_unix: i64,
    ) -> Result<SettleReceipt, LedgerError>;

    /// Age out `open` rows older than `max_age_secs`, returning how many; see
    /// [`Ledger::expire_open_older_than`].
    fn expire_open_older_than(
        &self,
        max_age_secs: i64,
        now_unix: i64,
    ) -> Result<usize, LedgerError>;
}

impl sealed::Sealed for Ledger {}

impl LedgerMaintenance for Ledger {
    fn settle_by_id(
        &self,
        id: &str,
        actual_micros: Micros,
        now_unix: i64,
    ) -> Result<SettleReceipt, LedgerError> {
        Ledger::settle_by_id(self, id, actual_micros, now_unix)
    }

    fn expire_open_older_than(
        &self,
        max_age_secs: i64,
        now_unix: i64,
    ) -> Result<usize, LedgerError> {
        Ledger::expire_open_older_than(self, max_age_secs, now_unix)
    }
}

/// Knobs for the two maintenance jobs.
///
/// Validated by [`Reconciler::new`] and [`Reconciler::with_journal`]: both
/// values must be strictly positive because their zero values are destructive
/// or self-defeating (see the constructors).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct MaintenanceConfig {
    /// Age in seconds after which an `open` reservation row is aged out to
    /// `expired` by [`Reconciler::run_once`].
    pub reservation_expiry_secs: i64,
    /// Maximum number of late charges [`Reconciler::submit`] will admit,
    /// counting queued **and** in-flight entries.
    pub late_charge_capacity: usize,
}

/// One provider-reported charge whose ledger settlement failed and is queued
/// for retry (the `Settlement::Deferred` case of the paid gate).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LateCharge {
    /// Reservation row to settle when the retry lands.
    pub reservation_id: String,
    /// Provider-reported charge to record, in micro-USD.
    pub actual_micros: Micros,
    /// Unix seconds (UTC) when the charge was first queued.
    pub queued_at_unix: i64,
    /// Failed retries so far; [`Reconciler::run_once`] counts one per attempt.
    pub attempts: u32,
    /// Ledger error message of the most recent failed retry, if any.
    pub last_error: Option<String>,
}

/// Result of admitting a late charge into the retry queue.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SubmitOutcome {
    /// The charge was queued for retry (and journaled, when a journal is
    /// configured).
    Queued,
    /// The charge was queued for retry in memory only: the journal
    /// append/fsync failed, or the journal's directory entry is not known
    /// durable, so a crash (or power cut) before the journal is repaired can
    /// still lose it. Callers must log `error` loudly.
    QueuedNotDurable {
        /// Journal error message that made the charge non-durable.
        error: String,
    },
    /// A charge for this reservation id was already queued or in flight; the
    /// amount admitted *first* stands and is reported here.
    AlreadyQueued {
        /// The amount kept from the first submission, in micro-USD.
        queued_micros: Micros,
    },
}

/// Errors from [`Reconciler::new`], [`Reconciler::with_journal`] and
/// [`Reconciler::submit`].
///
/// Every variant is a caller bug or a caller-visible refusal: nothing here
/// silently drops a charge or writes a wrong amount.
#[derive(Debug, thiserror::Error)]
pub enum ReconcileError {
    /// The late-charge queue is at [`MaintenanceConfig::late_charge_capacity`];
    /// nothing was queued (an unqueued charge is the caller's to resubmit, and
    /// resubmitting is safe: admission is idempotent per reservation id).
    #[error(
        "late-charge queue is full (capacity {capacity}): reservation {reservation_id} was not queued"
    )]
    QueueFull {
        /// Configured late-charge capacity.
        capacity: usize,
        /// Reservation id that could not be queued.
        reservation_id: String,
    },
    /// A money value is out of range (negative charge).
    #[error("invalid amount: {0}")]
    InvalidAmount(String),
    /// A non-money argument is malformed (empty reservation id, or an id
    /// containing a journal field separator: tab, CR or LF).
    #[error("invalid argument: {0}")]
    InvalidArgument(String),
    /// The [`MaintenanceConfig`] is unusable; no reconciler was built.
    #[error("invalid maintenance config: {0}")]
    InvalidConfig(String),
    /// The durable journal could not be opened or replayed
    /// ([`Reconciler::with_journal`]); no reconciler was built. This includes
    /// a journal whose directory entry could not be fsynced into place: a
    /// journal that is not durable is refused at startup rather than
    /// acknowledged against.
    #[error("late-charge journal failure: {0}")]
    Journal(String),
}

/// A queued late charge removed because retrying it can never succeed.
///
/// Callers must log these loudly: the provider reported real spend that the
/// books will not record, and a silent drop could hide a lost charge.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DroppedCharge {
    /// Reservation id that will never be settled by reconciliation.
    pub reservation_id: String,
    /// Reported charge that was not recorded, in micro-USD.
    pub actual_micros: Micros,
    /// Ledger error that made the retry hopeless.
    pub error: String,
}

/// What one [`Reconciler::run_once`] pass did.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MaintenanceReport {
    /// Charges recorded on their rows by this pass (first settlement landed).
    pub settled: usize,
    /// Charges whose rows were already settled (idempotent replay: the first
    /// recorded amount stands and the queued amount was not written).
    pub already_settled: usize,
    /// Charges dropped as hopeless this pass; see [`DroppedCharge`].
    pub dropped: Vec<DroppedCharge>,
    /// Charges still pending after this pass (queued plus any in flight; a
    /// serialized pass leaves nothing in flight at this point).
    pub still_pending: usize,
    /// Rows aged out to `expired` by this pass, or the ledger error message if
    /// expiry failed. An expiry failure never discards queued charges: it is
    /// reported here so the daemon can log and retry next pass.
    pub expired: Result<usize, String>,
    /// Why the journal compaction after this pass failed, when it did.
    ///
    /// Only set when a journal is configured and this pass removed entries
    /// (settled, already-settled or dropped). On a failure *before* the
    /// replace the old journal is kept, which is safe: replay is idempotent
    /// (ledger settlement is first-wins and an already-settled replay is
    /// counted `already_settled`, never double-recorded). On a
    /// parent-directory fsync failure the *new* journal is live but its
    /// directory entry can vanish on a power cut; the journal then refuses to
    /// acknowledge further appends ([`SubmitOutcome::QueuedNotDurable`]) until
    /// a later successful compaction or directory fsync makes it durable
    /// again. Callers must log it loudly.
    pub journal_error: Option<String>,
}

/// What [`Reconciler::with_journal`] found in a durable journal at startup.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReplayReport {
    /// Entries replayed into the queue, after deduplication (duplicate
    /// reservation ids: the first recorded entry wins).
    pub replayed: usize,
    /// `line <n>: <reason>` for every corrupt or unknown-version line that was
    /// skipped. The raw line content is never included: it is untrusted input.
    pub skipped_corrupt_lines: Vec<String>,
    /// True when replay admitted more entries than
    /// [`MaintenanceConfig::late_charge_capacity`]. Replay must never drop a
    /// journaled charge, so it admits everything regardless of capacity; this
    /// flag lets the daemon report the burst.
    pub over_capacity: bool,
}

/// Everything the state mutex protects: the retry queue, the entries a running
/// pass is processing, and the durable journal.
///
/// Queued and in-flight entries live under this one mutex on purpose: capacity
/// and duplicate checks must see both, or a `run_once` pass that has drained
/// the queue would let `submit` admit a second capacity-sized batch (unbounded
/// growth under persistent ledger failures) and re-admit a reservation id that
/// is being processed right now. The invariant is that every admitted charge
/// is in exactly one of `queue` and `in_flight` until it is settled or
/// dropped, so no accounting window can hide it.
///
/// The journal lives behind the same mutex for the same reason: the
/// append-before-admit and snapshot-before-compaction orderings are only
/// atomic if no submission can interleave, and the journal is a leaf (it takes
/// no other lock), so this can never deadlock. It does mean an fsync can make
/// `submit` and [`pending`](Reconciler::pending) wait briefly — deliberate:
/// fsync-before-ack is worth more here than microsecond latency on a
/// maintenance path.
#[derive(Debug, Default)]
struct State {
    /// Late charges awaiting settlement, oldest first.
    queue: VecDeque<LateCharge>,
    /// The batch the running `run_once` pass is processing, by reservation id.
    in_flight: HashMap<String, LateCharge>,
    /// Durable journal, when configured; see the [`journal`] module docs.
    journal: Option<Box<dyn JournalSink>>,
}

impl State {
    /// The admitted charge for `id`, whether queued or in flight (never both).
    fn find(&self, id: &str) -> Option<&LateCharge> {
        self.in_flight
            .get(id)
            .or_else(|| self.queue.iter().find(|c| c.reservation_id == id))
    }

    /// How many charges are admitted right now: capacity counts queued and
    /// in-flight entries together.
    fn admitted_count(&self) -> usize {
        self.queue.len() + self.in_flight.len()
    }

    /// Every admitted charge for [`Reconciler::pending`]: in-flight entries
    /// first (ordered by `queued_at_unix` then reservation id, since a map has
    /// no insertion order), then queued entries in FIFO order.
    fn pending(&self) -> Vec<LateCharge> {
        let mut in_flight: Vec<&LateCharge> = self.in_flight.values().collect();
        in_flight.sort_by(|a, b| {
            a.queued_at_unix
                .cmp(&b.queued_at_unix)
                .then_with(|| a.reservation_id.cmp(&b.reservation_id))
        });
        in_flight
            .into_iter()
            .chain(self.queue.iter())
            .cloned()
            .collect()
    }
}

/// Runs the daemon's reservation-expiry and late-charge jobs over a
/// [`Ledger`]-shaped store.
///
/// Share one reconciler behind `&self` (it is `Send + Sync` for any
/// `L: LedgerMaintenance`): `submit` is cheap and non-blocking relative to the
/// ledger, while [`run_once`](Self::run_once) is the blocking maintenance pass
/// the daemon schedules. Concurrent `run_once` calls serialize on an internal
/// pass lock (a second caller waits for the first pass to finish).
#[derive(Debug)]
pub struct Reconciler<L: LedgerMaintenance = Ledger> {
    /// Store whose rows are reconciled. Behind `Arc` because the daemon shares
    /// the same ledger with the paid gate (decision D3: one owner, one file).
    ledger: Arc<L>,
    /// Validated knobs for the two jobs.
    config: MaintenanceConfig,
    /// Queue + in-flight set + optional journal; see [`State`].
    state: Mutex<State>,
    /// Serializes whole `run_once` passes (held across the entire pass,
    /// including ledger calls). Separate from `state` on purpose: `submit`
    /// must stay responsive while a pass is settling charges.
    pass: Mutex<()>,
}

impl<L: LedgerMaintenance> Reconciler<L> {
    /// Build a memory-only reconciler over `ledger` with validated `config`.
    ///
    /// Memory-only means a crash before settlement loses the queued charges
    /// (the daemon logs its pending charges at shutdown to compensate); use
    /// [`with_journal`](Self::with_journal) where provider-reported amounts
    /// must survive a crash.
    ///
    /// Both knobs must be strictly positive, because their zero values are
    /// destructive or self-defeating:
    /// - `reservation_expiry_secs <= 0` would mean "expire every open row now"
    ///   to the ledger (it treats a non-positive max age as no lower bound),
    ///   aging out healthy in-flight attempts on every pass;
    /// - `late_charge_capacity == 0` would refuse every late charge, silently
    ///   discarding real provider spend from the books.
    pub fn new(ledger: Arc<L>, config: MaintenanceConfig) -> Result<Self, ReconcileError> {
        let config = validate_config(config)?;
        Ok(Self {
            ledger,
            config,
            state: Mutex::new(State::default()),
            pass: Mutex::new(()),
        })
    }

    /// Build a reconciler with a durable journal at `path`, replaying whatever
    /// a previous run recorded there into the queue.
    ///
    /// The journal is a plain text file **separate from the SQLite ledger** on
    /// purpose: deferred charges exist because a ledger write failed, so the
    /// memory of them must not depend on that store. See the [`journal`]
    /// module docs for the crash-safety contract (fsync before ack, idempotent
    /// replay).
    ///
    /// Replay rules:
    /// - every recorded entry is admitted, **even beyond
    ///   [`MaintenanceConfig::late_charge_capacity`]** (a journal is not
    ///   dropped on restart; [`ReplayReport::over_capacity`] reports the
    ///   burst);
    /// - duplicate reservation ids deduplicate, the first entry wins;
    /// - corrupt or unknown-version lines are skipped and reported in
    ///   [`ReplayReport::skipped_corrupt_lines`], never a panic and never a
    ///   hard failure — one bad line must not cost the good charges around it.
    ///
    /// # Errors
    ///
    /// [`ReconcileError::InvalidConfig`] for unusable knobs (no file is
    /// created), [`ReconcileError::Journal`] when the journal cannot be opened
    /// or read, or when its directory entry cannot be fsynced into place (a
    /// journal that is not durable is refused rather than acknowledged
    /// against). Corrupt *lines* are not an error: they are reported in the
    /// [`ReplayReport`].
    pub fn with_journal(
        ledger: Arc<L>,
        config: MaintenanceConfig,
        path: impl Into<PathBuf>,
    ) -> Result<(Self, ReplayReport), ReconcileError> {
        Self::with_journal_fs(ledger, config, path.into(), journal::FsIo)
    }

    /// [`with_journal`](Self::with_journal) with an injected filesystem seam.
    ///
    /// Production passes [`journal::FsIo`]; the unit tests pass a
    /// failure-injecting fake so write/truncation/directory-fsync failures are
    /// deterministic (an unprivileged process cannot make `write(2)` or
    /// `fsync(2)` fail on demand). The construction path is the same one
    /// either way, including the open-time directory fsync.
    fn with_journal_fs<F: journal::JournalFs>(
        ledger: Arc<L>,
        config: MaintenanceConfig,
        path: PathBuf,
        fs: F,
    ) -> Result<(Self, ReplayReport), ReconcileError> {
        let config = validate_config(config)?;
        let (journal, recorded) = FileJournal::open(fs, path).map_err(ReconcileError::Journal)?;
        let (queue, skipped_corrupt_lines) = journal::replay(&recorded);
        let over_capacity = queue.len() > config.late_charge_capacity;
        let replayed = queue.len();
        let reconciler = Self {
            ledger,
            config,
            state: Mutex::new(State {
                queue: queue.into_iter().collect(),
                in_flight: HashMap::new(),
                journal: Some(Box::new(journal)),
            }),
            pass: Mutex::new(()),
        };
        Ok((
            reconciler,
            ReplayReport {
                replayed,
                skipped_corrupt_lines,
                over_capacity,
            },
        ))
    }

    /// Queue a provider-reported charge for retry, for callers holding only the
    /// reservation id ([`submit_deferred`](Self::submit_deferred) is the paid
    /// gate's entry point).
    ///
    /// Admission rules, all fail-loud:
    /// - a **duplicate reservation id keeps the first amount** and reports it
    ///   as [`SubmitOutcome::AlreadyQueued`], mirroring the ledger's
    ///   first-settlement-wins rule: two reports for one attempt must never
    ///   turn into two entries (or two charges) on the books. The duplicate is
    ///   checked against queued **and in-flight** entries (a charge being
    ///   processed right now is still the standing amount) and before capacity
    ///   so a full queue still reports the standing amount instead of a
    ///   misleading [`ReconcileError::QueueFull`] — either way nothing new is
    ///   admitted;
    /// - an empty id is [`ReconcileError::InvalidArgument`], as is an id
    ///   containing a journal field separator (tab, CR or LF): those would
    ///   corrupt the one-record-per-line journal format. A negative amount is
    ///   [`ReconcileError::InvalidAmount`] (money is integer micro-USD and
    ///   never negative);
    /// - a full queue is [`ReconcileError::QueueFull`] and **nothing is
    ///   queued**: admission is all-or-nothing per call. Capacity counts
    ///   queued **and in-flight** entries, so a running `run_once` pass cannot
    ///   open a second capacity-sized admission window.
    ///
    /// With a journal configured ([`with_journal`](Self::with_journal)), the
    /// record is appended and fsynced **before** the charge is admitted and
    /// acknowledged (a crash right after this call returns must not lose a
    /// provider-reported amount). If that append fails, the charge is still
    /// admitted in memory — the running process must not lose it — and the
    /// outcome becomes [`SubmitOutcome::QueuedNotDurable`] so the caller can
    /// log the durability hole loudly; the next journal compaction (a
    /// `run_once` pass that removes entries) repairs the file.
    pub fn submit(
        &self,
        reservation_id: &str,
        actual_micros: Micros,
        now_unix: i64,
    ) -> Result<SubmitOutcome, ReconcileError> {
        if reservation_id.is_empty() {
            return Err(ReconcileError::InvalidArgument(
                "reservation_id must not be empty".to_owned(),
            ));
        }
        if reservation_id.contains(['\t', '\r', '\n']) {
            return Err(ReconcileError::InvalidArgument(
                "reservation_id must not contain a journal field separator (tab, CR or LF)"
                    .to_owned(),
            ));
        }
        if actual_micros < 0 {
            return Err(ReconcileError::InvalidAmount(format!(
                "actual_micros must be >= 0, got {actual_micros}"
            )));
        }
        let charge = LateCharge {
            reservation_id: reservation_id.to_owned(),
            actual_micros,
            queued_at_unix: now_unix,
            attempts: 0,
            last_error: None,
        };
        let mut state = self.lock_state();
        if let Some(queued) = state.find(reservation_id) {
            return Ok(SubmitOutcome::AlreadyQueued {
                queued_micros: queued.actual_micros,
            });
        }
        if state.admitted_count() >= self.config.late_charge_capacity {
            return Err(ReconcileError::QueueFull {
                capacity: self.config.late_charge_capacity,
                reservation_id: reservation_id.to_owned(),
            });
        }
        // fsync-before-ack: the record is durable before the charge is
        // admitted (and before the caller may treat it as safely queued). A
        // failure here is not an admission failure: the charge is still pushed
        // below, because the running process must not lose a charge the
        // provider has already reported.
        let outcome = match state.journal.as_mut() {
            Some(journal) => match journal.append(&journal::format_record(&charge)) {
                Ok(()) => SubmitOutcome::Queued,
                Err(error) => SubmitOutcome::QueuedNotDurable { error },
            },
            None => SubmitOutcome::Queued,
        };
        state.queue.push_back(charge);
        Ok(outcome)
    }

    /// Queue the reported charge of a paid attempt whose settlement was
    /// deferred, returning `Some` only for
    /// [`Settlement::Deferred`].
    ///
    /// Every other settlement state is already recorded on the books
    /// ([`Settlement::Settled`], [`Settlement::AlreadySettled`]), still
    /// legitimately open at its estimate ([`Settlement::Open`]), or awaiting a
    /// charge that has not been reported yet; queueing those would fabricate a
    /// charge the provider never reported. The deferral's ledger error string
    /// stays in the [`PaidCallRecord`] for the caller's log; `last_error` here
    /// tracks *retry* failures only.
    pub fn submit_deferred(
        &self,
        record: &PaidCallRecord,
        now_unix: i64,
    ) -> Result<Option<SubmitOutcome>, ReconcileError> {
        let Settlement::Deferred {
            reported_micros, ..
        } = &record.settlement
        else {
            return Ok(None);
        };
        let reported_micros = *reported_micros;
        self.submit(&record.reservation_id, reported_micros, now_unix)
            .map(Some)
    }

    /// Snapshot of every admitted late charge, for status and shutdown logging.
    ///
    /// Ordering: **in-flight entries first** (the batch the running
    /// [`run_once`](Self::run_once) pass is processing, ordered by
    /// `queued_at_unix` then reservation id), then queued entries in FIFO
    /// order. In-flight entries are included so a status check or a shutdown
    /// log can never hide a charge that is momentarily out of the queue.
    ///
    /// A snapshot, not a view: the queue keeps moving while the caller reads
    /// it, so this is for inspection and reporting, not accounting.
    pub fn pending(&self) -> Vec<LateCharge> {
        self.lock_state().pending()
    }

    /// Run one maintenance pass: retry every queued late charge, then age out
    /// old `open` rows, and report what happened.
    ///
    /// **This is blocking** (it makes synchronous SQLite calls): the daemon
    /// calls it from `spawn_blocking` (or a dedicated thread), never from
    /// async task context. **Concurrent calls serialize**: a pass lock is held
    /// for the whole pass, so a second caller waits instead of processing a
    /// conflicting (or duplicated) view of the queue.
    ///
    /// Pass order and why:
    /// 1. **Settle queued charges first, in FIFO order.** Settling before
    ///    expiry means a known actual lands on the books sooner instead of the
    ///    row sitting at its estimate until aged out.
    ///    [`Ledger::settle_by_id`] settles `expired` rows too, so this ordering
    ///    is about the books being right sooner, not about correctness.
    ///    - Success removes the charge: `settled` counts first settlements,
    ///      `already_settled` idempotent replays (the first recorded amount
    ///      stands; the queued amount is not written).
    ///    - A hopeless error ([`LedgerError::UnknownReservation`],
    ///      [`LedgerError::InvalidAmount`],
    ///      [`LedgerError::InvalidArgument`]) removes the charge into
    ///      [`MaintenanceReport::dropped`]: retrying can never succeed, and
    ///      callers must log the drop loudly so no spend disappears silently.
    ///    - Any other error (storage, corruption, durability, schema, ...) keeps
    ///      the charge queued with `attempts` incremented and `last_error` set:
    ///      [`Ledger::settle_by_id`] is idempotent and first-settlement-wins,
    ///      so a retry can never double-record and the next pass may succeed.
    /// 2. **Then expire old open rows** with
    ///    [`Ledger::expire_open_older_than`], reporting the count or the error
    ///    in [`MaintenanceReport::expired`]. An expiry failure is loud but
    ///    harmless to the queue: no queued charge is ever discarded because of
    ///    it.
    /// 3. `still_pending` is the number of admitted charges at the end of the
    ///    pass (queued plus in flight; a serialized pass leaves nothing in
    ///    flight).
    ///
    /// The state mutex is **not** held across ledger calls: the batch is moved
    /// into the in-flight set, settled without the lock, then retired from it
    /// while kept retries are re-inserted at the *front* of the queue in their
    /// original relative order (charges submitted while the pass ran stay
    /// behind them). Because submissions during the pass count in-flight
    /// entries against capacity, admissions stay bounded no matter how often
    /// retries fail, and re-inserting kept retries never drops anything on
    /// either side.
    ///
    /// With a journal, a pass that removed entries (settled, already-settled
    /// or dropped) compacts the journal to exactly the still-pending entries
    /// (temp file + fsync + atomic rename + parent-directory fsync; see the
    /// [`journal`] module docs). A compaction failure is reported in
    /// [`MaintenanceReport::journal_error`]: before the replace it keeps the
    /// old journal — replay is idempotent — and after it (a failed directory
    /// fsync) it keeps the new one but refuses to acknowledge further appends
    /// until the directory is durable again.
    pub fn run_once(&self, now_unix: i64) -> MaintenanceReport {
        // One pass at a time: held for the whole pass, including ledger calls
        // (a second caller waits; `submit` never takes this lock).
        let _pass = self.pass.lock().unwrap_or_else(PoisonError::into_inner);

        // Move the batch into the in-flight set so the ledger is called without
        // the state lock held and no admission window opens mid-pass (see
        // [`State`]). One short critical section for the move.
        let batch: Vec<LateCharge> = {
            let mut state = self.lock_state();
            let batch: Vec<LateCharge> = state.queue.drain(..).collect();
            for charge in &batch {
                state
                    .in_flight
                    .insert(charge.reservation_id.clone(), charge.clone());
            }
            batch
        };
        let batch_ids: Vec<String> = batch
            .iter()
            .map(|charge| charge.reservation_id.clone())
            .collect();

        let mut settled = 0;
        let mut already_settled = 0;
        let mut dropped = Vec::new();
        let mut kept = VecDeque::new();
        for mut charge in batch {
            match self
                .ledger
                .settle_by_id(&charge.reservation_id, charge.actual_micros, now_unix)
            {
                Ok(receipt) => {
                    if receipt.already_settled {
                        already_settled += 1;
                    } else {
                        settled += 1;
                    }
                }
                Err(err) if is_permanent_settle_error(&err) => {
                    dropped.push(DroppedCharge {
                        reservation_id: charge.reservation_id,
                        actual_micros: charge.actual_micros,
                        error: err.to_string(),
                    });
                }
                Err(err) => {
                    // Transient: keep the charge (saturating because a u32 of
                    // retries would take decades; wrap-around would lie about
                    // the retry count either way).
                    charge.attempts = charge.attempts.saturating_add(1);
                    charge.last_error = Some(err.to_string());
                    kept.push_back(charge);
                }
            }
        }

        // Retire the whole batch from the in-flight set and re-insert kept
        // retries at the front of the queue, preserving FIFO order among them;
        // submissions that arrived while the pass ran stay behind. One
        // critical section, so every admitted charge is in exactly one of the
        // two collections at every instant.
        {
            let mut state = self.lock_state();
            for id in &batch_ids {
                state.in_flight.remove(id);
            }
            for charge in kept.into_iter().rev() {
                state.queue.push_front(charge);
            }
        }

        // Expiry runs after settlement and never touches the queue, so its
        // failure cannot discard queued charges; it is reported loudly instead.
        let expired = self
            .ledger
            .expire_open_older_than(self.config.reservation_expiry_secs, now_unix)
            .map_err(|err| err.to_string());

        // End of pass: compact the journal to what is still pending (if this
        // pass removed anything) and count the remainder. The state lock spans
        // the compaction so no submission can append between the snapshot and
        // the atomic rename.
        let removed_any = settled + already_settled + dropped.len() > 0;
        let mut journal_error = None;
        let still_pending;
        {
            let mut state = self.lock_state();
            if removed_any && state.journal.is_some() {
                let lines: Vec<String> =
                    state.pending().iter().map(journal::format_record).collect();
                let journal = state.journal.as_mut().expect("checked above");
                if let Err(error) = journal.rewrite(&lines) {
                    journal_error = Some(error);
                }
            }
            still_pending = state.admitted_count();
        }

        MaintenanceReport {
            settled,
            already_settled,
            dropped,
            still_pending,
            expired,
            journal_error,
        }
    }

    /// The state (queue + in-flight + journal), tolerating a poisoned mutex: a
    /// panic between state updates leaves no half-applied ledger work here (the
    /// batch is either back in the queue or already reported), so recovering
    /// the guard keeps the daemon alive instead of failing every later
    /// submission. Same reasoning as [`Ledger`]'s connection lock.
    fn lock_state(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

/// Build a reconciler with an injected journal sink (the unit tests' hook: an
/// unprivileged process cannot make `write(2)` fail deterministically, so
/// journal write failures are injected through the private [`JournalSink`]
/// trait instead). Skips replay — the sink owns whatever it recorded.
#[cfg(test)]
impl<L: LedgerMaintenance> Reconciler<L> {
    fn with_journal_sink(
        ledger: Arc<L>,
        config: MaintenanceConfig,
        journal: impl JournalSink,
    ) -> Result<Self, ReconcileError> {
        let config = validate_config(config)?;
        Ok(Self {
            ledger,
            config,
            state: Mutex::new(State {
                queue: VecDeque::new(),
                in_flight: HashMap::new(),
                journal: Some(Box::new(journal)),
            }),
            pass: Mutex::new(()),
        })
    }
}

/// Check the maintenance knobs; see [`Reconciler::new`] for why zero values
/// are refused.
fn validate_config(config: MaintenanceConfig) -> Result<MaintenanceConfig, ReconcileError> {
    if config.reservation_expiry_secs <= 0 {
        return Err(ReconcileError::InvalidConfig(format!(
            "reservation_expiry_secs must be > 0, got {}: a non-positive max age would expire every open row on every pass",
            config.reservation_expiry_secs
        )));
    }
    if config.late_charge_capacity == 0 {
        return Err(ReconcileError::InvalidConfig(
            "late_charge_capacity must be > 0: a zero-capacity queue would refuse every late charge"
                .to_owned(),
        ));
    }
    Ok(config)
}

/// Whether a settle error can never succeed on a retry.
///
/// `UnknownReservation` means the row is gone (typo or pruned),
/// `InvalidAmount`/`InvalidArgument` are caller bugs: retrying writes nothing
/// new, so the charge is dropped loudly in [`MaintenanceReport::dropped`].
/// Everything else (storage, corruption, durability, schema, ...) is treated as
/// transient: [`Ledger::settle_by_id`] is idempotent and first-settlement-wins,
/// so retrying is always safe and may later succeed.
fn is_permanent_settle_error(err: &LedgerError) -> bool {
    matches!(
        err,
        LedgerError::UnknownReservation(_)
            | LedgerError::InvalidAmount(_)
            | LedgerError::InvalidArgument(_)
    )
}

#[cfg(test)]
mod tests;
