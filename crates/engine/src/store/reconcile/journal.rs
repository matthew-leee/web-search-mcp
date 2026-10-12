//! Durable on-disk journal for queued late charges (the crash-safety half of
//! reconciliation).
//!
//! Why a journal file *separate from the SQLite ledger*: deferred charges
//! exist precisely because a ledger write failed, so anything that depends on
//! that same store to remember the charge would fail with it. The journal is a
//! plain append-only text file with an atomic-replace compaction step; it can
//! be written (and fsynced) even while the ledger database is unusable.
//!
//! Crash-safety contract, enforced by [`JournalSink`] and its callers:
//!
//! - **fsync before ack.** [`JournalSink::append`] only returns once the record
//!   is durable, and `Reconciler::submit` appends *before* admitting the charge
//!   into memory and acknowledging it. A crash after the ack can therefore
//!   never lose a provider-reported amount.
//! - **Idempotent replay.** One record per line; replay is deduplicated by
//!   reservation id (first entry wins) and [`crate::store::ledger::Ledger`]
//!   settlement is first-settlement-wins, so replaying a journal that a crash
//!   interrupted at any point either re-admits a charge (good: it is retried)
//!   or re-presents an already settled one (counted `already_settled`, never
//!   double-recorded). This is also why a failed compaction can safely leave
//!   the old journal in place: extra lines are deduped or counted as
//!   `already_settled`, never double-charged.
//! - **Never panic on input.** Corrupt or unknown-version lines are skipped
//!   and reported with their line number and a reason; the raw line is never
//!   echoed into reports (it is untrusted input and may be huge or contain
//!   control characters).
//! - **A partial append can never swallow a later record.** Before every
//!   append the current file length is remembered; if the write (or its
//!   fsync) fails, the appended bytes are cut back to that length. If they
//!   cannot be cut (the truncation itself fails), the next append first
//!   writes a `\n`, terminating the torn prefix as its own corrupt line —
//!   replay skips and reports it — so the acknowledged record after it
//!   survives.
//! - **Directory entries are durable before ack (Unix).** Opening the journal
//!   and every compaction rename fsync the parent directory before anything
//!   is acknowledged: records fsynced into an inode whose directory entry can
//!   vanish on a power cut are not durable, and this engine must never
//!   acknowledge a charge it cannot recover. A journal whose directory fsync
//!   fails is refused (open fails) or fenced off from further acks until its
//!   directory is durable again. On non-Unix there is no portable directory
//!   fsync, so this guarantee is weakened to process-crash safety there (the
//!   record fsyncs still apply).
//!
//! Record format, one per line, UTF-8, `\n`-terminated:
//!
//! ```text
//! v1\t<reservation_id>\t<actual_micros>\t<queued_at_unix>\n
//! ```
//!
//! Reservation ids containing a field separator (tab, CR or LF) or empty ids
//! are rejected at [`Reconciler::submit`](super::Reconciler::submit) so every
//! record is exactly four fields. Retry bookkeeping (`attempts`,
//! `last_error`) is process-local and deliberately not journaled.

use std::collections::HashSet;
use std::fmt::Debug;
use std::fs::{File, OpenOptions};
use std::io::Write;
use std::path::{Path, PathBuf};

use super::LateCharge;
use crate::store::ledger::Micros;

/// Record format version written (and the only version understood) by this
/// build. An unknown version line is skipped and reported, never guessed at.
const RECORD_VERSION: &str = "v1";

/// The durable store a [`Reconciler`](super::Reconciler) writes late charges
/// through.
///
/// Private to [`reconcile`](super): the only implementation is
/// [`FileJournal`], plus a failure-injecting fake in the unit tests (which
/// cannot make `write(2)` fail deterministically as an unprivileged user).
///
/// Both methods return an already-formatted error message (with the path in
/// it) instead of `io::Error` so callers can report it verbatim in
/// [`MaintenanceReport::journal_error`](super::MaintenanceReport::journal_error)
/// or [`SubmitOutcome::QueuedNotDurable`](super::SubmitOutcome::QueuedNotDurable).
pub(super) trait JournalSink: Debug + Send + 'static {
    /// Append one record line and make it durable (`sync_data`) before
    /// returning. The caller only acknowledges the charge after this returns
    /// `Ok` (fsync-before-ack). On `Err` the journal is left as if the record
    /// was never appended — a partial write is cut back or terminated so it
    /// can never glue a later record onto it — and the caller must not treat
    /// the charge as durable (it stays in memory regardless).
    fn append(&mut self, line: &str) -> Result<(), String>;

    /// Atomically replace the journal with exactly `lines`, in order, durable.
    ///
    /// All-or-nothing on `Err` *before the replace*: the previous journal
    /// contents are then still intact and still replayable (that is what
    /// makes replay idempotent after a failed compaction). The one `Err`
    /// *after* the replace is a failed parent-directory fsync: the new
    /// contents are live but their directory entry is not power-loss durable,
    /// which the implementation reports here and remembers — every later
    /// [`append`](Self::append) refuses to acknowledge until the directory is
    /// fsynced successfully again.
    fn rewrite(&mut self, lines: &[String]) -> Result<(), String>;
}

/// The raw file-handle operations journal durability needs.
///
/// A private seam over [`std::fs::File`] so the failure paths that decide
/// whether a charge may be acknowledged (a write that lands only a prefix, a
/// truncation that fails, an fsync that fails) can be injected
/// deterministically in tests: an unprivileged process cannot make `write(2)`
/// fail on demand. Errors are bare messages; [`FileJournal`] adds the path
/// context.
pub(super) trait JournalFile: Debug + Send + 'static {
    /// Append every byte of `bytes`, or fail having appended an unspecified
    /// prefix of them (real `write(2)`/`write_all` semantics: on `Err` the
    /// tail of `bytes` is definitely missing, its head maybe present).
    fn write_all(&mut self, bytes: &[u8]) -> Result<(), String>;

    /// Flush file data to stable storage (`fsync`).
    fn sync_data(&mut self) -> Result<(), String>;

    /// Current file length; remembered before every append so a failed one
    /// can be cut back out.
    fn len(&self) -> Result<u64, String>;

    /// Truncate to `len` bytes: the rollback half of a failed append.
    fn set_len(&mut self, len: u64) -> Result<(), String>;
}

/// The path-level filesystem operations a journal needs, with the same
/// injectability rationale as [`JournalFile`].
pub(super) trait JournalFs: Debug + Send + 'static {
    /// Open file handle type ( [`std::fs::File`] in production).
    type File: JournalFile;

    /// The whole file at `path`; an absent file reads as empty (the journal
    /// simply replays nothing).
    fn read(&mut self, path: &Path) -> Result<Vec<u8>, String>;

    /// Open `path` for append, creating it if needed.
    fn open_append(&mut self, path: &Path) -> Result<Self::File, String>;

    /// Create (and truncate) `path` for writing: the compaction temp file.
    fn create(&mut self, path: &Path) -> Result<Self::File, String>;

    /// Replace `to` with `from`: the atomic compaction step.
    fn rename(&mut self, from: &Path, to: &Path) -> Result<(), String>;

    /// Make a *directory* entry durable (fsync of `dir`) after a create or a
    /// rename. Unix: `fsync(2)` on the directory. Non-Unix: a no-op that
    /// always succeeds — there is no portable directory fsync, so create and
    /// rename durability is then only guaranteed against a process crash,
    /// never against a power cut.
    fn sync_dir(&mut self, dir: &Path) -> Result<(), String>;
}

/// Production [`JournalFs`] over `std::fs`.
#[derive(Debug)]
pub(super) struct FsIo;

impl JournalFile for File {
    fn write_all(&mut self, bytes: &[u8]) -> Result<(), String> {
        Write::write_all(self, bytes).map_err(|err| err.to_string())
    }

    fn sync_data(&mut self) -> Result<(), String> {
        File::sync_data(self).map_err(|err| err.to_string())
    }

    fn len(&self) -> Result<u64, String> {
        self.metadata()
            .map(|meta| meta.len())
            .map_err(|err| err.to_string())
    }

    fn set_len(&mut self, len: u64) -> Result<(), String> {
        File::set_len(self, len).map_err(|err| err.to_string())
    }
}

impl JournalFs for FsIo {
    type File = File;

    fn read(&mut self, path: &Path) -> Result<Vec<u8>, String> {
        match std::fs::read(path) {
            Ok(bytes) => Ok(bytes),
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => Ok(Vec::new()),
            Err(err) => Err(err.to_string()),
        }
    }

    fn open_append(&mut self, path: &Path) -> Result<Self::File, String> {
        OpenOptions::new()
            .create(true)
            .append(true)
            .open(path)
            .map_err(|err| err.to_string())
    }

    fn create(&mut self, path: &Path) -> Result<Self::File, String> {
        File::create(path).map_err(|err| err.to_string())
    }

    fn rename(&mut self, from: &Path, to: &Path) -> Result<(), String> {
        std::fs::rename(from, to).map_err(|err| err.to_string())
    }

    #[cfg(unix)]
    fn sync_dir(&mut self, dir: &Path) -> Result<(), String> {
        // Opening a directory read-only and fsyncing it is the portable Unix
        // way to persist a create/rename in that directory.
        File::open(dir)
            .and_then(|dir| dir.sync_all())
            .map_err(|err| err.to_string())
    }

    #[cfg(not(unix))]
    fn sync_dir(&mut self, _dir: &Path) -> Result<(), String> {
        // No portable directory fsync on Windows; the guarantee is then
        // process-crash only (see the [`JournalFs::sync_dir`] docs).
        Ok(())
    }
}

/// The real journal: an append-only file compacted by atomic rename.
///
/// The append handle always refers to the *current* journal inode: compaction
/// opens its append handle on the temp file **before** renaming it into place,
/// so a later append cannot land in a stale, already-replaced file.
///
/// `F` is the filesystem seam ([`FsIo`] in production, a failure-injecting
/// fake in the tests): every durability-critical step goes through it so the
/// failure paths are deterministic under test.
#[derive(Debug)]
pub(super) struct FileJournal<F: JournalFs = FsIo> {
    /// Journal path; compaction writes `<path>.tmp` next to it.
    path: PathBuf,
    /// Open append handle on the current journal file.
    file: F::File,
    /// Filesystem seam for the path-level operations (create/rename/dir fsync).
    fs: F,
    /// Set when a failed append left torn bytes that could not be cut out;
    /// the next append then writes a `\n` first, terminating the torn prefix
    /// as its own corrupt line (skipped and reported at replay) instead of
    /// gluing an acknowledged record onto it.
    needs_separator: bool,
    /// Set when the journal's directory entry is not known durable (a create
    /// or rename whose parent-directory fsync failed). While set, every
    /// append writes and fsyncs the record but returns `Err`, so the caller
    /// cannot acknowledge a charge that a power cut could still lose with the
    /// directory entry.
    dir_unsynced: bool,
}

impl<F: JournalFs> FileJournal<F> {
    /// Open (creating if needed) the journal at `path` and return it together
    /// with the bytes already recorded in it, for replay. An absent file is
    /// not an error: it simply replays nothing.
    ///
    /// The parent directory is fsynced before this returns — for **every**
    /// open, not just a fresh create, and a failure there fails the open. Why
    /// always: a create whose directory fsync failed leaves the file visible
    /// to later opens but its directory entry unpersisted; syncing only on
    /// create would then skip the sync forever and the exact loss this module
    /// exists to prevent (acknowledged records in an inode whose entry vanishes
    /// on a power cut) would return. The same reasoning heals a compaction
    /// rename whose fsync failed in a previous run.
    pub(super) fn open(mut fs: F, path: PathBuf) -> Result<(Self, Vec<u8>), String> {
        let recorded = fs
            .read(&path)
            .map_err(|err| format!("cannot read journal {}: {err}", path.display()))?;
        let mut file = fs
            .open_append(&path)
            .map_err(|err| format!("cannot open journal {} for append: {err}", path.display()))?;
        // A crash mid-append can leave a torn last line without its `\n`.
        // Terminate it now: otherwise the next record would be glued onto the
        // torn bytes and replay would discard that *acknowledged* record as
        // corrupt. The torn line itself was never acknowledged (append fsyncs
        // before ack) and is skipped and reported at replay.
        if recorded.last().is_some_and(|&byte| byte != b'\n') {
            file.write_all(b"\n")
                .and_then(|()| file.sync_data())
                .map_err(|err| {
                    format!(
                        "cannot terminate torn journal tail {}: {err}",
                        path.display()
                    )
                })?;
        }
        fs.sync_dir(parent_dir(&path)).map_err(|err| {
            format!(
                "cannot fsync the parent directory of journal {}: {err}",
                path.display()
            )
        })?;
        Ok((
            Self {
                path,
                file,
                fs,
                needs_separator: false,
                dir_unsynced: false,
            },
            recorded,
        ))
    }

    /// Cut a failed append's bytes back to `previous_len`. Returns true when
    /// the truncation is visible to this process (the tail is exactly what it
    /// was before the append). `previous_len == None` (the length could not
    /// even be read) counts as not rolled back: nothing can be cut. The
    /// truncation's own fsync is best-effort: a power cut that un-persists it
    /// can only resurrect a *torn tail*, which [`FileJournal::open`]
    /// terminates on the next start.
    fn roll_back_append(&mut self, previous_len: Option<u64>) -> bool {
        let Some(previous_len) = previous_len else {
            return false;
        };
        if self.file.set_len(previous_len).is_err() {
            return false;
        }
        let _ = self.file.sync_data();
        true
    }
}

impl<F: JournalFs> JournalSink for FileJournal<F> {
    fn append(&mut self, line: &str) -> Result<(), String> {
        // While the journal's directory entry is not known durable (a failed
        // compaction fsync), retry that fsync first: a success re-enables
        // acknowledgements from this append on; a failure keeps the flag and
        // this append is written but refused an ack below.
        if self.dir_unsynced && self.fs.sync_dir(parent_dir(&self.path)).is_ok() {
            self.dir_unsynced = false;
        }
        // If a previous append left torn bytes that could not be cut out,
        // start with `\n`: that terminates the prefix as its own (corrupt)
        // line — replay skips and reports it — instead of letting this
        // acknowledged record be glued onto it and lost with it.
        let mut bytes = Vec::with_capacity(line.len() + 1);
        if self.needs_separator {
            bytes.push(b'\n');
        }
        bytes.extend_from_slice(line.as_bytes());
        let previous_len = self.file.len().ok();
        // On ANY write/sync failure the appended bytes are cut back to the
        // pre-append length, so a torn prefix can never swallow a later
        // record. A failed append still returns Err (QueuedNotDurable
        // upstream): nothing was acknowledged.
        if let Err(err) = self.file.write_all(&bytes) {
            if !self.roll_back_append(previous_len) {
                // The partial bytes could not be cut, so the tail may end in
                // a torn prefix: let the next append terminate it. One corner
                // over-sets the flag (a partial write that landed exactly the
                // separator byte), costing one extra blank line reported at
                // replay — never a charge.
                self.needs_separator = true;
            }
            return Err(format!(
                "journal {} append failed: {err}",
                self.path.display()
            ));
        }
        if let Err(err) = self.file.sync_data() {
            if !self.roll_back_append(previous_len) {
                // The complete record (including any separator) is in the
                // file and its tail is a full line: nothing to terminate.
                self.needs_separator = false;
            }
            return Err(format!(
                "journal {} append failed: {err}",
                self.path.display()
            ));
        }
        self.needs_separator = false;
        if self.dir_unsynced {
            // The record is written and fsynced (so the *process* keeps it)
            // but its directory entry is not power-loss durable: refuse the
            // ack so the caller reports QueuedNotDurable. The charge stays in
            // memory either way.
            return Err(format!(
                "journal {} record was written but not acknowledged: its parent directory is not fsynced",
                self.path.display()
            ));
        }
        Ok(())
    }

    fn rewrite(&mut self, lines: &[String]) -> Result<(), String> {
        // Compaction is write-temp + fsync + rename: a crash at any point
        // leaves either the old journal (still complete) or the new one
        // (exactly the still-pending entries). If any step fails here before
        // the rename the old journal is untouched and still replayable, which
        // is safe because replay is idempotent (see the module docs).
        let tmp = tmp_path(&self.path);
        let mut fresh = self
            .fs
            .create(&tmp)
            .map_err(|err| format!("cannot create journal temp {}: {err}", tmp.display()))?;
        for line in lines {
            fresh
                .write_all(line.as_bytes())
                .map_err(|err| format!("cannot write journal temp {}: {err}", tmp.display()))?;
        }
        fresh
            .sync_data()
            .map_err(|err| format!("cannot sync journal temp {}: {err}", tmp.display()))?;
        // Open the append handle on the temp file before the rename so it
        // follows the inode into the live path; self.file is swapped only
        // after the rename succeeds.
        let appended = self.fs.open_append(&tmp).map_err(|err| {
            format!(
                "cannot reopen journal temp {} for append: {err}",
                tmp.display()
            )
        })?;
        self.fs
            .rename(&tmp, &self.path)
            .map_err(|err| format!("cannot replace journal {}: {err}", self.path.display()))?;
        self.file = appended;
        // The replaced journal is exactly complete, newline-terminated lines:
        // whatever a failed append left behind is gone with the rename.
        self.needs_separator = false;
        // The rename is only power-loss durable once its directory entry is
        // fsynced. On failure the new journal is in place but its directory
        // entry can still vanish on a power cut, so this is an Err (reported
        // as `journal_error`) AND every later append is refused an ack until a
        // directory fsync succeeds again — a later successful rewrite, or the
        // retry at the start of the next append.
        match self.fs.sync_dir(parent_dir(&self.path)) {
            Ok(()) => {
                self.dir_unsynced = false;
                Ok(())
            }
            Err(err) => {
                self.dir_unsynced = true;
                Err(format!(
                    "journal {} was replaced but its parent directory fsync failed: {err}",
                    self.path.display()
                ))
            }
        }
    }
}

/// Format one charge as a journal record line (including its `\n`).
///
/// # Panics
///
/// Never: the caller guarantees the id has no tab/CR/LF
/// ([`Reconciler::submit`](super::Reconciler::submit) rejects those), so the
/// line always has exactly four fields.
pub(super) fn format_record(charge: &LateCharge) -> String {
    format!(
        "{}\t{}\t{}\t{}\n",
        RECORD_VERSION, charge.reservation_id, charge.actual_micros, charge.queued_at_unix
    )
}

/// Parse journal bytes into replayable entries and per-line skip reports.
///
/// - Deduplicated by reservation id, **first entry wins** (later duplicate
///   lines are ignored, not reported: they are valid records, just
///   redundant). Entries are returned in file order.
/// - Corrupt or unknown-version lines are skipped and reported as
///   `line <n>: <reason>`; the raw line is never echoed (it is untrusted
///   input). A trailing `\r` is tolerated (CRLF-tampered files) but any other
///   stray CR inside a field makes the line corrupt.
/// - Never panics; malformed input only ever produces skip reports.
pub(super) fn replay(recorded: &[u8]) -> (Vec<LateCharge>, Vec<String>) {
    let mut chunks: Vec<&[u8]> = recorded.split(|&byte| byte == b'\n').collect();
    // The chunk after a trailing newline is an artifact of the split, not a
    // line; an empty line anywhere else is real (and corrupt).
    if chunks.last().is_some_and(|chunk| chunk.is_empty()) {
        chunks.pop();
    }
    let mut entries: Vec<LateCharge> = Vec::new();
    let mut seen: HashSet<String> = HashSet::new();
    let mut skipped: Vec<String> = Vec::new();
    for (index, raw) in chunks.into_iter().enumerate() {
        let line_no = index + 1;
        // Tolerate CRLF line endings, but nothing else: a CR inside a field
        // still makes the line corrupt below.
        let raw = if raw.last() == Some(&b'\r') {
            &raw[..raw.len() - 1]
        } else {
            raw
        };
        let text = match std::str::from_utf8(raw) {
            Ok(text) => text,
            Err(_) => {
                skipped.push(format!("line {line_no}: not valid UTF-8"));
                continue;
            }
        };
        let fields: Vec<&str> = text.split('\t').collect();
        let [version, id, actual_micros, queued_at_unix]: [&str; 4] = match fields.as_slice() {
            [version, id, actual_micros, queued_at_unix] => {
                [*version, *id, *actual_micros, *queued_at_unix]
            }
            _ => {
                skipped.push(format!(
                    "line {line_no}: expected 4 tab-separated fields, found {}",
                    fields.len()
                ));
                continue;
            }
        };
        // Reasons below deliberately never echo the untrusted fields.
        if version != RECORD_VERSION {
            skipped.push(format!(
                "line {line_no}: unsupported journal version (expected {RECORD_VERSION})"
            ));
            continue;
        }
        if id.is_empty() || id.contains(['\t', '\r', '\n']) {
            skipped.push(format!(
                "line {line_no}: reservation id is empty or contains a field separator"
            ));
            continue;
        }
        let actual_micros: Micros = match actual_micros.parse() {
            Ok(value) if value >= 0 => value,
            Ok(_) => {
                skipped.push(format!("line {line_no}: actual_micros is negative"));
                continue;
            }
            Err(_) => {
                skipped.push(format!(
                    "line {line_no}: actual_micros is not a valid integer"
                ));
                continue;
            }
        };
        let queued_at_unix: i64 = match queued_at_unix.parse() {
            Ok(value) => value,
            Err(_) => {
                skipped.push(format!(
                    "line {line_no}: queued_at_unix is not a valid integer"
                ));
                continue;
            }
        };
        if !seen.insert(id.to_owned()) {
            continue; // duplicate id: the first entry wins
        }
        entries.push(LateCharge {
            reservation_id: id.to_owned(),
            actual_micros,
            queued_at_unix,
            attempts: 0,
            last_error: None,
        });
    }
    (entries, skipped)
}

/// The compaction temp name for `path`: `<path>.tmp`, as promised in
/// [`JournalSink::rewrite`].
fn tmp_path(path: &Path) -> PathBuf {
    let mut tmp = path.to_path_buf().into_os_string();
    tmp.push(".tmp");
    PathBuf::from(tmp)
}

/// The directory holding `path`, defaulting to `.` for bare file names.
fn parent_dir(path: &Path) -> &Path {
    match path.parent() {
        Some(parent) if !parent.as_os_str().is_empty() => parent,
        _ => Path::new("."),
    }
}
