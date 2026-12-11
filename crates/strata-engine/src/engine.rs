//! The async [`Engine`] handle and its dedicated writer thread.

use std::path::Path;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, PoisonError, RwLock, RwLockReadGuard};
use std::time::Instant;

use bytes::Bytes;
use strata_wal::{Lsn, Wal, WalError, WalOptions};
use tokio::sync::{mpsc, oneshot};
use tokio::task::JoinHandle;

use crate::batch::WriteBatch;
use crate::command::{Command, Mutation};
use crate::config::{EngineConfig, SyncPolicy};
use crate::error::{EngineError, Result};
use crate::snapshot::SnapshotStore;
use crate::state::{Applied, StateMachine};

const WAL_DIR: &str = "wal";
const SNAPSHOT_DIR: &str = "snapshots";
const MIN_RECORD_LIMIT: usize = 64 * 1024 * 1024;

/// Result of [`Engine::compare_and_swap`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CasOutcome {
    /// The current value matched and was replaced.
    Swapped {
        /// LSN at which the swap was logged.
        lsn: Lsn,
    },
    /// The current value differed; nothing changed. The attempt is still
    /// logged (and consumes an LSN) so that replay is deterministic.
    Mismatch {
        /// LSN at which the attempt was logged.
        lsn: Lsn,
        /// The value observed at that LSN.
        current: Option<Bytes>,
    },
}

impl CasOutcome {
    /// Returns `true` for [`CasOutcome::Swapped`].
    #[must_use]
    pub fn is_swapped(&self) -> bool {
        matches!(self, CasOutcome::Swapped { .. })
    }

    /// The LSN at which the attempt was logged.
    #[must_use]
    pub fn lsn(&self) -> Lsn {
        match self {
            CasOutcome::Swapped { lsn } | CasOutcome::Mismatch { lsn, .. } => *lsn,
        }
    }
}

/// Summary of a completed checkpoint.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct CheckpointInfo {
    /// Last LSN reflected in the snapshot.
    pub lsn: Lsn,
    /// Number of keys in the snapshot.
    pub entries: usize,
    /// Size of the snapshot file.
    pub bytes: u64,
    /// WAL segments deleted as a result.
    pub segments_removed: usize,
}

/// Point-in-time engine counters. See [`Engine::stats`].
#[derive(Debug, Clone, Default, PartialEq, Eq)]
#[non_exhaustive]
pub struct EngineStats {
    /// LSN of the last command applied to the in-memory state.
    pub applied_lsn: Lsn,
    /// Highest LSN known to be on stable storage.
    pub durable_lsn: Lsn,
    /// Number of live keys.
    pub keys: usize,
    /// Approximate bytes of live keys plus values.
    pub data_bytes: usize,
    /// Group commits performed.
    pub commits: u64,
    /// Records appended to the WAL.
    pub records: u64,
    /// Bytes of payload appended to the WAL.
    pub bytes_appended: u64,
    /// `fdatasync` calls issued.
    pub syncs: u64,
    /// Checkpoints completed.
    pub checkpoints: u64,
    /// Records replayed from the WAL during open.
    pub replayed: u64,
}

#[derive(Debug, Default)]
struct Counters {
    durable_lsn: AtomicU64,
    commits: AtomicU64,
    records: AtomicU64,
    bytes_appended: AtomicU64,
    syncs: AtomicU64,
    checkpoints: AtomicU64,
    replayed: AtomicU64,
}

type Reply<T> = oneshot::Sender<Result<T>>;

struct WriteRequest {
    command: Command,
    encoded: Vec<u8>,
    reply: Reply<(Lsn, Applied)>,
}

enum Message {
    Write(WriteRequest),
    Sync(Reply<Lsn>),
    Checkpoint(Reply<CheckpointInfo>),
    /// Periodic sync under [`SyncPolicy::Interval`].
    Tick,
    Shutdown(Reply<()>),
}

/// A handle to an open storage engine.
///
/// `Engine` is cheap to clone; all clones share one engine. It is `Send +
/// Sync` and intended to be shared across Tokio tasks.
///
/// # Architecture
///
/// All mutations funnel through a bounded queue into a single writer running
/// on a dedicated blocking thread, which owns the [`Wal`] exclusively. The
/// writer drains up to [`EngineConfig::max_batch`] queued writes, appends
/// them with one `write(2)`, syncs once according to the [`SyncPolicy`],
/// applies them to the in-memory state machine under a short write lock,
/// and only then replies to each caller. This is classic *group commit*:
/// throughput scales with concurrency because one `fdatasync` covers many
/// writes.
///
/// Reads take a shared lock on the state and never touch the disk or the
/// queue.
///
/// # Guarantees
///
/// * **Write-ahead:** a mutation is visible to readers only after its record
///   has been appended to the log (and, under [`SyncPolicy::Always`],
///   synced).
/// * **Linearizable single-key operations:** every write is assigned a unique
///   LSN, applied in LSN order, and acknowledged after it is visible; a read
///   that starts after a write is acknowledged observes it.
/// * **Atomic batches:** a [`WriteBatch`] is logged as one record, so after a
///   crash either all of it or none of it is present.
/// * **Deterministic replay:** the state after recovery equals the state
///   produced by applying the recovered log prefix, including the outcomes of
///   compare-and-swap.
#[derive(Clone)]
pub struct Engine {
    inner: Arc<Inner>,
}

struct Inner {
    tx: mpsc::Sender<Message>,
    state: Arc<RwLock<StateMachine>>,
    counters: Arc<Counters>,
    config: EngineConfig,
    record_limit: usize,
    writer: Mutex<Option<JoinHandle<()>>>,
    ticker: Option<JoinHandle<()>>,
}

impl Drop for Inner {
    fn drop(&mut self) {
        if let Some(t) = &self.ticker {
            t.abort();
        }
    }
}

impl std::fmt::Debug for Engine {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Engine")
            .field("dir", &self.inner.config.dir)
            .field("applied_lsn", &self.applied_lsn())
            .finish_non_exhaustive()
    }
}

impl Engine {
    /// Opens the engine stored in `config.dir`, creating it if necessary, and
    /// runs recovery: load the newest valid snapshot, then replay the log from
    /// the following LSN.
    ///
    /// Must be called from within a Tokio runtime. Recovery runs on the
    /// blocking pool.
    ///
    /// # Errors
    ///
    /// Fails on invalid configuration, I/O errors, or on-disk corruption that
    /// recovery cannot repair.
    pub async fn open(config: EngineConfig) -> Result<Engine> {
        config.validate().map_err(EngineError::InvalidArgument)?;
        let record_limit = config
            .max_key_bytes
            .saturating_add(config.max_value_bytes)
            .saturating_add(64)
            .max(MIN_RECORD_LIMIT)
            .min(u32::MAX as usize);

        let recover_cfg = config.clone();
        let recovered = tokio::task::spawn_blocking(move || recover(&recover_cfg, record_limit))
            .await
            .map_err(|e| EngineError::Recovery(format!("recovery task failed: {e}")))??;

        let Recovered {
            wal,
            state,
            snapshots,
            replayed,
        } = recovered;

        let counters = Arc::new(Counters::default());
        counters
            .durable_lsn
            .store(wal.durable_lsn().get(), Ordering::Release);
        counters.replayed.store(replayed, Ordering::Relaxed);

        let state = Arc::new(RwLock::new(state));
        let (tx, rx) = mpsc::channel(config.queue_depth);

        let writer = Writer {
            wal,
            snapshots,
            state: Arc::clone(&state),
            counters: Arc::clone(&counters),
            sync_policy: config.sync_policy,
            max_batch: config.max_batch,
            checkpoint_every: config.checkpoint_every,
            snapshots_to_retain: config.snapshots_to_retain,
            since_checkpoint: replayed,
            halted: None,
        };
        let writer = tokio::task::spawn_blocking(move || writer.run(rx));

        let ticker = match config.sync_policy {
            SyncPolicy::Interval(period) => Some(spawn_ticker(tx.downgrade(), period)),
            SyncPolicy::Always | SyncPolicy::Never => None,
        };

        tracing::info!(
            dir = %config.dir.display(),
            applied_lsn = %state.read().unwrap_or_else(PoisonError::into_inner).applied_lsn(),
            replayed,
            "engine opened"
        );

        Ok(Engine {
            inner: Arc::new(Inner {
                tx,
                state,
                counters,
                config,
                record_limit,
                writer: Mutex::new(Some(writer)),
                ticker,
            }),
        })
    }

    /// Returns the value stored under `key`.
    #[must_use]
    pub fn get(&self, key: &[u8]) -> Option<Bytes> {
        self.read_state().get(key)
    }

    /// Returns up to `limit` entries whose keys start with `prefix`, in key
    /// order, as of a single consistent point in time.
    #[must_use]
    pub fn scan_prefix(&self, prefix: &[u8], limit: usize) -> Vec<(Bytes, Bytes)> {
        self.read_state().scan_prefix(prefix, limit)
    }

    /// Number of live keys.
    #[must_use]
    pub fn len(&self) -> usize {
        self.read_state().len()
    }

    /// Returns `true` if the engine holds no keys.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// LSN of the last command applied to the visible state.
    #[must_use]
    pub fn applied_lsn(&self) -> Lsn {
        self.read_state().applied_lsn()
    }

    /// Stores `value` under `key` and returns the LSN of the write.
    ///
    /// # Errors
    ///
    /// See [`EngineError`]; in particular, a storage error leaves the outcome
    /// unknown.
    pub async fn put(&self, key: impl Into<Bytes>, value: impl Into<Bytes>) -> Result<Lsn> {
        self.write(WriteBatch::new().put(key, value)).await
    }

    /// Removes `key` (a no-op if absent) and returns the LSN of the write.
    ///
    /// # Errors
    ///
    /// As for [`put`](Engine::put).
    pub async fn delete(&self, key: impl Into<Bytes>) -> Result<Lsn> {
        self.write(WriteBatch::new().delete(key)).await
    }

    /// Applies every mutation in `batch` atomically and returns the batch's
    /// LSN.
    ///
    /// # Errors
    ///
    /// Rejects empty batches and oversized keys, values, or batches with
    /// [`EngineError::InvalidArgument`]; otherwise as for
    /// [`put`](Engine::put).
    pub async fn write(&self, batch: WriteBatch) -> Result<Lsn> {
        let mutations = batch.into_mutations();
        if mutations.is_empty() {
            return Err(EngineError::InvalidArgument("empty write batch".into()));
        }
        for m in &mutations {
            self.check_key(m.key())?;
            if let Mutation::Put { value, .. } = m {
                self.check_value(value)?;
            }
        }
        let (lsn, _) = self.submit(Command::Write(mutations)).await?;
        Ok(lsn)
    }

    /// Atomically replaces the value of `key` with `new` if and only if its
    /// current value equals `expected`.
    ///
    /// `expected: None` means "the key must be absent"; `new: None` deletes
    /// the key on success.
    ///
    /// # Errors
    ///
    /// As for [`put`](Engine::put). A mismatch is not an error; it is reported
    /// as [`CasOutcome::Mismatch`].
    pub async fn compare_and_swap(
        &self,
        key: impl Into<Bytes>,
        expected: Option<Bytes>,
        new: Option<Bytes>,
    ) -> Result<CasOutcome> {
        let key = key.into();
        self.check_key(&key)?;
        if let Some(v) = &new {
            self.check_value(v)?;
        }
        let (lsn, applied) = self
            .submit(Command::CompareAndSwap { key, expected, new })
            .await?;
        Ok(match applied {
            Applied::Ok => CasOutcome::Swapped { lsn },
            Applied::CasMismatch { current } => CasOutcome::Mismatch { lsn, current },
        })
    }

    /// Forces every acknowledged write to stable storage and returns the
    /// durable LSN. Useful under [`SyncPolicy::Interval`] or
    /// [`SyncPolicy::Never`].
    ///
    /// # Errors
    ///
    /// Returns a storage error if the sync fails (which halts the engine).
    pub async fn sync(&self) -> Result<Lsn> {
        self.request(Message::Sync).await
    }

    /// Writes a snapshot of the current state, prunes old snapshots, and
    /// deletes WAL segments no longer needed for recovery.
    ///
    /// The writer is paused while the snapshot file is written, so writes
    /// queue up (but are not lost) during a checkpoint.
    ///
    /// # Errors
    ///
    /// Returns an I/O error if the snapshot cannot be written. A failed
    /// checkpoint does not halt the engine and can be retried.
    pub async fn checkpoint(&self) -> Result<CheckpointInfo> {
        self.request(Message::Checkpoint).await
    }

    /// Returns a snapshot of the engine's counters.
    #[must_use]
    pub fn stats(&self) -> EngineStats {
        let (applied_lsn, keys, data_bytes) = {
            let s = self.read_state();
            (s.applied_lsn(), s.len(), s.data_bytes())
        };
        let c = &self.inner.counters;
        EngineStats {
            applied_lsn,
            durable_lsn: Lsn::new(c.durable_lsn.load(Ordering::Acquire)),
            keys,
            data_bytes,
            commits: c.commits.load(Ordering::Relaxed),
            records: c.records.load(Ordering::Relaxed),
            bytes_appended: c.bytes_appended.load(Ordering::Relaxed),
            syncs: c.syncs.load(Ordering::Relaxed),
            checkpoints: c.checkpoints.load(Ordering::Relaxed),
            replayed: c.replayed.load(Ordering::Relaxed),
        }
    }

    /// The configuration the engine was opened with.
    #[must_use]
    pub fn config(&self) -> &EngineConfig {
        &self.inner.config
    }

    /// Data directory of this engine.
    #[must_use]
    pub fn dir(&self) -> &Path {
        &self.inner.config.dir
    }

    /// Shuts the engine down: drains queued writes, performs a final sync,
    /// and waits for the writer thread to exit.
    ///
    /// Idempotent. After `close`, every operation on any clone returns
    /// [`EngineError::Closed`] (reads keep returning the final state).
    ///
    /// Dropping the last clone without calling `close` also shuts the writer
    /// down, but in the background and without reporting errors.
    ///
    /// # Errors
    ///
    /// Returns the error from the final sync, if any.
    pub async fn close(&self) -> Result<()> {
        let result = match self.request(Message::Shutdown).await {
            Ok(()) | Err(EngineError::Closed) => Ok(()),
            Err(e) => Err(e),
        };
        let handle = self
            .inner
            .writer
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .take();
        if let Some(handle) = handle {
            if let Err(e) = handle.await {
                tracing::error!(error = %e, "writer thread panicked");
                return Err(EngineError::Halted("writer thread panicked".into()));
            }
        }
        if let Some(t) = &self.inner.ticker {
            t.abort();
        }
        result
    }

    fn read_state(&self) -> RwLockReadGuard<'_, StateMachine> {
        // The writer never panics while holding the lock (apply is
        // infallible), so a poisoned lock can only follow a bug elsewhere in
        // the writer; the state itself is still consistent.
        self.inner
            .state
            .read()
            .unwrap_or_else(PoisonError::into_inner)
    }

    fn check_key(&self, key: &[u8]) -> Result<()> {
        if key.is_empty() {
            return Err(EngineError::InvalidArgument("key must not be empty".into()));
        }
        if key.len() > self.inner.config.max_key_bytes {
            return Err(EngineError::InvalidArgument(format!(
                "key of {} bytes exceeds limit of {}",
                key.len(),
                self.inner.config.max_key_bytes
            )));
        }
        Ok(())
    }

    fn check_value(&self, value: &[u8]) -> Result<()> {
        if value.len() > self.inner.config.max_value_bytes {
            return Err(EngineError::InvalidArgument(format!(
                "value of {} bytes exceeds limit of {}",
                value.len(),
                self.inner.config.max_value_bytes
            )));
        }
        Ok(())
    }

    async fn submit(&self, command: Command) -> Result<(Lsn, Applied)> {
        // Encode on the caller's task so the single writer thread only does
        // I/O and state application.
        let encoded = command.encode();
        if encoded.len() > self.inner.record_limit {
            return Err(EngineError::InvalidArgument(format!(
                "encoded command of {} bytes exceeds record limit of {}",
                encoded.len(),
                self.inner.record_limit
            )));
        }
        self.request(|reply| {
            Message::Write(WriteRequest {
                command,
                encoded,
                reply,
            })
        })
        .await
    }

    async fn request<T>(&self, make: impl FnOnce(Reply<T>) -> Message) -> Result<T> {
        let (reply, rx) = oneshot::channel();
        self.inner
            .tx
            .send(make(reply))
            .await
            .map_err(|_| EngineError::Closed)?;
        rx.await.map_err(|_| EngineError::Closed)?
    }
}

fn spawn_ticker(tx: mpsc::WeakSender<Message>, period: std::time::Duration) -> JoinHandle<()> {
    tokio::spawn(async move {
        let mut interval = tokio::time::interval(period);
        interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        interval.tick().await;
        loop {
            interval.tick().await;
            let Some(tx) = tx.upgrade() else { break };
            // Never block on a full queue: the writer is busy and will sync
            // on its own schedule.
            if let Err(mpsc::error::TrySendError::Closed(_)) = tx.try_send(Message::Tick) {
                break;
            }
        }
    })
}

struct Recovered {
    wal: Wal,
    state: StateMachine,
    snapshots: SnapshotStore,
    replayed: u64,
}

fn recover(config: &EngineConfig, record_limit: usize) -> Result<Recovered> {
    let snapshots = SnapshotStore::open(config.dir.join(SNAPSHOT_DIR))?;
    let mut state = match snapshots.load_latest()? {
        Some(s) => {
            tracing::info!(lsn = %s.lsn, keys = s.map.len(), "loaded snapshot");
            StateMachine::from_snapshot(s.lsn, s.map)
        }
        None => StateMachine::default(),
    };
    let start = state.applied_lsn().next();

    let wal_opts = WalOptions {
        max_segment_bytes: config.segment_bytes,
        max_record_bytes: u32::try_from(record_limit).unwrap_or(u32::MAX),
        recovery: config.recovery,
        initial_lsn: start,
    };
    let (wal, report) = Wal::open(config.dir.join(WAL_DIR), wal_opts)?;
    if report.truncated_bytes > 0 {
        tracing::warn!(bytes = report.truncated_bytes, "discarded torn WAL tail");
    }

    if wal.next_lsn() < start {
        return Err(EngineError::Recovery(format!(
            "snapshot covers LSN {} but the log ends at {}",
            state.applied_lsn(),
            wal.last_lsn()
        )));
    }
    let iter = wal.iter_from(start).map_err(|e| match e {
        WalError::Truncated { requested, oldest } => EngineError::Recovery(format!(
            "log no longer contains LSN {requested} (oldest is {oldest}) and no snapshot covers it"
        )),
        other => other.into(),
    })?;

    let mut replayed = 0u64;
    for record in iter {
        let record = record?;
        let cmd =
            Command::decode(Bytes::from(record.payload)).map_err(|source| EngineError::Codec {
                lsn: record.lsn.get(),
                source,
            })?;
        state.apply(record.lsn, &cmd);
        replayed += 1;
    }
    Ok(Recovered {
        wal,
        state,
        snapshots,
        replayed,
    })
}

/// The single owner of the WAL. Runs on a blocking thread.
struct Writer {
    wal: Wal,
    snapshots: SnapshotStore,
    state: Arc<RwLock<StateMachine>>,
    counters: Arc<Counters>,
    sync_policy: SyncPolicy,
    max_batch: usize,
    checkpoint_every: Option<u64>,
    snapshots_to_retain: usize,
    since_checkpoint: u64,
    /// Set after a storage failure; all further mutations are refused.
    halted: Option<Arc<str>>,
}

impl Writer {
    fn run(mut self, mut rx: mpsc::Receiver<Message>) {
        let mut deferred: Option<Message> = None;
        let mut batch: Vec<WriteRequest> = Vec::with_capacity(self.max_batch);
        loop {
            let msg = match deferred.take() {
                Some(m) => m,
                None => match rx.blocking_recv() {
                    Some(m) => m,
                    None => {
                        // Every handle was dropped without `close`.
                        if let Err(e) = self.sync() {
                            tracing::error!(error = %e, "final sync failed");
                        }
                        return;
                    }
                },
            };
            match msg {
                Message::Write(first) => {
                    batch.push(first);
                    // Greedily fold in whatever else is already queued, but
                    // never reorder around a non-write message.
                    while batch.len() < self.max_batch {
                        match rx.try_recv() {
                            Ok(Message::Write(w)) => batch.push(w),
                            Ok(other) => {
                                deferred = Some(other);
                                break;
                            }
                            Err(_) => break,
                        }
                    }
                    self.commit(&mut batch);
                }
                Message::Sync(reply) => {
                    let _ = reply.send(self.sync());
                }
                Message::Checkpoint(reply) => {
                    let _ = reply.send(self.checkpoint());
                }
                Message::Tick => {
                    if let Err(e) = self.sync() {
                        tracing::error!(error = %e, "periodic sync failed");
                    }
                }
                Message::Shutdown(reply) => {
                    rx.close();
                    // Drain writes that were queued before the shutdown so
                    // their callers get a definite answer.
                    while let Ok(m) = rx.try_recv() {
                        match m {
                            Message::Write(w) => batch.push(w),
                            Message::Sync(r) => {
                                let _ = r.send(Err(EngineError::Closed));
                            }
                            Message::Checkpoint(r) => {
                                let _ = r.send(Err(EngineError::Closed));
                            }
                            Message::Shutdown(r) => {
                                let _ = r.send(Ok(()));
                            }
                            Message::Tick => {}
                        }
                    }
                    if !batch.is_empty() {
                        self.commit(&mut batch);
                    }
                    let result = self.sync().map(|_| ());
                    tracing::info!(lsn = %self.wal.last_lsn(), "engine closed");
                    let _ = reply.send(result);
                    return;
                }
            }
        }
    }

    fn commit(&mut self, batch: &mut Vec<WriteRequest>) {
        if let Some(reason) = &self.halted {
            for req in batch.drain(..) {
                let _ = req.reply.send(Err(EngineError::Halted(Arc::clone(reason))));
            }
            return;
        }

        let first = match self.wal.append_batch(batch.iter().map(|r| &r.encoded)) {
            Ok(lsn) => lsn,
            Err(e) => return self.fail_batch(batch, e),
        };
        let bytes: usize = batch.iter().map(|r| r.encoded.len()).sum();
        let n = batch.len() as u64;

        if self.sync_policy == SyncPolicy::Always {
            if let Err(e) = self.sync() {
                for req in batch.drain(..) {
                    let _ = req.reply.send(Err(e.clone()));
                }
                return;
            }
        }

        let mut results = Vec::with_capacity(batch.len());
        {
            let mut state = self.state.write().unwrap_or_else(PoisonError::into_inner);
            let mut lsn = first;
            for req in batch.iter() {
                results.push((lsn, state.apply(lsn, &req.command)));
                lsn = lsn.next();
            }
        }
        // Publish counters before acknowledging, so a caller that observes its
        // write acknowledged also observes it in `stats()`.
        let c = &self.counters;
        c.commits.fetch_add(1, Ordering::Relaxed);
        c.records.fetch_add(n, Ordering::Relaxed);
        c.bytes_appended.fetch_add(bytes as u64, Ordering::Relaxed);

        // Reply outside the lock so woken callers can read immediately.
        for (req, result) in batch.drain(..).zip(results) {
            let _ = req.reply.send(Ok(result));
        }

        self.since_checkpoint += n;
        if let Some(every) = self.checkpoint_every {
            if self.since_checkpoint >= every {
                if let Err(e) = self.checkpoint() {
                    tracing::error!(error = %e, "automatic checkpoint failed");
                }
            }
        }
    }

    fn fail_batch(&mut self, batch: &mut Vec<WriteRequest>, e: WalError) {
        let err: EngineError = e.into();
        if self.wal.is_poisoned() {
            self.halt(&err);
        }
        for req in batch.drain(..) {
            let _ = req.reply.send(Err(err.clone()));
        }
    }

    fn halt(&mut self, err: &EngineError) {
        tracing::error!(error = %err, "halting writer after storage failure");
        self.halted = Some(Arc::from(err.to_string()));
    }

    fn sync(&mut self) -> Result<Lsn> {
        if let Some(reason) = &self.halted {
            return Err(EngineError::Halted(Arc::clone(reason)));
        }
        if self.wal.durable_lsn() == self.wal.last_lsn() {
            return Ok(self.wal.durable_lsn());
        }
        match self.wal.sync() {
            Ok(lsn) => {
                self.counters.syncs.fetch_add(1, Ordering::Relaxed);
                self.counters
                    .durable_lsn
                    .store(lsn.get(), Ordering::Release);
                Ok(lsn)
            }
            Err(e) => {
                let err: EngineError = e.into();
                self.halt(&err);
                Err(err)
            }
        }
    }

    fn checkpoint(&mut self) -> Result<CheckpointInfo> {
        // The snapshot must never be ahead of the durable log, otherwise a
        // crash could leave a snapshot whose LSN the WAL cannot continue from.
        self.sync()?;
        let (lsn, map) = {
            let state = self.state.read().unwrap_or_else(PoisonError::into_inner);
            (state.applied_lsn(), state.map_snapshot())
        };
        let started = Instant::now();
        let written = self.snapshots.write(lsn, &map)?;
        let oldest_kept = self
            .snapshots
            .retain(self.snapshots_to_retain)?
            .unwrap_or(lsn);
        let segments_removed = self.wal.truncate_prefix(oldest_kept.next())?;

        self.since_checkpoint = 0;
        self.counters.checkpoints.fetch_add(1, Ordering::Relaxed);
        tracing::info!(
            %lsn,
            entries = map.len(),
            bytes = written.bytes,
            segments_removed,
            elapsed_ms = started.elapsed().as_millis() as u64,
            "checkpoint complete"
        );
        Ok(CheckpointInfo {
            lsn,
            entries: map.len(),
            bytes: written.bytes,
            segments_removed,
        })
    }
}
