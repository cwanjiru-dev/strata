//! Engine configuration.

use std::path::PathBuf;
use std::time::Duration;

use strata_wal::RecoveryMode;

/// When the writer forces the log to stable storage.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum SyncPolicy {
    /// `fdatasync` after every group commit, before acknowledging it.
    ///
    /// An acknowledged write survives power loss, and readers never observe a
    /// write that is not yet durable. Group commit amortises the sync across
    /// all writes that arrive while the previous sync is in flight.
    #[default]
    Always,
    /// Acknowledge once the write reaches the OS, and `fdatasync` at most
    /// every interval (and on shutdown).
    ///
    /// Up to one interval of acknowledged writes can be lost on power loss
    /// (but not on a process crash). Readers may observe writes that are not
    /// yet durable.
    Interval(Duration),
    /// Never sync explicitly except on checkpoint and shutdown; rely on the
    /// OS to write back dirty pages. Intended for tests and bulk loads.
    Never,
}

/// Configuration for [`Engine::open`](crate::Engine::open).
///
/// Construct with [`EngineConfig::new`] and adjust with the `with_*` methods:
///
/// ```
/// use std::time::Duration;
/// use strata_engine::{EngineConfig, SyncPolicy};
///
/// let config = EngineConfig::new("/var/lib/strata")
///     .with_sync_policy(SyncPolicy::Interval(Duration::from_millis(5)))
///     .with_checkpoint_every(Some(100_000));
/// assert_eq!(config.max_batch, 1024);
/// ```
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct EngineConfig {
    /// Data directory. The log lives in `dir/wal`, snapshots in
    /// `dir/snapshots`.
    pub dir: PathBuf,
    /// Durability policy.
    pub sync_policy: SyncPolicy,
    /// Maximum number of write requests folded into one group commit.
    pub max_batch: usize,
    /// Capacity of the request queue in front of the writer. When full,
    /// submitting a write waits, which propagates backpressure to callers.
    pub queue_depth: usize,
    /// Soft size limit for WAL segments.
    pub segment_bytes: u64,
    /// Take a checkpoint automatically after this many applied records.
    pub checkpoint_every: Option<u64>,
    /// Number of snapshots to keep. Keeping more than one lets recovery fall
    /// back to an older snapshot if the newest is damaged; the WAL is retained
    /// back to the oldest kept snapshot so that fallback is always possible.
    pub snapshots_to_retain: usize,
    /// Maximum key length in bytes. Empty keys are always rejected.
    pub max_key_bytes: usize,
    /// Maximum value length in bytes.
    pub max_value_bytes: usize,
    /// How the WAL treats a torn tail on open.
    pub recovery: RecoveryMode,
}

impl EngineConfig {
    /// Returns a configuration with production defaults rooted at `dir`.
    pub fn new(dir: impl Into<PathBuf>) -> Self {
        EngineConfig {
            dir: dir.into(),
            sync_policy: SyncPolicy::Always,
            max_batch: 1024,
            queue_depth: 4096,
            segment_bytes: 64 * 1024 * 1024,
            checkpoint_every: Some(1_000_000),
            snapshots_to_retain: 2,
            max_key_bytes: 4 * 1024,
            max_value_bytes: 4 * 1024 * 1024,
            recovery: RecoveryMode::TruncateTail,
        }
    }

    /// Sets the durability policy.
    #[must_use]
    pub fn with_sync_policy(mut self, policy: SyncPolicy) -> Self {
        self.sync_policy = policy;
        self
    }

    /// Sets the maximum group-commit size.
    #[must_use]
    pub fn with_max_batch(mut self, n: usize) -> Self {
        self.max_batch = n;
        self
    }

    /// Sets the request queue depth.
    #[must_use]
    pub fn with_queue_depth(mut self, n: usize) -> Self {
        self.queue_depth = n;
        self
    }

    /// Sets the WAL segment size.
    #[must_use]
    pub fn with_segment_bytes(mut self, n: u64) -> Self {
        self.segment_bytes = n;
        self
    }

    /// Sets (or disables) automatic checkpointing.
    #[must_use]
    pub fn with_checkpoint_every(mut self, records: Option<u64>) -> Self {
        self.checkpoint_every = records;
        self
    }

    /// Sets how many snapshots to retain.
    #[must_use]
    pub fn with_snapshots_to_retain(mut self, n: usize) -> Self {
        self.snapshots_to_retain = n;
        self
    }

    /// Sets key and value size limits.
    #[must_use]
    pub fn with_limits(mut self, max_key_bytes: usize, max_value_bytes: usize) -> Self {
        self.max_key_bytes = max_key_bytes;
        self.max_value_bytes = max_value_bytes;
        self
    }

    /// Sets the WAL recovery mode.
    #[must_use]
    pub fn with_recovery(mut self, mode: RecoveryMode) -> Self {
        self.recovery = mode;
        self
    }

    pub(crate) fn validate(&self) -> Result<(), String> {
        if self.max_batch == 0 {
            return Err("max_batch must be at least 1".into());
        }
        if self.queue_depth == 0 {
            return Err("queue_depth must be at least 1".into());
        }
        if self.snapshots_to_retain == 0 {
            return Err("snapshots_to_retain must be at least 1".into());
        }
        if self.checkpoint_every == Some(0) {
            return Err("checkpoint_every must be positive when set".into());
        }
        if self.max_key_bytes == 0 {
            return Err("max_key_bytes must be at least 1".into());
        }
        if let SyncPolicy::Interval(d) = self.sync_policy {
            if d.is_zero() {
                return Err("sync interval must be non-zero".into());
            }
        }
        // Every record must fit in the WAL's u32 length field, with room for
        // command framing.
        let max_record = self
            .max_key_bytes
            .saturating_add(self.max_value_bytes)
            .saturating_add(64);
        if u32::try_from(max_record).is_err() {
            return Err("key and value limits exceed the maximum WAL record size".into());
        }
        Ok(())
    }
}
