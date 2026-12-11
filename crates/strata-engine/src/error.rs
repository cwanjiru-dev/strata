//! Error types for the engine.

use std::io;
use std::path::PathBuf;
use std::sync::Arc;

use strata_wal::WalError;

use crate::command::CodecError;

/// Convenience alias for results returned by this crate.
pub type Result<T, E = EngineError> = std::result::Result<T, E>;

/// Errors returned by [`Engine`](crate::Engine) operations.
///
/// The type is `Clone` because a single storage failure during a group commit
/// must be reported to every caller in the batch; non-`Clone` sources are
/// shared behind an [`Arc`].
///
/// # Outcome of failed writes
///
/// When a write returns [`EngineError::Storage`] or [`EngineError::Halted`],
/// its outcome is *unknown*: the record may or may not have reached the disk
/// and may or may not be present after a restart. This is the same contract
/// every database gives for a failed commit; callers that need exactly-once
/// effects should make their writes idempotent or verify after reopening.
#[derive(Debug, Clone, thiserror::Error)]
#[non_exhaustive]
pub enum EngineError {
    /// The write-ahead log reported an error.
    #[error("storage error: {0}")]
    Storage(#[source] Arc<WalError>),

    /// A filesystem operation outside the WAL (snapshots, directories)
    /// failed.
    #[error("I/O error on {path}: {source}")]
    Io {
        /// Path involved in the failed operation.
        path: PathBuf,
        /// The originating error.
        #[source]
        source: Arc<io::Error>,
    },

    /// A snapshot file failed validation.
    #[error("corrupt snapshot {path}: {reason}")]
    CorruptSnapshot {
        /// The snapshot file.
        path: PathBuf,
        /// The failed check.
        reason: String,
    },

    /// A logged command could not be decoded during replay.
    #[error("undecodable command at LSN {lsn}: {source}")]
    Codec {
        /// LSN of the offending record.
        lsn: u64,
        /// The decoding failure.
        #[source]
        source: CodecError,
    },

    /// The on-disk state is internally inconsistent (for example, a snapshot
    /// is newer than the end of the log).
    #[error("recovery failed: {0}")]
    Recovery(String),

    /// The request was rejected before reaching the log.
    #[error("invalid argument: {0}")]
    InvalidArgument(String),

    /// The engine has been closed.
    #[error("engine is closed")]
    Closed,

    /// An earlier storage failure stopped the writer. The engine must be
    /// reopened, which re-runs recovery against what actually reached disk.
    #[error("engine halted after a storage failure: {0}")]
    Halted(Arc<str>),
}

impl From<WalError> for EngineError {
    fn from(e: WalError) -> Self {
        EngineError::Storage(Arc::new(e))
    }
}

impl EngineError {
    pub(crate) fn io(path: impl Into<PathBuf>, source: io::Error) -> Self {
        EngineError::Io {
            path: path.into(),
            source: Arc::new(source),
        }
    }

    /// Returns `true` if retrying the same request against the same engine
    /// can never succeed (the engine is closed or halted).
    #[must_use]
    pub fn is_terminal(&self) -> bool {
        matches!(self, EngineError::Closed | EngineError::Halted(_))
    }
}
