//! Error types for the write-ahead log.

use std::io;
use std::path::PathBuf;

use crate::Lsn;

/// Convenience alias for results returned by this crate.
pub type Result<T, E = WalError> = std::result::Result<T, E>;

/// Errors produced by the write-ahead log.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum WalError {
    /// An underlying I/O operation failed.
    #[error("I/O error on {path}: {source}")]
    Io {
        /// File or directory the operation targeted.
        path: PathBuf,
        /// The originating error.
        #[source]
        source: io::Error,
    },

    /// On-disk data failed validation in a position where it cannot be
    /// explained by a torn write (for example, inside a sealed segment).
    #[error("corruption in {path} at byte {offset}: {reason}")]
    Corruption {
        /// Segment file containing the corrupt data.
        path: PathBuf,
        /// Byte offset of the first invalid byte.
        offset: u64,
        /// Human-readable description of the failed check.
        reason: String,
    },

    /// A record payload exceeded [`WalOptions::max_record_bytes`](crate::WalOptions::max_record_bytes).
    #[error("record of {len} bytes exceeds the configured maximum of {max} bytes")]
    RecordTooLarge {
        /// Size of the rejected payload.
        len: usize,
        /// Configured limit.
        max: u32,
    },

    /// A read was requested for an LSN that has already been removed by
    /// [`Wal::truncate_prefix`](crate::Wal::truncate_prefix).
    #[error("LSN {requested} has been truncated; oldest retained LSN is {oldest}")]
    Truncated {
        /// The LSN that was requested.
        requested: Lsn,
        /// The oldest LSN still present in the log.
        oldest: Lsn,
    },

    /// A read was requested for an LSN beyond the end of the log.
    #[error("LSN {requested} is beyond the end of the log (next LSN is {next})")]
    OutOfRange {
        /// The LSN that was requested.
        requested: Lsn,
        /// The LSN that will be assigned to the next appended record.
        next: Lsn,
    },

    /// A previous write or sync failed, leaving the on-disk state unknown.
    ///
    /// After a failed `write(2)` or `fsync(2)` the kernel may have dropped
    /// dirty pages, so retrying can silently lose data. The log therefore
    /// refuses all further mutations until it is reopened, which re-runs
    /// recovery against what actually reached the disk.
    #[error("the log is poisoned by an earlier I/O failure and must be reopened")]
    Poisoned,

    /// The supplied options are inconsistent.
    #[error("invalid WAL options: {0}")]
    InvalidOptions(&'static str),
}

impl WalError {
    pub(crate) fn io(path: impl Into<PathBuf>, source: io::Error) -> Self {
        WalError::Io {
            path: path.into(),
            source,
        }
    }

    pub(crate) fn corruption(
        path: impl Into<PathBuf>,
        offset: u64,
        reason: impl Into<String>,
    ) -> Self {
        WalError::Corruption {
            path: path.into(),
            offset,
            reason: reason.into(),
        }
    }

    /// Returns `true` if this error indicates on-disk corruption.
    #[must_use]
    pub fn is_corruption(&self) -> bool {
        matches!(self, WalError::Corruption { .. })
    }
}
