//! A segmented, checksummed, append-only write-ahead log.
//!
//! `strata-wal` is the durability layer underneath
//! [`strata-engine`](https://docs.rs/strata-engine). It knows nothing about
//! keys or values: it stores opaque byte payloads, assigns each one a dense,
//! monotonically increasing [`Lsn`], and guarantees that after a crash the log
//! reopens to a *prefix* of what was appended, containing at least everything
//! that was [`sync`](Wal::sync)ed.
//!
//! # Layout
//!
//! A log is a directory of segment files named after the LSN of their first
//! record (`00000000000000000001.wal`, …). Only the newest segment is ever
//! written; older segments are *sealed* and immutable. See the `format`
//! module source for the exact byte layout.
//!
//! # Recovery model
//!
//! On [`Wal::open`] every segment is scanned and every record checksummed:
//!
//! * Sealed segments must be fully valid and contiguous. Any defect there is
//!   reported as [`WalError::Corruption`], because a sealed segment was synced
//!   before the next one was created and cannot contain a torn write.
//! * The newest segment may end in a torn write. Under the default
//!   [`RecoveryMode::TruncateTail`] the invalid suffix is cut off and the log
//!   continues from the last valid record.
//!
//! # Example
//!
//! ```
//! use strata_wal::{Lsn, Wal, WalOptions};
//!
//! # fn main() -> Result<(), strata_wal::WalError> {
//! let dir = tempfile::tempdir().unwrap();
//! let (mut wal, _report) = Wal::open(dir.path(), WalOptions::default())?;
//!
//! let first = wal.append(b"hello")?;
//! wal.append_batch([b"a".as_slice(), b"b".as_slice()])?;
//! wal.sync()?;
//! assert_eq!(first, Lsn::FIRST);
//! assert_eq!(wal.durable_lsn(), Lsn::new(3));
//!
//! let payloads: Vec<Vec<u8>> = wal
//!     .iter_from(Lsn::new(2))?
//!     .map(|r| r.map(|rec| rec.payload))
//!     .collect::<Result<_, _>>()?;
//! assert_eq!(payloads, vec![b"a".to_vec(), b"b".to_vec()]);
//! # Ok(())
//! # }
//! ```

#![forbid(unsafe_code)]
#![warn(missing_docs)]

mod error;
mod format;
mod iter;
mod lsn;
mod segment;
mod wal;

pub use error::{Result, WalError};
pub use iter::{Record, WalIter};
pub use lsn::Lsn;
pub use segment::sync_dir;
pub use wal::{RecoveryMode, RecoveryReport, Wal, WalOptions};
