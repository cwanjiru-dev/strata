//! An async, crash-safe, ordered key-value state machine.
//!
//! `strata-engine` layers a deterministic key-value state machine over
//! [`strata_wal`]. Every mutation is encoded as a [`Command`], appended to the
//! write-ahead log, and only then applied to an in-memory ordered map. On
//! restart the newest valid snapshot is loaded and the log is replayed from
//! the following LSN, reproducing the exact pre-crash state.
//!
//! # Example
//!
//! ```
//! use strata_engine::{CasOutcome, Engine, EngineConfig};
//!
//! # #[tokio::main(flavor = "current_thread")]
//! # async fn main() -> Result<(), strata_engine::EngineError> {
//! let dir = tempfile::tempdir().unwrap();
//! let engine = Engine::open(EngineConfig::new(dir.path())).await?;
//!
//! engine.put("greeting", "hello").await?;
//! assert_eq!(engine.get(b"greeting").as_deref(), Some(&b"hello"[..]));
//!
//! // Optimistic concurrency: only succeeds if the value is unchanged.
//! let outcome = engine
//!     .compare_and_swap("greeting", Some("hello".into()), Some("hi".into()))
//!     .await?;
//! assert!(outcome.is_swapped());
//!
//! engine.close().await?;
//!
//! // Everything acknowledged before close is recovered on reopen.
//! let engine = Engine::open(EngineConfig::new(dir.path())).await?;
//! assert_eq!(engine.get(b"greeting").as_deref(), Some(&b"hi"[..]));
//! # engine.close().await
//! # }
//! ```
//!
//! # Concurrency model
//!
//! See [`Engine`] for the full list of guarantees. In short: one dedicated
//! writer thread owns the log and performs group commit; any number of tasks
//! may submit writes concurrently and read without blocking on I/O.
//!
//! # Feature map
//!
//! | Concern                   | Where                                   |
//! |---------------------------|-----------------------------------------|
//! | Durability policy         | [`SyncPolicy`]                          |
//! | Atomic multi-key writes   | [`WriteBatch`]                          |
//! | Optimistic concurrency    | [`Engine::compare_and_swap`]            |
//! | Log compaction            | [`Engine::checkpoint`], auto-checkpoint |
//! | Observability             | [`Engine::stats`], `tracing` spans      |

#![forbid(unsafe_code)]
#![warn(missing_docs)]

mod batch;
mod command;
mod config;
mod engine;
mod error;
mod snapshot;
mod state;

pub use batch::WriteBatch;
pub use command::{CodecError, Command, Mutation};
pub use config::{EngineConfig, SyncPolicy};
pub use engine::{CasOutcome, CheckpointInfo, Engine, EngineStats};
pub use error::{EngineError, Result};
pub use strata_wal::{Lsn, RecoveryMode};
