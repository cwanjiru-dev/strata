//! An async TCP front end for a Strata [`Engine`](strata_engine::Engine).
//!
//! The server speaks the [`strata_proto`] line protocol. Each accepted
//! connection runs on its own Tokio task and processes requests strictly in
//! order, so pipelined requests receive responses in the same order.
//!
//! # Resource limits
//!
//! * At most [`ServerConfig::max_connections`] concurrent connections; excess
//!   connections receive `ERR UNAVAILABLE` and are closed immediately rather
//!   than queueing in the kernel backlog.
//! * Request lines longer than [`ServerConfig::max_line_bytes`] are rejected
//!   and the connection is closed, bounding per-connection memory.
//! * Idle connections are closed after [`ServerConfig::idle_timeout`].
//! * `SCAN` results are capped at [`ServerConfig::max_scan`] entries.
//!
//! # Shutdown
//!
//! [`Server::run`] takes a shutdown future. When it resolves, the listener
//! stops accepting, every connection finishes the request it is processing
//! and closes, and `run` waits up to [`ServerConfig::shutdown_grace`] for
//! connections to drain before aborting stragglers. The engine is *not*
//! closed by the server, so the caller decides when to make the final sync.
//!
//! # Example
//!
//! ```no_run
//! use strata_engine::{Engine, EngineConfig};
//! use strata_server::{Server, ServerConfig};
//!
//! # async fn run() -> Result<(), Box<dyn std::error::Error>> {
//! let engine = Engine::open(EngineConfig::new("./data")).await?;
//! let server = Server::bind("127.0.0.1:7878", engine.clone(), ServerConfig::default()).await?;
//! server.run(async { tokio::signal::ctrl_c().await.ok(); }).await?;
//! engine.close().await?;
//! # Ok(())
//! # }
//! ```

#![forbid(unsafe_code)]
#![warn(missing_docs)]

mod connection;
mod server;

pub use server::{Server, ServerConfig, ServerError};
