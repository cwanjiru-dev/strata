//! Listener, connection admission, and graceful shutdown.

use std::fmt;
use std::future::Future;
use std::io;
use std::net::SocketAddr;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;

use strata_engine::Engine;
use tokio::net::{TcpListener, ToSocketAddrs};
use tokio::sync::{watch, Semaphore};
use tokio::task::JoinSet;

use crate::connection;

/// Tunables for [`Server`].
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct ServerConfig {
    /// Maximum concurrently served connections.
    pub max_connections: usize,
    /// Maximum length of a request line, excluding the terminator.
    pub max_line_bytes: usize,
    /// Close connections that send nothing for this long. `None` disables.
    pub idle_timeout: Option<Duration>,
    /// Upper bound on entries returned by a single `SCAN`.
    pub max_scan: usize,
    /// How long [`Server::run`] waits for connections to drain on shutdown.
    pub shutdown_grace: Duration,
}

impl Default for ServerConfig {
    fn default() -> Self {
        ServerConfig {
            max_connections: 1024,
            max_line_bytes: 8 * 1024 * 1024,
            idle_timeout: Some(Duration::from_secs(300)),
            max_scan: 10_000,
            shutdown_grace: Duration::from_secs(10),
        }
    }
}

impl ServerConfig {
    /// Sets the connection limit.
    #[must_use]
    pub fn with_max_connections(mut self, n: usize) -> Self {
        self.max_connections = n;
        self
    }

    /// Sets the request line limit.
    #[must_use]
    pub fn with_max_line_bytes(mut self, n: usize) -> Self {
        self.max_line_bytes = n;
        self
    }

    /// Sets (or disables) the idle timeout.
    #[must_use]
    pub fn with_idle_timeout(mut self, t: Option<Duration>) -> Self {
        self.idle_timeout = t;
        self
    }

    /// Sets the scan cap.
    #[must_use]
    pub fn with_max_scan(mut self, n: usize) -> Self {
        self.max_scan = n;
        self
    }

    /// Sets the shutdown grace period.
    #[must_use]
    pub fn with_shutdown_grace(mut self, t: Duration) -> Self {
        self.shutdown_grace = t;
        self
    }
}

/// Errors from setting up or running a [`Server`].
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum ServerError {
    /// The listening socket could not be bound.
    #[error("failed to bind {addr}: {source}")]
    Bind {
        /// The requested address.
        addr: String,
        /// The originating error.
        #[source]
        source: io::Error,
    },
    /// A socket operation failed.
    #[error(transparent)]
    Io(#[from] io::Error),
}

/// Server-level counters, reported alongside engine stats by `STATS`.
#[derive(Debug, Default)]
pub(crate) struct ServerCounters {
    pub(crate) connections_total: AtomicU64,
    pub(crate) connections_active: AtomicU64,
    pub(crate) connections_rejected: AtomicU64,
    pub(crate) requests: AtomicU64,
}

/// State shared by every connection task.
#[derive(Debug)]
pub(crate) struct Shared {
    pub(crate) engine: Engine,
    pub(crate) config: ServerConfig,
    pub(crate) counters: ServerCounters,
}

/// A bound, not-yet-running server.
#[derive(Debug)]
pub struct Server {
    listener: TcpListener,
    shared: Arc<Shared>,
}

impl Server {
    /// Binds a listening socket.
    ///
    /// # Errors
    ///
    /// Returns [`ServerError::Bind`] if the address cannot be bound.
    pub async fn bind<A>(addr: A, engine: Engine, config: ServerConfig) -> Result<Self, ServerError>
    where
        A: ToSocketAddrs + fmt::Display,
    {
        let listener = TcpListener::bind(&addr)
            .await
            .map_err(|source| ServerError::Bind {
                addr: addr.to_string(),
                source,
            })?;
        Ok(Self::from_listener(listener, engine, config))
    }

    /// Wraps an already-bound listener (for example, one inherited through
    /// socket activation).
    #[must_use]
    pub fn from_listener(listener: TcpListener, engine: Engine, config: ServerConfig) -> Self {
        Server {
            listener,
            shared: Arc::new(Shared {
                engine,
                config,
                counters: ServerCounters::default(),
            }),
        }
    }

    /// The address the server is listening on.
    ///
    /// # Errors
    ///
    /// Propagates the error from `getsockname(2)`.
    pub fn local_addr(&self) -> io::Result<SocketAddr> {
        self.listener.local_addr()
    }

    /// Serves connections until `shutdown` resolves, then drains them.
    ///
    /// Transient `accept(2)` failures (for example, running out of file
    /// descriptors) are logged and retried after a short back-off rather than
    /// bringing the server down.
    ///
    /// # Errors
    ///
    /// Currently infallible once bound; the `Result` leaves room for fatal
    /// listener errors without a breaking change.
    pub async fn run<F>(self, shutdown: F) -> Result<(), ServerError>
    where
        F: Future<Output = ()>,
    {
        let Server { listener, shared } = self;
        let permits = Arc::new(Semaphore::new(shared.config.max_connections));
        let (stop_tx, stop_rx) = watch::channel(false);
        let mut conns = JoinSet::new();
        tokio::pin!(shutdown);

        if let Ok(addr) = listener.local_addr() {
            tracing::info!(%addr, "listening");
        }

        loop {
            tokio::select! {
                biased;
                () = &mut shutdown => break,
                Some(joined) = conns.join_next(), if !conns.is_empty() => {
                    if let Err(e) = joined {
                        if e.is_panic() {
                            tracing::error!(error = %e, "connection task panicked");
                        }
                    }
                }
                accepted = listener.accept() => match accepted {
                    Ok((stream, peer)) => match Arc::clone(&permits).try_acquire_owned() {
                        Ok(permit) => {
                            let shared = Arc::clone(&shared);
                            let stop = stop_rx.clone();
                            conns.spawn(async move {
                                connection::serve(stream, peer, shared, stop).await;
                                drop(permit);
                            });
                        }
                        Err(_) => {
                            shared
                                .counters
                                .connections_rejected
                                .fetch_add(1, Ordering::Relaxed);
                            tracing::warn!(%peer, "connection limit reached; rejecting");
                            conns.spawn(connection::reject_busy(stream));
                        }
                    },
                    Err(e) => {
                        tracing::warn!(error = %e, "accept failed; backing off");
                        tokio::time::sleep(Duration::from_millis(50)).await;
                    }
                },
            }
        }

        drop(listener);
        tracing::info!(
            connections = conns.len(),
            "shutting down; draining connections"
        );
        let _ = stop_tx.send(true);
        let drain = async { while conns.join_next().await.is_some() {} };
        if tokio::time::timeout(shared.config.shutdown_grace, drain)
            .await
            .is_err()
        {
            tracing::warn!(
                remaining = conns.len(),
                "grace period elapsed; aborting connections"
            );
            conns.shutdown().await;
        }
        Ok(())
    }
}
