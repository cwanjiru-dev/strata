//! Per-connection request loop.

use std::net::SocketAddr;
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::time::Duration;

use strata_engine::{CasOutcome, EngineError};
use strata_proto::{ErrorCode, Request, Response};
use tokio::io::{AsyncBufRead, AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader, BufWriter};
use tokio::net::TcpStream;
use tokio::sync::watch;

use crate::server::Shared;

const LINGER_TIMEOUT: Duration = Duration::from_secs(1);
const LINGER_MAX_BYTES: u64 = 16 * 1024 * 1024;

enum ReadError {
    Io(std::io::Error),
    TooLong,
    Idle,
}

/// Serves one connection until EOF, `QUIT`, an unrecoverable protocol error,
/// idle timeout, or server shutdown.
pub(crate) async fn serve(
    stream: TcpStream,
    peer: SocketAddr,
    shared: Arc<Shared>,
    mut stop: watch::Receiver<bool>,
) {
    let counters = &shared.counters;
    counters.connections_total.fetch_add(1, Ordering::Relaxed);
    counters.connections_active.fetch_add(1, Ordering::Relaxed);
    tracing::debug!(%peer, "connection opened");

    if let Err(e) = stream.set_nodelay(true) {
        tracing::debug!(%peer, error = %e, "failed to set TCP_NODELAY");
    }
    let (rd, wr) = stream.into_split();
    let mut reader = BufReader::new(rd);
    let mut writer = BufWriter::new(wr);
    let mut line = Vec::with_capacity(256);
    let mut out = Vec::with_capacity(256);

    let mut linger = false;
    loop {
        line.clear();
        let read = read_line(&mut reader, &mut line, shared.config.max_line_bytes);
        let read = tokio::select! {
            biased;
            // Stop between requests, never in the middle of one.
            _ = stop.wait_for(|stopped| *stopped) => break,
            r = with_timeout(shared.config.idle_timeout, read) => r,
        };

        let (response, close) = match read {
            Ok(false) => break,
            Ok(true) => {
                counters.requests.fetch_add(1, Ordering::Relaxed);
                match Request::parse(&line) {
                    Ok(Request::Quit) => (Response::Bye, true),
                    Ok(req) => (dispatch(&shared, req).await, false),
                    Err(e) => (Response::error(ErrorCode::Proto, e.to_string()), false),
                }
            }
            Err(ReadError::TooLong) => {
                linger = true;
                (
                    Response::error(
                        ErrorCode::Proto,
                        format!(
                            "request line exceeds {} bytes",
                            shared.config.max_line_bytes
                        ),
                    ),
                    true,
                )
            }
            Err(ReadError::Idle) => (
                Response::error(ErrorCode::Unavailable, "idle timeout"),
                true,
            ),
            Err(ReadError::Io(e)) => {
                tracing::debug!(%peer, error = %e, "read failed");
                break;
            }
        };

        out.clear();
        response.encode_into(&mut out);
        out.push(b'\n');
        if let Err(e) = writer.write_all(&out).await {
            tracing::debug!(%peer, error = %e, "write failed");
            break;
        }
        // When the client has pipelined more requests, keep buffering
        // responses and flush once the input buffer is drained.
        if close || reader.buffer().is_empty() {
            if let Err(e) = writer.flush().await {
                tracing::debug!(%peer, error = %e, "flush failed");
                break;
            }
        }
        if close {
            break;
        }
    }

    let _ = writer.flush().await;
    let _ = writer.shutdown().await;
    if linger {
        // Closing a socket with unread input makes the kernel send RST, which
        // can destroy the error response before the client reads it. Discard
        // what the client is still sending (bounded in time and bytes) first.
        let mut sink = tokio::io::sink();
        let _ = tokio::time::timeout(
            LINGER_TIMEOUT,
            tokio::io::copy(&mut (&mut reader).take(LINGER_MAX_BYTES), &mut sink),
        )
        .await;
    }
    counters.connections_active.fetch_sub(1, Ordering::Relaxed);
    tracing::debug!(%peer, "connection closed");
}

/// Tells an over-limit client why it is being disconnected.
pub(crate) async fn reject_busy(mut stream: TcpStream) {
    let mut line = Response::error(ErrorCode::Unavailable, "too many connections").encode();
    line.push(b'\n');
    let _ = tokio::time::timeout(Duration::from_secs(1), async {
        let _ = stream.write_all(&line).await;
        let _ = stream.shutdown().await;
    })
    .await;
}

async fn with_timeout<F>(timeout: Option<Duration>, fut: F) -> Result<bool, ReadError>
where
    F: std::future::Future<Output = Result<bool, ReadError>>,
{
    match timeout {
        Some(t) => tokio::time::timeout(t, fut)
            .await
            .unwrap_or(Err(ReadError::Idle)),
        None => fut.await,
    }
}

/// Reads one `\n`-terminated line (a trailing `\r` is also stripped) into
/// `buf`. At most `max + 2` bytes are read — room for a `max`-byte line plus
/// `\r\n` — so a hostile client cannot make the server buffer an unbounded
/// line. Returns `Ok(false)` on clean EOF. A final line without a terminator
/// is accepted.
async fn read_line<R>(reader: &mut R, buf: &mut Vec<u8>, max: usize) -> Result<bool, ReadError>
where
    R: AsyncBufRead + Unpin,
{
    let limit = u64::try_from(max).unwrap_or(u64::MAX).saturating_add(2);
    let n = (&mut *reader)
        .take(limit)
        .read_until(b'\n', buf)
        .await
        .map_err(ReadError::Io)?;
    if n == 0 {
        return Ok(false);
    }
    if buf.last() == Some(&b'\n') {
        buf.pop();
        if buf.last() == Some(&b'\r') {
            buf.pop();
        }
    }
    if buf.len() > max {
        return Err(ReadError::TooLong);
    }
    Ok(true)
}

async fn dispatch(shared: &Shared, req: Request) -> Response {
    let engine = &shared.engine;
    match req {
        Request::Ping => Response::Pong,
        Request::Get { key } => engine.get(&key).map_or(Response::Nil, Response::Value),
        Request::Set { key, value } => written(engine.put(key, value).await),
        Request::Del { key } => written(engine.delete(key).await),
        Request::Cas { key, expected, new } => {
            match engine.compare_and_swap(key, expected, new).await {
                Ok(CasOutcome::Swapped { lsn }) => Response::Ok(lsn.get()),
                Ok(CasOutcome::Mismatch { lsn, current }) => Response::CasFailed {
                    lsn: lsn.get(),
                    current,
                },
                Err(e) => engine_error(&e),
            }
        }
        Request::Scan { prefix, limit } => {
            Response::Entries(engine.scan_prefix(&prefix, limit.min(shared.config.max_scan)))
        }
        Request::Sync => match engine.sync().await {
            Ok(lsn) => Response::Durable(lsn.get()),
            Err(e) => engine_error(&e),
        },
        Request::Checkpoint => match engine.checkpoint().await {
            Ok(info) => Response::Checkpoint {
                lsn: info.lsn.get(),
                entries: info.entries as u64,
                bytes: info.bytes,
            },
            Err(e) => engine_error(&e),
        },
        Request::Stats => {
            let s = engine.stats();
            let c = &shared.counters;
            Response::Stats(vec![
                ("applied_lsn".into(), s.applied_lsn.get()),
                ("durable_lsn".into(), s.durable_lsn.get()),
                ("keys".into(), s.keys as u64),
                ("data_bytes".into(), s.data_bytes as u64),
                ("commits".into(), s.commits),
                ("records".into(), s.records),
                ("bytes_appended".into(), s.bytes_appended),
                ("syncs".into(), s.syncs),
                ("checkpoints".into(), s.checkpoints),
                (
                    "connections_active".into(),
                    c.connections_active.load(Ordering::Relaxed),
                ),
                (
                    "connections_total".into(),
                    c.connections_total.load(Ordering::Relaxed),
                ),
                (
                    "connections_rejected".into(),
                    c.connections_rejected.load(Ordering::Relaxed),
                ),
                ("requests".into(), c.requests.load(Ordering::Relaxed)),
            ])
        }
        // Handled by the connection loop before dispatch.
        Request::Quit => Response::Bye,
    }
}

fn written(result: Result<strata_engine::Lsn, EngineError>) -> Response {
    match result {
        Ok(lsn) => Response::Ok(lsn.get()),
        Err(e) => engine_error(&e),
    }
}

fn engine_error(e: &EngineError) -> Response {
    let code = match e {
        EngineError::InvalidArgument(_) => ErrorCode::Invalid,
        EngineError::Closed | EngineError::Halted(_) => ErrorCode::Unavailable,
        _ => ErrorCode::Storage,
    };
    Response::error(code, e.to_string())
}
