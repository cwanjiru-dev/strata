//! Black-box tests over real TCP sockets.

#![allow(clippy::unwrap_used)]

use std::net::SocketAddr;
use std::time::Duration;

use bytes::Bytes;
use strata_engine::{Engine, EngineConfig};
use strata_proto::{ErrorCode, Request, Response};
use strata_server::{Server, ServerConfig};
use tempfile::TempDir;
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::net::tcp::{OwnedReadHalf, OwnedWriteHalf};
use tokio::net::TcpStream;
use tokio::sync::oneshot;
use tokio::task::JoinHandle;

struct Harness {
    addr: SocketAddr,
    engine: Engine,
    stop: Option<oneshot::Sender<()>>,
    server: Option<JoinHandle<()>>,
    _dir: TempDir,
}

impl Harness {
    async fn start(config: ServerConfig) -> Harness {
        let dir = TempDir::new().unwrap();
        Self::start_in(dir, config).await
    }

    async fn start_in(dir: TempDir, config: ServerConfig) -> Harness {
        let engine = Engine::open(EngineConfig::new(dir.path())).await.unwrap();
        let server = Server::bind("127.0.0.1:0", engine.clone(), config)
            .await
            .unwrap();
        let addr = server.local_addr().unwrap();
        let (stop, stopped) = oneshot::channel::<()>();
        let server = tokio::spawn(async move {
            server
                .run(async {
                    let _ = stopped.await;
                })
                .await
                .unwrap();
        });
        Harness {
            addr,
            engine,
            stop: Some(stop),
            server: Some(server),
            _dir: dir,
        }
    }

    async fn client(&self) -> Client {
        Client::connect(self.addr).await
    }

    async fn shutdown(mut self) -> TempDir {
        let _ = self.stop.take().unwrap().send(());
        self.server.take().unwrap().await.unwrap();
        self.engine.close().await.unwrap();
        self._dir
    }
}

struct Client {
    reader: BufReader<OwnedReadHalf>,
    writer: OwnedWriteHalf,
}

impl Client {
    async fn connect(addr: SocketAddr) -> Client {
        let (r, w) = TcpStream::connect(addr).await.unwrap().into_split();
        Client {
            reader: BufReader::new(r),
            writer: w,
        }
    }

    async fn send_raw(&mut self, bytes: &[u8]) {
        self.writer.write_all(bytes).await.unwrap();
    }

    /// Reads one response line; `None` on EOF.
    async fn recv(&mut self) -> Option<Response> {
        let mut line = Vec::new();
        let n = tokio::time::timeout(
            Duration::from_secs(5),
            self.reader.read_until(b'\n', &mut line),
        )
        .await
        .expect("timed out waiting for a response")
        .unwrap();
        if n == 0 {
            return None;
        }
        assert_eq!(line.pop(), Some(b'\n'));
        Some(Response::parse(&line).unwrap())
    }

    async fn call(&mut self, req: Request) -> Response {
        let mut line = req.encode();
        line.push(b'\n');
        self.send_raw(&line).await;
        self.recv().await.expect("connection closed")
    }

    async fn call_raw(&mut self, line: &str) -> Response {
        self.send_raw(format!("{line}\r\n").as_bytes()).await;
        self.recv().await.expect("connection closed")
    }
}

#[tokio::test]
async fn end_to_end_session() {
    let h = Harness::start(ServerConfig::default()).await;
    let mut c = h.client().await;

    assert_eq!(c.call_raw("PING").await, Response::Pong);
    assert_eq!(c.call_raw("SET greeting hello").await, Response::Ok(1));
    assert_eq!(
        c.call_raw("GET greeting").await,
        Response::Value("hello".into())
    );
    assert_eq!(
        c.call_raw(r#"SET "two words" "a\tb""#).await,
        Response::Ok(2)
    );
    assert_eq!(
        c.call_raw(r#"GET "two words""#).await,
        Response::Value("a\tb".into())
    );
    assert_eq!(c.call_raw("DEL greeting").await, Response::Ok(3));
    assert_eq!(c.call_raw("GET greeting").await, Response::Nil);

    assert_eq!(c.call_raw("CAS lock NIL me").await, Response::Ok(4));
    assert_eq!(
        c.call_raw("CAS lock NIL you").await,
        Response::CasFailed {
            lsn: 5,
            current: Some("me".into())
        }
    );
    assert_eq!(c.call_raw("CAS lock me NIL").await, Response::Ok(6));

    c.call_raw("SET user/1 ada").await;
    c.call_raw("SET user/2 grace").await;
    assert_eq!(
        c.call_raw("SCAN user/").await,
        Response::Entries(vec![
            ("user/1".into(), "ada".into()),
            ("user/2".into(), "grace".into())
        ])
    );
    assert_eq!(c.call_raw("SYNC").await, Response::Durable(8));
    assert!(matches!(
        c.call_raw("CHECKPOINT").await,
        Response::Checkpoint {
            lsn: 8,
            entries: 3,
            ..
        }
    ));

    let Response::Stats(stats) = c.call_raw("STATS").await else {
        panic!("expected STATS");
    };
    let get = |name: &str| stats.iter().find(|(n, _)| n == name).unwrap().1;
    assert_eq!(get("applied_lsn"), 8);
    assert_eq!(get("keys"), 3);
    assert_eq!(get("connections_active"), 1);

    assert_eq!(c.call_raw("QUIT").await, Response::Bye);
    assert_eq!(c.recv().await, None, "server closes after BYE");
    h.shutdown().await;
}

#[tokio::test]
async fn binary_keys_and_values_roundtrip() {
    let h = Harness::start(ServerConfig::default()).await;
    let mut c = h.client().await;
    let key = Bytes::from_static(b"\x00\xff\n\"\\ key");
    let value: Bytes = (0u8..=255).collect::<Vec<_>>().into();
    assert!(matches!(
        c.call(Request::Set {
            key: key.clone(),
            value: value.clone()
        })
        .await,
        Response::Ok(_)
    ));
    assert_eq!(c.call(Request::Get { key }).await, Response::Value(value));
    h.shutdown().await;
}

#[tokio::test]
async fn pipelined_requests_are_answered_in_order() {
    let h = Harness::start(ServerConfig::default()).await;
    let mut c = h.client().await;

    let mut burst = Vec::new();
    for i in 0..200 {
        burst.extend_from_slice(format!("SET k{i} v{i}\n").as_bytes());
    }
    burst.extend_from_slice(b"GET k199\n");
    c.send_raw(&burst).await;

    for i in 0..200u64 {
        assert_eq!(c.recv().await, Some(Response::Ok(i + 1)));
    }
    assert_eq!(c.recv().await, Some(Response::Value("v199".into())));
    h.shutdown().await;
}

#[tokio::test]
async fn protocol_and_argument_errors_keep_the_connection_open() {
    let h = Harness::start(ServerConfig::default()).await;
    let mut c = h.client().await;

    for (line, code) in [
        ("FLY away", ErrorCode::Proto),
        ("GET", ErrorCode::Proto),
        (r#"SET "unterminated"#, ErrorCode::Proto),
        ("SCAN p lots", ErrorCode::Proto),
        (r#"SET "" value"#, ErrorCode::Invalid),
    ] {
        match c.call_raw(line).await {
            Response::Error { code: got, .. } => assert_eq!(got, code, "{line}"),
            other => panic!("{line}: expected error, got {other:?}"),
        }
    }
    assert_eq!(c.call_raw("PING").await, Response::Pong);
    // Blank lines are reported, not ignored, so clients stay in lock-step.
    assert!(matches!(
        c.call_raw("").await,
        Response::Error {
            code: ErrorCode::Proto,
            ..
        }
    ));
    h.shutdown().await;
}

#[tokio::test]
async fn oversized_line_is_rejected_and_connection_closed() {
    let h = Harness::start(ServerConfig::default().with_max_line_bytes(64)).await;
    let mut c = h.client().await;
    // Exactly at the limit is fine.
    let at_limit = format!("SET k {}", "v".repeat(64 - 6));
    assert_eq!(at_limit.len(), 64);
    assert!(matches!(c.call_raw(&at_limit).await, Response::Ok(_)));

    c.send_raw(format!("SET k {}\n", "v".repeat(200)).as_bytes())
        .await;
    assert!(matches!(
        c.recv().await,
        Some(Response::Error {
            code: ErrorCode::Proto,
            ..
        })
    ));
    assert_eq!(c.recv().await, None);
    h.shutdown().await;
}

#[tokio::test]
async fn connection_limit_rejects_excess_clients() {
    let h = Harness::start(ServerConfig::default().with_max_connections(1)).await;
    let mut first = h.client().await;
    assert_eq!(first.call_raw("PING").await, Response::Pong);

    let mut second = h.client().await;
    assert!(matches!(
        second.recv().await,
        Some(Response::Error {
            code: ErrorCode::Unavailable,
            ..
        })
    ));
    assert_eq!(second.recv().await, None);

    // Once the first client leaves, a new one is admitted.
    assert_eq!(first.call_raw("QUIT").await, Response::Bye);
    drop(first);
    let mut third = None;
    for _ in 0..50 {
        let mut c = h.client().await;
        c.send_raw(b"PING\n").await;
        if c.recv().await == Some(Response::Pong) {
            third = Some(c);
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert!(third.is_some(), "slot was never released");
    h.shutdown().await;
}

#[tokio::test]
async fn idle_connections_are_closed() {
    let h =
        Harness::start(ServerConfig::default().with_idle_timeout(Some(Duration::from_millis(100))))
            .await;
    let mut c = h.client().await;
    assert_eq!(c.call_raw("PING").await, Response::Pong);
    assert!(matches!(
        c.recv().await,
        Some(Response::Error {
            code: ErrorCode::Unavailable,
            ..
        })
    ));
    assert_eq!(c.recv().await, None);
    h.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_clients_and_durable_shutdown() {
    let h = Harness::start(ServerConfig::default()).await;
    let mut tasks = Vec::new();
    for t in 0..8 {
        let addr = h.addr;
        tasks.push(tokio::spawn(async move {
            let mut c = Client::connect(addr).await;
            for i in 0..50 {
                let resp = c.call_raw(&format!("SET c{t}/k{i} v")).await;
                assert!(matches!(resp, Response::Ok(_)), "{resp:?}");
            }
        }));
    }
    for t in tasks {
        t.await.unwrap();
    }

    // An idle client is disconnected by a graceful shutdown.
    let mut idle = h.client().await;
    assert_eq!(idle.call_raw("PING").await, Response::Pong);
    let dir = h.shutdown().await;
    assert_eq!(idle.recv().await, None);

    // Everything acknowledged over the wire is in the reopened engine.
    let engine = Engine::open(EngineConfig::new(dir.path())).await.unwrap();
    assert_eq!(engine.len(), 400);
    engine.close().await.unwrap();
}

#[tokio::test]
async fn requests_after_engine_close_report_unavailable() {
    let h = Harness::start(ServerConfig::default()).await;
    let mut c = h.client().await;
    h.engine.close().await.unwrap();
    assert!(matches!(
        c.call_raw("SET k v").await,
        Response::Error {
            code: ErrorCode::Unavailable,
            ..
        }
    ));
    // Reads are still served from memory.
    assert_eq!(c.call_raw("GET k").await, Response::Nil);
    h.shutdown().await;
}
