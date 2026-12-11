//! End-to-end behaviour of the async engine: durability, group commit,
//! concurrency, checkpoints, and failure handling.

#![allow(clippy::unwrap_used)]

use std::fs::{self, OpenOptions};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use strata_engine::{CasOutcome, Engine, EngineConfig, EngineError, Lsn, SyncPolicy, WriteBatch};
use tempfile::TempDir;

fn config(dir: &Path) -> EngineConfig {
    EngineConfig::new(dir).with_checkpoint_every(None)
}

fn b(s: &str) -> Bytes {
    Bytes::copy_from_slice(s.as_bytes())
}

fn files_in(dir: &Path, ext: &str) -> Vec<PathBuf> {
    let mut v: Vec<_> = fs::read_dir(dir)
        .unwrap()
        .map(|e| e.unwrap().path())
        .filter(|p| p.extension().is_some_and(|e| e == ext))
        .collect();
    v.sort();
    v
}

#[tokio::test]
async fn basic_crud() {
    let dir = TempDir::new().unwrap();
    let engine = Engine::open(config(dir.path())).await.unwrap();
    assert!(engine.is_empty());

    let l1 = engine.put("a", "1").await.unwrap();
    let l2 = engine.put("b", "2").await.unwrap();
    assert_eq!((l1, l2), (Lsn::new(1), Lsn::new(2)));
    assert_eq!(engine.get(b"a"), Some(b("1")));
    assert_eq!(engine.len(), 2);

    engine.delete("a").await.unwrap();
    assert_eq!(engine.get(b"a"), None);
    // Deleting a missing key is a logged no-op.
    assert_eq!(engine.delete("missing").await.unwrap(), Lsn::new(4));
    assert_eq!(engine.applied_lsn(), Lsn::new(4));
    engine.close().await.unwrap();
}

#[tokio::test]
async fn acknowledged_writes_survive_reopen() {
    let dir = TempDir::new().unwrap();
    {
        let engine = Engine::open(config(dir.path())).await.unwrap();
        for i in 0..200 {
            engine
                .put(format!("k{i:03}"), format!("v{i}"))
                .await
                .unwrap();
        }
        engine.delete("k007").await.unwrap();
        engine.close().await.unwrap();
    }
    let engine = Engine::open(config(dir.path())).await.unwrap();
    assert_eq!(engine.len(), 199);
    assert_eq!(engine.get(b"k199"), Some(b("v199")));
    assert_eq!(engine.get(b"k007"), None);
    assert_eq!(engine.stats().replayed, 201);
    // New writes continue the LSN sequence.
    assert_eq!(engine.put("next", "x").await.unwrap(), Lsn::new(202));
    engine.close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_writers_are_group_committed() {
    let dir = TempDir::new().unwrap();
    let engine = Engine::open(config(dir.path())).await.unwrap();

    let tasks = 32;
    let per_task = 50;
    let mut handles = Vec::new();
    for t in 0..tasks {
        let engine = engine.clone();
        handles.push(tokio::spawn(async move {
            let mut lsns = Vec::new();
            for i in 0..per_task {
                lsns.push(engine.put(format!("t{t}/k{i}"), "v").await.unwrap());
            }
            lsns
        }));
    }
    let mut all: Vec<u64> = Vec::new();
    for h in handles {
        let lsns = h.await.unwrap();
        // Each task's own writes are acknowledged in submission order.
        assert!(lsns.windows(2).all(|w| w[0] < w[1]));
        all.extend(lsns.into_iter().map(Lsn::get));
    }
    all.sort_unstable();
    let total = (tasks * per_task) as u64;
    assert_eq!(
        all,
        (1..=total).collect::<Vec<_>>(),
        "LSNs are dense and unique"
    );

    let stats = engine.stats();
    assert_eq!(stats.records, total);
    assert_eq!(stats.keys, total as usize);
    assert!(stats.commits <= stats.records);
    assert!(stats.syncs <= stats.commits);
    assert_eq!(stats.durable_lsn, Lsn::new(total));
    engine.close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn cas_counter_under_contention_loses_no_increments() {
    let dir = TempDir::new().unwrap();
    let engine = Engine::open(config(dir.path())).await.unwrap();
    engine.put("counter", "0").await.unwrap();

    let tasks = 16;
    let increments = 20;
    let mut handles = Vec::new();
    for _ in 0..tasks {
        let engine = engine.clone();
        handles.push(tokio::spawn(async move {
            let mut retries = 0u32;
            for _ in 0..increments {
                loop {
                    let current = engine.get(b"counter").unwrap();
                    let n: u64 = std::str::from_utf8(&current).unwrap().parse().unwrap();
                    let next = Bytes::from((n + 1).to_string());
                    match engine
                        .compare_and_swap("counter", Some(current), Some(next))
                        .await
                        .unwrap()
                    {
                        CasOutcome::Swapped { .. } => break,
                        CasOutcome::Mismatch { .. } => retries += 1,
                    }
                }
            }
            retries
        }));
    }
    for h in handles {
        h.await.unwrap();
    }
    let expected = (tasks * increments).to_string();
    assert_eq!(engine.get(b"counter"), Some(Bytes::from(expected.clone())));
    engine.close().await.unwrap();

    // Replaying the log, failed CAS attempts included, reproduces the result.
    let engine = Engine::open(config(dir.path())).await.unwrap();
    assert_eq!(engine.get(b"counter"), Some(Bytes::from(expected)));
    engine.close().await.unwrap();
}

#[tokio::test]
async fn cas_create_if_absent_and_conditional_delete() {
    let dir = TempDir::new().unwrap();
    let engine = Engine::open(config(dir.path())).await.unwrap();

    let first = engine
        .compare_and_swap("lock", None, Some(b("owner-1")))
        .await
        .unwrap();
    assert!(first.is_swapped());
    let second = engine
        .compare_and_swap("lock", None, Some(b("owner-2")))
        .await
        .unwrap();
    assert_eq!(
        second,
        CasOutcome::Mismatch {
            lsn: Lsn::new(2),
            current: Some(b("owner-1"))
        }
    );
    let release = engine
        .compare_and_swap("lock", Some(b("owner-1")), None)
        .await
        .unwrap();
    assert!(release.is_swapped());
    assert_eq!(engine.get(b"lock"), None);
    engine.close().await.unwrap();
}

#[tokio::test]
async fn torn_batch_is_all_or_nothing() {
    let dir = TempDir::new().unwrap();
    {
        let engine = Engine::open(config(dir.path())).await.unwrap();
        engine.put("before", "ok").await.unwrap();
        engine
            .write(
                WriteBatch::new()
                    .put("x", "1")
                    .put("y", "2")
                    .delete("before"),
            )
            .await
            .unwrap();
        engine.close().await.unwrap();
    }
    // Simulate a crash that tore the final record.
    let seg = files_in(&dir.path().join("wal"), "wal").pop().unwrap();
    let len = fs::metadata(&seg).unwrap().len();
    OpenOptions::new()
        .write(true)
        .open(&seg)
        .unwrap()
        .set_len(len - 3)
        .unwrap();

    let engine = Engine::open(config(dir.path())).await.unwrap();
    assert_eq!(engine.get(b"before"), Some(b("ok")));
    assert_eq!(engine.get(b"x"), None);
    assert_eq!(engine.get(b"y"), None);
    assert_eq!(engine.applied_lsn(), Lsn::new(1));
    engine.close().await.unwrap();
}

#[tokio::test]
async fn checkpoint_truncates_log_and_bounds_replay() {
    let dir = TempDir::new().unwrap();
    let cfg = config(dir.path()).with_segment_bytes(4096);
    let wal_dir = dir.path().join("wal");
    {
        let engine = Engine::open(cfg.clone()).await.unwrap();
        for i in 0..500 {
            engine.put(format!("k{i}"), vec![b'x'; 64]).await.unwrap();
        }
        let segments_before = files_in(&wal_dir, "wal").len();
        let info = engine.checkpoint().await.unwrap();
        assert_eq!(info.lsn, Lsn::new(500));
        assert_eq!(info.entries, 500);
        assert!(info.segments_removed > 0);
        assert!(files_in(&wal_dir, "wal").len() < segments_before);

        for i in 0..10 {
            engine.put(format!("after{i}"), "y").await.unwrap();
        }
        engine.close().await.unwrap();
    }
    let engine = Engine::open(cfg).await.unwrap();
    assert_eq!(engine.len(), 510);
    assert_eq!(engine.stats().replayed, 10);
    engine.close().await.unwrap();
}

#[tokio::test]
async fn automatic_checkpoints_fire_and_retain_snapshots() {
    let dir = TempDir::new().unwrap();
    let cfg = config(dir.path())
        .with_checkpoint_every(Some(25))
        .with_snapshots_to_retain(2);
    let engine = Engine::open(cfg.clone()).await.unwrap();
    for i in 0..100 {
        engine.put(format!("k{i}"), "v").await.unwrap();
    }
    assert!(engine.stats().checkpoints >= 3);
    assert_eq!(files_in(&dir.path().join("snapshots"), "snap").len(), 2);
    engine.close().await.unwrap();

    let engine = Engine::open(cfg).await.unwrap();
    assert_eq!(engine.len(), 100);
    engine.close().await.unwrap();
}

#[tokio::test]
async fn corrupt_newest_snapshot_falls_back_to_previous() {
    let dir = TempDir::new().unwrap();
    let cfg = config(dir.path())
        .with_segment_bytes(1024)
        .with_snapshots_to_retain(2);
    {
        let engine = Engine::open(cfg.clone()).await.unwrap();
        for i in 0..50 {
            engine.put(format!("a{i}"), "1").await.unwrap();
        }
        engine.checkpoint().await.unwrap();
        for i in 0..50 {
            engine.put(format!("b{i}"), "2").await.unwrap();
        }
        engine.checkpoint().await.unwrap();
        engine.put("tail", "3").await.unwrap();
        engine.close().await.unwrap();
    }
    let newest = files_in(&dir.path().join("snapshots"), "snap")
        .pop()
        .unwrap();
    let mut bytes = fs::read(&newest).unwrap();
    let mid = bytes.len() / 2;
    bytes[mid] ^= 0xff;
    fs::write(&newest, bytes).unwrap();

    let engine = Engine::open(cfg).await.unwrap();
    assert_eq!(engine.len(), 101);
    assert_eq!(
        engine.stats().replayed,
        51,
        "replayed from the older snapshot"
    );
    engine.close().await.unwrap();
}

#[tokio::test]
async fn missing_snapshot_with_truncated_log_is_a_recovery_error() {
    let dir = TempDir::new().unwrap();
    let cfg = config(dir.path())
        .with_segment_bytes(512)
        .with_snapshots_to_retain(1);
    {
        let engine = Engine::open(cfg.clone()).await.unwrap();
        for i in 0..100 {
            engine.put(format!("k{i}"), "v").await.unwrap();
        }
        assert!(engine.checkpoint().await.unwrap().segments_removed > 0);
        engine.close().await.unwrap();
    }
    fs::remove_dir_all(dir.path().join("snapshots")).unwrap();
    let err = Engine::open(cfg).await.unwrap_err();
    assert!(matches!(err, EngineError::Recovery(_)), "{err}");
}

#[tokio::test]
async fn log_restarts_after_snapshot_when_wal_directory_is_lost() {
    let dir = TempDir::new().unwrap();
    {
        let engine = Engine::open(config(dir.path())).await.unwrap();
        engine.put("k", "v").await.unwrap();
        engine.checkpoint().await.unwrap();
        engine.close().await.unwrap();
    }
    fs::remove_dir_all(dir.path().join("wal")).unwrap();
    let engine = Engine::open(config(dir.path())).await.unwrap();
    assert_eq!(engine.get(b"k"), Some(b("v")));
    assert_eq!(engine.put("k2", "v2").await.unwrap(), Lsn::new(2));
    engine.close().await.unwrap();
}

#[tokio::test]
async fn invalid_arguments_are_rejected_without_logging() {
    let dir = TempDir::new().unwrap();
    let engine = Engine::open(config(dir.path()).with_limits(8, 16))
        .await
        .unwrap();

    for err in [
        engine.put("", "v").await.unwrap_err(),
        engine.put("123456789", "v").await.unwrap_err(),
        engine.put("k", vec![0u8; 17]).await.unwrap_err(),
        engine.write(WriteBatch::new()).await.unwrap_err(),
        engine
            .compare_and_swap("k", None, Some(Bytes::from(vec![0u8; 17])))
            .await
            .unwrap_err(),
    ] {
        assert!(matches!(err, EngineError::InvalidArgument(_)), "{err}");
        assert!(!err.is_terminal());
    }
    assert_eq!(engine.applied_lsn(), Lsn::ZERO);
    assert_eq!(engine.stats().records, 0);
    engine.close().await.unwrap();
}

#[tokio::test]
async fn invalid_config_is_rejected() {
    let dir = TempDir::new().unwrap();
    for cfg in [
        config(dir.path()).with_max_batch(0),
        config(dir.path()).with_queue_depth(0),
        config(dir.path()).with_snapshots_to_retain(0),
        config(dir.path()).with_checkpoint_every(Some(0)),
        config(dir.path()).with_sync_policy(SyncPolicy::Interval(Duration::ZERO)),
    ] {
        assert!(matches!(
            Engine::open(cfg).await,
            Err(EngineError::InvalidArgument(_))
        ));
    }
}

#[tokio::test]
async fn close_is_idempotent_and_terminal_for_writes() {
    let dir = TempDir::new().unwrap();
    let engine = Engine::open(config(dir.path())).await.unwrap();
    engine.put("k", "v").await.unwrap();
    let other = engine.clone();

    engine.close().await.unwrap();
    engine.close().await.unwrap();
    other.close().await.unwrap();

    let err = other.put("k2", "v").await.unwrap_err();
    assert!(matches!(err, EngineError::Closed));
    assert!(err.is_terminal());
    assert!(matches!(other.sync().await, Err(EngineError::Closed)));
    assert!(matches!(other.checkpoint().await, Err(EngineError::Closed)));
    // Reads keep serving the final state.
    assert_eq!(other.get(b"k"), Some(b("v")));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn writes_racing_close_get_a_definite_answer() {
    let dir = TempDir::new().unwrap();
    let engine = Engine::open(config(dir.path()).with_queue_depth(8))
        .await
        .unwrap();

    let mut handles = Vec::new();
    for i in 0..64 {
        let engine = engine.clone();
        handles.push(tokio::spawn(async move {
            engine.put(format!("k{i}"), "v").await.map(|_| i)
        }));
    }
    tokio::task::yield_now().await;
    engine.close().await.unwrap();

    let mut acked = Vec::new();
    for h in handles {
        match h.await.unwrap() {
            Ok(i) => acked.push(i),
            Err(EngineError::Closed) => {}
            Err(e) => panic!("unexpected error: {e}"),
        }
    }
    // Every acknowledged write is durable.
    let engine = Engine::open(config(dir.path())).await.unwrap();
    for i in acked {
        assert_eq!(engine.get(format!("k{i}").as_bytes()), Some(b("v")));
    }
    engine.close().await.unwrap();
}

#[tokio::test]
async fn interval_policy_syncs_in_background() {
    let dir = TempDir::new().unwrap();
    let cfg = config(dir.path()).with_sync_policy(SyncPolicy::Interval(Duration::from_millis(10)));
    let engine = Engine::open(cfg).await.unwrap();
    let lsn = engine.put("k", "v").await.unwrap();

    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    while engine.stats().durable_lsn < lsn {
        assert!(
            tokio::time::Instant::now() < deadline,
            "background sync never ran"
        );
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    engine.close().await.unwrap();
}

#[tokio::test]
async fn never_policy_still_syncs_on_explicit_request_and_close() {
    let dir = TempDir::new().unwrap();
    let engine = Engine::open(config(dir.path()).with_sync_policy(SyncPolicy::Never))
        .await
        .unwrap();
    engine.put("a", "1").await.unwrap();
    engine.put("b", "2").await.unwrap();
    assert_eq!(engine.stats().syncs, 0);
    assert_eq!(engine.sync().await.unwrap(), Lsn::new(2));
    // A second sync with nothing new does not hit the disk.
    engine.sync().await.unwrap();
    assert_eq!(engine.stats().syncs, 1);
    engine.close().await.unwrap();
}

#[tokio::test]
async fn dropping_all_handles_shuts_down_cleanly() {
    let dir = TempDir::new().unwrap();
    {
        let engine = Engine::open(config(dir.path())).await.unwrap();
        engine.put("k", "v").await.unwrap();
    }
    // Give the writer thread a moment to observe the closed channel.
    tokio::time::sleep(Duration::from_millis(50)).await;
    let engine = Engine::open(config(dir.path())).await.unwrap();
    assert_eq!(engine.get(b"k"), Some(b("v")));
    engine.close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn tiny_queue_applies_backpressure_without_deadlock() {
    let dir = TempDir::new().unwrap();
    let engine = Arc::new(
        Engine::open(config(dir.path()).with_queue_depth(1).with_max_batch(2))
            .await
            .unwrap(),
    );
    let mut handles = Vec::new();
    for i in 0..200 {
        let engine = Arc::clone(&engine);
        handles.push(tokio::spawn(async move {
            engine.put(format!("k{i}"), "v").await.unwrap()
        }));
    }
    for h in handles {
        h.await.unwrap();
    }
    assert_eq!(engine.len(), 200);
    engine.close().await.unwrap();
}

#[tokio::test]
async fn scan_prefix_sees_a_consistent_view() {
    let dir = TempDir::new().unwrap();
    let engine = Engine::open(config(dir.path())).await.unwrap();
    engine
        .write(
            WriteBatch::new()
                .put("user/1", "ada")
                .put("user/2", "grace")
                .put("user/3", "edsger")
                .put("group/1", "admins"),
        )
        .await
        .unwrap();
    let users = engine.scan_prefix(b"user/", 10);
    assert_eq!(users.len(), 3);
    assert_eq!(users[0], (b("user/1"), b("ada")));
    assert_eq!(engine.scan_prefix(b"user/", 1).len(), 1);
    engine.close().await.unwrap();
}
