//! Model-based property test: the engine, including across reopens and
//! checkpoints, must behave exactly like a `BTreeMap`.

#![allow(clippy::unwrap_used)]

use std::collections::BTreeMap;

use bytes::Bytes;
use proptest::prelude::*;
use strata_engine::{CasOutcome, Engine, EngineConfig, SyncPolicy, WriteBatch};
use tempfile::TempDir;

#[derive(Debug, Clone)]
enum Op {
    Put(u8, u8),
    Delete(u8),
    Batch(Vec<(u8, Option<u8>)>),
    Cas(u8, Option<u8>, Option<u8>),
    Checkpoint,
    Reopen,
}

// A small key and value space makes collisions (and CAS matches) common.
fn key(k: u8) -> Bytes {
    Bytes::from(format!("key-{}", k % 8))
}

fn val(v: u8) -> Bytes {
    Bytes::from(format!("val-{}", v % 4))
}

fn op_strategy() -> impl Strategy<Value = Op> {
    prop_oneof![
        6 => (any::<u8>(), any::<u8>()).prop_map(|(k, v)| Op::Put(k, v)),
        2 => any::<u8>().prop_map(Op::Delete),
        2 => prop::collection::vec((any::<u8>(), prop::option::of(any::<u8>())), 1..5)
            .prop_map(Op::Batch),
        4 => (any::<u8>(), prop::option::of(any::<u8>()), prop::option::of(any::<u8>()))
            .prop_map(|(k, e, n)| Op::Cas(k, e, n)),
        1 => Just(Op::Checkpoint),
        1 => Just(Op::Reopen),
    ]
}

fn cfg(dir: &std::path::Path) -> EngineConfig {
    EngineConfig::new(dir)
        .with_sync_policy(SyncPolicy::Never)
        .with_segment_bytes(256)
        .with_checkpoint_every(Some(17))
}

async fn run(ops: Vec<Op>) {
    let dir = TempDir::new().unwrap();
    let mut engine = Engine::open(cfg(dir.path())).await.unwrap();
    let mut model: BTreeMap<Bytes, Bytes> = BTreeMap::new();

    for op in ops {
        match op {
            Op::Put(k, v) => {
                engine.put(key(k), val(v)).await.unwrap();
                model.insert(key(k), val(v));
            }
            Op::Delete(k) => {
                engine.delete(key(k)).await.unwrap();
                model.remove(&key(k));
            }
            Op::Batch(entries) => {
                let mut batch = WriteBatch::new();
                for (k, v) in entries {
                    match v {
                        Some(v) => {
                            batch.push_put(key(k), val(v));
                            model.insert(key(k), val(v));
                        }
                        None => {
                            batch.push_delete(key(k));
                            model.remove(&key(k));
                        }
                    }
                }
                engine.write(batch).await.unwrap();
            }
            Op::Cas(k, e, n) => {
                let expected = e.map(val);
                let new = n.map(val);
                let outcome = engine
                    .compare_and_swap(key(k), expected.clone(), new.clone())
                    .await
                    .unwrap();
                let current = model.get(&key(k)).cloned();
                if current == expected {
                    assert!(outcome.is_swapped(), "model expected a swap");
                    match new {
                        Some(v) => model.insert(key(k), v),
                        None => model.remove(&key(k)),
                    };
                } else {
                    match outcome {
                        CasOutcome::Mismatch { current: seen, .. } => assert_eq!(seen, current),
                        CasOutcome::Swapped { .. } => panic!("model expected a mismatch"),
                    }
                }
            }
            Op::Checkpoint => {
                engine.checkpoint().await.unwrap();
            }
            Op::Reopen => {
                engine.close().await.unwrap();
                engine = Engine::open(cfg(dir.path())).await.unwrap();
            }
        }
        let actual: BTreeMap<_, _> = engine.scan_prefix(b"", usize::MAX).into_iter().collect();
        assert_eq!(actual, model);
    }

    // A final reopen must reproduce the model exactly.
    let applied = engine.applied_lsn();
    engine.close().await.unwrap();
    let engine = Engine::open(cfg(dir.path())).await.unwrap();
    assert_eq!(engine.applied_lsn(), applied);
    let actual: BTreeMap<_, _> = engine.scan_prefix(b"", usize::MAX).into_iter().collect();
    assert_eq!(actual, model);
    engine.close().await.unwrap();
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(48))]

    #[test]
    fn engine_matches_btreemap_model(ops in prop::collection::vec(op_strategy(), 1..80)) {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        rt.block_on(run(ops));
    }
}
