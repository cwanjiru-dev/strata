# Strata

[![CI](https://github.com/cwanjiru-dev/strata/actions/workflows/ci.yml/badge.svg)](https://github.com/cwanjiru-dev/strata/actions/workflows/ci.yml)
![MSRV 1.85](https://img.shields.io/badge/MSRV-1.85-blue)
![License: MIT OR Apache-2.0](https://img.shields.io/badge/license-MIT%20OR%20Apache--2.0-blue)

**Strata is a crash-safe, ordered key-value store written in Rust.** At its core
is a segmented, checksummed write-ahead log. On top of the log sits a
deterministic state machine with group commit, compare-and-swap, atomic
batches and snapshots. A small Tokio TCP server exposes the store over a text
protocol that you can type by hand.

```text
$ stratad --data-dir ./data &
$ nc 127.0.0.1 7878
SET greeting "hello\nworld"
OK 1
CAS greeting "hello\nworld" "hi"
OK 2
GET greeting
VALUE "hi"
```

The codebase is written as a reference implementation. It contains no
`unsafe`, every invariant is documented, every recovery path has a test, and
the design trade-offs are written down below instead of left implicit.

---

## Contents

- [Workspace layout](#workspace-layout)
- [Quick start](#quick-start)
- [Architecture](#architecture)
- [Durability and crash recovery](#durability-and-crash-recovery)
- [Concurrency guarantees](#concurrency-guarantees)
- [Design trade-offs](#design-trade-offs)
- [Wire protocol](#wire-protocol)
- [Testing strategy](#testing-strategy)
- [Roadmap](#roadmap)
- [Contributing](#contributing)

## Workspace layout

| Crate | Kind | Purpose |
|---|---|---|
| [`strata-wal`](crates/strata-wal) | lib | Append-only log: segment files, record framing, CRC validation, torn-write recovery, retention. Synchronous; std + `crc32fast` only. |
| [`strata-engine`](crates/strata-engine) | lib | Async KV state machine: command codec, group-commit writer thread, snapshots and checkpoints, recovery. |
| [`strata-proto`](crates/strata-proto) | lib | Wire protocol: tokenizer with binary-safe quoting, typed `Request`/`Response`, encoders and parsers. |
| [`strata-server`](crates/strata-server) | lib | Tokio TCP server: connection limits, pipelining, idle timeouts, graceful shutdown. |
| [`stratad`](crates/stratad) | bin | Daemon: CLI, logging, signal handling. The only crate that uses `anyhow`. |

Dependencies run strictly downwards: `stratad → strata-server → {strata-engine,
strata-proto}` and `strata-engine → strata-wal`. Library crates report errors
with `thiserror` enums marked `#[non_exhaustive]`. `anyhow` appears only in
the binary and in examples.

## Quick start

```sh
# Build and test everything (exactly what CI runs)
cargo fmt --all --check
cargo clippy --workspace --all-targets -- -D warnings
cargo test --workspace
cargo doc --workspace --no-deps
cargo deny check          # supply-chain policy in deny.toml (cargo install --locked cargo-deny)

# Run the server
cargo run --release -p stratad -- --data-dir ./data --listen 127.0.0.1:7878

# Run the concurrent ledger example (money is conserved across restart)
cargo run -p strata-engine --example ledger
```

### Embedding the engine

```rust
use strata_engine::{Engine, EngineConfig, SyncPolicy, WriteBatch};

let engine = Engine::open(
    EngineConfig::new("./data").with_sync_policy(SyncPolicy::Always),
).await?;

engine.put("user/1", "ada").await?;
engine
    .write(WriteBatch::new().put("user/2", "grace").delete("user/1"))
    .await?;                                   // atomic, one WAL record
let users = engine.scan_prefix(b"user/", 100); // consistent point-in-time view
engine.checkpoint().await?;                    // snapshot + WAL truncation
engine.close().await?;                         // drain, final fsync, join writer
```

## Architecture

```text
   clients ──TCP──▶ strata-server ── one task per connection, in-order pipelining
                         │
                         ▼
   ┌──────────────────── Engine (Clone + Send + Sync) ───────────────────────┐
   │  callers encode Command ──▶ bounded mpsc queue ──▶ Writer (blocking thread)│
   │                                                    │                       │
   │                            ┌───────────────────────┤ group commit:         │
   │                            │ 1. drain ≤ max_batch   │                       │
   │                            │ 2. one write(2)  ──────┼──▶ strata-wal         │
   │                            │ 3. one fdatasync       │    segments/*.wal     │
   │                            │ 4. apply under write lock                      │
   │                            │ 5. reply via oneshot   │                       │
   │                            └────────────────────────┘                       │
   │  readers ──▶ RwLock<StateMachine> (BTreeMap<Bytes, Bytes>, applied LSN)    │
   │  checkpoint ──▶ snapshots/snapshot-<lsn>.snap ──▶ WAL prefix truncation     │
   └─────────────────────────────────────────────────────────────────────────┘
```

### The log (`strata-wal`)

A log is a directory of segment files named after their first LSN
(`00000000000000000001.wal`). Only the newest segment is written. Older
segments are sealed and never modified again.

```text
segment := header(24B) record*
header  := "STRATAWL" | version u16 | flags u16 | base_lsn u64 | crc32 u32
record  := len u32 | crc32(len‖lsn‖payload) u32 | lsn u64 | payload[len]
```

The record CRC covers the length and the LSN as well as the payload. A
corrupted length therefore cannot cause bytes to be read at the wrong
offset, and stale bytes from a reused file cannot pass as a current record.
LSNs are dense, so recovery also catches dropped or duplicated records.

### The engine (`strata-engine`)

* **Commands** (`Write(Vec<Mutation>)`, `CompareAndSwap`) are encoded with a
  versioned binary codec. Encoding happens on the caller's task, so the writer
  thread only does I/O and applies changes.
* **The state machine** is a `BTreeMap<Bytes, Bytes>` plus the last applied
  LSN. `apply` is a pure function with no clock, no randomness and no I/O.
  Because of that, replaying the log reproduces the outcome of every CAS,
  including failed attempts, which are logged as well.
* **Snapshots** are written to a temporary file, fsynced, renamed into place,
  and then the directory is fsynced. A CRC covers the whole file and keys
  must appear in strictly increasing order.

## Durability and crash recovery

| `SyncPolicy` | When a write is acknowledged | Lost on power failure | Readers can see un-synced data |
|---|---|---|---|
| `Always` *(default)* | after `fdatasync` | nothing acknowledged | no |
| `Interval(d)` | after `write(2)` | up to `d` of writes | yes |
| `Never` | after `write(2)` | everything since the last checkpoint/sync | yes |

None of the policies lose acknowledged writes when only the process crashes,
because the bytes are already in the OS page cache.

**Recovery** runs on `Engine::open`:

1. Delete leftover `*.snap.tmp` files. Load the newest snapshot that passes
   validation. If the newest one is damaged, fall back to an older one.
2. Open the WAL. Every record in every segment is checksummed.
   * A defect in a **sealed** segment, or a gap between segments, is reported
     as `Corruption`. Sealed segments were fsynced before the next segment was
     created, so a crash cannot explain the damage.
   * An invalid suffix of the **newest** segment is a torn write. It is
     truncated by default (`RecoveryMode::TruncateTail`). Under `Strict` it is
     reported as an error and the file is left untouched.
   * A segment whose header is shorter than 24 bytes is the result of a crash
     during rotation, and its header is rewritten.
3. Replay the log from `snapshot_lsn + 1`. If the WAL directory was lost but a
   snapshot exists, the log restarts at `snapshot_lsn + 1`.

**Checkpoints** run in this order: sync the WAL, write the snapshot, prune old
snapshots, and truncate the WAL only up to the *oldest retained* snapshot.
Because of that order, falling back to an older snapshot always finds the log
records it needs.

**Failure handling follows the "fsyncgate" rule.** After a failed `write(2)`
or `fsync(2)`, the kernel may already have dropped the dirty pages, so a retry
can report success for data that is gone. The WAL therefore poisons itself,
the engine writer halts (`EngineError::Halted`), and the process has to
reopen the store, which reruns recovery against what is actually on disk. A
write that returns a storage error has an unknown outcome, the same contract
any database gives for a failed commit.

## Concurrency guarantees

* **Single writer, enforced by types.** `Wal` mutations take `&mut self`, and
  the engine's writer thread is the only owner of the `Wal`.
* **Write-ahead ordering.** A mutation becomes visible to readers only after
  its record has been appended to the log, and under `Always` also synced.
* **Linearizable single-key operations.** Each write gets a unique, dense LSN,
  writes are applied in LSN order, and a write is acknowledged only after it
  is visible. A read that starts after an acknowledgement sees that write.
* **Atomic batches.** A `WriteBatch` is one WAL record. After a crash, either
  the whole batch is present or none of it is (tested by tearing the final
  record).
* **Per-caller FIFO.** One task's sequential writes receive increasing LSNs.
  The queue never reorders writes around `sync`, `checkpoint` or `close`
  messages.
* **Backpressure.** The request queue is bounded (`queue_depth`), so slow
  storage propagates back to callers instead of growing memory without limit.
* **Shutdown.** `close()` drains writes that were already queued, gives every
  caller a definite answer (`Ok` or `Closed`), does a final sync and joins the
  writer thread. Dropping every handle also stops the writer, using a
  `WeakSender` so the interval ticker cannot keep the engine alive.
* **No `unsafe`.** `unsafe_code = "forbid"` is set for the whole workspace.

## Design trade-offs

| Decision | Why | Cost / future work |
|---|---|---|
| Dedicated blocking writer thread instead of async file I/O | File I/O on Linux is blocking regardless. One owner thread means no locking around the WAL, and group commit falls out of draining the queue. | One core handles all appends. This is fine because a single fsync dominates write latency. |
| In-memory `BTreeMap` state | Reads are simple, fast and consistent. Snapshots stay trivial. | The dataset must fit in RAM. An LSM or B-tree backend could replace `StateMachine` behind the same `apply` contract. |
| Checkpoint pauses the writer | Snapshot LSN and state are exactly consistent without MVCC. | Writes queue up (they are not lost) while a large snapshot is written. A background checkpoint could reuse the `Bytes`-cheap clone. |
| CAS evaluated at apply time and always logged | Replay is deterministic and callers need no separate read-validate step. | Failed CAS attempts take up log space. |
| Segment-granular retention | Whole files can be deleted without rewriting. | Up to one segment of records older than needed is kept. |
| Text protocol | Easy to debug with `nc`, and binary-safe through quoting. | Escaping overhead on binary-heavy workloads. A length-prefixed binary frame could be negotiated. |
| CRC-32 (IEEE) via `crc32fast` | Fast with SIMD and strong enough to detect torn or flipped data. | It is not a cryptographic MAC and does not protect against tampering. |
| Batches never split across segments | Torn-write recovery is all-or-suffix within one file. | A segment can exceed `max_segment_bytes` by one batch. |

## Wire protocol

Each request is one line and gets one response line, so clients can pipeline
freely. Tokens are bare words or double-quoted strings with `\\ \" \n \r \t
\0 \xHH` escapes. The bare word `NIL` means "absent".

| Request | Response |
|---|---|
| `PING` | `PONG` |
| `GET <key>` | `VALUE <v>` / `NIL` |
| `SET <key> <value>` | `OK <lsn>` |
| `DEL <key>` | `OK <lsn>` |
| `CAS <key> <expected\|NIL> <new\|NIL>` | `OK <lsn>` / `CASFAIL <lsn> <current\|NIL>` |
| `SCAN <prefix> [limit]` | `ENTRIES <n> <k1> <v1> …` |
| `SYNC` | `DURABLE <lsn>` |
| `CHECKPOINT` | `CHECKPOINT <lsn> <entries> <bytes>` |
| `STATS` | `STATS name=value …` |
| `QUIT` | `BYE` (then close) |

Errors look like `ERR <PROTO|INVALID|UNAVAILABLE|STORAGE> "<message>"`.
Protocol errors do not close the connection, except when a line is too long.
In that case the server reads and discards the rest of the input before
closing, so the error response is not destroyed by a TCP RST.

## Testing strategy

| Layer | Techniques |
|---|---|
| WAL | Unit tests for framing. Every truncation point of a record is rejected. Bit flips in segment headers. Integration tests for torn tails, sealed-segment corruption, gaps, torn headers, strict mode and retention. **Property tests**: arbitrary batches round-trip across reopen and rotation; cutting the tail at *any* byte recovers a prefix; flipping *any* byte never produces foreign data. |
| Engine | 32-way concurrent group commit with dense-LSN assertions. A contended CAS counter with no lost updates, checked again after replay. Torn batch atomicity. Snapshot fallback. Unrecoverable-gap detection. Writes racing `close`. A depth-1 queue under backpressure. A **model-based property test** checks the engine against a `BTreeMap` across random reopens and checkpoints. |
| Codec / protocol | Round-trip properties. Every strict prefix fails cleanly. Parsers never panic on arbitrary bytes. Responses are always printable ASCII. |
| Server | Real TCP sockets: pipelining order, binary-safe values, connection limits, idle timeouts, oversized lines, durable graceful shutdown. |

## Roadmap

These features fit the current design and make good first contributions:

- [ ] **Directory locking.** An advisory `flock` on `LOCK` so that two
      processes cannot open the same data directory.
- [ ] **Background checkpoints.** Write the snapshot on a separate thread
      while the writer keeps committing.
- [ ] **Conditional batches.** Multi-key CAS (`WriteBatch` with guards), so
      the ledger example would not need a lock key.
- [ ] **TTL / expiry.** This needs a logged logical clock so that replay stays
      deterministic.
- [ ] **Watch/subscribe.** Stream WAL records from an LSN using `WalIter`
      (the groundwork for replication).
- [ ] **Range scans** with an exclusive end bound and reverse iteration.
- [ ] **Windows CI.** `sync_dir` is a no-op there and the file-sharing
      semantics need auditing.
- [ ] **Metrics export** (Prometheus) built on `EngineStats` and server
      counters.

## Contributing

See [CONTRIBUTING.md](CONTRIBUTING.md). In short: run the CI commands
above, add tests for every behaviour change, and document every new public
item.

Please follow the [code of conduct](CODE_OF_CONDUCT.md), and report security
problems privately as described in [SECURITY.md](SECURITY.md). Release notes
are in [CHANGELOG.md](CHANGELOG.md).

## License

Licensed under either of [Apache License, Version 2.0](LICENSE-APACHE) or
[MIT license](LICENSE-MIT) at your option.
