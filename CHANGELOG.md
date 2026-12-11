# Changelog

All notable changes to this project are documented here. The format follows
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and the project
adheres to [Semantic Versioning](https://semver.org/). Before 1.0, minor
versions may break APIs; on-disk formats are versioned independently (see
CONTRIBUTING.md).

## [Unreleased]

### Added
- Security policy, code of conduct, structured issue forms and `.editorconfig`.
- `cargo-deny` policy (`deny.toml`) for licences, bans, sources and RustSec advisories, enforced in CI.
- Release workflow: tagging `vX.Y.Z` tests, builds and publishes `stratad` binaries for Linux (x86_64, aarch64) and macOS (aarch64) with a `SHA256SUMS` file. The tag must match the crate version.

## [0.1.0] - 2026-12-11

### Added
- `strata-wal`: segmented, CRC-checked write-ahead log with torn-tail
  recovery, poisoning after I/O failure, segment-granular truncation, and
  `initial_lsn` for restarting a log after a snapshot.
- `strata-engine`: async key-value engine with group commit, compare-and-swap,
  atomic write batches, `SyncPolicy::{Always, Interval, Never}`, snapshots
  with N-deep retention and corrupt-snapshot fallback, and automatic
  checkpoints.
- `strata-proto`: line protocol with binary-safe quoting.
- `strata-server`: TCP front end with connection limits, pipelining, idle
  timeouts, lingering close on oversized lines, and graceful shutdown.
- `stratad`: daemon binary with CLI/env configuration and SIGTERM handling.

### Fixed (during pre-release hardening)
- A request of exactly `max_line_bytes` terminated by `\r\n` was rejected;
  the read limit now reserves room for the full terminator.
- Engine counters are published before a commit is acknowledged, so
  `stats()` read after an acknowledged write always includes it.

[Unreleased]: https://github.com/cwanjiru-dev/strata/compare/v0.1.0...HEAD
[0.1.0]: https://github.com/cwanjiru-dev/strata/releases/tag/v0.1.0
