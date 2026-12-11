# Contributing to Strata

Thanks for helping! This document covers what reviewers will look for.

## Before you open a PR

Run exactly what CI runs:

```sh
cargo fmt --all --check
cargo clippy --workspace --all-targets -- -D warnings
cargo test --workspace
RUSTDOCFLAGS="-D warnings" cargo doc --workspace --no-deps
cargo deny check   # needs cargo-deny: cargo install --locked cargo-deny
```

## Ground rules

- **No `unsafe`.** `unsafe_code` is `forbid` workspace-wide. If you believe
  you need it, open an issue first with a benchmark and a safety argument.
- **Errors:** library crates use `thiserror` enums marked `#[non_exhaustive]`;
  `anyhow` is only allowed in `stratad` and in examples.
- **Docs:** every public item needs rustdoc (`missing_docs` is on). Document
  panics, errors and concurrency/durability guarantees, not just behaviour.
- **Tests:** every bug fix needs a regression test that fails without the
  fix. Changes to on-disk formats need recovery tests (torn writes, bit flips)
  and a format version bump.
- **Determinism:** `StateMachine::apply` must stay a pure function of the
  state and the command — no clocks, randomness, or I/O — or replay breaks.
- **Ordering:** the engine writer must never reply to a write before it is
  appended (and synced under `SyncPolicy::Always`) and applied.

## On-disk format changes

Formats are versioned separately from crate versions:

| Format | Where | Current |
|---|---|---|
| WAL segment | `strata-wal/src/format.rs` | 1 |
| Command codec | `strata-engine/src/command.rs` | 1 |
| Snapshot | `strata-engine/src/snapshot.rs` | 1 |

Readers must reject versions they do not understand rather than guessing.

## Commit messages

We use [Conventional Commits](https://www.conventionalcommits.org/):
`feat(engine): …`, `fix(wal): …`, `test(server): …`, `docs: …`, `ci: …`.
Keep commits focused; explain *why* in the body.

## Releasing

1. Bump `version` in the workspace `Cargo.toml` (and the internal dependency versions) and move the *Unreleased* entries in `CHANGELOG.md` under the new version.
2. Tag with `git tag -a vX.Y.Z -m "strata X.Y.Z"` and push the tag. The release workflow runs the tests, builds `stratad` for each platform, checks that the tag matches `stratad --version`, and publishes the archives with `SHA256SUMS`.
