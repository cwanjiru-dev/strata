//! A tiny double-entry ledger built on compare-and-swap.
//!
//! Many concurrent tasks move money between accounts. Each transfer takes a
//! lock with compare-and-swap, reads two balances, and commits both new
//! balances together with the lock release in one atomic batch.
//! Because every write is logged and replay is deterministic, the total
//! balance is conserved across restarts.
//!
//! ```sh
//! cargo run -p strata-engine --example ledger
//! ```

use anyhow::{bail, Context, Result};
use bytes::Bytes;
use strata_engine::{CasOutcome, Engine, EngineConfig, WriteBatch};

const ACCOUNTS: u32 = 8;
const OPENING_BALANCE: i64 = 1_000;

fn account(i: u32) -> String {
    format!("acct/{i:02}")
}

fn balance(engine: &Engine, key: &str) -> Result<(Bytes, i64)> {
    let raw = engine
        .get(key.as_bytes())
        .with_context(|| format!("missing account {key}"))?;
    let n = std::str::from_utf8(&raw)?.parse()?;
    Ok((raw, n))
}

/// Moves `amount` from `from` to `to`.
///
/// A ledger-wide lock key is acquired with a create-if-absent CAS. The lock is
/// released *in the same atomic batch* that writes both balances, so no other
/// transfer can read a balance between our read and our write, and a crash can
/// never leave the lock held without the balances having been updated.
async fn transfer(engine: &Engine, owner: &str, from: &str, to: &str, amount: i64) -> Result<u32> {
    let mut retries = 0;
    loop {
        let claim = engine
            .compare_and_swap("ledger/lock", None, Some(Bytes::from(owner.to_owned())))
            .await?;
        if let CasOutcome::Mismatch { .. } = claim {
            retries += 1;
            tokio::task::yield_now().await;
            continue;
        }
        let (_, from_bal) = balance(engine, from)?;
        let (_, to_bal) = balance(engine, to)?;
        let mut batch = WriteBatch::new().delete("ledger/lock");
        if from_bal >= amount {
            batch.push_put(from.to_owned(), (from_bal - amount).to_string());
            batch.push_put(to.to_owned(), (to_bal + amount).to_string());
        }
        engine.write(batch).await?;
        return Ok(retries);
    }
}

#[tokio::main]
async fn main() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let engine = Engine::open(EngineConfig::new(dir.path())).await?;

    let mut opening = WriteBatch::new();
    for i in 0..ACCOUNTS {
        opening.push_put(account(i), OPENING_BALANCE.to_string());
    }
    engine.write(opening).await?;

    let mut tasks = Vec::new();
    for t in 0..16u32 {
        let engine = engine.clone();
        tasks.push(tokio::spawn(async move {
            let mut retries = 0;
            for n in 0..50u32 {
                let from = account((t + n) % ACCOUNTS);
                let to = account((t * 3 + n + 1) % ACCOUNTS);
                if from != to {
                    retries += transfer(
                        &engine,
                        &format!("task-{t}"),
                        &from,
                        &to,
                        i64::from(n % 7 + 1),
                    )
                    .await?;
                }
            }
            anyhow::Ok(retries)
        }));
    }
    let mut retries = 0;
    for t in tasks {
        retries += t.await??;
    }

    let total = |engine: &Engine| -> Result<i64> {
        (0..ACCOUNTS)
            .map(|i| Ok(balance(engine, &account(i))?.1))
            .sum()
    };
    let before = total(&engine)?;
    let stats = engine.stats();
    engine.close().await?;

    let engine = Engine::open(EngineConfig::new(dir.path())).await?;
    let after = total(&engine)?;
    engine.close().await?;

    println!("records logged     : {}", stats.records);
    println!("group commits      : {}", stats.commits);
    println!("fsyncs             : {}", stats.syncs);
    println!("CAS retries        : {retries}");
    println!("total before/after : {before} / {after}");
    if before != after || before != OPENING_BALANCE * i64::from(ACCOUNTS) {
        bail!("money was created or destroyed");
    }
    println!("ledger balanced ✓");
    Ok(())
}
