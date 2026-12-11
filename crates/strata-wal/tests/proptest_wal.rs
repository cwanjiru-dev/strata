//! Property tests: arbitrary workloads round-trip, and every crash point
//! recovers to a prefix of what was written.

#![allow(clippy::unwrap_used)]

use std::fs::{self, OpenOptions};

use proptest::prelude::*;
use strata_wal::{Lsn, Wal, WalOptions};
use tempfile::TempDir;

fn opts(segment_bytes: u64) -> WalOptions {
    WalOptions {
        max_segment_bytes: segment_bytes,
        max_record_bytes: 4096,
        ..WalOptions::default()
    }
}

fn batches() -> impl Strategy<Value = Vec<Vec<Vec<u8>>>> {
    prop::collection::vec(
        prop::collection::vec(prop::collection::vec(any::<u8>(), 0..200), 0..8),
        1..20,
    )
}

fn collect(wal: &Wal) -> Vec<Vec<u8>> {
    wal.iter_from(wal.first_lsn())
        .unwrap()
        .map(|r| r.unwrap().payload)
        .collect()
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(64))]

    /// Whatever is appended and synced comes back byte-for-byte after reopen,
    /// regardless of how batches straddle segment boundaries.
    #[test]
    fn roundtrip_across_reopen(batches in batches(), seg in 64u64..2048) {
        let dir = TempDir::new().unwrap();
        let mut expected = Vec::new();
        {
            let (mut wal, _) = Wal::open(dir.path(), opts(seg)).unwrap();
            for batch in &batches {
                let first = wal.append_batch(batch).unwrap();
                prop_assert_eq!(first.get(), expected.len() as u64 + 1);
                expected.extend(batch.iter().cloned());
            }
            wal.sync().unwrap();
            prop_assert_eq!(collect(&wal), expected.clone());
        }
        let (wal, report) = Wal::open(dir.path(), opts(seg)).unwrap();
        prop_assert_eq!(report.records, expected.len() as u64);
        prop_assert_eq!(wal.next_lsn(), Lsn::new(expected.len() as u64 + 1));
        prop_assert_eq!(collect(&wal), expected);
    }

    /// Cutting the newest segment at any byte offset (a torn write) recovers
    /// to some prefix of the appended records, never to garbage, and the log
    /// accepts new appends afterwards.
    #[test]
    fn any_tail_cut_recovers_a_prefix(
        records in prop::collection::vec(prop::collection::vec(any::<u8>(), 0..64), 1..40),
        cut_frac in 0.0f64..1.0,
    ) {
        let dir = TempDir::new().unwrap();
        {
            let (mut wal, _) = Wal::open(dir.path(), opts(1 << 20)).unwrap();
            wal.append_batch(&records).unwrap();
            wal.sync().unwrap();
        }
        let seg = fs::read_dir(dir.path()).unwrap().next().unwrap().unwrap().path();
        let len = fs::metadata(&seg).unwrap().len();
        let cut = (len as f64 * cut_frac) as u64;
        OpenOptions::new().write(true).open(&seg).unwrap().set_len(cut).unwrap();

        let (mut wal, _) = Wal::open(dir.path(), opts(1 << 20)).unwrap();
        let recovered = collect(&wal);
        prop_assert!(recovered.len() <= records.len());
        prop_assert_eq!(&recovered[..], &records[..recovered.len()]);

        let lsn = wal.append(b"post-recovery").unwrap();
        prop_assert_eq!(lsn.get(), recovered.len() as u64 + 1);
    }

    /// Flipping any single byte of the newest segment never yields a record
    /// that was not written: recovery either keeps a valid prefix or reports
    /// corruption (for header damage).
    #[test]
    fn single_byte_flip_never_yields_foreign_data(
        records in prop::collection::vec(prop::collection::vec(any::<u8>(), 1..32), 1..16),
        pos_frac in 0.0f64..1.0,
        mask in 1u8..=255,
    ) {
        let dir = TempDir::new().unwrap();
        {
            let (mut wal, _) = Wal::open(dir.path(), opts(1 << 20)).unwrap();
            wal.append_batch(&records).unwrap();
            wal.sync().unwrap();
        }
        let seg = fs::read_dir(dir.path()).unwrap().next().unwrap().unwrap().path();
        let mut bytes = fs::read(&seg).unwrap();
        let pos = ((bytes.len() as f64) * pos_frac) as usize % bytes.len();
        bytes[pos] ^= mask;
        fs::write(&seg, &bytes).unwrap();

        match Wal::open(dir.path(), opts(1 << 20)) {
            Ok((wal, _)) => {
                let recovered = collect(&wal);
                prop_assert!(recovered.len() < records.len());
                prop_assert_eq!(&recovered[..], &records[..recovered.len()]);
            }
            Err(e) => prop_assert!(e.is_corruption(), "unexpected error: {}", e),
        }
    }
}
