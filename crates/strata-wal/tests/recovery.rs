//! Crash-recovery and retention behaviour of the write-ahead log.

#![allow(clippy::unwrap_used)]

use std::fs::{self, OpenOptions};
use std::io::{Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};

use strata_wal::{Lsn, RecoveryMode, Wal, WalError, WalOptions};
use tempfile::TempDir;

fn small_segments() -> WalOptions {
    WalOptions {
        max_segment_bytes: 256,
        ..WalOptions::default()
    }
}

fn payload(i: u64) -> Vec<u8> {
    format!("record-{i:04}").into_bytes()
}

fn read_all(wal: &Wal, from: Lsn) -> Vec<(u64, Vec<u8>)> {
    wal.iter_from(from)
        .unwrap()
        .map(|r| {
            let r = r.unwrap();
            (r.lsn.get(), r.payload)
        })
        .collect()
}

fn segments(dir: &Path) -> Vec<PathBuf> {
    let mut v: Vec<_> = fs::read_dir(dir)
        .unwrap()
        .map(|e| e.unwrap().path())
        .filter(|p| p.extension().is_some_and(|e| e == "wal"))
        .collect();
    v.sort();
    v
}

fn fill(dir: &Path, opts: WalOptions, n: u64) -> Wal {
    let (mut wal, _) = Wal::open(dir, opts).unwrap();
    for i in 1..=n {
        assert_eq!(wal.append(&payload(i)).unwrap(), Lsn::new(i));
    }
    wal.sync().unwrap();
    wal
}

#[test]
fn reopen_preserves_all_records_across_segments() {
    let dir = TempDir::new().unwrap();
    let wal = fill(dir.path(), small_segments(), 100);
    assert!(wal.segment_count() > 3, "expected rotation");
    drop(wal);

    let (wal, report) = Wal::open(dir.path(), small_segments()).unwrap();
    assert_eq!(report.records, 100);
    assert_eq!(report.truncated_bytes, 0);
    assert_eq!(wal.next_lsn(), Lsn::new(101));
    assert_eq!(wal.durable_lsn(), Lsn::new(100));
    let all = read_all(&wal, Lsn::FIRST);
    assert_eq!(all.len(), 100);
    for (i, (lsn, p)) in all.into_iter().enumerate() {
        assert_eq!(lsn, i as u64 + 1);
        assert_eq!(p, payload(lsn));
    }
}

#[test]
fn torn_tail_is_truncated_and_appends_continue() {
    let dir = TempDir::new().unwrap();
    drop(fill(dir.path(), WalOptions::default(), 10));

    // Simulate a crash in the middle of writing record 11.
    let seg = segments(dir.path()).pop().unwrap();
    let mut f = OpenOptions::new().append(true).open(&seg).unwrap();
    f.write_all(&[0x2a, 0, 0, 0, 0xde, 0xad]).unwrap();
    drop(f);

    let (mut wal, report) = Wal::open(dir.path(), WalOptions::default()).unwrap();
    assert_eq!(report.truncated_bytes, 6);
    assert_eq!(wal.next_lsn(), Lsn::new(11));
    assert_eq!(wal.append(b"after-crash").unwrap(), Lsn::new(11));
    wal.sync().unwrap();
    drop(wal);

    let (wal, report) = Wal::open(dir.path(), WalOptions::default()).unwrap();
    assert_eq!(report.truncated_bytes, 0);
    let all = read_all(&wal, Lsn::new(10));
    assert_eq!(all, vec![(10, payload(10)), (11, b"after-crash".to_vec())]);
}

#[test]
fn strict_mode_refuses_torn_tail_without_modifying_it() {
    let dir = TempDir::new().unwrap();
    drop(fill(dir.path(), WalOptions::default(), 3));
    let seg = segments(dir.path()).pop().unwrap();
    let mut f = OpenOptions::new().append(true).open(&seg).unwrap();
    f.write_all(b"garbage").unwrap();
    drop(f);
    let len_before = fs::metadata(&seg).unwrap().len();

    let strict = WalOptions {
        recovery: RecoveryMode::Strict,
        ..WalOptions::default()
    };
    let err = Wal::open(dir.path(), strict).unwrap_err();
    assert!(err.is_corruption(), "{err}");
    assert_eq!(fs::metadata(&seg).unwrap().len(), len_before);
}

#[test]
fn checksum_failure_in_tail_truncates_from_that_record() {
    let dir = TempDir::new().unwrap();
    drop(fill(dir.path(), WalOptions::default(), 5));
    let seg = segments(dir.path()).pop().unwrap();

    // Flip a payload byte in the last record.
    let len = fs::metadata(&seg).unwrap().len();
    let mut f = OpenOptions::new()
        .read(true)
        .write(true)
        .open(&seg)
        .unwrap();
    f.seek(SeekFrom::Start(len - 2)).unwrap();
    f.write_all(b"X").unwrap();
    drop(f);

    let (wal, report) = Wal::open(dir.path(), WalOptions::default()).unwrap();
    assert!(report.truncated_bytes > 0);
    assert_eq!(wal.last_lsn(), Lsn::new(4));
}

#[test]
fn corruption_in_sealed_segment_is_fatal() {
    let dir = TempDir::new().unwrap();
    drop(fill(dir.path(), small_segments(), 50));
    let first = segments(dir.path()).remove(0);

    let mut f = OpenOptions::new()
        .read(true)
        .write(true)
        .open(&first)
        .unwrap();
    f.seek(SeekFrom::Start(40)).unwrap();
    f.write_all(b"\xff").unwrap();
    drop(f);

    let err = Wal::open(dir.path(), small_segments()).unwrap_err();
    assert!(
        matches!(err, WalError::Corruption { ref path, .. } if *path == first),
        "{err}"
    );
}

#[test]
fn missing_middle_segment_is_detected_as_gap() {
    let dir = TempDir::new().unwrap();
    drop(fill(dir.path(), small_segments(), 50));
    let segs = segments(dir.path());
    assert!(segs.len() >= 3);
    fs::remove_file(&segs[1]).unwrap();

    let err = Wal::open(dir.path(), small_segments()).unwrap_err();
    assert!(err.to_string().contains("segment gap"), "{err}");
}

#[test]
fn torn_segment_header_is_rewritten() {
    let dir = TempDir::new().unwrap();
    drop(fill(dir.path(), WalOptions::default(), 4));

    // A crash right after creating segment 5's file but before its header
    // reached the disk.
    let torn = dir.path().join(format!("{:020}.wal", 5));
    fs::write(&torn, b"STRA").unwrap();

    let (mut wal, report) = Wal::open(dir.path(), WalOptions::default()).unwrap();
    assert!(report.repaired_header);
    assert_eq!(wal.next_lsn(), Lsn::new(5));
    wal.append(b"five").unwrap();
    wal.sync().unwrap();
    drop(wal);

    let (wal, _) = Wal::open(dir.path(), WalOptions::default()).unwrap();
    assert_eq!(read_all(&wal, Lsn::new(5)), vec![(5, b"five".to_vec())]);
}

#[test]
fn truncate_prefix_is_segment_granular_and_keeps_active() {
    let dir = TempDir::new().unwrap();
    let mut wal = fill(dir.path(), small_segments(), 60);
    let before = wal.segment_count();

    assert_eq!(wal.truncate_prefix(Lsn::FIRST).unwrap(), 0);
    let removed = wal.truncate_prefix(Lsn::new(30)).unwrap();
    assert!(removed > 0);
    assert_eq!(wal.segment_count(), before - removed);
    assert!(wal.first_lsn() <= Lsn::new(30));

    // Everything from 30 onwards is still readable; older LSNs are gone.
    let tail = read_all(&wal, Lsn::new(30));
    assert_eq!(tail.first().unwrap().0, 30);
    assert_eq!(tail.last().unwrap().0, 60);
    let err = wal.iter_from(Lsn::FIRST).unwrap_err();
    assert!(matches!(err, WalError::Truncated { .. }));

    // Truncating past the end never deletes the active segment.
    wal.truncate_prefix(Lsn::new(u64::MAX)).unwrap();
    assert_eq!(wal.segment_count(), 1);
    drop(wal);

    let (wal, _) = Wal::open(dir.path(), small_segments()).unwrap();
    assert_eq!(wal.next_lsn(), Lsn::new(61));
}

#[test]
fn iterators_are_bounded_at_creation() {
    let dir = TempDir::new().unwrap();
    let mut wal = fill(dir.path(), WalOptions::default(), 3);
    let it = wal.iter_from(Lsn::FIRST).unwrap();
    wal.append(b"late").unwrap();
    assert_eq!(it.count(), 3);
    assert_eq!(wal.iter_from(wal.next_lsn()).unwrap().count(), 0);
    assert!(matches!(
        wal.iter_from(Lsn::new(99)),
        Err(WalError::OutOfRange { .. })
    ));
}

#[test]
fn oversized_record_rejects_whole_batch() {
    let dir = TempDir::new().unwrap();
    let opts = WalOptions {
        max_record_bytes: 8,
        ..WalOptions::default()
    };
    let (mut wal, _) = Wal::open(dir.path(), opts).unwrap();
    let err = wal
        .append_batch([b"ok".as_slice(), b"far too large".as_slice()])
        .unwrap_err();
    assert!(matches!(err, WalError::RecordTooLarge { len: 13, max: 8 }));
    assert_eq!(wal.next_lsn(), Lsn::FIRST);
    assert!(!wal.is_poisoned());
    assert_eq!(wal.append(b"fine").unwrap(), Lsn::FIRST);
}

#[test]
fn initial_lsn_applies_only_to_empty_logs() {
    let dir = TempDir::new().unwrap();
    let opts = WalOptions {
        initial_lsn: Lsn::new(1000),
        ..WalOptions::default()
    };
    let (mut wal, _) = Wal::open(dir.path(), opts.clone()).unwrap();
    assert_eq!(wal.append(b"x").unwrap(), Lsn::new(1000));
    wal.sync().unwrap();
    drop(wal);

    let reopened = WalOptions {
        initial_lsn: Lsn::new(5),
        ..opts
    };
    let (wal, _) = Wal::open(dir.path(), reopened).unwrap();
    assert_eq!(wal.next_lsn(), Lsn::new(1001));
    assert_eq!(wal.first_lsn(), Lsn::new(1000));
}

#[test]
fn foreign_files_are_ignored() {
    let dir = TempDir::new().unwrap();
    fs::write(dir.path().join("README"), b"not a segment").unwrap();
    fs::write(dir.path().join("1.wal"), b"wrong name width").unwrap();
    let (mut wal, report) = Wal::open(dir.path(), WalOptions::default()).unwrap();
    assert_eq!(report.segments, 0);
    wal.append(b"ok").unwrap();
}

#[test]
fn invalid_options_are_rejected() {
    let dir = TempDir::new().unwrap();
    for opts in [
        WalOptions {
            max_segment_bytes: 10,
            ..WalOptions::default()
        },
        WalOptions {
            max_record_bytes: 0,
            ..WalOptions::default()
        },
        WalOptions {
            initial_lsn: Lsn::ZERO,
            ..WalOptions::default()
        },
    ] {
        assert!(matches!(
            Wal::open(dir.path(), opts),
            Err(WalError::InvalidOptions(_))
        ));
    }
}

#[test]
fn iterator_is_send_and_usable_from_another_thread() {
    let dir = TempDir::new().unwrap();
    let mut wal = fill(dir.path(), small_segments(), 40);
    let it = wal.iter_from(Lsn::new(5)).unwrap();
    let handle = std::thread::spawn(move || it.map(|r| r.unwrap().lsn.get()).collect::<Vec<_>>());
    // The writer keeps going concurrently.
    for i in 41..=80 {
        wal.append(&payload(i)).unwrap();
    }
    let seen = handle.join().unwrap();
    assert_eq!(seen, (5..=40).collect::<Vec<_>>());
}
