//! The [`Wal`] handle: recovery, appends, durability, and retention.

use std::fs::{self, File, OpenOptions};
use std::io::{Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};

use crate::error::{Result, WalError};
use crate::format::{self, SEGMENT_HEADER_LEN};
use crate::iter::WalIter;
use crate::segment::{self, HeaderState};
use crate::Lsn;

/// How recovery treats an invalid record at the end of the newest segment.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum RecoveryMode {
    /// Treat an invalid suffix of the newest segment as a torn write: truncate
    /// it away and continue. Invalid data anywhere else is still an error.
    ///
    /// This is the right choice for crash recovery, because a crash during
    /// `write(2)` can leave a partially written record that was never
    /// acknowledged to any caller.
    #[default]
    TruncateTail,
    /// Refuse to open a log with any invalid bytes. Useful for offline
    /// verification tools that must not modify the log.
    Strict,
}

/// Configuration for opening a [`Wal`].
#[derive(Debug, Clone)]
pub struct WalOptions {
    /// Soft size limit for a segment. When the active segment reaches this
    /// size, the next append starts a new segment. A single batch is never
    /// split, so a segment may exceed this limit by up to one batch.
    pub max_segment_bytes: u64,
    /// Hard upper bound on the payload size of a single record.
    pub max_record_bytes: u32,
    /// How to handle a torn tail during recovery.
    pub recovery: RecoveryMode,
    /// LSN assigned to the first record when the directory contains no
    /// segments. Lets a higher layer restart the log after a snapshot that
    /// already covers everything below this LSN. Ignored for non-empty logs.
    pub initial_lsn: Lsn,
}

impl Default for WalOptions {
    fn default() -> Self {
        WalOptions {
            max_segment_bytes: 64 * 1024 * 1024,
            max_record_bytes: 16 * 1024 * 1024,
            recovery: RecoveryMode::TruncateTail,
            initial_lsn: Lsn::FIRST,
        }
    }
}

impl WalOptions {
    fn validate(&self) -> Result<()> {
        if self.max_segment_bytes <= SEGMENT_HEADER_LEN as u64 {
            return Err(WalError::InvalidOptions(
                "max_segment_bytes must exceed the segment header size",
            ));
        }
        if self.max_record_bytes == 0 {
            return Err(WalError::InvalidOptions(
                "max_record_bytes must be non-zero",
            ));
        }
        if self.initial_lsn.is_zero() {
            return Err(WalError::InvalidOptions("initial_lsn must be non-zero"));
        }
        Ok(())
    }
}

/// What recovery found and did when the log was opened.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
#[non_exhaustive]
pub struct RecoveryReport {
    /// Number of segment files found.
    pub segments: usize,
    /// Number of valid records across all segments.
    pub records: u64,
    /// Bytes discarded from the tail of the newest segment.
    pub truncated_bytes: u64,
    /// Whether a torn segment header was rewritten.
    pub repaired_header: bool,
}

/// Immutable description of a segment, shared with readers.
#[derive(Debug, Clone)]
pub(crate) struct SegmentInfo {
    pub(crate) base: Lsn,
    pub(crate) path: PathBuf,
}

#[derive(Debug)]
struct Active {
    info: SegmentInfo,
    file: File,
    len: u64,
}

/// A segmented, checksummed, append-only write-ahead log.
///
/// # Concurrency
///
/// `Wal` is a single-writer structure: every mutating method takes
/// `&mut self`, so the borrow checker guarantees there is exactly one writer.
/// Readers created with [`Wal::iter_from`] open their own file handles and
/// can be moved to other threads; they observe a consistent prefix of the
/// log bounded by the last LSN appended *before* the iterator was created.
///
/// # Durability
///
/// [`append`](Wal::append) hands bytes to the operating system but does not
/// make them durable. Call [`sync`](Wal::sync) to `fdatasync` the active
/// segment; only records at or below [`durable_lsn`](Wal::durable_lsn) are
/// guaranteed to survive power loss. Segment creation and deletion also sync
/// the containing directory so that the set of segment files is itself
/// crash-consistent.
#[derive(Debug)]
pub struct Wal {
    dir: PathBuf,
    opts: WalOptions,
    /// Sealed segments, oldest first. Never modified once sealed.
    sealed: Vec<SegmentInfo>,
    active: Active,
    next_lsn: Lsn,
    durable_lsn: Lsn,
    poisoned: bool,
    scratch: Vec<u8>,
}

impl Wal {
    /// Opens (or creates) the log stored in `dir`, running crash recovery.
    ///
    /// # Errors
    ///
    /// Returns [`WalError::Corruption`] if any sealed segment is invalid, if
    /// segments are not contiguous, or if the newest segment has an invalid
    /// suffix while [`RecoveryMode::Strict`] is selected.
    pub fn open(dir: impl AsRef<Path>, opts: WalOptions) -> Result<(Self, RecoveryReport)> {
        opts.validate()?;
        let dir = dir.as_ref().to_path_buf();
        fs::create_dir_all(&dir).map_err(|e| WalError::io(&dir, e))?;

        let listed = segment::list(&dir)?;
        let mut report = RecoveryReport {
            segments: listed.len(),
            ..RecoveryReport::default()
        };

        let Some(((tail_base, tail_path), sealed_entries)) = listed.split_last() else {
            let (file, path) = segment::create(&dir, opts.initial_lsn)?;
            let wal = Wal {
                dir,
                active: Active {
                    info: SegmentInfo {
                        base: opts.initial_lsn,
                        path,
                    },
                    file,
                    len: SEGMENT_HEADER_LEN as u64,
                },
                sealed: Vec::new(),
                next_lsn: opts.initial_lsn,
                durable_lsn: opts.initial_lsn.prev().unwrap_or(Lsn::ZERO),
                poisoned: false,
                scratch: Vec::new(),
                opts,
            };
            return Ok((wal, report));
        };

        // Sealed segments must be complete, valid, and contiguous.
        let mut sealed = Vec::with_capacity(sealed_entries.len());
        let mut expected_base: Option<Lsn> = None;
        for (base, path) in sealed_entries {
            check_contiguous(path, expected_base, *base)?;
            let scan = segment::scan(path, *base, opts.max_record_bytes)?;
            if scan.header == HeaderState::Torn {
                return Err(WalError::corruption(
                    path,
                    0,
                    "sealed segment has a torn header",
                ));
            }
            if let Some((offset, reason)) = scan.invalid {
                return Err(WalError::corruption(path, offset, reason));
            }
            report.records += scan.records;
            expected_base = Some(Lsn::new(base.get() + scan.records));
            sealed.push(SegmentInfo {
                base: *base,
                path: path.clone(),
            });
        }

        // The tail segment may end in a torn write.
        check_contiguous(tail_path, expected_base, *tail_base)?;
        let scan = segment::scan(tail_path, *tail_base, opts.max_record_bytes)?;
        let mut file = OpenOptions::new()
            .read(true)
            .append(true)
            .open(tail_path)
            .map_err(|e| WalError::io(tail_path, e))?;

        let valid_len = match scan.header {
            HeaderState::Torn => {
                if opts.recovery == RecoveryMode::Strict {
                    return Err(WalError::corruption(tail_path, 0, "torn segment header"));
                }
                tracing::warn!(path = %tail_path.display(), "rewriting torn segment header");
                segment::write_header(&mut file, tail_path, *tail_base)?;
                report.repaired_header = true;
                report.truncated_bytes += scan.file_len;
                SEGMENT_HEADER_LEN as u64
            }
            HeaderState::Valid => {
                if let Some((offset, reason)) = &scan.invalid {
                    if opts.recovery == RecoveryMode::Strict {
                        return Err(WalError::corruption(tail_path, *offset, reason.clone()));
                    }
                    let dropped = scan.file_len - scan.valid_len;
                    tracing::warn!(
                        path = %tail_path.display(),
                        offset,
                        dropped,
                        %reason,
                        "truncating torn tail"
                    );
                    file.set_len(scan.valid_len)
                        .map_err(|e| WalError::io(tail_path, e))?;
                    file.sync_all().map_err(|e| WalError::io(tail_path, e))?;
                    report.truncated_bytes += dropped;
                }
                scan.valid_len
            }
        };
        report.records += scan.records;
        file.seek(SeekFrom::End(0))
            .map_err(|e| WalError::io(tail_path, e))?;

        let next_lsn = scan.last_lsn(*tail_base).map_or(*tail_base, Lsn::next);
        let wal = Wal {
            dir,
            sealed,
            active: Active {
                info: SegmentInfo {
                    base: *tail_base,
                    path: tail_path.clone(),
                },
                file,
                len: valid_len,
            },
            next_lsn,
            // Everything that survived recovery is on disk by definition.
            durable_lsn: next_lsn.prev().unwrap_or(Lsn::ZERO),
            poisoned: false,
            scratch: Vec::new(),
            opts,
        };
        tracing::debug!(
            segments = report.segments,
            records = report.records,
            next_lsn = %wal.next_lsn,
            "WAL recovered"
        );
        Ok((wal, report))
    }

    /// Appends one record and returns its LSN.
    ///
    /// The record is handed to the OS but is not durable until
    /// [`sync`](Wal::sync) returns.
    ///
    /// # Errors
    ///
    /// Fails with [`WalError::RecordTooLarge`] for oversized payloads (the log
    /// remains usable) or with an I/O error, after which the log is poisoned.
    pub fn append(&mut self, payload: &[u8]) -> Result<Lsn> {
        self.append_batch(std::iter::once(payload))
    }

    /// Appends a batch of records with a single `write(2)` and returns the LSN
    /// of the first one. Records receive consecutive LSNs in iteration order.
    ///
    /// The whole batch is validated before anything is written, so an
    /// oversized record rejects the batch without side effects. An empty
    /// batch is a no-op that returns [`next_lsn`](Wal::next_lsn).
    ///
    /// Batches are never split across segments, which keeps every batch
    /// within one file and makes torn-write recovery all-or-suffix per batch.
    ///
    /// # Errors
    ///
    /// As for [`append`](Wal::append).
    pub fn append_batch<I, P>(&mut self, payloads: I) -> Result<Lsn>
    where
        I: IntoIterator<Item = P>,
        P: AsRef<[u8]>,
    {
        self.check_poisoned()?;
        let first = self.next_lsn;

        let mut buf = std::mem::take(&mut self.scratch);
        buf.clear();
        let mut lsn = first;
        for payload in payloads {
            let payload = payload.as_ref();
            if payload.len() > self.opts.max_record_bytes as usize {
                self.scratch = buf;
                return Err(WalError::RecordTooLarge {
                    len: payload.len(),
                    max: self.opts.max_record_bytes,
                });
            }
            format::encode_record(&mut buf, lsn, payload);
            lsn = lsn.next();
        }
        if buf.is_empty() {
            self.scratch = buf;
            return Ok(first);
        }

        let result = self.maybe_rotate().and_then(|()| self.write_active(&buf));
        // Keep the allocation for the next batch, but don't pin a huge buffer.
        if buf.capacity() <= 4 * 1024 * 1024 {
            self.scratch = buf;
        }
        result?;
        self.next_lsn = lsn;
        Ok(first)
    }

    /// Forces all appended records to stable storage.
    ///
    /// Returns the new [`durable_lsn`](Wal::durable_lsn). Calling `sync` when
    /// nothing new has been appended does not touch the disk.
    ///
    /// # Errors
    ///
    /// Returns an I/O error and poisons the log if `fdatasync` fails.
    pub fn sync(&mut self) -> Result<Lsn> {
        self.check_poisoned()?;
        let last = self.last_lsn();
        if last > self.durable_lsn {
            if let Err(e) = self.active.file.sync_data() {
                self.poisoned = true;
                return Err(WalError::io(&self.active.info.path, e));
            }
            self.durable_lsn = last;
        }
        Ok(self.durable_lsn)
    }

    /// Deletes sealed segments that contain only records below `keep_from`.
    ///
    /// Retention is segment-granular: records below `keep_from` that share a
    /// segment with records at or above it are kept. The active segment is
    /// never deleted. Returns the number of segments removed.
    ///
    /// # Errors
    ///
    /// Returns an I/O error if a segment cannot be removed. Segments removed
    /// before the failure stay removed; the in-memory view stays consistent
    /// with the files that remain.
    pub fn truncate_prefix(&mut self, keep_from: Lsn) -> Result<usize> {
        self.check_poisoned()?;
        // A sealed segment i is wholly below `keep_from` iff the segment that
        // follows it starts at or before `keep_from`.
        let mut removable = 0;
        for i in 0..self.sealed.len() {
            let next_base = self
                .sealed
                .get(i + 1)
                .map_or(self.active.info.base, |s| s.base);
            if next_base <= keep_from {
                removable = i + 1;
            } else {
                break;
            }
        }
        if removable == 0 {
            return Ok(0);
        }

        let mut removed = 0;
        let mut result = Ok(());
        for seg in &self.sealed[..removable] {
            match fs::remove_file(&seg.path) {
                Ok(()) => removed += 1,
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => removed += 1,
                Err(e) => {
                    result = Err(WalError::io(&seg.path, e));
                    break;
                }
            }
        }
        self.sealed.drain(..removed);
        if removed > 0 {
            segment::sync_dir(&self.dir).map_err(|e| WalError::io(&self.dir, e))?;
            tracing::debug!(removed, oldest = %self.first_lsn(), "truncated WAL prefix");
        }
        result.map(|()| removed)
    }

    /// Returns an iterator over records starting at `from`.
    ///
    /// The iterator sees every record appended before this call and nothing
    /// appended after it. Passing [`next_lsn`](Wal::next_lsn) yields an empty
    /// iterator.
    ///
    /// # Errors
    ///
    /// Returns [`WalError::Truncated`] if `from` precedes the oldest retained
    /// record and [`WalError::OutOfRange`] if it lies beyond `next_lsn`.
    pub fn iter_from(&self, from: Lsn) -> Result<WalIter> {
        let from = if from.is_zero() { Lsn::FIRST } else { from };
        let oldest = self.first_lsn();
        if from < oldest {
            return Err(WalError::Truncated {
                requested: from,
                oldest,
            });
        }
        if from > self.next_lsn {
            return Err(WalError::OutOfRange {
                requested: from,
                next: self.next_lsn,
            });
        }
        let segments: Vec<SegmentInfo> = self
            .sealed
            .iter()
            .chain(std::iter::once(&self.active.info))
            .cloned()
            .collect();
        Ok(WalIter::new(
            segments,
            from,
            self.next_lsn,
            self.opts.max_record_bytes,
        ))
    }

    /// LSN of the oldest record still retained (or of the next record, if the
    /// log is empty).
    #[must_use]
    pub fn first_lsn(&self) -> Lsn {
        self.sealed
            .first()
            .map_or(self.active.info.base, |s| s.base)
    }

    /// LSN that the next appended record will receive.
    #[must_use]
    pub fn next_lsn(&self) -> Lsn {
        self.next_lsn
    }

    /// LSN of the most recently appended record, or [`Lsn::ZERO`] if nothing
    /// has ever been appended.
    #[must_use]
    pub fn last_lsn(&self) -> Lsn {
        self.next_lsn.prev().unwrap_or(Lsn::ZERO)
    }

    /// Highest LSN known to be on stable storage.
    #[must_use]
    pub fn durable_lsn(&self) -> Lsn {
        self.durable_lsn
    }

    /// Number of segment files currently retained, including the active one.
    #[must_use]
    pub fn segment_count(&self) -> usize {
        self.sealed.len() + 1
    }

    /// Directory holding the segment files.
    #[must_use]
    pub fn dir(&self) -> &Path {
        &self.dir
    }

    /// Whether an earlier I/O failure has poisoned this handle.
    #[must_use]
    pub fn is_poisoned(&self) -> bool {
        self.poisoned
    }

    fn check_poisoned(&self) -> Result<()> {
        if self.poisoned {
            Err(WalError::Poisoned)
        } else {
            Ok(())
        }
    }

    fn write_active(&mut self, buf: &[u8]) -> Result<()> {
        if let Err(e) = self.active.file.write_all(buf) {
            self.poisoned = true;
            return Err(WalError::io(&self.active.info.path, e));
        }
        self.active.len += buf.len() as u64;
        Ok(())
    }

    /// Seals the active segment and starts a new one if it is full.
    fn maybe_rotate(&mut self) -> Result<()> {
        let has_records = self.next_lsn > self.active.info.base;
        if self.active.len < self.opts.max_segment_bytes || !has_records {
            return Ok(());
        }
        // A sealed segment must be durable: recovery treats invalid data in a
        // sealed segment as corruption rather than a torn write.
        self.sync()?;
        let (file, path) = match segment::create(&self.dir, self.next_lsn) {
            Ok(created) => created,
            Err(e) => {
                self.poisoned = true;
                return Err(e);
            }
        };
        let new_active = Active {
            info: SegmentInfo {
                base: self.next_lsn,
                path,
            },
            file,
            len: SEGMENT_HEADER_LEN as u64,
        };
        let old = std::mem::replace(&mut self.active, new_active);
        tracing::debug!(sealed = %old.info.base, active = %self.next_lsn, "rotated segment");
        self.sealed.push(old.info);
        Ok(())
    }
}

fn check_contiguous(path: &Path, expected: Option<Lsn>, base: Lsn) -> Result<()> {
    match expected {
        Some(exp) if exp != base => Err(WalError::corruption(
            path,
            0,
            format!("segment gap: expected base LSN {exp}, found {base}"),
        )),
        _ => Ok(()),
    }
}
