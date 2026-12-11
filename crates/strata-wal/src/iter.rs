//! Sequential readers over the log.

use std::fs::File;
use std::io::{BufReader, Seek, SeekFrom};

use crate::error::{Result, WalError};
use crate::format::{self, Decoded, SEGMENT_HEADER_LEN};
use crate::wal::SegmentInfo;
use crate::Lsn;

/// A record read back from the log.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Record {
    /// The record's log sequence number.
    pub lsn: Lsn,
    /// The record's payload, exactly as appended.
    pub payload: Vec<u8>,
}

/// An iterator over a fixed range of log records, created by
/// [`Wal::iter_from`](crate::Wal::iter_from).
///
/// The iterator owns its own file handles and holds no borrow of the
/// [`Wal`](crate::Wal), so it can be sent to another thread while the writer
/// keeps appending. It stops at the end LSN captured when it was created.
///
/// After yielding an error the iterator is exhausted.
#[derive(Debug)]
pub struct WalIter {
    segments: Vec<SegmentInfo>,
    seg_idx: usize,
    reader: Option<BufReader<File>>,
    /// LSN of the next record the reader will decode.
    cursor: Lsn,
    /// First LSN to yield.
    from: Lsn,
    /// One past the last LSN to yield.
    end: Lsn,
    max_record_bytes: u32,
    done: bool,
}

impl WalIter {
    pub(crate) fn new(segments: Vec<SegmentInfo>, from: Lsn, end: Lsn, max: u32) -> Self {
        // The segment containing `from` is the last one whose base <= from.
        let seg_idx = segments
            .partition_point(|s| s.base <= from)
            .saturating_sub(1);
        WalIter {
            seg_idx,
            cursor: segments.get(seg_idx).map_or(from, |s| s.base),
            segments,
            reader: None,
            from,
            end,
            max_record_bytes: max,
            done: from >= end,
        }
    }

    /// The exclusive upper bound of this iterator.
    #[must_use]
    pub fn end(&self) -> Lsn {
        self.end
    }

    fn open_current(&mut self) -> Result<()> {
        let seg = &self.segments[self.seg_idx];
        let mut file = File::open(&seg.path).map_err(|e| {
            if e.kind() == std::io::ErrorKind::NotFound {
                WalError::Truncated {
                    requested: self.cursor.max(self.from),
                    oldest: self
                        .segments
                        .get(self.seg_idx + 1)
                        .map_or(self.end, |s| s.base),
                }
            } else {
                WalError::io(&seg.path, e)
            }
        })?;
        file.seek(SeekFrom::Start(SEGMENT_HEADER_LEN as u64))
            .map_err(|e| WalError::io(&seg.path, e))?;
        self.reader = Some(BufReader::with_capacity(128 * 1024, file));
        self.cursor = seg.base;
        Ok(())
    }

    fn advance(&mut self) -> Result<Option<Record>> {
        loop {
            if self.cursor >= self.end {
                return Ok(None);
            }
            if self.reader.is_none() {
                self.open_current()?;
            }
            let path = &self.segments[self.seg_idx].path;
            let reader = self.reader.as_mut().expect("reader opened above");
            match format::decode_next(reader, self.cursor, self.max_record_bytes)
                .map_err(|e| WalError::io(path, e))?
            {
                Decoded::Record { lsn, payload, .. } => {
                    self.cursor = lsn.next();
                    if lsn >= self.from {
                        return Ok(Some(Record { lsn, payload }));
                    }
                }
                Decoded::CleanEof => {
                    if self.seg_idx + 1 >= self.segments.len() {
                        return Err(WalError::corruption(
                            path,
                            0,
                            format!("log ended at LSN {} before {}", self.cursor, self.end),
                        ));
                    }
                    self.seg_idx += 1;
                    self.reader = None;
                }
                Decoded::Invalid(reason) => {
                    return Err(WalError::corruption(path, 0, reason));
                }
            }
        }
    }
}

impl Iterator for WalIter {
    type Item = Result<Record>;

    fn next(&mut self) -> Option<Self::Item> {
        if self.done {
            return None;
        }
        match self.advance() {
            Ok(Some(rec)) => Some(Ok(rec)),
            Ok(None) => {
                self.done = true;
                None
            }
            Err(e) => {
                self.done = true;
                Some(Err(e))
            }
        }
    }
}

impl std::iter::FusedIterator for WalIter {}
