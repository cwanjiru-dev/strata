//! Segment file management: naming, creation, and validation scans.

use std::fs::{self, File, OpenOptions};
use std::io::{BufReader, Write};
use std::path::{Path, PathBuf};

use crate::error::{Result, WalError};
use crate::format::{self, Decoded, SegmentHeader, SEGMENT_HEADER_LEN};
use crate::Lsn;

const SEGMENT_EXT: &str = "wal";

/// Returns the file name used for the segment whose first record is `base`.
///
/// Names are zero-padded so that lexical order equals numeric order, which
/// keeps `ls` output and external tooling unsurprising.
pub(crate) fn file_name(base: Lsn) -> String {
    format!("{:020}.{SEGMENT_EXT}", base.get())
}

/// Parses a segment file name back into its base LSN.
pub(crate) fn parse_file_name(name: &str) -> Option<Lsn> {
    let stem = name.strip_suffix(".wal")?;
    if stem.len() != 20 || !stem.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    stem.parse::<u64>().ok().filter(|&v| v > 0).map(Lsn::new)
}

/// Lists all segment files in `dir`, sorted by base LSN.
pub(crate) fn list(dir: &Path) -> Result<Vec<(Lsn, PathBuf)>> {
    let mut out = Vec::new();
    let entries = fs::read_dir(dir).map_err(|e| WalError::io(dir, e))?;
    for entry in entries {
        let entry = entry.map_err(|e| WalError::io(dir, e))?;
        let name = entry.file_name();
        if let Some(base) = name.to_str().and_then(parse_file_name) {
            out.push((base, entry.path()));
        }
    }
    out.sort_by_key(|(base, _)| *base);
    Ok(out)
}

/// Makes directory-entry changes (creates, renames, unlinks) in `dir` durable.
///
/// On Unix this fsyncs the directory itself; elsewhere it is a no-op because
/// the platform offers no portable equivalent.
pub fn sync_dir(dir: &Path) -> std::io::Result<()> {
    #[cfg(unix)]
    {
        File::open(dir)?.sync_all()
    }
    #[cfg(not(unix))]
    {
        let _ = dir;
        Ok(())
    }
}

/// Creates a new, empty segment with a durable header.
pub(crate) fn create(dir: &Path, base: Lsn) -> Result<(File, PathBuf)> {
    let path = dir.join(file_name(base));
    let mut file = OpenOptions::new()
        .create_new(true)
        .read(true)
        .append(true)
        .open(&path)
        .map_err(|e| WalError::io(&path, e))?;
    write_header(&mut file, &path, base)?;
    sync_dir(dir).map_err(|e| WalError::io(dir, e))?;
    Ok((file, path))
}

/// Writes and syncs a fresh header into an empty (or header-torn) segment.
pub(crate) fn write_header(file: &mut File, path: &Path, base: Lsn) -> Result<()> {
    let header = SegmentHeader { base_lsn: base }.encode();
    file.set_len(0).map_err(|e| WalError::io(path, e))?;
    file.write_all(&header).map_err(|e| WalError::io(path, e))?;
    file.sync_all().map_err(|e| WalError::io(path, e))?;
    Ok(())
}

/// State of a segment's header as observed by a scan.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum HeaderState {
    /// A complete, valid header whose base LSN matches the file name.
    Valid,
    /// The file is shorter than a header: a crash interrupted creation.
    Torn,
}

/// Summary of a full validation scan of one segment.
#[derive(Debug, Clone)]
pub(crate) struct Scan {
    pub(crate) header: HeaderState,
    /// Number of valid records found.
    pub(crate) records: u64,
    /// Byte length of the valid prefix (header plus valid records).
    pub(crate) valid_len: u64,
    /// Total length of the file on disk.
    pub(crate) file_len: u64,
    /// Position and reason of the first invalid record, if any.
    pub(crate) invalid: Option<(u64, String)>,
}

impl Scan {
    /// The LSN of the last valid record, if any.
    pub(crate) fn last_lsn(&self, base: Lsn) -> Option<Lsn> {
        self.records
            .checked_sub(1)
            .map(|n| Lsn::new(base.get() + n))
    }
}

/// Validates every record in a segment without trusting anything after the
/// first invalid byte.
///
/// An invalid *header* (as opposed to a torn one) is always reported as
/// corruption: a crash cannot produce a full-length header with a bad
/// checksum, because headers are synced before any record is appended.
pub(crate) fn scan(path: &Path, base: Lsn, max_record_bytes: u32) -> Result<Scan> {
    let file = File::open(path).map_err(|e| WalError::io(path, e))?;
    let file_len = file.metadata().map_err(|e| WalError::io(path, e))?.len();
    let mut reader = BufReader::with_capacity(256 * 1024, file);

    let mut hdr = [0u8; SEGMENT_HEADER_LEN];
    let n = format::read_full(&mut reader, &mut hdr).map_err(|e| WalError::io(path, e))?;
    if n < SEGMENT_HEADER_LEN {
        return Ok(Scan {
            header: HeaderState::Torn,
            records: 0,
            valid_len: 0,
            file_len,
            invalid: None,
        });
    }
    let header = SegmentHeader::decode(&hdr).map_err(|r| WalError::corruption(path, 0, r))?;
    if header.base_lsn != base {
        return Err(WalError::corruption(
            path,
            0,
            format!(
                "header base LSN {} does not match file name ({base})",
                header.base_lsn
            ),
        ));
    }

    let mut records = 0u64;
    let mut offset = SEGMENT_HEADER_LEN as u64;
    let mut expected = base;
    let invalid = loop {
        match format::decode_next(&mut reader, expected, max_record_bytes)
            .map_err(|e| WalError::io(path, e))?
        {
            Decoded::Record { encoded_len, .. } => {
                records += 1;
                offset += encoded_len;
                expected = expected.next();
            }
            Decoded::CleanEof => break None,
            Decoded::Invalid(reason) => break Some((offset, reason)),
        }
    };

    Ok(Scan {
        header: HeaderState::Valid,
        records,
        valid_len: offset,
        file_len,
        invalid,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn file_names_roundtrip_and_sort_lexically() {
        let a = file_name(Lsn::new(9));
        let b = file_name(Lsn::new(10));
        assert!(a < b);
        assert_eq!(parse_file_name(&a), Some(Lsn::new(9)));
        assert_eq!(parse_file_name(&b), Some(Lsn::new(10)));
    }

    #[test]
    fn rejects_foreign_file_names() {
        for name in [
            "1.wal",
            "00000000000000000001.log",
            "0000000000000000000x.wal",
            "00000000000000000000.wal",
            "snapshot.wal",
        ] {
            assert_eq!(parse_file_name(name), None, "{name}");
        }
    }
}
