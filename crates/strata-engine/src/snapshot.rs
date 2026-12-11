//! Point-in-time snapshots of the state machine.
//!
//! ```text
//! snapshot := magic[8] = "STRATASN"
//!             version:  u16 LE (=1)
//!             reserved: u16 LE (=0)
//!             lsn:      u64 LE    -- last LSN reflected in the snapshot
//!             count:    u64 LE
//!             entry{count}        -- strictly increasing key order
//!             crc:      u32 LE    -- CRC-32 of everything above
//! entry    := klen:u32 LE vlen:u32 LE key[klen] value[vlen]
//! ```
//!
//! Snapshots are written to a temporary file, fsynced, atomically renamed
//! into place, and the directory is fsynced, so a crash leaves either the old
//! set of snapshots or the new one — never a half-written file under a final
//! name. Leftover temporary files are removed on open.

use std::collections::BTreeMap;
use std::fs::{self, File};
use std::io::{self, BufWriter, Write};
use std::path::{Path, PathBuf};

use bytes::Bytes;
use strata_wal::{sync_dir, Lsn};

use crate::error::{EngineError, Result};

const MAGIC: [u8; 8] = *b"STRATASN";
const VERSION: u16 = 1;
const HEADER_LEN: usize = 28;
const PREFIX: &str = "snapshot-";
const SUFFIX: &str = ".snap";
const TMP_SUFFIX: &str = ".snap.tmp";

/// Metadata about a snapshot that was just written.
#[derive(Debug, Clone)]
pub(crate) struct Written {
    pub(crate) bytes: u64,
}

/// A snapshot loaded during recovery.
#[derive(Debug)]
pub(crate) struct Loaded {
    pub(crate) lsn: Lsn,
    pub(crate) map: BTreeMap<Bytes, Bytes>,
}

/// Manages the snapshot directory.
#[derive(Debug)]
pub(crate) struct SnapshotStore {
    dir: PathBuf,
}

fn file_name(lsn: Lsn) -> String {
    format!("{PREFIX}{:020}{SUFFIX}", lsn.get())
}

fn parse_file_name(name: &str) -> Option<Lsn> {
    let digits = name.strip_prefix(PREFIX)?.strip_suffix(SUFFIX)?;
    if digits.len() != 20 || !digits.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    digits.parse().ok().map(Lsn::new)
}

impl SnapshotStore {
    pub(crate) fn open(dir: impl Into<PathBuf>) -> Result<Self> {
        let dir = dir.into();
        fs::create_dir_all(&dir).map_err(|e| EngineError::io(&dir, e))?;
        let store = SnapshotStore { dir };
        store.remove_temporaries()?;
        Ok(store)
    }

    fn remove_temporaries(&self) -> Result<()> {
        for entry in fs::read_dir(&self.dir).map_err(|e| EngineError::io(&self.dir, e))? {
            let entry = entry.map_err(|e| EngineError::io(&self.dir, e))?;
            if entry.file_name().to_string_lossy().ends_with(TMP_SUFFIX) {
                let path = entry.path();
                tracing::debug!(path = %path.display(), "removing stale snapshot temporary");
                fs::remove_file(&path).map_err(|e| EngineError::io(&path, e))?;
            }
        }
        Ok(())
    }

    /// Lists snapshot files, oldest first.
    pub(crate) fn list(&self) -> Result<Vec<(Lsn, PathBuf)>> {
        let mut out = Vec::new();
        for entry in fs::read_dir(&self.dir).map_err(|e| EngineError::io(&self.dir, e))? {
            let entry = entry.map_err(|e| EngineError::io(&self.dir, e))?;
            if let Some(lsn) = entry.file_name().to_str().and_then(parse_file_name) {
                out.push((lsn, entry.path()));
            }
        }
        out.sort_by_key(|(lsn, _)| *lsn);
        Ok(out)
    }

    /// Durably writes a snapshot of `map` as of `lsn`.
    pub(crate) fn write(&self, lsn: Lsn, map: &BTreeMap<Bytes, Bytes>) -> Result<Written> {
        let final_path = self.dir.join(file_name(lsn));
        let tmp_path = self
            .dir
            .join(format!("{PREFIX}{:020}{TMP_SUFFIX}", lsn.get()));
        let io_err = |e| EngineError::io(&tmp_path, e);

        let file = File::create(&tmp_path).map_err(io_err)?;
        let mut w = CrcWriter::new(BufWriter::with_capacity(256 * 1024, file));
        let entries = u64::try_from(map.len()).expect("usize fits in u64");
        w.write_all(&MAGIC).map_err(io_err)?;
        w.write_all(&VERSION.to_le_bytes()).map_err(io_err)?;
        w.write_all(&0u16.to_le_bytes()).map_err(io_err)?;
        w.write_all(&lsn.get().to_le_bytes()).map_err(io_err)?;
        w.write_all(&entries.to_le_bytes()).map_err(io_err)?;
        for (k, v) in map {
            w.write_all(&len_u32(k.len()).to_le_bytes())
                .map_err(io_err)?;
            w.write_all(&len_u32(v.len()).to_le_bytes())
                .map_err(io_err)?;
            w.write_all(k).map_err(io_err)?;
            w.write_all(v).map_err(io_err)?;
        }
        let (mut inner, crc, written) = w.finish();
        inner.write_all(&crc.to_le_bytes()).map_err(io_err)?;
        let file = inner
            .into_inner()
            .map_err(|e| EngineError::io(&tmp_path, e.into_error()))?;
        file.sync_all().map_err(io_err)?;
        drop(file);

        fs::rename(&tmp_path, &final_path).map_err(|e| EngineError::io(&final_path, e))?;
        sync_dir(&self.dir).map_err(|e| EngineError::io(&self.dir, e))?;
        Ok(Written { bytes: written + 4 })
    }

    /// Loads the newest valid snapshot, falling back to older ones if the
    /// newest fails validation.
    pub(crate) fn load_latest(&self) -> Result<Option<Loaded>> {
        for (lsn, path) in self.list()?.into_iter().rev() {
            match read(&path, lsn) {
                Ok(map) => return Ok(Some(Loaded { lsn, map })),
                Err(e @ EngineError::CorruptSnapshot { .. }) => {
                    tracing::warn!(error = %e, "skipping invalid snapshot");
                }
                Err(e) => return Err(e),
            }
        }
        Ok(None)
    }

    /// Deletes all but the newest `keep` snapshots and returns the LSN of the
    /// oldest one retained.
    pub(crate) fn retain(&self, keep: usize) -> Result<Option<Lsn>> {
        let all = self.list()?;
        let split = all.len().saturating_sub(keep.max(1));
        let (old, kept) = all.split_at(split);
        for (_, path) in old {
            fs::remove_file(path).map_err(|e| EngineError::io(path, e))?;
        }
        if !old.is_empty() {
            sync_dir(&self.dir).map_err(|e| EngineError::io(&self.dir, e))?;
        }
        Ok(kept.first().map(|(lsn, _)| *lsn))
    }
}

fn len_u32(len: usize) -> u32 {
    u32::try_from(len).expect("key and value sizes are bounded by engine limits")
}

/// Reads and fully validates a snapshot file.
fn read(path: &Path, expected_lsn: Lsn) -> Result<BTreeMap<Bytes, Bytes>> {
    let data = fs::read(path).map_err(|e| EngineError::io(path, e))?;
    let corrupt = |reason: &str| EngineError::CorruptSnapshot {
        path: path.to_path_buf(),
        reason: reason.to_owned(),
    };

    if data.len() < HEADER_LEN + 4 {
        return Err(corrupt("file too short"));
    }
    let (body, crc_bytes) = data.split_at(data.len() - 4);
    let stored = u32::from_le_bytes(crc_bytes.try_into().expect("4-byte slice"));
    if crc32fast::hash(body) != stored {
        return Err(corrupt("checksum mismatch"));
    }
    if body[0..8] != MAGIC {
        return Err(corrupt("bad magic"));
    }
    let mut cur = Cursor { buf: body, pos: 8 };
    let version = u16::from_le_bytes(cur.take(2).try_into().expect("2-byte slice"));
    if version != VERSION {
        return Err(corrupt("unsupported version"));
    }
    cur.take(2);
    let lsn = Lsn::new(cur.u64());
    if lsn != expected_lsn {
        return Err(corrupt("LSN in header does not match file name"));
    }
    let count = cur.u64();

    let mut map = BTreeMap::new();
    let mut prev: Option<Bytes> = None;
    for _ in 0..count {
        let (Some(klen), Some(vlen)) = (cur.try_u32(), cur.try_u32()) else {
            return Err(corrupt("truncated entry header"));
        };
        let (Some(k), Some(v)) = (cur.try_take(klen as usize), cur.try_take(vlen as usize)) else {
            return Err(corrupt("truncated entry"));
        };
        let key = Bytes::copy_from_slice(k);
        if prev.as_ref().is_some_and(|p| *p >= key) {
            return Err(corrupt("keys out of order"));
        }
        prev = Some(key.clone());
        map.insert(key, Bytes::copy_from_slice(v));
    }
    if cur.pos != body.len() {
        return Err(corrupt("trailing bytes after entries"));
    }
    Ok(map)
}

struct Cursor<'a> {
    buf: &'a [u8],
    pos: usize,
}

impl<'a> Cursor<'a> {
    fn try_take(&mut self, n: usize) -> Option<&'a [u8]> {
        let end = self.pos.checked_add(n)?;
        let s = self.buf.get(self.pos..end)?;
        self.pos = end;
        Some(s)
    }

    /// Only used for fields inside the already length-checked header.
    fn take(&mut self, n: usize) -> &'a [u8] {
        self.try_take(n).expect("header length checked")
    }

    fn u64(&mut self) -> u64 {
        u64::from_le_bytes(self.take(8).try_into().expect("8-byte slice"))
    }

    fn try_u32(&mut self) -> Option<u32> {
        self.try_take(4)
            .map(|s| u32::from_le_bytes(s.try_into().expect("4-byte slice")))
    }
}

/// A writer that checksums everything written through it.
struct CrcWriter<W> {
    inner: W,
    hasher: crc32fast::Hasher,
    written: u64,
}

impl<W: Write> CrcWriter<W> {
    fn new(inner: W) -> Self {
        CrcWriter {
            inner,
            hasher: crc32fast::Hasher::new(),
            written: 0,
        }
    }

    fn finish(self) -> (W, u32, u64) {
        (self.inner, self.hasher.finalize(), self.written)
    }
}

impl<W: Write> Write for CrcWriter<W> {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        let n = self.inner.write(buf)?;
        self.hasher.update(&buf[..n]);
        self.written += n as u64;
        Ok(n)
    }

    fn flush(&mut self) -> io::Result<()> {
        self.inner.flush()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::TempDir;

    fn sample() -> BTreeMap<Bytes, Bytes> {
        (0..50u32)
            .map(|i| {
                (
                    Bytes::from(format!("key-{i:03}")),
                    Bytes::from(vec![i as u8; i as usize]),
                )
            })
            .collect()
    }

    #[test]
    fn write_then_load_roundtrips() {
        let dir = TempDir::new().unwrap();
        let store = SnapshotStore::open(dir.path()).unwrap();
        store.write(Lsn::new(42), &sample()).unwrap();
        let loaded = store.load_latest().unwrap().unwrap();
        assert_eq!(loaded.lsn, Lsn::new(42));
        assert_eq!(loaded.map, sample());
    }

    #[test]
    fn corrupt_newest_falls_back_to_older() {
        let dir = TempDir::new().unwrap();
        let store = SnapshotStore::open(dir.path()).unwrap();
        store.write(Lsn::new(10), &sample()).unwrap();
        store.write(Lsn::new(20), &BTreeMap::new()).unwrap();
        let newest = dir.path().join(file_name(Lsn::new(20)));
        let mut bytes = fs::read(&newest).unwrap();
        bytes[12] ^= 0xff;
        fs::write(&newest, bytes).unwrap();

        let loaded = store.load_latest().unwrap().unwrap();
        assert_eq!(loaded.lsn, Lsn::new(10));
    }

    #[test]
    fn every_byte_is_covered_by_the_checksum() {
        let dir = TempDir::new().unwrap();
        let store = SnapshotStore::open(dir.path()).unwrap();
        let map: BTreeMap<_, _> = [(Bytes::from_static(b"k"), Bytes::from_static(b"v"))].into();
        store.write(Lsn::new(1), &map).unwrap();
        let path = dir.path().join(file_name(Lsn::new(1)));
        let good = fs::read(&path).unwrap();
        for i in 0..good.len() {
            let mut bad = good.clone();
            bad[i] ^= 0x40;
            fs::write(&path, &bad).unwrap();
            assert!(read(&path, Lsn::new(1)).is_err(), "flip at {i} undetected");
        }
    }

    #[test]
    fn retain_keeps_newest_and_cleans_temporaries() {
        let dir = TempDir::new().unwrap();
        fs::write(
            dir.path().join("snapshot-00000000000000000099.snap.tmp"),
            b"junk",
        )
        .unwrap();
        let store = SnapshotStore::open(dir.path()).unwrap();
        for lsn in [5, 6, 7, 8] {
            store.write(Lsn::new(lsn), &BTreeMap::new()).unwrap();
        }
        assert_eq!(store.retain(2).unwrap(), Some(Lsn::new(7)));
        let lsns: Vec<_> = store
            .list()
            .unwrap()
            .into_iter()
            .map(|(l, _)| l.get())
            .collect();
        assert_eq!(lsns, vec![7, 8]);
        // retain(0) is treated as retain(1): never delete the only snapshot.
        assert_eq!(store.retain(0).unwrap(), Some(Lsn::new(8)));
        assert_eq!(fs::read_dir(dir.path()).unwrap().count(), 1);
    }
}
