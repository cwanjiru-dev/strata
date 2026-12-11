//! On-disk encoding of segment headers and records.
//!
//! ```text
//! segment := header record*
//!
//! header  := magic[8] = "STRATAWL"
//!            version: u16 LE
//!            flags:   u16 LE (reserved, must be 0)
//!            base_lsn: u64 LE   -- LSN of the first record in the segment
//!            crc:     u32 LE    -- CRC-32 of the preceding 20 bytes
//!
//! record  := len:  u32 LE       -- payload length in bytes
//!            crc:  u32 LE       -- CRC-32 of (len || lsn || payload)
//!            lsn:  u64 LE
//!            payload[len]
//! ```
//!
//! The record checksum covers the length field so that a corrupted length
//! cannot cause a valid-looking record to be read from misaligned bytes, and
//! covers the LSN so that stale data left behind by a reused file cannot be
//! mistaken for a current record.

use std::io::{self, Read};

use crate::Lsn;

pub(crate) const SEGMENT_MAGIC: [u8; 8] = *b"STRATAWL";
pub(crate) const FORMAT_VERSION: u16 = 1;
pub(crate) const SEGMENT_HEADER_LEN: usize = 24;
pub(crate) const RECORD_HEADER_LEN: usize = 16;

/// Fixed-size header at the start of every segment file.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct SegmentHeader {
    pub(crate) base_lsn: Lsn,
}

impl SegmentHeader {
    pub(crate) fn encode(&self) -> [u8; SEGMENT_HEADER_LEN] {
        let mut out = [0u8; SEGMENT_HEADER_LEN];
        out[0..8].copy_from_slice(&SEGMENT_MAGIC);
        out[8..10].copy_from_slice(&FORMAT_VERSION.to_le_bytes());
        out[10..12].copy_from_slice(&0u16.to_le_bytes());
        out[12..20].copy_from_slice(&self.base_lsn.get().to_le_bytes());
        let crc = crc32fast::hash(&out[0..20]);
        out[20..24].copy_from_slice(&crc.to_le_bytes());
        out
    }

    pub(crate) fn decode(buf: &[u8; SEGMENT_HEADER_LEN]) -> Result<Self, &'static str> {
        if buf[0..8] != SEGMENT_MAGIC {
            return Err("bad segment magic");
        }
        let stored_crc = u32::from_le_bytes(take4(&buf[20..24]));
        if crc32fast::hash(&buf[0..20]) != stored_crc {
            return Err("segment header checksum mismatch");
        }
        let version = u16::from_le_bytes([buf[8], buf[9]]);
        if version != FORMAT_VERSION {
            return Err("unsupported segment format version");
        }
        let flags = u16::from_le_bytes([buf[10], buf[11]]);
        if flags != 0 {
            return Err("unknown segment flags");
        }
        let base = u64::from_le_bytes(take8(&buf[12..20]));
        if base == 0 {
            return Err("segment base LSN is zero");
        }
        Ok(SegmentHeader {
            base_lsn: Lsn::new(base),
        })
    }
}

/// Appends the encoding of one record to `buf`.
pub(crate) fn encode_record(buf: &mut Vec<u8>, lsn: Lsn, payload: &[u8]) {
    let len = u32::try_from(payload.len()).expect("payload length validated by caller");
    let len_bytes = len.to_le_bytes();
    let lsn_bytes = lsn.get().to_le_bytes();
    let crc = record_crc(&len_bytes, &lsn_bytes, payload);
    buf.reserve(RECORD_HEADER_LEN + payload.len());
    buf.extend_from_slice(&len_bytes);
    buf.extend_from_slice(&crc.to_le_bytes());
    buf.extend_from_slice(&lsn_bytes);
    buf.extend_from_slice(payload);
}

fn record_crc(len: &[u8; 4], lsn: &[u8; 8], payload: &[u8]) -> u32 {
    let mut h = crc32fast::Hasher::new();
    h.update(len);
    h.update(lsn);
    h.update(payload);
    h.finalize()
}

/// Result of attempting to decode the next record from a stream.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum Decoded {
    /// A complete, checksum-valid record with the expected LSN.
    Record {
        lsn: Lsn,
        payload: Vec<u8>,
        /// Total bytes consumed, header included.
        encoded_len: u64,
    },
    /// The stream ended exactly on a record boundary.
    CleanEof,
    /// The bytes at the current position do not form a valid record. This
    /// covers both torn writes (short reads) and checksum failures; the caller
    /// decides whether that is tolerable based on where it occurred.
    Invalid(String),
}

/// Reads the next record from `r`, which must be positioned on a record
/// boundary.
pub(crate) fn decode_next<R: Read>(
    r: &mut R,
    expected_lsn: Lsn,
    max_record_bytes: u32,
) -> io::Result<Decoded> {
    let mut header = [0u8; RECORD_HEADER_LEN];
    let n = read_full(r, &mut header)?;
    if n == 0 {
        return Ok(Decoded::CleanEof);
    }
    if n < RECORD_HEADER_LEN {
        return Ok(Decoded::Invalid(format!(
            "truncated record header ({n} of {RECORD_HEADER_LEN} bytes)"
        )));
    }

    let len_bytes = take4(&header[0..4]);
    let len = u32::from_le_bytes(len_bytes);
    let stored_crc = u32::from_le_bytes(take4(&header[4..8]));
    let lsn_bytes = take8(&header[8..16]);
    let lsn = Lsn::new(u64::from_le_bytes(lsn_bytes));

    if len > max_record_bytes {
        return Ok(Decoded::Invalid(format!(
            "record length {len} exceeds maximum {max_record_bytes}"
        )));
    }

    let mut payload = vec![0u8; len as usize];
    let n = read_full(r, &mut payload)?;
    if n < payload.len() {
        return Ok(Decoded::Invalid(format!(
            "truncated record payload ({n} of {len} bytes)"
        )));
    }

    if record_crc(&len_bytes, &lsn_bytes, &payload) != stored_crc {
        return Ok(Decoded::Invalid("record checksum mismatch".to_owned()));
    }
    if lsn != expected_lsn {
        return Ok(Decoded::Invalid(format!(
            "expected LSN {expected_lsn}, found {lsn}"
        )));
    }

    Ok(Decoded::Record {
        lsn,
        payload,
        encoded_len: (RECORD_HEADER_LEN as u64) + u64::from(len),
    })
}

/// Like `read_exact`, but reports how many bytes were read instead of failing
/// on a short read, so callers can distinguish clean EOF from a torn write.
pub(crate) fn read_full<R: Read>(r: &mut R, buf: &mut [u8]) -> io::Result<usize> {
    let mut filled = 0;
    while filled < buf.len() {
        match r.read(&mut buf[filled..]) {
            Ok(0) => break,
            Ok(n) => filled += n,
            Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
            Err(e) => return Err(e),
        }
    }
    Ok(filled)
}

fn take4(s: &[u8]) -> [u8; 4] {
    let mut a = [0u8; 4];
    a.copy_from_slice(s);
    a
}

fn take8(s: &[u8]) -> [u8; 8] {
    let mut a = [0u8; 8];
    a.copy_from_slice(s);
    a
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Cursor;

    #[test]
    fn segment_header_roundtrip() {
        let h = SegmentHeader {
            base_lsn: Lsn::new(12345),
        };
        assert_eq!(SegmentHeader::decode(&h.encode()), Ok(h));
    }

    #[test]
    fn segment_header_rejects_bit_flips() {
        let h = SegmentHeader {
            base_lsn: Lsn::new(7),
        };
        let good = h.encode();
        for byte in 0..SEGMENT_HEADER_LEN {
            let mut bad = good;
            bad[byte] ^= 0x01;
            assert!(SegmentHeader::decode(&bad).is_err(), "flip in byte {byte}");
        }
    }

    #[test]
    fn record_roundtrip() {
        let mut buf = Vec::new();
        encode_record(&mut buf, Lsn::new(5), b"hello");
        encode_record(&mut buf, Lsn::new(6), b"");
        let mut cur = Cursor::new(buf);
        assert_eq!(
            decode_next(&mut cur, Lsn::new(5), 1024).unwrap(),
            Decoded::Record {
                lsn: Lsn::new(5),
                payload: b"hello".to_vec(),
                encoded_len: 21
            }
        );
        assert!(matches!(
            decode_next(&mut cur, Lsn::new(6), 1024).unwrap(),
            Decoded::Record { ref payload, .. } if payload.is_empty()
        ));
        assert_eq!(
            decode_next(&mut cur, Lsn::new(7), 1024).unwrap(),
            Decoded::CleanEof
        );
    }

    #[test]
    fn detects_payload_corruption() {
        let mut buf = Vec::new();
        encode_record(&mut buf, Lsn::new(1), b"payload");
        let last = buf.len() - 1;
        buf[last] ^= 0xff;
        let got = decode_next(&mut Cursor::new(buf), Lsn::new(1), 1024).unwrap();
        assert!(matches!(got, Decoded::Invalid(ref m) if m.contains("checksum")));
    }

    #[test]
    fn detects_unexpected_lsn() {
        let mut buf = Vec::new();
        encode_record(&mut buf, Lsn::new(3), b"x");
        let got = decode_next(&mut Cursor::new(buf), Lsn::new(4), 1024).unwrap();
        assert!(matches!(got, Decoded::Invalid(ref m) if m.contains("expected LSN 4")));
    }

    #[test]
    fn every_truncation_point_is_reported_as_invalid() {
        let mut buf = Vec::new();
        encode_record(&mut buf, Lsn::new(1), b"some payload bytes");
        for cut in 1..buf.len() {
            let got = decode_next(&mut Cursor::new(&buf[..cut]), Lsn::new(1), 1024).unwrap();
            assert!(matches!(got, Decoded::Invalid(_)), "cut at {cut}: {got:?}");
        }
    }

    #[test]
    fn oversized_length_is_rejected_without_allocating() {
        let mut buf = Vec::new();
        encode_record(&mut buf, Lsn::new(1), &[0u8; 64]);
        let got = decode_next(&mut Cursor::new(buf), Lsn::new(1), 32).unwrap();
        assert!(matches!(got, Decoded::Invalid(ref m) if m.contains("exceeds")));
    }
}
