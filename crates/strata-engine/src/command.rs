//! Logged commands and their binary encoding.
//!
//! Every state change is first encoded as a [`Command`] and appended to the
//! write-ahead log as one record. Recovery decodes the same records and feeds
//! them back through the state machine, so the encoding is a stable on-disk
//! format: it begins with a version byte, and decoders reject versions and
//! tags they do not understand rather than guessing.
//!
//! ```text
//! command  := version:u8 (=1) body
//! body     := 0x01 count:u32 mutation{count}            -- Write
//!           | 0x02 key:bytes expected:opt new:opt       -- CompareAndSwap
//! mutation := 0x01 key:bytes value:bytes                -- Put
//!           | 0x02 key:bytes                            -- Delete
//! opt      := 0x00 | 0x01 bytes
//! bytes    := len:u32 LE, data[len]
//! ```

use bytes::{Buf, BufMut, Bytes};

const CODEC_VERSION: u8 = 1;
const TAG_WRITE: u8 = 0x01;
const TAG_CAS: u8 = 0x02;
const TAG_PUT: u8 = 0x01;
const TAG_DELETE: u8 = 0x02;

/// A single key-level change inside a [`Command::Write`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Mutation {
    /// Insert or overwrite `key` with `value`.
    Put {
        /// Key to write.
        key: Bytes,
        /// New value.
        value: Bytes,
    },
    /// Remove `key` if present.
    Delete {
        /// Key to remove.
        key: Bytes,
    },
}

impl Mutation {
    /// The key this mutation touches.
    #[must_use]
    pub fn key(&self) -> &Bytes {
        match self {
            Mutation::Put { key, .. } | Mutation::Delete { key } => key,
        }
    }
}

/// A logged, deterministic state transition.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Command {
    /// Apply all mutations atomically, in order.
    Write(Vec<Mutation>),
    /// Set `key` to `new` (or delete it when `new` is `None`) only if its
    /// current value equals `expected` (`None` meaning "absent").
    ///
    /// The comparison happens when the command is *applied*, not when it is
    /// submitted, so its result is a pure function of the log prefix and is
    /// reproduced exactly during replay.
    CompareAndSwap {
        /// Key to compare and conditionally update.
        key: Bytes,
        /// Required current value, or `None` to require absence.
        expected: Option<Bytes>,
        /// Replacement value, or `None` to delete.
        new: Option<Bytes>,
    },
}

/// Errors produced when decoding a logged command.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[non_exhaustive]
pub enum CodecError {
    /// The input ended before the command was complete.
    #[error("command truncated")]
    Truncated,
    /// The command was written by an incompatible codec version.
    #[error("unsupported command codec version {0}")]
    UnsupportedVersion(u8),
    /// An unknown discriminant was encountered.
    #[error("unknown {kind} tag {tag:#04x}")]
    UnknownTag {
        /// Which enum the tag belongs to.
        kind: &'static str,
        /// The offending tag value.
        tag: u8,
    },
    /// Extra bytes followed a complete command.
    #[error("{0} trailing bytes after command")]
    TrailingBytes(usize),
}

impl Command {
    /// Appends the encoding of this command to `out`.
    pub fn encode_into(&self, out: &mut Vec<u8>) {
        out.put_u8(CODEC_VERSION);
        match self {
            Command::Write(mutations) => {
                out.put_u8(TAG_WRITE);
                out.put_u32_le(len_u32(mutations.len()));
                for m in mutations {
                    match m {
                        Mutation::Put { key, value } => {
                            out.put_u8(TAG_PUT);
                            put_bytes(out, key);
                            put_bytes(out, value);
                        }
                        Mutation::Delete { key } => {
                            out.put_u8(TAG_DELETE);
                            put_bytes(out, key);
                        }
                    }
                }
            }
            Command::CompareAndSwap { key, expected, new } => {
                out.put_u8(TAG_CAS);
                put_bytes(out, key);
                put_opt(out, expected.as_ref());
                put_opt(out, new.as_ref());
            }
        }
    }

    /// Returns the encoding of this command.
    #[must_use]
    pub fn encode(&self) -> Vec<u8> {
        let mut out = Vec::with_capacity(self.encoded_len_hint());
        self.encode_into(&mut out);
        out
    }

    /// Decodes a command. The returned keys and values are zero-copy slices
    /// of `input`.
    ///
    /// # Errors
    ///
    /// Returns a [`CodecError`] for truncated, trailing, or unrecognised
    /// input.
    pub fn decode(mut input: Bytes) -> Result<Command, CodecError> {
        let version = get_u8(&mut input)?;
        if version != CODEC_VERSION {
            return Err(CodecError::UnsupportedVersion(version));
        }
        let cmd = match get_u8(&mut input)? {
            TAG_WRITE => {
                let count = get_u32(&mut input)? as usize;
                // Each mutation needs at least 5 bytes; refuse to pre-allocate
                // for counts the input cannot possibly contain.
                let mut mutations = Vec::with_capacity(count.min(input.remaining() / 5));
                for _ in 0..count {
                    let m = match get_u8(&mut input)? {
                        TAG_PUT => Mutation::Put {
                            key: get_bytes(&mut input)?,
                            value: get_bytes(&mut input)?,
                        },
                        TAG_DELETE => Mutation::Delete {
                            key: get_bytes(&mut input)?,
                        },
                        tag => {
                            return Err(CodecError::UnknownTag {
                                kind: "mutation",
                                tag,
                            })
                        }
                    };
                    mutations.push(m);
                }
                Command::Write(mutations)
            }
            TAG_CAS => Command::CompareAndSwap {
                key: get_bytes(&mut input)?,
                expected: get_opt(&mut input)?,
                new: get_opt(&mut input)?,
            },
            tag => {
                return Err(CodecError::UnknownTag {
                    kind: "command",
                    tag,
                })
            }
        };
        if input.has_remaining() {
            return Err(CodecError::TrailingBytes(input.remaining()));
        }
        Ok(cmd)
    }

    fn encoded_len_hint(&self) -> usize {
        match self {
            Command::Write(ms) => {
                6 + ms
                    .iter()
                    .map(|m| match m {
                        Mutation::Put { key, value } => 9 + key.len() + value.len(),
                        Mutation::Delete { key } => 5 + key.len(),
                    })
                    .sum::<usize>()
            }
            Command::CompareAndSwap { key, expected, new } => {
                12 + key.len()
                    + expected.as_ref().map_or(0, Bytes::len)
                    + new.as_ref().map_or(0, Bytes::len)
            }
        }
    }
}

fn len_u32(len: usize) -> u32 {
    u32::try_from(len).expect("lengths are bounded by engine limits well below u32::MAX")
}

fn put_bytes(out: &mut Vec<u8>, b: &[u8]) {
    out.put_u32_le(len_u32(b.len()));
    out.put_slice(b);
}

fn put_opt(out: &mut Vec<u8>, b: Option<&Bytes>) {
    match b {
        None => out.put_u8(0),
        Some(b) => {
            out.put_u8(1);
            put_bytes(out, b);
        }
    }
}

fn get_u8(input: &mut Bytes) -> Result<u8, CodecError> {
    if input.remaining() < 1 {
        return Err(CodecError::Truncated);
    }
    Ok(input.get_u8())
}

fn get_u32(input: &mut Bytes) -> Result<u32, CodecError> {
    if input.remaining() < 4 {
        return Err(CodecError::Truncated);
    }
    Ok(input.get_u32_le())
}

fn get_bytes(input: &mut Bytes) -> Result<Bytes, CodecError> {
    let len = get_u32(input)? as usize;
    if input.remaining() < len {
        return Err(CodecError::Truncated);
    }
    Ok(input.split_to(len))
}

fn get_opt(input: &mut Bytes) -> Result<Option<Bytes>, CodecError> {
    match get_u8(input)? {
        0 => Ok(None),
        1 => get_bytes(input).map(Some),
        tag => Err(CodecError::UnknownTag {
            kind: "option",
            tag,
        }),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use proptest::prelude::*;

    fn b(s: &str) -> Bytes {
        Bytes::copy_from_slice(s.as_bytes())
    }

    #[test]
    fn write_roundtrip() {
        let cmd = Command::Write(vec![
            Mutation::Put {
                key: b("k"),
                value: b("v"),
            },
            Mutation::Delete { key: b("gone") },
        ]);
        assert_eq!(Command::decode(cmd.encode().into()), Ok(cmd));
    }

    #[test]
    fn cas_roundtrip_with_all_option_shapes() {
        for (expected, new) in [
            (None, None),
            (Some(b("a")), None),
            (None, Some(b("b"))),
            (Some(b("")), Some(b("c"))),
        ] {
            let cmd = Command::CompareAndSwap {
                key: b("key"),
                expected,
                new,
            };
            assert_eq!(Command::decode(cmd.encode().into()), Ok(cmd));
        }
    }

    #[test]
    fn rejects_unknown_version_and_tags() {
        assert_eq!(
            Command::decode(Bytes::from_static(&[9, 1])),
            Err(CodecError::UnsupportedVersion(9))
        );
        assert!(matches!(
            Command::decode(Bytes::from_static(&[1, 7])),
            Err(CodecError::UnknownTag {
                kind: "command",
                tag: 7
            })
        ));
        assert_eq!(Command::decode(Bytes::new()), Err(CodecError::Truncated));
    }

    #[test]
    fn rejects_trailing_bytes() {
        let mut enc = Command::Write(vec![]).encode();
        enc.push(0);
        assert_eq!(
            Command::decode(enc.into()),
            Err(CodecError::TrailingBytes(1))
        );
    }

    #[test]
    fn huge_count_does_not_preallocate() {
        // count = u32::MAX with no mutations following.
        let input = Bytes::from_static(&[1, TAG_WRITE, 0xff, 0xff, 0xff, 0xff]);
        assert_eq!(Command::decode(input), Err(CodecError::Truncated));
    }

    fn bytes_strategy() -> impl Strategy<Value = Bytes> {
        prop::collection::vec(any::<u8>(), 0..32).prop_map(Bytes::from)
    }

    fn command_strategy() -> impl Strategy<Value = Command> {
        let mutation = prop_oneof![
            (bytes_strategy(), bytes_strategy())
                .prop_map(|(key, value)| Mutation::Put { key, value }),
            bytes_strategy().prop_map(|key| Mutation::Delete { key }),
        ];
        prop_oneof![
            prop::collection::vec(mutation, 0..8).prop_map(Command::Write),
            (
                bytes_strategy(),
                prop::option::of(bytes_strategy()),
                prop::option::of(bytes_strategy())
            )
                .prop_map(|(key, expected, new)| Command::CompareAndSwap {
                    key,
                    expected,
                    new
                }),
        ]
    }

    proptest! {
        #[test]
        fn roundtrip(cmd in command_strategy()) {
            prop_assert_eq!(Command::decode(cmd.encode().into()), Ok(cmd));
        }

        #[test]
        fn every_strict_prefix_fails_cleanly(cmd in command_strategy()) {
            let enc = cmd.encode();
            for cut in 0..enc.len() {
                prop_assert!(Command::decode(Bytes::copy_from_slice(&enc[..cut])).is_err());
            }
        }

        #[test]
        fn arbitrary_input_never_panics(input in prop::collection::vec(any::<u8>(), 0..64)) {
            let _ = Command::decode(Bytes::from(input));
        }
    }
}
