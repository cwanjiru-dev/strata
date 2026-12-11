//! The Strata wire protocol.
//!
//! A deliberately simple, line-oriented text protocol that is pleasant to
//! drive by hand with `nc` yet carries arbitrary binary keys and values. Every
//! request is one line and receives exactly one response line, so clients may
//! pipeline freely and responses arrive in request order.
//!
//! # Requests
//!
//! | Request                         | Success response                      |
//! |---------------------------------|---------------------------------------|
//! | `PING`                          | `PONG`                                |
//! | `GET <key>`                     | `VALUE <value>` or `NIL`              |
//! | `SET <key> <value>`             | `OK <lsn>`                            |
//! | `DEL <key>`                     | `OK <lsn>`                            |
//! | `CAS <key> <expected> <new>`    | `OK <lsn>` or `CASFAIL <lsn> <current>` |
//! | `SCAN <prefix> [limit]`         | `ENTRIES <n> <k1> <v1> … <kn> <vn>`   |
//! | `SYNC`                          | `DURABLE <lsn>`                       |
//! | `CHECKPOINT`                    | `CHECKPOINT <lsn> <entries> <bytes>`  |
//! | `STATS`                         | `STATS <name>=<n> …`                  |
//! | `QUIT`                          | `BYE`, then the server closes         |
//!
//! Command names are case-insensitive. In `CAS`, the bare token `NIL` means
//! "absent" for `<expected>` and "delete" for `<new>`; write `"NIL"` for the
//! literal string. Any failure yields `ERR <CODE> "<message>"`.
//!
//! See [`token`] for the quoting rules.
//!
//! # Example
//!
//! ```
//! use strata_proto::{Request, Response};
//!
//! let req = Request::parse(br#"SET greeting "hello world""#).unwrap();
//! assert_eq!(
//!     req,
//!     Request::Set { key: "greeting".into(), value: "hello world".into() }
//! );
//!
//! let line = Response::Value("hi\n".into()).encode();
//! assert_eq!(line, br#"VALUE "hi\n""#);
//! assert_eq!(Response::parse(&line).unwrap(), Response::Value("hi\n".into()));
//! ```

#![forbid(unsafe_code)]
#![warn(missing_docs)]

pub mod token;

use std::fmt;
use std::str::FromStr;

use bytes::Bytes;

use token::{tokenize, write_quoted, Token};

/// Default upper bound on entries returned by `SCAN` without an explicit
/// limit.
pub const DEFAULT_SCAN_LIMIT: usize = 100;

/// Errors from parsing requests or responses.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[non_exhaustive]
pub enum ProtoError {
    /// The line contained no tokens.
    #[error("empty request")]
    Empty,
    /// The line could not be tokenised.
    #[error("syntax error at byte {pos}: {reason}")]
    Syntax {
        /// Byte offset of the problem.
        pos: usize,
        /// What went wrong.
        reason: &'static str,
    },
    /// The first token is not a known command or response kind.
    #[error("unknown command '{0}'")]
    UnknownCommand(String),
    /// The command was given the wrong number of arguments.
    #[error("wrong number of arguments for {command}: expected {expected}")]
    Arity {
        /// The command name.
        command: &'static str,
        /// A human-readable description of the expected arguments.
        expected: &'static str,
    },
    /// A numeric argument was malformed.
    #[error("invalid integer '{0}'")]
    InvalidInteger(String),
    /// A response line was structurally invalid.
    #[error("malformed response: {0}")]
    Malformed(&'static str),
}

/// A client request.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Request {
    /// Liveness check.
    Ping,
    /// Read one key.
    Get {
        /// Key to read.
        key: Bytes,
    },
    /// Write one key.
    Set {
        /// Key to write.
        key: Bytes,
        /// Value to store.
        value: Bytes,
    },
    /// Delete one key.
    Del {
        /// Key to delete.
        key: Bytes,
    },
    /// Compare-and-swap.
    Cas {
        /// Key to compare.
        key: Bytes,
        /// Expected current value; `None` requires absence.
        expected: Option<Bytes>,
        /// Replacement; `None` deletes.
        new: Option<Bytes>,
    },
    /// Prefix scan.
    Scan {
        /// Key prefix (may be empty).
        prefix: Bytes,
        /// Maximum entries to return.
        limit: usize,
    },
    /// Force the log to stable storage.
    Sync,
    /// Take a checkpoint.
    Checkpoint,
    /// Report server counters.
    Stats,
    /// Close the connection.
    Quit,
}

impl Request {
    /// Parses one request line (without its line terminator).
    ///
    /// # Errors
    ///
    /// Returns a [`ProtoError`] describing the first problem found.
    pub fn parse(line: &[u8]) -> Result<Request, ProtoError> {
        let tokens = tokenize(line)?;
        let (cmd, args) = tokens.split_first().ok_or(ProtoError::Empty)?;
        if cmd.quoted {
            return Err(ProtoError::UnknownCommand(
                String::from_utf8_lossy(&cmd.bytes).into_owned(),
            ));
        }
        let name = cmd.bytes.to_ascii_uppercase();
        let arg = |i: usize| args[i].bytes.clone();
        let opt = |i: usize| (!args[i].is_nil()).then(|| args[i].bytes.clone());
        let arity = |command, expected, ok: bool| {
            if ok {
                Ok(())
            } else {
                Err(ProtoError::Arity { command, expected })
            }
        };

        Ok(match name.as_slice() {
            b"PING" => {
                arity("PING", "no arguments", args.is_empty())?;
                Request::Ping
            }
            b"GET" => {
                arity("GET", "<key>", args.len() == 1)?;
                Request::Get { key: arg(0) }
            }
            b"SET" => {
                arity("SET", "<key> <value>", args.len() == 2)?;
                Request::Set {
                    key: arg(0),
                    value: arg(1),
                }
            }
            b"DEL" => {
                arity("DEL", "<key>", args.len() == 1)?;
                Request::Del { key: arg(0) }
            }
            b"CAS" => {
                arity("CAS", "<key> <expected|NIL> <new|NIL>", args.len() == 3)?;
                Request::Cas {
                    key: arg(0),
                    expected: opt(1),
                    new: opt(2),
                }
            }
            b"SCAN" => {
                arity("SCAN", "<prefix> [limit]", matches!(args.len(), 1 | 2))?;
                let limit = match args.get(1) {
                    Some(t) => parse_int(t)?,
                    None => DEFAULT_SCAN_LIMIT,
                };
                Request::Scan {
                    prefix: arg(0),
                    limit,
                }
            }
            b"SYNC" => {
                arity("SYNC", "no arguments", args.is_empty())?;
                Request::Sync
            }
            b"CHECKPOINT" => {
                arity("CHECKPOINT", "no arguments", args.is_empty())?;
                Request::Checkpoint
            }
            b"STATS" => {
                arity("STATS", "no arguments", args.is_empty())?;
                Request::Stats
            }
            b"QUIT" => {
                arity("QUIT", "no arguments", args.is_empty())?;
                Request::Quit
            }
            _ => {
                return Err(ProtoError::UnknownCommand(
                    String::from_utf8_lossy(&cmd.bytes).into_owned(),
                ))
            }
        })
    }

    /// Encodes the request as one line, without a terminator.
    #[must_use]
    pub fn encode(&self) -> Vec<u8> {
        let mut out = Vec::new();
        match self {
            Request::Ping => out.extend_from_slice(b"PING"),
            Request::Get { key } => {
                out.extend_from_slice(b"GET ");
                write_quoted(&mut out, key);
            }
            Request::Set { key, value } => {
                out.extend_from_slice(b"SET ");
                write_quoted(&mut out, key);
                out.push(b' ');
                write_quoted(&mut out, value);
            }
            Request::Del { key } => {
                out.extend_from_slice(b"DEL ");
                write_quoted(&mut out, key);
            }
            Request::Cas { key, expected, new } => {
                out.extend_from_slice(b"CAS ");
                write_quoted(&mut out, key);
                out.push(b' ');
                write_opt(&mut out, expected.as_deref());
                out.push(b' ');
                write_opt(&mut out, new.as_deref());
            }
            Request::Scan { prefix, limit } => {
                out.extend_from_slice(b"SCAN ");
                write_quoted(&mut out, prefix);
                out.extend_from_slice(format!(" {limit}").as_bytes());
            }
            Request::Sync => out.extend_from_slice(b"SYNC"),
            Request::Checkpoint => out.extend_from_slice(b"CHECKPOINT"),
            Request::Stats => out.extend_from_slice(b"STATS"),
            Request::Quit => out.extend_from_slice(b"QUIT"),
        }
        out
    }
}

/// Machine-readable error categories carried in `ERR` responses.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum ErrorCode {
    /// The request could not be parsed.
    Proto,
    /// The request was well-formed but semantically invalid.
    Invalid,
    /// The server or engine is shutting down, halted, or overloaded; the
    /// client may retry elsewhere or later.
    Unavailable,
    /// The storage layer failed; the outcome of a write is unknown.
    Storage,
}

impl ErrorCode {
    /// The on-the-wire spelling.
    #[must_use]
    pub fn as_str(self) -> &'static str {
        match self {
            ErrorCode::Proto => "PROTO",
            ErrorCode::Invalid => "INVALID",
            ErrorCode::Unavailable => "UNAVAILABLE",
            ErrorCode::Storage => "STORAGE",
        }
    }
}

impl fmt::Display for ErrorCode {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

impl FromStr for ErrorCode {
    type Err = ProtoError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        Ok(match s {
            "PROTO" => ErrorCode::Proto,
            "INVALID" => ErrorCode::Invalid,
            "UNAVAILABLE" => ErrorCode::Unavailable,
            "STORAGE" => ErrorCode::Storage,
            _ => return Err(ProtoError::Malformed("unknown error code")),
        })
    }
}

/// A server response.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Response {
    /// Reply to `PING`.
    Pong,
    /// A write was applied at this LSN.
    Ok(u64),
    /// The value of a key.
    Value(Bytes),
    /// The key is absent.
    Nil,
    /// A compare-and-swap did not match.
    CasFailed {
        /// LSN at which the attempt was logged.
        lsn: u64,
        /// The value observed instead.
        current: Option<Bytes>,
    },
    /// Result of a scan.
    Entries(Vec<(Bytes, Bytes)>),
    /// The durable LSN after a sync.
    Durable(u64),
    /// Result of a checkpoint.
    Checkpoint {
        /// Snapshot LSN.
        lsn: u64,
        /// Keys in the snapshot.
        entries: u64,
        /// Snapshot size in bytes.
        bytes: u64,
    },
    /// Named counters.
    Stats(Vec<(String, u64)>),
    /// Reply to `QUIT`.
    Bye,
    /// A failure.
    Error {
        /// Category.
        code: ErrorCode,
        /// Human-readable detail.
        message: String,
    },
}

impl Response {
    /// Convenience constructor for [`Response::Error`].
    pub fn error(code: ErrorCode, message: impl Into<String>) -> Self {
        Response::Error {
            code,
            message: message.into(),
        }
    }

    /// Encodes the response as one line, without a terminator. The result is
    /// always printable ASCII.
    #[must_use]
    pub fn encode(&self) -> Vec<u8> {
        let mut out = Vec::new();
        self.encode_into(&mut out);
        out
    }

    /// Appends the encoding of this response to `out`.
    pub fn encode_into(&self, out: &mut Vec<u8>) {
        match self {
            Response::Pong => out.extend_from_slice(b"PONG"),
            Response::Ok(lsn) => out.extend_from_slice(format!("OK {lsn}").as_bytes()),
            Response::Value(v) => {
                out.extend_from_slice(b"VALUE ");
                write_quoted(out, v);
            }
            Response::Nil => out.extend_from_slice(b"NIL"),
            Response::CasFailed { lsn, current } => {
                out.extend_from_slice(format!("CASFAIL {lsn} ").as_bytes());
                write_opt(out, current.as_deref());
            }
            Response::Entries(entries) => {
                out.extend_from_slice(format!("ENTRIES {}", entries.len()).as_bytes());
                for (k, v) in entries {
                    out.push(b' ');
                    write_quoted(out, k);
                    out.push(b' ');
                    write_quoted(out, v);
                }
            }
            Response::Durable(lsn) => {
                out.extend_from_slice(format!("DURABLE {lsn}").as_bytes());
            }
            Response::Checkpoint {
                lsn,
                entries,
                bytes,
            } => out.extend_from_slice(format!("CHECKPOINT {lsn} {entries} {bytes}").as_bytes()),
            Response::Stats(stats) => {
                out.extend_from_slice(b"STATS");
                for (name, value) in stats {
                    out.extend_from_slice(format!(" {name}={value}").as_bytes());
                }
            }
            Response::Bye => out.extend_from_slice(b"BYE"),
            Response::Error { code, message } => {
                out.extend_from_slice(format!("ERR {code} ").as_bytes());
                write_quoted(out, message.as_bytes());
            }
        }
    }

    /// Parses one response line (without its line terminator). Intended for
    /// clients and tests.
    ///
    /// # Errors
    ///
    /// Returns a [`ProtoError`] if the line is not a valid response.
    pub fn parse(line: &[u8]) -> Result<Response, ProtoError> {
        let tokens = tokenize(line)?;
        let (kind, args) = tokens.split_first().ok_or(ProtoError::Empty)?;
        let n = |i: usize| -> Result<u64, ProtoError> {
            args.get(i)
                .ok_or(ProtoError::Malformed("missing field"))
                .and_then(parse_int)
        };
        let exact = |len: usize| {
            if args.len() == len {
                Ok(())
            } else {
                Err(ProtoError::Malformed("wrong number of fields"))
            }
        };
        Ok(match &kind.bytes[..] {
            b"PONG" => exact(0).map(|()| Response::Pong)?,
            b"NIL" => exact(0).map(|()| Response::Nil)?,
            b"BYE" => exact(0).map(|()| Response::Bye)?,
            b"OK" => {
                exact(1)?;
                Response::Ok(n(0)?)
            }
            b"DURABLE" => {
                exact(1)?;
                Response::Durable(n(0)?)
            }
            b"VALUE" => {
                exact(1)?;
                Response::Value(args[0].bytes.clone())
            }
            b"CASFAIL" => {
                exact(2)?;
                Response::CasFailed {
                    lsn: n(0)?,
                    current: (!args[1].is_nil()).then(|| args[1].bytes.clone()),
                }
            }
            b"ENTRIES" => {
                let count = usize::try_from(n(0)?)
                    .map_err(|_| ProtoError::Malformed("entry count overflow"))?;
                let rest = &args[1..];
                if Some(rest.len()) != count.checked_mul(2) {
                    return Err(ProtoError::Malformed("entry count mismatch"));
                }
                Response::Entries(
                    rest.chunks_exact(2)
                        .map(|kv| (kv[0].bytes.clone(), kv[1].bytes.clone()))
                        .collect(),
                )
            }
            b"CHECKPOINT" => {
                exact(3)?;
                Response::Checkpoint {
                    lsn: n(0)?,
                    entries: n(1)?,
                    bytes: n(2)?,
                }
            }
            b"STATS" => Response::Stats(
                args.iter()
                    .map(|t| {
                        let s = std::str::from_utf8(&t.bytes)
                            .map_err(|_| ProtoError::Malformed("non-UTF-8 stat"))?;
                        let (name, value) = s
                            .split_once('=')
                            .ok_or(ProtoError::Malformed("stat without '='"))?;
                        let value = value
                            .parse()
                            .map_err(|_| ProtoError::InvalidInteger(value.to_owned()))?;
                        Ok((name.to_owned(), value))
                    })
                    .collect::<Result<_, ProtoError>>()?,
            ),
            b"ERR" => {
                exact(2)?;
                let code = std::str::from_utf8(&args[0].bytes)
                    .map_err(|_| ProtoError::Malformed("non-UTF-8 error code"))?
                    .parse()?;
                Response::Error {
                    code,
                    message: String::from_utf8_lossy(&args[1].bytes).into_owned(),
                }
            }
            _ => return Err(ProtoError::Malformed("unknown response kind")),
        })
    }
}

fn write_opt(out: &mut Vec<u8>, v: Option<&[u8]>) {
    match v {
        Some(v) => write_quoted(out, v),
        None => out.extend_from_slice(b"NIL"),
    }
}

fn parse_int<T: FromStr>(t: &Token) -> Result<T, ProtoError> {
    std::str::from_utf8(&t.bytes)
        .ok()
        .filter(|s| !t.quoted && !s.starts_with('+'))
        .and_then(|s| s.parse().ok())
        .ok_or_else(|| ProtoError::InvalidInteger(String::from_utf8_lossy(&t.bytes).into_owned()))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_every_command_case_insensitively() {
        let cases: Vec<(&[u8], Request)> = vec![
            (b"ping", Request::Ping),
            (b"GET k", Request::Get { key: "k".into() }),
            (
                b"set k v",
                Request::Set {
                    key: "k".into(),
                    value: "v".into(),
                },
            ),
            (b"Del k", Request::Del { key: "k".into() }),
            (
                br#"CAS k NIL "NIL""#,
                Request::Cas {
                    key: "k".into(),
                    expected: None,
                    new: Some("NIL".into()),
                },
            ),
            (
                b"SCAN user/",
                Request::Scan {
                    prefix: "user/".into(),
                    limit: DEFAULT_SCAN_LIMIT,
                },
            ),
            (
                br#"SCAN "" 5"#,
                Request::Scan {
                    prefix: "".into(),
                    limit: 5,
                },
            ),
            (b"sync", Request::Sync),
            (b"checkpoint", Request::Checkpoint),
            (b"stats", Request::Stats),
            (b"quit", Request::Quit),
        ];
        for (line, expected) in cases {
            assert_eq!(
                Request::parse(line),
                Ok(expected),
                "{}",
                String::from_utf8_lossy(line)
            );
        }
    }

    #[test]
    fn reports_arity_and_unknown_commands() {
        assert!(matches!(
            Request::parse(b"GET"),
            Err(ProtoError::Arity { command: "GET", .. })
        ));
        assert!(matches!(
            Request::parse(b"SET a"),
            Err(ProtoError::Arity { command: "SET", .. })
        ));
        assert_eq!(
            Request::parse(b"FLY away"),
            Err(ProtoError::UnknownCommand("FLY".into()))
        );
        assert!(matches!(
            Request::parse(br#""GET" k"#),
            Err(ProtoError::UnknownCommand(_))
        ));
        assert_eq!(Request::parse(b"   "), Err(ProtoError::Empty));
    }

    #[test]
    fn rejects_bad_scan_limits() {
        for bad in [
            &b"SCAN p -1"[..],
            b"SCAN p +5",
            b"SCAN p ten",
            br#"SCAN p "5""#,
        ] {
            assert!(matches!(
                Request::parse(bad),
                Err(ProtoError::InvalidInteger(_))
            ));
        }
    }

    #[test]
    fn error_responses_roundtrip() {
        let r = Response::error(ErrorCode::Invalid, "key must not be \"empty\"");
        assert_eq!(Response::parse(&r.encode()), Ok(r));
    }

    #[test]
    fn entries_count_must_match() {
        assert!(Response::parse(br#"ENTRIES 2 "a" "b""#).is_err());
        assert_eq!(
            Response::parse(b"ENTRIES 0"),
            Ok(Response::Entries(Vec::new()))
        );
    }
}
