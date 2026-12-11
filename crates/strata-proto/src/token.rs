//! Tokenising and quoting of protocol lines.
//!
//! A line is a sequence of tokens separated by spaces or tabs. A token is
//! either *bare* (any bytes except whitespace and `"`) or *quoted*
//! (`"..."`), where the following escapes are recognised inside quotes:
//!
//! | Escape | Byte        |
//! |--------|-------------|
//! | `\\`   | backslash   |
//! | `\"`   | quote       |
//! | `\n`   | line feed   |
//! | `\r`   | carriage return |
//! | `\t`   | tab         |
//! | `\0`   | NUL         |
//! | `\xHH` | hex byte    |
//!
//! Quoting lets arbitrary binary keys and values travel on a single line, and
//! lets `NIL` (bare, meaning "absent") be distinguished from `"NIL"` (the
//! three-byte string).

use bytes::Bytes;

use crate::ProtoError;

/// One token of a protocol line.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Token {
    /// Decoded bytes of the token.
    pub bytes: Bytes,
    /// Whether the token was written in quotes.
    pub quoted: bool,
}

impl Token {
    /// Returns `true` for the bare (unquoted) keyword `NIL`.
    #[must_use]
    pub fn is_nil(&self) -> bool {
        !self.quoted && self.bytes.eq_ignore_ascii_case(b"NIL")
    }
}

/// Splits a line (without its terminator) into tokens.
///
/// # Errors
///
/// Returns [`ProtoError::Syntax`] for unterminated quotes, unknown escapes,
/// or a quote appearing inside a bare token.
pub fn tokenize(line: &[u8]) -> Result<Vec<Token>, ProtoError> {
    let mut tokens = Vec::new();
    let mut i = 0;
    while i < line.len() {
        match line[i] {
            b' ' | b'\t' => i += 1,
            b'"' => {
                let (bytes, next) = parse_quoted(line, i + 1)?;
                if next < line.len() && !matches!(line[next], b' ' | b'\t') {
                    return Err(ProtoError::Syntax {
                        pos: next,
                        reason: "missing whitespace after quoted token",
                    });
                }
                tokens.push(Token {
                    bytes: Bytes::from(bytes),
                    quoted: true,
                });
                i = next;
            }
            _ => {
                let start = i;
                while i < line.len() && !matches!(line[i], b' ' | b'\t') {
                    if line[i] == b'"' {
                        return Err(ProtoError::Syntax {
                            pos: i,
                            reason: "quote inside bare token",
                        });
                    }
                    i += 1;
                }
                tokens.push(Token {
                    bytes: Bytes::copy_from_slice(&line[start..i]),
                    quoted: false,
                });
            }
        }
    }
    Ok(tokens)
}

/// Parses a quoted token whose opening quote precedes `start`. Returns the
/// decoded bytes and the index just past the closing quote.
fn parse_quoted(line: &[u8], start: usize) -> Result<(Vec<u8>, usize), ProtoError> {
    let mut out = Vec::new();
    let mut i = start;
    loop {
        let Some(&c) = line.get(i) else {
            return Err(ProtoError::Syntax {
                pos: start - 1,
                reason: "unterminated quoted string",
            });
        };
        match c {
            b'"' => return Ok((out, i + 1)),
            b'\\' => {
                let esc = line.get(i + 1).copied();
                let byte = match esc {
                    Some(b'\\') => b'\\',
                    Some(b'"') => b'"',
                    Some(b'n') => b'\n',
                    Some(b'r') => b'\r',
                    Some(b't') => b'\t',
                    Some(b'0') => 0,
                    Some(b'x') => {
                        let hi = line.get(i + 2).and_then(|&h| hex_val(h));
                        let lo = line.get(i + 3).and_then(|&l| hex_val(l));
                        match (hi, lo) {
                            (Some(hi), Some(lo)) => {
                                out.push(hi << 4 | lo);
                                i += 4;
                                continue;
                            }
                            _ => {
                                return Err(ProtoError::Syntax {
                                    pos: i,
                                    reason: "invalid \\x escape",
                                })
                            }
                        }
                    }
                    _ => {
                        return Err(ProtoError::Syntax {
                            pos: i,
                            reason: "unknown escape sequence",
                        })
                    }
                };
                out.push(byte);
                i += 2;
            }
            _ => {
                out.push(c);
                i += 1;
            }
        }
    }
}

fn hex_val(c: u8) -> Option<u8> {
    match c {
        b'0'..=b'9' => Some(c - b'0'),
        b'a'..=b'f' => Some(c - b'a' + 10),
        b'A'..=b'F' => Some(c - b'A' + 10),
        _ => None,
    }
}

/// Appends `bytes` to `out` as a quoted token. Printable ASCII is written
/// as-is; everything else is escaped, so the result is always one line of
/// printable ASCII.
pub fn write_quoted(out: &mut Vec<u8>, bytes: &[u8]) {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    out.push(b'"');
    for &b in bytes {
        match b {
            b'"' => out.extend_from_slice(b"\\\""),
            b'\\' => out.extend_from_slice(b"\\\\"),
            b'\n' => out.extend_from_slice(b"\\n"),
            b'\r' => out.extend_from_slice(b"\\r"),
            b'\t' => out.extend_from_slice(b"\\t"),
            0x20..=0x7e => out.push(b),
            _ => out.extend_from_slice(&[
                b'\\',
                b'x',
                HEX[usize::from(b >> 4)],
                HEX[usize::from(b & 0x0f)],
            ]),
        }
    }
    out.push(b'"');
}

#[cfg(test)]
mod tests {
    use super::*;

    fn toks(line: &str) -> Vec<(String, bool)> {
        tokenize(line.as_bytes())
            .unwrap()
            .into_iter()
            .map(|t| (String::from_utf8_lossy(&t.bytes).into_owned(), t.quoted))
            .collect()
    }

    #[test]
    fn splits_bare_and_quoted_tokens() {
        assert_eq!(
            toks("SET  key\t\"hello world\""),
            vec![
                ("SET".into(), false),
                ("key".into(), false),
                ("hello world".into(), true)
            ]
        );
        assert!(toks("   ").is_empty());
    }

    #[test]
    fn decodes_escapes() {
        let t = tokenize(br#""a\"b\\c\n\x00\xFF""#).unwrap();
        assert_eq!(&t[0].bytes[..], b"a\"b\\c\n\x00\xff");
    }

    #[test]
    fn nil_is_only_the_bare_keyword() {
        let t = tokenize(br#"NIL nil "NIL""#).unwrap();
        assert!(t[0].is_nil());
        assert!(t[1].is_nil());
        assert!(!t[2].is_nil());
    }

    #[test]
    fn rejects_malformed_input() {
        for bad in [
            &br#""unterminated"#[..],
            br#""bad \q escape""#,
            br#""\x4""#,
            br#"ab"cd"#,
            br#""a"b"#,
        ] {
            assert!(
                matches!(tokenize(bad), Err(ProtoError::Syntax { .. })),
                "{}",
                String::from_utf8_lossy(bad)
            );
        }
    }

    #[test]
    fn quoting_is_printable_and_roundtrips() {
        let all: Vec<u8> = (0..=255).collect();
        let mut out = Vec::new();
        write_quoted(&mut out, &all);
        assert!(out.iter().all(|b| (0x20..=0x7e).contains(b)));
        assert_eq!(&tokenize(&out).unwrap()[0].bytes[..], &all[..]);
    }
}
