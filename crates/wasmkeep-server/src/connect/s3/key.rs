//! An object's key, under the binding's prefix, and how it is written in a path or a query.
//!
//! A bucket that somebody else fills has keys of every kind: `a//b`, a slash at the end,
//! spaces, `?`, `#`, `%`. Each is its bytes and is written so that no program on the way takes
//! it for anything else. Only what a program on the way would *shorten* is refused: `.` and
//! `..` between slashes, which would leave the prefix.

use std::fmt::Write as _;

/// S3's limit for a key, the prefix included.
const LONGEST: usize = 1_024;

/// Whether a segment is `.` or `..`.
pub(super) fn climbs(path: &str) -> bool {
    path.split('/').any(|segment| matches!(segment, "." | ".."))
}

/// A whole key, checked.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct Key(String);

impl Key {
    /// `key` under `prefix`.
    pub(super) fn under(prefix: &str, key: &str) -> Result<Self, &'static str> {
        if key.is_empty() {
            return Err("the key is empty");
        }
        let whole = format!("{prefix}{key}");
        if whole.len() > LONGEST {
            return Err("the key is longer than 1,024 bytes with the connection's prefix");
        }
        if whole.contains('\0') {
            return Err("the key has a NUL in it");
        }
        if climbs(&whole) {
            return Err("the key has `.` or `..` between slashes");
        }
        Ok(Self(whole))
    }

    /// In a path: a slash stays one.
    pub(super) fn encoded(&self) -> String {
        encode(&self.0, true)
    }
}

/// Every byte but the unreserved ones as `%XX`, as signature version 4 asks.
pub(super) fn encode(text: &str, keep_slash: bool) -> String {
    text.bytes().fold(String::new(), |mut out, byte| {
        if byte.is_ascii_alphanumeric() || b"-._~".contains(&byte) || (keep_slash && byte == b'/') {
            out.push(char::from(byte));
        } else {
            let _ = write!(out, "%{byte:02X}");
        }
        out
    })
}

/// A key as a listing with `encoding-type=url` writes it: AWS has `+` for a space there, and
/// `%2B` for a plus.
pub(super) fn decode(text: &str) -> Option<String> {
    let mut bytes = text.bytes();
    let mut out = Vec::with_capacity(text.len());
    while let Some(byte) = bytes.next() {
        out.push(match byte {
            b'+' => b' ',
            b'%' => {
                let digit = |b: u8| char::from(b).to_digit(16);
                let (high, low) = (digit(bytes.next()?)?, digit(bytes.next()?)?);
                u8::try_from(high * 16 + low).ok()?
            }
            other => other,
        });
    }
    String::from_utf8(out).ok()
}
