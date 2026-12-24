//! Watch's probe: makes the checks that a WasmKeep actor cannot (it has no
//! sockets), and the web checks with them, so that one program does all.
//!
//! It asks the board what to do, does it once, reports, and ends. A timer
//! starts it every minute. It keeps nothing on disk and prints no name and no
//! address: only how many checks went how.

pub mod dns;
pub mod kuma;
pub mod lines;
pub mod net;
pub mod ping;
pub mod round;
pub mod web;

/// What a check found when it did not fail.
#[derive(Debug, Default, Clone, PartialEq)]
pub struct Found {
    /// In a few words, for the page.
    pub detail: String,
    /// When the certificate ends, in seconds since 1970.
    pub cert_until: Option<i64>,
}

/// Why a check has no good answer.
#[derive(Debug, Clone, PartialEq)]
pub enum Trouble {
    /// The target failed.
    Down(String),
    /// This probe may not or cannot make the check: nothing is known.
    Unable(String),
}

impl Trouble {
    pub fn down(why: impl Into<String>) -> Self {
        Self::Down(why.into())
    }

    pub fn unable(why: impl Into<String>) -> Self {
        Self::Unable(why.into())
    }
}

pub type Checked = Result<Found, Trouble>;
