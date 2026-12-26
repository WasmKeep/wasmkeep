//! One change marker per app: `apps/<tenant>/<app>/changed` under the
//! bucket prefix.
//!
//! Six keys of an app say whether and what a node serves: `current` (the
//! deployed version), `deleted` (the tombstone, ADR 0028), `restoring` (a
//! whole-app restore's fence, ADR 0033), `recreated` and `restored` (the
//! incarnation markers a node compares its local files with) and
//! `secrets/current` (ADR 0016). Until 0.17 a node read all six every
//! period, four or five of them answered "not found" at rest.
//!
//! From 0.17 every writer of one of the six rewrites [`MARKER`] with a new
//! body right after it ([`body`]), and the command fails if that write
//! fails. A node reads the marker every period and the six only when its
//! body differs from the one read before the last full read, at its start
//! (and after a lapse of its lease), on a wake-up, and every
//! [`FALLBACK_MS`] whatever it says ([`ChangeWatch`]). The order is what
//! makes it safe: a writer writes the object, then the marker; a node reads
//! the marker, then the six. A node that read a new marker therefore reads
//! the object written before it, and one that read the old marker reads it
//! again at the next period, which sees the new one.
//!
//! Every writer that may write to an app since 0.19 writes the marker (ADR
//! 0043, section 5), so nodes rely on it from their start.
//!
//! One body asks for something of its own ([`body_that_asks_to_look_again`]), and
//! costs a day at most if it is lost.
//!
//! What is never relied on: the marker's body (any change counts, its
//! absence too), and its being there at all (a lost marker costs at most
//! [`FALLBACK_MS`]). A tombstone and a restore fence are safety reads; the
//! guarantees that rest on them (ADR 0028, section 5: no acquisition
//! before a check made under a valid lease; ADR 0033: the restore's quiet
//! wait on the app's node leases) never rest on the period at which a
//! running node reads them, and every start and every lapse reads the six.

/// The marker's name under `apps/<tenant>/<app>/`.
pub const MARKER: &str = "changed";

/// How long a node goes at most without reading the six, whatever the
/// marker says: a minute (20 periods of 3 s). What a lost marker costs.
pub const FALLBACK_MS: u64 = 60_000;

/// The marker's key under the bucket prefix (`prefix` ends in `/` or is
/// empty).
pub fn key(prefix: &str, tenant: &str, app: &str) -> String {
    format!("{prefix}apps/{tenant}/{app}/{MARKER}")
}

/// The marker's body for a new write: `token` (a new request id each
/// time), then a newline. Only its being different is read.
pub fn body(token: &str) -> Vec<u8> {
    format!("{token}\n").into_bytes()
}

/// What the token of such a body begins with. No request id does.
const LOOK_AGAIN: &str = "look-again-";

/// The body of a write by which `--finish` asks the pass over old history to look at all
/// of it again (ADR 0051, section 7), instead of a day after its last clean round.
pub fn body_that_asks_to_look_again(token: &str) -> Vec<u8> {
    body(&format!("{LOOK_AGAIN}{token}"))
}

/// Whether `body` is such a one.
pub fn asks_to_look_again(body: &[u8]) -> bool {
    body.starts_with(LOOK_AGAIN.as_bytes())
}

/// When a node reads the six (module documentation). Times are in ms on
/// one monotonic clock of the node.
#[derive(Debug, Clone, Default)]
pub struct ChangeWatch {
    /// The marker as read right before the last full read that succeeded
    /// (`Some(None)`: absent); `None`: no such read (none yet, or the
    /// marker was not read or its read failed), so the next period reads
    /// the six.
    read_with: Option<Option<Vec<u8>>>,
    /// When the last full read succeeded.
    full_read_at: Option<u64>,
    /// [`FALLBACK_MS`] unless a test set another ([`Self::with_fallback_ms`]).
    fallback_ms: Option<u64>,
}

impl ChangeWatch {
    /// Nothing read yet: the first period reads the six.
    pub fn new() -> Self {
        Self::default()
    }

    /// The same with a fallback of `ms` instead of [`FALLBACK_MS`]: for
    /// tests, which cannot wait a minute.
    #[must_use]
    pub fn with_fallback_ms(mut self, ms: u64) -> Self {
        self.fallback_ms = Some(ms);
        self
    }

    fn fallback(&self) -> u64 {
        self.fallback_ms.unwrap_or(FALLBACK_MS)
    }

    /// Whether this period reads the six, given this period's read of the
    /// marker, made before (`Err(())`: it failed). Yes before a first full
    /// read, after a failed marker read or a failed full read, once
    /// [`FALLBACK_MS`] passed since the last full read, and when the marker
    /// differs from the one read before it.
    pub fn full_read_due(&self, now_ms: u64, marker: Result<Option<&[u8]>, ()>) -> bool {
        let (Some(with), Some(at)) = (&self.read_with, self.full_read_at) else {
            return true;
        };
        if now_ms.saturating_sub(at) >= self.fallback() {
            return true;
        }
        match marker {
            Err(()) => true,
            Ok(now) => with.as_deref() != now,
        }
    }

    /// A full read of the six succeeded at `now_ms`, after this period's
    /// read of the marker (`None`: not read, or the read failed; the next
    /// period then reads the six again).
    pub fn full_read(&mut self, now_ms: u64, marker: Option<Option<Vec<u8>>>) {
        self.full_read_at = Some(now_ms);
        self.read_with = marker;
    }

    /// A full read failed: the next period reads the six again.
    pub fn full_read_failed(&mut self) {
        self.read_with = None;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_marker_has_this_key_and_body() {
        assert_eq!(key("p/", "acme", "shop"), "p/apps/acme/shop/changed");
        assert_eq!(key("", "acme", "shop"), "apps/acme/shop/changed");
        assert_eq!(body("ab12"), b"ab12\n");
    }

    #[test]
    fn the_six_are_read_on_a_change_and_every_minute() {
        let mut w = ChangeWatch::new();
        // The first period reads the six, whatever the marker.
        assert!(w.full_read_due(0, Ok(None)));
        w.full_read(0, Some(None));
        // Then not while it reads the same (absent).
        assert!(!w.full_read_due(3_000, Ok(None)));
        // A marker written: read once.
        assert!(w.full_read_due(6_000, Ok(Some(b"a\n"))));
        w.full_read(6_000, Some(Some(b"a\n".to_vec())));
        assert!(!w.full_read_due(9_000, Ok(Some(b"a\n"))));
        // Rewritten, or removed: read again.
        assert!(w.full_read_due(9_000, Ok(Some(b"b\n"))));
        assert!(w.full_read_due(9_000, Ok(None)));
        // A failed marker read reads the six (fail closed).
        assert!(w.full_read_due(9_000, Err(())));
        // The minute's fallback, whatever the marker says.
        assert!(!w.full_read_due(65_999, Ok(Some(b"a\n"))));
        assert!(w.full_read_due(66_000, Ok(Some(b"a\n"))));
        // A full read made without a good marker read keeps reading.
        w.full_read(66_000, None);
        assert!(w.full_read_due(69_000, Ok(Some(b"a\n"))));
        w.full_read(69_000, Some(Some(b"a\n".to_vec())));
        assert!(!w.full_read_due(72_000, Ok(Some(b"a\n"))));
        // A full read that failed is made again next period.
        w.full_read_failed();
        assert!(w.full_read_due(72_000, Ok(Some(b"a\n"))));
    }
}
