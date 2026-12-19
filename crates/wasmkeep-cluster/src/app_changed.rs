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
//! **A format with a floor** ([`crate::upgrade::APP_CHANGE_MARKER`]):
//! writers of 0.16 do not write the marker. A node relies on it only once
//! the app's upgrade floor is at [`SINCE`] ([`in_force`]) (ADR 0043, sections
//! 3 and 5). The floor refuses most writers older than 0.17. See
//! `docs/deploy/upgrading-to-0.17.md` for the exceptions. Until then a
//! node reads the six every period as before, and a 0.16 CLI's delete
//! is seen within a period. The floor only goes up, so a node
//! reads it until it finds it at [`SINCE`], then no more.
//!
//! What is never relied on: the marker's body (any change counts, its
//! absence too), and its being there at all (a lost marker costs at most
//! [`FALLBACK_MS`]). A tombstone and a restore fence are safety reads; the
//! guarantees that rest on them (ADR 0028, section 5: no acquisition
//! before a check made under a valid lease; ADR 0033: the restore's quiet
//! wait on the app's node leases) never rest on the period at which a
//! running node reads them, and every start and every lapse reads the six.

use crate::app_format::floor::Minor;

/// The marker's name under `apps/<tenant>/<app>/`.
pub const MARKER: &str = "changed";

/// The minor version from which every writer writes the marker: the floor
/// at which nodes rely on it.
pub const SINCE: Minor = Minor {
    major: 0,
    minor: 17,
};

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

/// Whether nodes of an app whose upgrade floor reads `floor` rely on the
/// marker: the floor at [`SINCE`] or above. No record, or one below, keeps
/// the six reads every period.
pub fn in_force(floor: Option<Minor>) -> bool {
    floor.is_some_and(|f| f >= SINCE)
}

/// When a node reads the six (module documentation). Times are in ms on
/// one monotonic clock of the node.
#[derive(Debug, Clone, Default)]
pub struct ChangeWatch {
    /// The floor was found at [`SINCE`] or above: the marker is relied on.
    in_force: bool,
    /// When the floor was last read (`None`: not yet).
    floor_read_at: Option<u64>,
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
    /// Nothing read yet: the first period reads the floor and the six.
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

    /// Whether the marker is relied on (the floor was found at [`SINCE`]).
    pub fn in_force(&self) -> bool {
        self.in_force
    }

    /// Whether to read the app's upgrade floor now: until it is found at
    /// [`SINCE`], at the first period and every [`FALLBACK_MS`].
    pub fn floor_due(&self, now_ms: u64) -> bool {
        !self.in_force
            && self
                .floor_read_at
                .is_none_or(|at| now_ms.saturating_sub(at) >= self.fallback())
    }

    /// The floor as read at `now_ms` (`None`: the read failed or the
    /// record is unreadable, which proves nothing). Once at [`SINCE`], for
    /// good: the floor only goes up. The first period after that reads the
    /// six whatever the marker says, after this read of the floor: a write
    /// of a 0.16 writer, which writes no marker, landed before the finalize
    /// that raised the floor, so before this read, and is seen.
    pub fn floor_read(&mut self, now_ms: u64, floor: Option<Option<Minor>>) {
        self.floor_read_at = Some(now_ms);
        if !self.in_force && floor.is_some_and(in_force) {
            self.in_force = true;
            self.read_with = None;
        }
    }

    /// Whether this period reads the marker: only once it is relied on.
    pub fn reads_marker(&self) -> bool {
        self.in_force
    }

    /// Whether this period reads the six, given this period's read of the
    /// marker, made before (`Err(())`: it failed; anything when the marker
    /// is not relied on). Yes below the floor, before a first full read,
    /// after a failed marker read or a failed full read, once
    /// [`FALLBACK_MS`] passed since the last full read, and when the marker
    /// differs from the one read before it.
    pub fn full_read_due(&self, now_ms: u64, marker: Result<Option<&[u8]>, ()>) -> bool {
        if !self.in_force {
            return true;
        }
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

    const fn v(major: u32, minor: u32) -> Minor {
        Minor { major, minor }
    }

    #[test]
    fn the_marker_is_relied_on_only_from_the_floor_0_17() {
        assert!(!in_force(None));
        assert!(!in_force(Some(v(0, 16))));
        assert!(in_force(Some(v(0, 17))));
        assert!(in_force(Some(v(0, 18))));
        assert!(in_force(Some(v(1, 0))));
        assert_eq!(key("p/", "acme", "shop"), "p/apps/acme/shop/changed");
        assert_eq!(key("", "acme", "shop"), "apps/acme/shop/changed");
        assert_eq!(body("ab12"), b"ab12\n");
    }

    /// Below the floor nothing changes: the six every period, and the
    /// marker is not even read.
    #[test]
    fn below_the_floor_every_period_reads_the_six() {
        let mut w = ChangeWatch::new();
        assert!(w.floor_due(0));
        w.floor_read(0, Some(Some(v(0, 16))));
        assert!(!w.reads_marker());
        for t in 0..30 {
            assert!(w.full_read_due(t * 3_000, Ok(Some(b"same\n"))));
            w.full_read(t * 3_000, Some(Some(b"same\n".to_vec())));
        }
        // The floor is read again every minute, not every period.
        assert!(!w.floor_due(59_999));
        assert!(w.floor_due(60_000));
        // A failed or unreadable read keeps the six.
        w.floor_read(60_000, None);
        assert!(!w.in_force());
        assert!(w.floor_due(120_000));
        w.floor_read(120_000, Some(None));
        assert!(!w.in_force());
        w.floor_read(180_000, Some(Some(v(0, 17))));
        assert!(w.in_force() && w.reads_marker());
        // The first period on the marker reads the six, though the marker
        // read the same before: a 0.16 write before the finalize is seen.
        assert!(w.full_read_due(181_000, Ok(Some(b"same\n"))));
        w.full_read(181_000, Some(Some(b"same\n".to_vec())));
        assert!(!w.full_read_due(184_000, Ok(Some(b"same\n"))));
        // Once at the floor, never read again.
        assert!(!w.floor_due(10_000_000));
    }

    #[test]
    fn from_the_floor_the_six_are_read_on_a_change_and_every_minute() {
        let mut w = ChangeWatch::new();
        w.floor_read(0, Some(Some(v(0, 17))));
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
