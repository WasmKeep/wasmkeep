//! Whether anything a stopping process sent may still reach the bucket (ADR 0020,
//! amendment of 2026-12-24): what a node asks before its `released` lease says that its
//! stop was complete ([`crate::node_lease::stopped_complete`]).

/// The writes of a process, by its own count and clock.
#[derive(Debug, Default, Clone)]
pub struct Unfinished {
    closed: bool,
    under_way: usize,
    /// When the last one ended whose outcome nobody knows (monotonic ms).
    unknown_ms: Option<u64>,
}

impl Unfinished {
    /// A write is about to be sent: whether it may be.
    #[must_use]
    pub fn begin(&mut self) -> bool {
        if !self.closed {
            self.under_way += 1;
        }
        !self.closed
    }

    /// One that was allowed ended: `known` if the bucket answered it, whatever it said;
    /// not if it was cut, timed out or lost its connection.
    pub fn end(&mut self, known: bool, now_ms: u64) {
        self.under_way = self.under_way.saturating_sub(1);
        if !known {
            self.unknown_ms = Some(now_ms);
        }
    }

    /// An attempt got no answer, though the write it belongs to may still get one: the
    /// client sent it again.
    pub fn unanswered(&mut self, now_ms: u64) {
        self.unknown_ms = Some(now_ms);
    }

    /// None is sent from here on. Always before [`Self::finished`] is asked: otherwise
    /// one could begin after the answer.
    pub fn close(&mut self) {
        self.closed = true;
    }

    /// Whether nothing sent may still land, one without an answer landing for up to
    /// `may_land_ms`; `None` while one is under way, or while more may be sent.
    #[must_use]
    pub fn finished(&self, now_ms: u64, may_land_ms: u64) -> Option<bool> {
        (self.closed && self.under_way == 0).then(|| {
            self.unknown_ms
                .is_none_or(|at| now_ms > at.saturating_add(may_land_ms))
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn finished_is_said_only_after_the_close_and_the_last_answer() {
        let mut w = Unfinished::default();
        assert!(w.begin() && w.begin());
        w.end(true, 10);
        assert_eq!(
            w.finished(10, 40),
            None,
            "one is under way, and more may come"
        );
        w.close();
        assert!(!w.begin());
        assert_eq!(w.finished(10, 40), None);
        w.end(false, 20);
        assert_eq!(w.finished(60, 40), Some(false));
        assert_eq!(w.finished(61, 40), Some(true));
        let mut never_closed = Unfinished::default();
        assert_eq!(never_closed.finished(0, 40), None);
        never_closed.close();
        assert_eq!(never_closed.finished(0, 40), Some(true));
    }
}
