//! What a node does with an app's files, by the line that it goes by ([ADR 0063], sections 5, 6
//! and 8), and what the line says next. Nothing here asks anybody: the simulation of the three
//! steps goes by the same rules as a node and a command.
//!
//! [ADR 0063]: ../../../../docs/adr/0063-files-encrypted-in-the-bucket.md

use super::{Current, FilesUse, OfFiles};

/// How an app's files stand: the one answer that reading, writing and links go by, so that what a
/// node writes is what it reads.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Stand {
    /// In the clear, and nobody looks at what they begin with.
    InTheClear,
    /// In the clear, and another node may be told first that they are not any more: how one
    /// begins is looked at, and no link leads to the bucket.
    Looks {
        /// This node hears of it if they are. If not, one that begins as an encrypted file is
        /// given to nobody, and nothing is written.
        sure: bool,
        /// The last line that it read says so ([`Turn::links`](super::Turn::links)). Else it is
        /// one without a lease alone.
        links: bool,
    },
    /// What is written is encrypted.
    Encrypted {
        /// One in the clear is refused.
        only: bool,
        /// The lowest data key number that one may be under.
        oldest: u64,
        /// The data key number that a new one is sealed under.
        number: u64,
    },
}

/// How an object of a file begins.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Begins {
    /// As any file.
    Plain,
    /// As one that is encrypted under the data key of this number.
    Sealed(u64),
    /// As an encrypted one, and in no form that this version reads.
    Unknown,
}

/// What a reader makes of an object.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Reads {
    /// It is the file.
    AsItIs,
    /// The line has to be read anew first.
    Anew,
    /// Nobody can tell on a node without a lease.
    NotNow,
    /// It is opened, unless it is under an older data key number than this.
    Opened {
        /// See there.
        oldest: u64,
    },
    /// It is in the clear, and the app takes encrypted files only.
    Refused,
}

/// How a file is stored.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Stores {
    /// As it is.
    InTheClear,
    /// Encrypted under the data key of this number.
    Under(u64),
    /// Not at all: it is in the clear and begins as an encrypted one, and later nobody could
    /// tell them apart.
    Marked,
    /// Not on a node without a lease.
    NotNow,
}

/// Under which keys an app's links to a node are good. Whoever reads the bucket can make one
/// under the keys that lie there.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum NodeLinks {
    /// Signed under those.
    Open,
    /// Signed under the secrets keys. One from before is still taken, for a file in the clear.
    Between,
    /// The secrets keys alone.
    Sealed,
}

impl NodeLinks {
    /// Whether a link is signed under the secrets keys now.
    #[must_use]
    pub fn signs_sealed(self) -> bool {
        self != Self::Open
    }

    /// Whether one is taken that is signed under the keys in the bucket.
    #[must_use]
    pub fn takes_open(self) -> bool {
        self != Self::Sealed
    }
}

impl Stand {
    /// By `line`, the last that the node read; `None`: there was none. `leased`: it has its
    /// lease, and so hears of the next one. A node without it that saw files encrypted has to ask
    /// first, and does not come here.
    #[must_use]
    pub fn of(line: Option<Current>, leased: bool) -> Self {
        let links = line.is_some_and(|line| line.turn.links.is_some());
        match line.and_then(|line| Some((line, line.files?))) {
            Some((line, files)) => Self::Encrypted {
                only: files.used == FilesUse::SealedOnly,
                oldest: files.oldest,
                number: line.number,
            },
            None if links || !leased => Self::Looks {
                sure: leased,
                links,
            },
            None => Self::InTheClear,
        }
    }

    /// Whether a link may lead to the bucket: what lies there are the files.
    #[must_use]
    pub fn leads_to_the_bucket(self) -> bool {
        self == Self::InTheClear
    }

    /// How links to a node are signed and taken.
    #[must_use]
    pub fn links(self) -> NodeLinks {
        match self {
            Self::InTheClear | Self::Looks { links: false, .. } => NodeLinks::Open,
            Self::Looks { links: true, .. } => NodeLinks::Between,
            Self::Encrypted { .. } => NodeLinks::Sealed,
        }
    }

    /// What an object is that `begins` so. `anew`: this is how files stand by an answer that the
    /// bucket gave after that was seen.
    #[must_use]
    pub fn reads(self, begins: Begins, anew: bool) -> Reads {
        match (self, begins) {
            (Self::InTheClear, _) | (Self::Looks { .. }, Begins::Plain) => Reads::AsItIs,
            (Self::Looks { sure: false, .. }, _) => Reads::NotNow,
            // Nobody was told that files are encrypted: it is one in the clear that begins so.
            (Self::Looks { .. }, _) if anew => Reads::AsItIs,
            (Self::Looks { .. }, _) => Reads::Anew,
            (Self::Encrypted { only: true, .. }, Begins::Plain) => Reads::Refused,
            (Self::Encrypted { .. }, Begins::Plain) => Reads::AsItIs,
            (Self::Encrypted { oldest, .. }, _) => Reads::Opened { oldest },
        }
    }

    /// How a file is stored; `marked`: it begins as an encrypted one does.
    #[must_use]
    pub fn stores(self, marked: bool) -> Stores {
        match self {
            Self::Encrypted { number, .. } => Stores::Under(number),
            Self::Looks { sure: false, .. } => Stores::NotNow,
            Self::Looks { .. } if marked => Stores::Marked,
            Self::Looks { .. } | Self::InTheClear => Stores::InTheClear,
        }
    }
}

impl Current {
    /// The line of the next step of an app whose files were there before; `None`: there is none
    /// after this one. `now_ms`, by the bucket's clock, for the first, which says when it was
    /// made.
    #[must_use]
    pub fn next_of_files(self, now_ms: u64) -> Option<Self> {
        match self.files {
            None if self.turn.links.is_none() => Some(self.with_files(None, Some(now_ms))),
            None => {
                let files = OfFiles {
                    used: FilesUse::Sealed,
                    // No file of it is under an older one.
                    oldest: self.number,
                };
                Some(self.with_files(Some(files), None))
            }
            Some(files) if files.used == FilesUse::Sealed => {
                let used = FilesUse::SealedOnly;
                Some(self.with_files(Some(OfFiles { used, ..files }), None))
            }
            Some(_) => None,
        }
    }

    /// How long at `now_ms`, of the bucket's clock, whoever goes on after this step of files still
    /// waits: `quiet_ms` since every process went by it, all of that while nobody noted since when.
    /// A link that a node signed ends by that node's clock, which may be `skew_ms` ahead.
    #[must_use]
    pub fn files_wait_ms(&self, now_ms: u64, quiet_ms: u64, skew_ms: u64) -> u64 {
        let all = quiet_ms.saturating_add(skew_ms);
        let gone = self.turn.since.map_or(0, |at| now_ms.saturating_sub(at));
        all.saturating_sub(gone)
    }

    /// Whether the files from before can be written back at `now_ms`.
    #[must_use]
    pub fn seals_old_files(&self, now_ms: u64, quiet_ms: u64, skew_ms: u64) -> bool {
        self.files
            .is_some_and(|files| files.used == FilesUse::Sealed)
            && self.turn.since.is_some()
            && self.files_wait_ms(now_ms, quiet_ms, skew_ms) == 0
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used)] // test code
mod tests {
    use super::super::Use;
    use super::*;

    fn steps() -> [Current; 4] {
        let plain = Current::parse("0000000000000003 0000000000000001 sealed").unwrap();
        let links = plain.next_of_files(7).unwrap();
        let sealed = links.next_of_files(7).unwrap();
        [plain, links, sealed, sealed.next_of_files(7).unwrap()]
    }

    #[test]
    fn each_step_of_files_follows_the_one_before() {
        let said = steps().map(|line| line.said_of_files());
        let words = [None, Some("links"), Some("sealed:3"), Some("sealed-only:3")];
        assert_eq!(said, words.map(|word| word.map(str::to_owned)));
        assert_eq!(steps()[3].next_of_files(7), None);
        assert!(steps().iter().all(|line| line.used == Use::Sealed));
        // Nothing that was known of the step before is known of the next.
        let mut line = steps()[2];
        line.turn.since = Some(5);
        assert_eq!(line.next_of_files(7), Some(steps()[3]));
    }

    /// By row: with a lease what a link, a file that is written, and one that is read come to;
    /// then what is not so without one.
    #[test]
    fn what_a_node_does_at_each_step() {
        use Begins::{Plain, Sealed, Unknown};
        let [plain, links, sealed, only] = steps().map(|line| Stand::of(Some(line), true));
        assert_eq!(Stand::of(None, true), plain);
        for (stand, to_bucket, of_nodes, stores, marked) in [
            (
                plain,
                true,
                NodeLinks::Open,
                Stores::InTheClear,
                Stores::InTheClear,
            ),
            (
                links,
                false,
                NodeLinks::Between,
                Stores::InTheClear,
                Stores::Marked,
            ),
            (
                sealed,
                false,
                NodeLinks::Sealed,
                Stores::Under(3),
                Stores::Under(3),
            ),
            (
                only,
                false,
                NodeLinks::Sealed,
                Stores::Under(3),
                Stores::Under(3),
            ),
        ] {
            assert_eq!(stand.leads_to_the_bucket(), to_bucket, "{stand:?}");
            assert_eq!(stand.links(), of_nodes, "{stand:?}");
            assert_eq!([false, true].map(|m| stand.stores(m)), [stores, marked]);
        }
        let opened = Reads::Opened { oldest: 3 };
        for (stand, in_the_clear, first, anew) in [
            (plain, Reads::AsItIs, Reads::AsItIs, Reads::AsItIs),
            (links, Reads::AsItIs, Reads::Anew, Reads::AsItIs),
            (sealed, Reads::AsItIs, opened, opened),
            (only, Reads::Refused, opened, opened),
        ] {
            for begins in [Sealed(3), Unknown] {
                assert_eq!(stand.reads(begins, false), first, "{stand:?}");
                assert_eq!(stand.reads(begins, true), anew, "{stand:?}");
            }
            assert_eq!(stand.reads(Plain, true), in_the_clear, "{stand:?}");
        }
        for (line, of_nodes) in [
            (None, NodeLinks::Open),
            (Some(steps()[0]), NodeLinks::Open),
            // It knew of the step: what it signs has to be good at the next one.
            (Some(steps()[1]), NodeLinks::Between),
        ] {
            let stand = Stand::of(line, false);
            assert!(!stand.leads_to_the_bucket());
            assert_eq!(stand.links(), of_nodes, "{line:?}");
            assert_eq!([false, true].map(|m| stand.stores(m)), [Stores::NotNow; 2]);
            assert_eq!(stand.reads(Plain, false), Reads::AsItIs);
            assert_eq!(stand.reads(Sealed(3), true), Reads::NotNow);
        }
    }

    #[test]
    fn the_next_step_waits_an_hour_and_what_a_clock_is_ahead() {
        let [_, _, mut sealed, mut only] = steps();
        let hour = 3_600_000;
        assert_eq!(sealed.files_wait_ms(9 * hour, hour, 500), hour + 500);
        assert!(!sealed.seals_old_files(9 * hour, hour, 500));
        sealed.turn.since = Some(1_000);
        only.turn.since = Some(1_000);
        assert_eq!(sealed.files_wait_ms(0, hour, 500), hour + 500);
        for (now, left) in [(hour + 1_499, 1), (hour + 1_500, 0), (9 * hour, 0)] {
            assert_eq!(sealed.files_wait_ms(now, hour, 500), left);
            assert_eq!(sealed.seals_old_files(now, hour, 500), left == 0);
            assert!(!only.seals_old_files(now, hour, 500));
        }
    }
}
