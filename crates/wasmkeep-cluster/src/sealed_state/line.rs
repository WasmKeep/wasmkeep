//! What an app's `state-keys/current` says ([ADR 0051], section 2), without the MAC that
//! proves it.
//!
//! [ADR 0051]: ../../../../docs/adr/0051-actor-state-encrypted-in-the-bucket.md

use super::Seen;

/// What an app's data keys are used for. It only moves forward.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum Use {
    /// Nothing yet: the app is not sealed.
    Unused,
    /// New history is sealed; plain history is still read.
    Sealed,
    /// Plain history is refused.
    SealedOnly,
}

impl Use {
    const ALL: [Self; 3] = [Self::Unused, Self::Sealed, Self::SealedOnly];

    /// As the line spells it.
    #[must_use]
    pub const fn word(self) -> &'static str {
        match self {
            Self::Unused => "unused",
            Self::Sealed => "sealed",
            Self::SealedOnly => "sealed-only",
        }
    }
}

/// How an app's files are encrypted ([ADR 0063]). It only moves forward.
///
/// [ADR 0063]: ../../../../docs/adr/0063-files-encrypted-in-the-bucket.md
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum FilesUse {
    /// New files are sealed; one in the clear is still read.
    Sealed,
    /// One in the clear is refused.
    SealedOnly,
}

impl FilesUse {
    const ALL: [Self; 2] = [Self::Sealed, Self::SealedOnly];

    /// As the line spells it.
    #[must_use]
    pub const fn word(self) -> &'static str {
        match self {
            Self::Sealed => "sealed",
            Self::SealedOnly => "sealed-only",
        }
    }
}

/// What the line says of the app's files, once they are encrypted.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct OfFiles {
    /// Whether one in the clear is read.
    pub used: FilesUse,
    /// The oldest data key number that one may be sealed under. Of its own: the end of a
    /// rotation raises that of history, and no file is written again for it.
    pub oldest: u64,
}

impl OfFiles {
    /// `<use>:<oldest>`, the number as `number` spells it.
    fn spelled(self, number: impl Fn(u64) -> String) -> String {
        format!("{}:{}", self.used.word(), number(self.oldest))
    }

    /// As a heartbeat says it: `<use>:<oldest>`.
    #[must_use]
    pub fn said(self) -> String {
        self.spelled(|n| n.to_string())
    }

    fn read(text: &str, number: impl Fn(&str) -> Option<u64>) -> Option<Self> {
        let (word, oldest) = text.split_once(':')?;
        Some(Self {
            used: FilesUse::ALL.into_iter().find(|used| used.word() == word)?,
            oldest: number(oldest)?,
        })
    }
}

/// What the line has before what it says of files.
const FILES: &str = "files=";
/// Said there of an app whose files are in the clear, and are about to be encrypted.
const LINKS: &str = "links";

/// Where an app that has files in the clear is on its way to encrypted ones ([ADR 0063],
/// section 8). Nothing of it for any other app: its line stays as it was.
///
/// [ADR 0063]: ../../../../docs/adr/0063-files-encrypted-in-the-bucket.md
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct Turn {
    /// The step before the first file is encrypted, of an app whose [`Current::files`] says
    /// nothing: every link leads to a node, and every node looks at how a file begins. It is the
    /// one step that can be taken back, and made again; so with when it was made (Unix ms, the
    /// bucket's clock). Else a command that stood still meanwhile could say of the second time
    /// what it had found of the first: the line would be the same to the letter. A heartbeat does
    /// not say it: 0.
    pub links: Option<u64>,
    /// Since when no process of the app goes by the step before any more (Unix ms, the bucket's
    /// clock), once somebody found that. Gone with the next step.
    pub since: Option<u64>,
}

/// What `state-keys/current` says, once the app has a data key:
/// `<number:016x> <oldest:016x> <use>`, then ` files=<use>:<oldest:016x>` once its files are
/// encrypted, or ` files=links:<made:016x>` right before, each with `:<since:016x>` once that is known
/// ([`Turn`]), and a MAC. One object, so that a reader
/// never sees a part of a change, and no part can go missing alone.
///
/// The MAC is made with the data key it names. It keeps whoever can write to
/// the bucket from making a line, not from putting an old one back: a node
/// remembers the furthest it saw, and refuses one that [is behind](Self::is_behind).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Current {
    /// The data key new objects are sealed under.
    pub number: u64,
    /// The oldest data key number a history object may be sealed under: a
    /// reader of history refuses one below it. Never above `number`, and it
    /// never goes down. The keys below it stay, and still open here.
    pub oldest: u64,
    /// Whether the app is sealed.
    pub used: Use,
    /// Whether its files are; `None`: they are in the clear. Only of an app that is sealed. A
    /// version from before this refuses a line that has it, as corrupt: it would write files in
    /// the clear.
    pub files: Option<OfFiles>,
    /// Where it is on the way there, if it had files before.
    pub turn: Turn,
}

impl Current {
    /// The same line, which says this of files: whatever was known of the step before is of that
    /// one alone.
    #[must_use]
    pub fn with_files(self, files: Option<OfFiles>, links: Option<u64>) -> Self {
        let links = links.filter(|_| files.is_none());
        let turn = Turn { links, since: None };
        Self {
            files,
            turn,
            ..self
        }
    }

    /// Whether anything in it is lower than in `seen`: it went back. [`Turn::links`] may go:
    /// nothing is encrypted by it.
    #[must_use]
    pub fn is_behind(&self, seen: &Self) -> bool {
        let files = match (self.files, seen.files) {
            (_, None) => false,
            (None, Some(_)) => true,
            (Some(files), Some(seen)) => files.used < seen.used || files.oldest < seen.oldest,
        };
        self.number < seen.number || self.oldest < seen.oldest || self.used < seen.used || files
    }

    /// The highest of each field of the two: every one only goes up.
    #[must_use]
    pub fn furthest(self, other: Self) -> Self {
        Self {
            number: self.number.max(other.number),
            oldest: self.oldest.max(other.oldest),
            used: self.used.max(other.used),
            files: match (self.files, other.files) {
                (Some(a), Some(b)) => Some(OfFiles {
                    used: a.used.max(b.used),
                    oldest: a.oldest.max(b.oldest),
                }),
                (files, None) | (None, files) => files,
            },
            turn: Turn {
                links: (self.turn.links.max(other.turn.links))
                    .filter(|_| self.files.is_none() && other.files.is_none()),
                // Of the very same step.
                since: (self.files == other.files && self.turn.links == other.turn.links)
                    .then_some(self.turn.since.max(other.turn.since))
                    .flatten(),
            },
        }
    }

    /// What another node says it checked. `None`: a use that this version does
    /// not know.
    #[must_use]
    pub fn seen(seen: &Seen) -> Option<Self> {
        Some(Self {
            number: seen.number,
            oldest: seen.oldest,
            used: Use::ALL.into_iter().find(|used| used.word() == seen.used)?,
            files: match seen.files.as_deref() {
                None | Some(LINKS) => None,
                Some(said) => Some(OfFiles::read(said, |n| n.parse().ok())?),
            },
            turn: Turn {
                links: (seen.files.as_deref() == Some(LINKS)).then_some(0),
                since: None,
            },
        })
    }

    /// What a heartbeat says of files: `<use>:<oldest>`, or `links`.
    #[must_use]
    pub fn said_of_files(&self) -> Option<String> {
        let links = || self.turn.links.map(|_| LINKS.to_owned());
        self.files.map(OfFiles::said).or_else(links)
    }

    /// The line without its MAC.
    #[must_use]
    pub fn shown(self) -> String {
        let hex = |number: u64| format!("{number:016x}");
        let (number, oldest, used) = (hex(self.number), hex(self.oldest), self.used.word());
        let said = match self.files {
            Some(files) => Some(files.spelled(hex)),
            None => self.turn.links.map(|made| format!("{LINKS}:{}", hex(made))),
        };
        let since = self.turn.since.map(|since| format!(":{}", hex(since)));
        let files = said.map_or_else(String::new, |said| {
            format!(" {FILES}{said}{}", since.unwrap_or_default())
        });
        format!("{number} {oldest} {used}{files}")
    }

    /// Reads [`Self::shown`].
    #[must_use]
    pub fn parse(text: &str) -> Option<Self> {
        let number = |word: &str| {
            let hex = |b: u8| b.is_ascii_digit() || (b'a'..=b'f').contains(&b);
            let good = word.len() == 16 && word.bytes().all(hex);
            u64::from_str_radix(word, 16).ok().filter(|_| good)
        };
        // `links:<made>`, or `<use>:<oldest>`; then `:<since>` once that is known.
        let of_files = |word: &str| {
            let said = word.strip_prefix(FILES)?;
            let end = said.match_indices(':').nth(1).map(|(at, _)| at);
            let (step, since) = said.split_at(end.unwrap_or(said.len()));
            let since = match since {
                "" => None,
                since => Some(number(since.strip_prefix(':')?)?),
            };
            let (files, links) = match step.strip_prefix(LINKS) {
                Some(made) => (None, Some(number(made.strip_prefix(':')?)?)),
                None => (Some(OfFiles::read(step, number)?), None),
            };
            Some((files, Turn { links, since }))
        };
        let mut words = text.split(' ');
        let mut current = Self {
            number: number(words.next()?)?,
            oldest: number(words.next()?)?,
            used: {
                let word = words.next()?;
                Use::ALL.into_iter().find(|used| used.word() == word)?
            },
            files: None,
            turn: Turn::default(),
        };
        let said = words.next();
        if let Some(word) = said {
            (current.files, current.turn) = of_files(word)?;
        }
        let oldest = current.files.map_or(0, |files| files.oldest);
        let files = said.is_none() || (current.used > Use::Unused && oldest <= current.number);
        let whole = words.next().is_none() && current.oldest <= current.number;
        (whole && files).then_some(current)
    }

    /// Whether an app that stands so takes an object of its history that was made under
    /// `under` (`None`: in the clear): the one rule for readers, for what is sent, and for
    /// `--finish`.
    #[must_use]
    pub fn takes(&self, under: Option<u64>) -> bool {
        match under {
            None => self.used < Use::SealedOnly,
            Some(number) => number >= self.oldest,
        }
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used)] // test code
mod tests {
    use super::*;

    fn line(used: Use, files: Option<(FilesUse, u64)>) -> Current {
        Current {
            number: 26,
            oldest: 2,
            used,
            files: files.map(|(used, oldest)| OfFiles { used, oldest }),
            turn: Turn::default(),
        }
    }

    /// What it says of files comes last, and only once there is something to say: of any other
    /// app the line is what every version reads.
    #[test]
    fn a_line_says_how_files_are_encrypted_and_nothing_else_reads_as_one() {
        let begins = "000000000000001a 0000000000000002";
        for (said, text) in [
            (line(Use::Unused, None), "unused".to_owned()),
            (line(Use::SealedOnly, None), "sealed-only".to_owned()),
            (
                line(Use::Sealed, Some((FilesUse::Sealed, 0))),
                format!("sealed files=sealed:{:016x}", 0),
            ),
            (
                line(Use::SealedOnly, Some((FilesUse::SealedOnly, 26))),
                "sealed-only files=sealed-only:000000000000001a".to_owned(),
            ),
        ] {
            let text = format!("{begins} {text}");
            assert_eq!(said.shown(), text);
            assert_eq!(Current::parse(&text), Some(said));
        }
        for bad in [
            "unused files=sealed:0000000000000000",
            "unused files=links:0000000000000000",
            "sealed files=links",
            "sealed files=links:0",
            "sealed files=links0000000000000000",
            "sealed files=links:0000000000000000:0",
            "sealed files=sealed:0000000000000000:0",
            "sealed files=sealed:0000000000000000:0000000000000000:",
            "sealed files=sealed:000000000000001b",
            "sealed files=sealed:0",
            "sealed files=sealed",
            "sealed files=",
            "sealed sealed:0000000000000000",
            "sealed files=sealed:0000000000000000 more",
            "sealed ",
        ] {
            assert_eq!(Current::parse(&format!("{begins} {bad}")), None, "{bad}");
        }
    }

    /// The step before the first encrypted file can be taken back, and is of no app but one that
    /// is on its way. The time since when all know a step is of that step alone.
    #[test]
    fn a_line_says_where_an_app_with_files_is_on_its_way() {
        let plain = line(Use::Sealed, None);
        let links = plain.with_files(None, Some(0x1c));
        let since = |line: Current| Current {
            turn: Turn {
                since: Some(0x2b),
                ..line.turn
            },
            ..line
        };
        let of = |used| OfFiles { used, oldest: 26 };
        let sealed = since(links).with_files(Some(of(FilesUse::Sealed)), None);
        assert_eq!(sealed.turn, Turn::default());
        let begins = "000000000000001a 0000000000000002 sealed files=";
        for (line, text, said) in [
            (links, "links:000000000000001c", "links"),
            (
                since(links),
                "links:000000000000001c:000000000000002b",
                "links",
            ),
            (sealed, "sealed:000000000000001a", "sealed:26"),
            (
                since(sealed),
                "sealed:000000000000001a:000000000000002b",
                "sealed:26",
            ),
        ] {
            assert_eq!(line.shown(), format!("{begins}{text}"));
            assert_eq!(Current::parse(&line.shown()), Some(line));
            assert_eq!(line.said_of_files().as_deref(), Some(said));
            let heard = Current::seen(&Seen {
                number: 26,
                oldest: 2,
                used: "sealed".into(),
                files: line.said_of_files(),
            });
            let turn = Turn {
                links: line.turn.links.map(|_| 0),
                since: None,
            };
            assert_eq!(heard, Some(Current { turn, ..line }));
        }
        // Back from `links`, and on; never back from an encrypted file.
        assert!(!plain.is_behind(&since(links)) && !links.is_behind(&plain));
        assert!(links.is_behind(&sealed) && plain.is_behind(&sealed));
        assert_eq!(since(links).furthest(sealed), sealed);
        assert_eq!(plain.furthest(since(links)), links);
        assert_eq!(links.furthest(since(links)), since(links));
        // Made again it is another step, of which nobody knows yet since when all go by it.
        let again = plain.with_files(None, Some(0x2c));
        assert_ne!(again, links);
        assert_eq!(since(links).furthest(again), again);
    }

    #[test]
    fn what_is_said_of_files_goes_no_way_back() {
        let steps = [
            None,
            Some((FilesUse::Sealed, 1)),
            Some((FilesUse::Sealed, 3)),
            Some((FilesUse::SealedOnly, 3)),
        ];
        for (i, before) in steps.iter().enumerate() {
            for (j, now) in steps.iter().enumerate() {
                let [before, now] = [*before, *now].map(|files| line(Use::Sealed, files));
                assert_eq!(now.is_behind(&before), j < i, "{before:?} {now:?}");
                assert_eq!(now.furthest(before), if j < i { before } else { now });
            }
        }
        let [a, b] = [(FilesUse::Sealed, 3), (FilesUse::SealedOnly, 1)]
            .map(|files| line(Use::Sealed, Some(files)));
        assert!(a.is_behind(&b) && b.is_behind(&a));
        assert_eq!(
            a.furthest(b),
            line(Use::Sealed, Some((FilesUse::SealedOnly, 3)))
        );
    }
}
