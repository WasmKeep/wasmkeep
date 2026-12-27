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

/// What `state-keys/current` says, once the app has a data key:
/// `<number:016x> <oldest:016x> <use>`, and a MAC. One object, so that a reader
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
}

impl Current {
    /// Whether anything in it is lower than in `seen`: it went back.
    #[must_use]
    pub fn is_behind(&self, seen: &Self) -> bool {
        self.number < seen.number || self.oldest < seen.oldest || self.used < seen.used
    }

    /// What another node says it checked. `None`: a use that this version does
    /// not know.
    #[must_use]
    pub fn seen(seen: &Seen) -> Option<Self> {
        Some(Self {
            number: seen.number,
            oldest: seen.oldest,
            used: Use::ALL.into_iter().find(|used| used.word() == seen.used)?,
        })
    }

    /// The line without its MAC.
    #[must_use]
    pub fn shown(self) -> String {
        let (number, oldest) = (self.number, self.oldest);
        format!("{number:016x} {oldest:016x} {}", self.used.word())
    }

    /// Reads [`Self::shown`].
    #[must_use]
    pub fn parse(text: &str) -> Option<Self> {
        let number = |word: &str| {
            let hex = |b: u8| b.is_ascii_digit() || (b'a'..=b'f').contains(&b);
            let good = word.len() == 16 && word.bytes().all(hex);
            u64::from_str_radix(word, 16).ok().filter(|_| good)
        };
        let mut words = text.split(' ');
        let current = Self {
            number: number(words.next()?)?,
            oldest: number(words.next()?)?,
            used: {
                let word = words.next()?;
                Use::ALL.into_iter().find(|used| used.word() == word)?
            },
        };
        let whole = words.next().is_none() && current.oldest <= current.number;
        whole.then_some(current)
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
