//! What a node says of an app's encryption in its heartbeat ([ADR 0051],
//! section 9): a line after the load, which only a node that can serve an
//! encrypted app writes.
//!
//! ```text
//! sealed-state secrets=<id>,<id> keys=<n>,<n> seen=<n>:<oldest>:<use> lacks=<id>,<id> refused=<word> unread=<word>
//! ```
//!
//! Ids and numbers only, never a key. Like the rest of a heartbeat's own
//! fields it is advisory: whoever can write to the bucket can write one.
//! Readers of before pass over it, and this one passes over a field it does
//! not know.
//!
//! [ADR 0051]: ../../../docs/adr/0051-actor-state-encrypted-in-the-bucket.md

use std::fmt::Write as _;

/// The capability word of a node that opens and seals the history of an
/// encrypted app, and has a secrets key to do it with. Also the first word of
/// the line.
pub const WORD: &str = "sealed-state";

/// Most ids or numbers in one field: a heartbeat stays small whatever a node
/// opened. Of the data key numbers, the highest are kept.
pub const MOST: usize = 16;

/// The furthest `state-keys/current` a node checked.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Seen {
    /// The data key number new objects are sealed under.
    pub number: u64,
    /// The oldest number accepted.
    pub oldest: u64,
    /// The use, as `current` spells it.
    pub used: String,
}

/// The line of one node, for the app it serves.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct SealedState {
    /// The ids of the secrets keys the node was given.
    pub secrets: Vec<String>,
    /// The numbers of the app's data keys it opened, ascending.
    pub keys: Vec<u64>,
    /// The furthest `current` whose MAC it checked.
    pub seen: Option<Seen>,
    /// The ids of the secrets keys, any one of which would do, that it lacks.
    pub lacks: Vec<String>,
    /// Why it refuses the app, in one word; `None`: it does not.
    pub refused: Option<String>,
    /// Why it cannot tell how the app is encrypted, in one word (`denied`: its
    /// credentials may not read `state-keys/`); `None`: it can. It does not
    /// announce [`WORD`] then, whether it serves the app or not.
    pub unread: Option<String>,
}

impl SealedState {
    /// The line, without its end.
    #[must_use]
    pub fn line(&self) -> String {
        let mut line = WORD.to_owned();
        let highest = &self.keys[self.keys.len().saturating_sub(MOST)..];
        let numbers: Vec<String> = highest.iter().map(u64::to_string).collect();
        let ids = |ids: &[String]| ids.iter().take(MOST).cloned().collect::<Vec<_>>().join(",");
        for (name, value) in [
            ("secrets", ids(&self.secrets)),
            ("keys", numbers.join(",")),
            (
                "seen",
                self.seen
                    .as_ref()
                    .map(|s| format!("{}:{}:{}", s.number, s.oldest, s.used))
                    .unwrap_or_default(),
            ),
            ("lacks", ids(&self.lacks)),
            ("refused", self.refused.clone().unwrap_or_default()),
            ("unread", self.unread.clone().unwrap_or_default()),
        ] {
            if !value.is_empty() {
                let _ = write!(line, " {name}={value}");
            }
        }
        line
    }

    /// Reads the line. `None` if it is another, or if a field it knows is
    /// there twice or is not what one holds: nothing is guessed.
    #[must_use]
    pub fn parse(line: &str) -> Option<Self> {
        let mut words = line.split_whitespace();
        if words.next()? != WORD {
            return None;
        }
        let mut out = Self::default();
        let mut known = Vec::new();
        for (name, value) in words.filter_map(|word| word.split_once('=')) {
            match name {
                "secrets" => out.secrets = ids(value)?,
                "keys" => out.keys = value.split(',').map(number).collect::<Option<_>>()?,
                "seen" => out.seen = Some(seen(value)?),
                "lacks" => out.lacks = ids(value)?,
                "refused" => out.refused = Some(word(value)?),
                "unread" => out.unread = Some(word(value)?),
                _ => continue,
            }
            if known.contains(&name) {
                return None;
            }
            known.push(name);
        }
        (out.keys.len() <= MOST).then_some(out)
    }
}

fn seen(value: &str) -> Option<Seen> {
    let mut parts = value.split(':');
    let seen = Seen {
        number: number(parts.next()?)?,
        oldest: number(parts.next()?)?,
        used: word(parts.next()?)?,
    };
    let whole = parts.next().is_none() && seen.oldest <= seen.number;
    whole.then_some(seen)
}

/// Ids of secrets keys: 16 lowercase hex digits each.
fn ids(value: &str) -> Option<Vec<String>> {
    let hex = |b: u8| b.is_ascii_digit() || (b'a'..=b'f').contains(&b);
    let ids: Vec<String> = value.split(',').map(str::to_owned).collect();
    let good = ids.len() <= MOST && ids.iter().all(|id| id.len() == 16 && id.bytes().all(hex));
    good.then_some(ids)
}

fn number(value: &str) -> Option<u64> {
    let digits = !value.is_empty() && value.bytes().all(|b| b.is_ascii_digit());
    if digits { value.parse().ok() } else { None }
}

/// A word of this line: one that a later version adds is read as it is.
fn word(value: &str) -> Option<String> {
    let good = (1..=32).contains(&value.len())
        && value.bytes().all(|b| b.is_ascii_lowercase() || b == b'-');
    good.then(|| value.to_owned())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn whole() -> SealedState {
        SealedState {
            secrets: vec!["00112233445566aa".into(), "ffeeddccbbaa9988".into()],
            keys: vec![0, 3],
            seen: Some(Seen {
                number: 3,
                oldest: 1,
                used: "sealed-only".into(),
            }),
            lacks: vec!["0123456789abcdef".into()],
            refused: Some("no-key".into()),
            unread: Some("denied".into()),
        }
    }

    #[test]
    fn a_line_reads_back_and_later_fields_are_passed_over() {
        let line = "sealed-state secrets=00112233445566aa,ffeeddccbbaa9988 keys=0,3 \
                    seen=3:1:sealed-only lacks=0123456789abcdef refused=no-key unread=denied";
        assert_eq!(whole().line(), line);
        assert_eq!(SealedState::parse(line), Some(whole()));
        assert_eq!(
            SealedState::parse(&format!("{line} seals=3 later")),
            Some(whole())
        );
        assert_eq!(SealedState::default().line(), WORD);
        assert_eq!(SealedState::parse(WORD), Some(SealedState::default()));
    }

    #[test]
    fn a_line_that_is_not_one_reads_as_none() {
        for bad in [
            "",
            "load actors=0 sockets=0",
            "sealed-state secrets=",
            "sealed-state secrets=00112233445566AA",
            "sealed-state secrets=0011",
            "sealed-state keys=1,",
            "sealed-state keys=+1",
            "sealed-state keys=1 keys=2",
            "sealed-state seen=1:2:sealed",
            "sealed-state seen=2:1",
            "sealed-state seen=2:1:sealed:0",
            "sealed-state seen=2:1:SEALED",
            "sealed-state refused=",
        ] {
            assert_eq!(SealedState::parse(bad), None, "{bad}");
        }
    }

    /// However many keys a node opened, its line stays small, and names the
    /// ones in use.
    #[test]
    fn the_highest_numbers_are_the_ones_said() {
        let many = SealedState {
            keys: (0..100).collect(),
            ..SealedState::default()
        };
        let read = SealedState::parse(&many.line()).unwrap();
        assert_eq!(read.keys, (84..100).collect::<Vec<_>>());
    }
}
